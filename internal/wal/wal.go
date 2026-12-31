// Package wal implements a segmented write-ahead log for raft entries.
//
// Layout: <dir>/000001.seg, <dir>/000002.seg, ...
// Each segment starts with a 12 byte header (8 byte magic + 4 byte version)
// followed by records. A record is a codec frame whose payload is either a
// batch of entries or a position marker (written by Reset).
package wal

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/tt67wq/skiff/internal/codec"
	"github.com/tt67wq/skiff/internal/fileutil"
	"github.com/tt67wq/skiff/internal/storage"
)

const (
	// DefaultSegmentSize is the default maximum size of a segment file.
	DefaultSegmentSize = 64 << 20

	segmentHeaderSize = 12
	formatVersion     = 1

	recordTypeEntries  = 1
	recordTypePosition = 2
)

var magic = [8]byte{'S', 'K', 'I', 'F', 'F', 'W', 'A', 'L'}

// Options configures a Log.
type Options struct {
	// SegmentSize is the size at which a new segment is started. Zero selects
	// DefaultSegmentSize.
	SegmentSize int64
}

type recordKind uint8

const (
	kindEntries recordKind = iota
	kindPosition
)

type recordRef struct {
	kind       recordKind
	firstIndex uint64
	lastIndex  uint64
	term       uint64 // term of lastIndex
	offset     int64
	length     int32
}

type segment struct {
	num        uint64
	path       string
	size       int64
	firstIndex uint64
	lastIndex  uint64
	lastTerm   uint64
	records    []recordRef
	f          *os.File
}

// Log is a segmented write-ahead log implementing storage.LogStore.
type Log struct {
	dir         string
	segmentSize int64
	segments    []*segment
	firstIndex  uint64
	lastIndex   uint64
	lastTerm    uint64
	hasPosition bool

	// Position marker written by Reset: it records the term of the snapshot
	// index so Term(snapshotIndex) keeps working after appends and restarts.
	posIndex     uint64
	posTerm      uint64
	hasPosMarker bool

	// closed is set by Close. Every operation afterwards fails (or reports
	// the zero position): without this, Append on a closed Log passes the
	// index check and newSegment recreates 000001.seg with O_TRUNC, silently
	// destroying synced data (ISSUE-19).
	closed bool

	// broken is set when an operation fails after its on-disk state changed
	// in a way the in-memory index cannot track (e.g. the segment rename in
	// prependPosition succeeded but rebinding the file handle failed, or a
	// reset segment deletion failed mid-loop). All mutating operations and
	// reads then fail; FirstIndex/Last return zero values (the in-memory
	// position is untrustworthy). Close stays usable; the caller must Close
	// and reopen.
	broken error
}

var _ storage.LogStore = (*Log)(nil)

// errClosed is returned by every operation on a closed Log (ISSUE-19).
var errClosed = errors.New("wal: log is closed")

// Open opens or creates the log in dir.
func Open(dir string, opts Options) (*Log, error) {
	if opts.SegmentSize <= 0 {
		opts.SegmentSize = DefaultSegmentSize
	}
	if err := fileutil.MkdirAll(dir); err != nil {
		return nil, err
	}
	des, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var nums []uint64
	for _, de := range des {
		name := de.Name()
		if !de.IsDir() && strings.HasSuffix(name, ".seg.tmp") {
			// Leftover of a crashed CompactBefore marker migration; the
			// rename either happened or the original segment is intact.
			if err := os.Remove(filepath.Join(dir, name)); err != nil {
				return nil, err
			}
			continue
		}
		if de.IsDir() || !strings.HasSuffix(name, ".seg") {
			continue
		}
		n, perr := strconv.ParseUint(strings.TrimSuffix(name, ".seg"), 10, 64)
		if perr != nil {
			continue
		}
		nums = append(nums, n)
	}
	sort.Slice(nums, func(i, j int) bool { return nums[i] < nums[j] })

	l := &Log{dir: dir, segmentSize: opts.SegmentSize}
	for i, num := range nums {
		seg, err := openSegment(dir, num, i == len(nums)-1)
		if err != nil {
			l.closeFiles()
			return nil, err
		}
		l.segments = append(l.segments, seg)
	}
	if err := l.rebuild(); err != nil {
		l.closeFiles()
		return nil, err
	}
	return l, nil
}

func segmentPath(dir string, num uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%06d.seg", num))
}

func headerBytes() []byte {
	buf := make([]byte, segmentHeaderSize)
	copy(buf, magic[:])
	binary.BigEndian.PutUint32(buf[8:12], formatVersion)
	return buf
}

func openSegment(dir string, num uint64, last bool) (*segment, error) {
	path := segmentPath(dir, num)
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	seg := &segment{num: num, path: path, f: f}

	hdr := make([]byte, segmentHeaderSize)
	n, rerr := f.ReadAt(hdr, 0)
	if rerr != nil && !errors.Is(rerr, io.EOF) {
		f.Close()
		return nil, rerr
	}
	goodMagic := n >= 8 && bytes.Equal(hdr[:8], magic[:])
	valid := n == segmentHeaderSize && goodMagic &&
		binary.BigEndian.Uint32(hdr[8:12]) == formatVersion
	if !valid {
		if goodMagic && n == segmentHeaderSize {
			f.Close()
			return nil, fmt.Errorf("wal: %s: unsupported format version %d: %w",
				path, binary.BigEndian.Uint32(hdr[8:12]), storage.ErrVersion)
		}
		// A short file means the process died while the segment was being
		// created. A full-size file with a bad header is corruption, never
		// silently reset it.
		if n == segmentHeaderSize || !last {
			f.Close()
			return nil, fmt.Errorf("wal: %s: bad header", path)
		}
		if err := f.Truncate(0); err != nil {
			f.Close()
			return nil, err
		}
		if _, err := f.WriteAt(headerBytes(), 0); err != nil {
			f.Close()
			return nil, err
		}
		if err := f.Sync(); err != nil {
			f.Close()
			return nil, err
		}
		seg.size = segmentHeaderSize
		if _, err := f.Seek(seg.size, io.SeekStart); err != nil {
			f.Close()
			return nil, err
		}
		return seg, nil
	}

	fi, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	seg.size = fi.Size()
	if _, err := f.Seek(segmentHeaderSize, io.SeekStart); err != nil {
		f.Close()
		return nil, err
	}
	cr := &countingReader{r: bufio.NewReaderSize(f, 64<<10), n: segmentHeaderSize}
	for cr.n < seg.size {
		start := cr.n
		payload, err := codec.ReadFrame(cr, codec.MaxFrameSize)
		if err != nil {
			if !last {
				f.Close()
				return nil, fmt.Errorf("wal: %s: corrupt record at offset %d: %w", path, start, err)
			}
			// Torn write at the tail of the last segment: cut it off.
			if terr := f.Truncate(start); terr != nil {
				f.Close()
				return nil, terr
			}
			if serr := f.Sync(); serr != nil {
				f.Close()
				return nil, serr
			}
			seg.size = start
			break
		}
		ref, _, derr := decodeRecord(payload)
		if derr != nil {
			if !last {
				f.Close()
				return nil, fmt.Errorf("wal: %s: bad record at offset %d: %w", path, start, derr)
			}
			// A crc-valid frame with an undecodable payload can only be a
			// torn write whose zero fill happens to match the stored crc
			// (e.g. an all-zero frame header claims an empty payload). Treat
			// it like any other torn tail record and cut it off.
			if terr := f.Truncate(start); terr != nil {
				f.Close()
				return nil, terr
			}
			if serr := f.Sync(); serr != nil {
				f.Close()
				return nil, serr
			}
			seg.size = start
			break
		}
		ref.offset = start
		ref.length = int32(cr.n - start)
		// An append-then-cut TruncateAfter leaves the replaced record and
		// any later records physically in the file, followed by the
		// shortened record starting at the replaced record's firstIndex.
		// Resolve the overlap: the newer record supersedes every earlier
		// record whose range reaches into its firstIndex.
		for len(seg.records) > 0 && seg.records[len(seg.records)-1].lastIndex >= ref.firstIndex {
			seg.records = seg.records[:len(seg.records)-1]
		}
		seg.records = append(seg.records, ref)
	}
	if len(seg.records) > 0 {
		first := seg.records[0]
		lastRec := seg.records[len(seg.records)-1]
		seg.firstIndex = first.firstIndex
		seg.lastIndex = lastRec.lastIndex
		seg.lastTerm = lastRec.term
	}
	if _, err := f.Seek(seg.size, io.SeekStart); err != nil {
		f.Close()
		return nil, err
	}
	return seg, nil
}

// rebuild builds the in-memory position from the scanned segments. It also
// validates that the live record sequence is contiguous (ISSUE-24): every
// entries record must start at prev.lastIndex+1, across record AND segment
// boundaries. Position markers are exempt: a marker resets the expected next
// index to posIndex+1 (everything <= posIndex is compacted by definition).
// The check runs AFTER openSegment's overlap resolution, so the legal
// append-then-cut layout (new record supersedes old) is not misreported.
func (l *Log) rebuild() error {
	l.firstIndex = 1
	l.lastIndex = 0
	l.lastTerm = 0
	l.hasPosition = false
	entriesSeen := false
	for si, seg := range l.segments {
		for _, r := range seg.records {
			if r.kind == kindPosition {
				// A position marker supersedes EVERY earlier segment
				// (ISSUE-27). resetTo writes the new marker segment before
				// deleting the old ones, so a crash can leave stale segments
				// in front of the marker; their records must not shadow
				// appends made after the reopen. Drop them from the index
				// (physical deletion is deferred to the next CompactBefore
				// or reset; a zeroed lastIndex makes segment search skip
				// them). Everything <= posIndex is compacted by definition,
				// so no readable history is lost.
				for _, prev := range l.segments[:si] {
					prev.records = nil
					prev.firstIndex = 0
					prev.lastIndex = 0
					prev.lastTerm = 0
				}
				l.lastIndex = r.lastIndex
				l.lastTerm = r.term
				l.hasPosition = true
				l.firstIndex = r.lastIndex + 1
				l.posIndex = r.lastIndex
				l.posTerm = r.term
				// A (0,0) marker written by TruncateAfter(0) carries no
				// snapshot point; keep the fresh-empty Term semantics.
				l.hasPosMarker = r.lastIndex > 0
				entriesSeen = false
				continue
			}
			if !entriesSeen {
				l.firstIndex = r.firstIndex
				entriesSeen = true
			} else if r.firstIndex != l.lastIndex+1 {
				return fmt.Errorf("wal: %s: non-contiguous record at index %d, previous last %d",
					seg.path, r.firstIndex, l.lastIndex)
			}
			l.lastIndex = r.lastIndex
			l.lastTerm = r.term
			l.hasPosition = true
		}
	}
	return nil
}

func (l *Log) closeFiles() {
	for _, seg := range l.segments {
		if seg.f != nil {
			_ = seg.f.Close()
		}
	}
}

func (l *Log) nextIndex() uint64 {
	if l.hasPosition {
		return l.lastIndex + 1
	}
	return 1
}

// Append implements storage.LogStore.
func (l *Log) Append(entries []storage.Entry) error {
	if l.closed {
		return errClosed
	}
	if l.broken != nil {
		return l.broken
	}
	if len(entries) == 0 {
		return nil
	}
	if want := l.nextIndex(); entries[0].Index != want {
		return fmt.Errorf("wal: append starts at %d, want %d", entries[0].Index, want)
	}
	for i := 1; i < len(entries); i++ {
		if entries[i].Index != entries[i-1].Index+1 {
			return fmt.Errorf("wal: non-contiguous append at %d", entries[i].Index)
		}
	}
	// Split a large batch into several records so that segments stay close
	// to the configured size.
	for len(entries) > 0 {
		n := l.chunkSize(entries)
		if err := l.appendRecord(entries[:n]); err != nil {
			return err
		}
		entries = entries[n:]
	}
	return nil
}

// chunkSize returns how many of entries fit into one record in the current
// segment. It returns at least 1.
func (l *Log) chunkSize(entries []storage.Entry) int {
	budget := l.segmentSize - segmentHeaderSize - codec.FrameHeaderSize
	if len(l.segments) > 0 {
		seg := l.segments[len(l.segments)-1]
		if len(seg.records) > 0 {
			if rem := l.segmentSize - seg.size - codec.FrameHeaderSize; rem > 0 {
				budget = rem
			}
		}
	}
	if budget <= 0 {
		budget = 1 << 20
	}
	// Incremental budget accounting (ISSUE-39): entrySum accumulates each
	// entry's encoded size once, so the whole scan is O(n). The header cost
	// for a record of i+1 entries is record type (1 byte) plus the ACTUAL
	// uvarint length of the count (ISSUE-22: assuming 1 byte let segments
	// overshoot the target once count >= 128); uvarintLen(i+1) is exact
	// across the 128/16384 boundaries by construction.
	var entrySum int64
	for i, e := range entries {
		entrySum += int64(uvarintLen(e.Index) + uvarintLen(e.Term) +
			uvarintLen(uint64(e.Type)) + uvarintLen(uint64(len(e.Data))) + len(e.Data))
		used := int64(1+uvarintLen(uint64(i+1))) + entrySum
		if i > 0 && used > budget {
			return i
		}
	}
	return len(entries)
}

func uvarintLen(v uint64) int {
	n := 1
	for v >= 0x80 {
		v >>= 7
		n++
	}
	return n
}

func (l *Log) appendRecord(entries []storage.Entry) error {
	payload := encodeEntries(entries)
	frameLen := int64(codec.FrameSize(len(payload)))
	if len(l.segments) > 0 {
		seg := l.segments[len(l.segments)-1]
		if len(seg.records) > 0 && seg.size+frameLen > l.segmentSize {
			if err := l.roll(); err != nil {
				return err
			}
		}
	}
	if len(l.segments) == 0 {
		if err := l.newSegment(); err != nil {
			return err
		}
	}
	seg := l.segments[len(l.segments)-1]
	off := seg.size
	if err := codec.WriteFrame(seg.f, payload); err != nil {
		// Roll back the partial write so the segment stays consistent.
		_ = seg.f.Truncate(off)
		_, _ = seg.f.Seek(off, io.SeekStart)
		return err
	}
	seg.size += frameLen
	ref := recordRef{
		kind:       kindEntries,
		firstIndex: entries[0].Index,
		lastIndex:  entries[len(entries)-1].Index,
		term:       entries[len(entries)-1].Term,
		offset:     off,
		length:     int32(frameLen),
	}
	seg.records = append(seg.records, ref)
	if seg.firstIndex == 0 {
		seg.firstIndex = ref.firstIndex
	}
	seg.lastIndex = ref.lastIndex
	seg.lastTerm = ref.term
	if !l.hasPosition {
		l.firstIndex = ref.firstIndex
	}
	l.lastIndex = ref.lastIndex
	l.lastTerm = ref.term
	l.hasPosition = true
	return nil
}

func (l *Log) roll() error {
	seg := l.segments[len(l.segments)-1]
	if err := seg.f.Sync(); err != nil {
		return err
	}
	return l.newSegment()
}

func (l *Log) newSegment() error {
	num := uint64(1)
	if n := len(l.segments); n > 0 {
		num = l.segments[n-1].num + 1
	}
	path := segmentPath(l.dir, num)
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(headerBytes()); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := fileutil.SyncDir(l.dir); err != nil {
		f.Close()
		return err
	}
	l.segments = append(l.segments, &segment{
		num:  num,
		path: path,
		size: segmentHeaderSize,
		f:    f,
	})
	return nil
}

// Sync implements storage.LogStore.
func (l *Log) Sync() error {
	if l.closed {
		return errClosed
	}
	if l.broken != nil {
		return l.broken
	}
	if len(l.segments) == 0 {
		return nil
	}
	return l.segments[len(l.segments)-1].f.Sync()
}

func (l *Log) findRecord(index uint64) (si int, ri int, ok bool) {
	// Records are ordered by index range, but after an append-then-cut
	// TruncateAfter the lastIndexes are no longer monotonic (the shortened
	// record sits after records with higher lastIndexes). Search on the
	// range-start predicate, which stays monotonic, then check containment.
	i := sort.Search(len(l.segments), func(i int) bool {
		return l.segments[i].lastIndex >= index
	})
	if i == len(l.segments) {
		return 0, 0, false
	}
	seg := l.segments[i]
	j := sort.Search(len(seg.records), func(j int) bool {
		return seg.records[j].firstIndex > index
	}) - 1
	if j < 0 || index > seg.records[j].lastIndex {
		return 0, 0, false
	}
	return i, j, true
}

// Read implements storage.LogStore.
func (l *Log) Read(from, to uint64) ([]storage.Entry, error) {
	if l.closed {
		return nil, errClosed
	}
	if l.broken != nil {
		return nil, l.broken
	}
	if !l.hasPosition || from > l.lastIndex || from > to {
		return nil, nil
	}
	if to > l.lastIndex {
		to = l.lastIndex
	}
	if from < l.firstIndex {
		return nil, storage.ErrCompacted
	}
	si, ri, ok := l.findRecord(from)
	if !ok {
		return nil, nil
	}
	ei, ej, ok := l.findRecord(to)
	if !ok {
		return nil, nil
	}
	var out []storage.Entry
	for s := si; s <= ei; s++ {
		seg := l.segments[s]
		jStart, jEnd := 0, len(seg.records)-1
		if s == si {
			jStart = ri
		}
		if s == ei {
			jEnd = ej
		}
		// Read only live record extents. A mid-record TruncateAfter appends
		// the shortened record past the old one and then cuts the tail, so
		// dead bytes of the replaced record can sit between two live
		// records; a contiguous range read would decode them twice.
		runStart, runEnd := int64(-1), int64(-1)
		flush := func() error {
			if runStart < 0 {
				return nil
			}
			entries, err := seg.readEntries(runStart, runEnd)
			if err != nil {
				return err
			}
			for _, e := range entries {
				if e.Index >= from && e.Index <= to {
					out = append(out, e)
				}
			}
			runStart, runEnd = -1, -1
			return nil
		}
		for j := jStart; j <= jEnd; j++ {
			ref := seg.records[j]
			if ref.kind == kindPosition {
				continue
			}
			if runStart >= 0 && ref.offset == runEnd {
				runEnd = ref.offset + int64(ref.length)
				continue
			}
			if err := flush(); err != nil {
				return nil, err
			}
			runStart = ref.offset
			runEnd = ref.offset + int64(ref.length)
		}
		if err := flush(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (s *segment) readEntries(start, end int64) ([]storage.Entry, error) {
	if end <= start {
		return nil, nil
	}
	buf := make([]byte, end-start)
	if _, err := s.f.ReadAt(buf, start); err != nil {
		return nil, err
	}
	var out []storage.Entry
	for off := 0; off < len(buf); {
		n, err := codec.ScanFrame(buf[off:])
		if err != nil {
			return nil, fmt.Errorf("wal: %s: %w", s.path, err)
		}
		payload := buf[off+codec.FrameHeaderSize : off+n]
		_, entries, err := decodeRecord(payload)
		if err != nil {
			return nil, fmt.Errorf("wal: %s: %w", s.path, err)
		}
		out = append(out, entries...)
		off += n
	}
	return out, nil
}

// Term implements storage.LogStore.
func (l *Log) Term(index uint64) (uint64, error) {
	if l.closed {
		return 0, errClosed
	}
	if l.broken != nil {
		return 0, l.broken
	}
	if !l.hasPosition || index > l.lastIndex {
		return 0, storage.ErrNotFound
	}
	if l.hasPosMarker && index == l.posIndex {
		return l.posTerm, nil
	}
	if index == l.lastIndex {
		return l.lastTerm, nil
	}
	if index < l.firstIndex {
		return 0, storage.ErrCompacted
	}
	entries, err := l.Read(index, index)
	if err != nil {
		return 0, err
	}
	if len(entries) == 0 {
		return 0, storage.ErrNotFound
	}
	return entries[0].Term, nil
}

// TruncateAfter implements storage.LogStore.
func (l *Log) TruncateAfter(last uint64) error {
	if l.closed {
		return errClosed
	}
	if l.broken != nil {
		return l.broken
	}
	if !l.hasPosition || last >= l.lastIndex {
		return nil
	}
	if last > 0 && last < l.firstIndex {
		if !(l.hasPosMarker && last == l.posIndex) {
			return storage.ErrCompacted
		}
	}
	if last == 0 {
		return l.Reset(0, 0)
	}
	var newTerm uint64
	{
		t, err := l.Term(last)
		if err != nil {
			return err
		}
		newTerm = t
	}
	if l.hasPosMarker && last == l.posIndex {
		// Falling back to the snapshot point drops every entry. The marker
		// segment may already be compacted away, so do not look for a record
		// containing posIndex (ISSUE-2); rebuild a marker-only log instead.
		return l.resetTo(last, newTerm)
	}
	si, ri, ok := l.findRecord(last)
	if !ok {
		return storage.ErrNotFound
	}
	for i := len(l.segments) - 1; i > si; i-- {
		seg := l.segments[i]
		_ = seg.f.Close()
		if err := os.Remove(seg.path); err != nil {
			return err
		}
	}
	l.segments = l.segments[:si+1]
	seg := l.segments[si]
	// Drop every record after the found one, plus any earlier record whose
	// range extends past last (possible when a previous append-then-cut
	// rewrite left a stale wide record in front of shorter ones).
	kept := seg.records[:0]
	for j, r := range seg.records {
		if j > ri {
			break
		}
		if r.lastIndex > last && j != ri {
			continue
		}
		kept = append(kept, r)
	}
	seg.records = kept
	ri = len(seg.records) - 1
	ref := seg.records[ri]
	var newSize int64
	if last == ref.lastIndex {
		newSize = ref.offset + int64(ref.length)
		if err := seg.f.Truncate(newSize); err != nil {
			return err
		}
		seg.records = seg.records[:ri+1]
	} else {
		entries, err := seg.readEntries(ref.offset, ref.offset+int64(ref.length))
		if err != nil {
			return err
		}
		keep := entries[:last-ref.firstIndex+1]
		payload := encodeEntries(keep)
		frame := frameBytes(payload)
		// Never overwrite the synced record in place: a torn overwrite plus
		// the tail-truncation recovery could destroy the whole record,
		// including the synced keep-prefix (ISSUE-17). Append the shortened
		// record at the end of the segment and fsync it first; only then
		// truncate away the old record and everything after the new one.
		// A crash before the truncate leaves the old record followed by a
		// valid shorter record, which recovery resolves to the shorter one.
		appOff := seg.size
		if _, err := seg.f.WriteAt(frame, appOff); err != nil {
			return err
		}
		if err := seg.f.Sync(); err != nil {
			return err
		}
		newSize = appOff + int64(len(frame))
		if err := seg.f.Truncate(newSize); err != nil {
			return err
		}
		seg.records[ri].lastIndex = last
		seg.records[ri].term = keep[len(keep)-1].Term
		seg.records[ri].length = int32(len(frame))
		seg.records[ri].offset = appOff
		seg.records = seg.records[:ri+1]
	}
	if err := seg.f.Sync(); err != nil {
		return err
	}
	if _, err := seg.f.Seek(newSize, io.SeekStart); err != nil {
		return err
	}
	seg.size = newSize
	seg.lastIndex = last
	seg.lastTerm = newTerm
	l.lastIndex = last
	l.lastTerm = newTerm
	return fileutil.SyncDir(l.dir)
}

// CompactBefore implements storage.LogStore.
func (l *Log) CompactBefore(boundary uint64) error {
	if l.closed {
		return errClosed
	}
	if l.broken != nil {
		return l.broken
	}
	if !l.hasPosition || boundary <= l.firstIndex {
		return nil
	}
	if boundary > l.lastIndex {
		boundary = l.lastIndex
	}
	keep := 0
	for keep < len(l.segments) && l.segments[keep].lastIndex < boundary {
		keep++
	}
	if keep > 0 && l.hasPosMarker && l.segments[keep-1].lastIndex >= l.posIndex {
		// The segments about to be deleted carry the position marker.
		// Persist it into the new head segment FIRST (tmp + fsync + rename
		// + SyncDir); only then delete the old segments (ISSUE-25). A crash
		// at any point leaves the marker either in the old segment or in
		// the new head, so Term(posIndex) always survives a restart.
		if err := l.prependPosition(l.segments[keep], l.posIndex, l.posTerm); err != nil {
			return err
		}
	}
	for i := 0; i < keep; i++ {
		seg := l.segments[i]
		_ = seg.f.Close()
		if err := os.Remove(seg.path); err != nil {
			return err
		}
	}
	if keep > 0 {
		l.segments = l.segments[keep:]
		if err := fileutil.SyncDir(l.dir); err != nil {
			return err
		}
	}
	l.firstIndex = boundary
	return nil
}

// prependPosition inserts a position record in front of the existing records
// of seg. The old content is streamed into a fresh segment file that is
// atomically renamed over it, so a crash leaves either the old file or the
// new one; the synced entries are never overwritten in place.
//
// If the rename succeeded but rebinding the file handle fails, the on-disk
// layout no longer matches the in-memory index and the old handle refers to
// the unlinked inode; the Log is marked broken and every later operation
// fails until it is reopened.
func (l *Log) prependPosition(seg *segment, index, term uint64) error {
	payload := encodePosition(index, term)
	frame := frameBytes(payload)
	frameLen := int64(len(frame))
	tmpPath := seg.path + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	fail := func(e error) error {
		f.Close()
		os.Remove(tmpPath)
		return e
	}
	if _, err := f.Write(headerBytes()); err != nil {
		return fail(err)
	}
	if _, err := f.Write(frame); err != nil {
		return fail(err)
	}
	// Stream the old content instead of buffering the whole segment (a
	// default-size segment would allocate 64 MiB).
	if _, err := io.Copy(f, io.NewSectionReader(seg.f, segmentHeaderSize, seg.size-segmentHeaderSize)); err != nil {
		return fail(err)
	}
	if err := f.Sync(); err != nil {
		return fail(err)
	}
	if err := f.Close(); err != nil {
		os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, seg.path); err != nil {
		os.Remove(tmpPath)
		return err
	}
	if err := fileutil.SyncDir(l.dir); err != nil {
		return err
	}
	// Rebind the segment to the renamed file and shift the in-memory index.
	// Past the rename the disk state is the new layout; a failure here
	// cannot be rolled back in memory, so poison the Log instead.
	if err := seg.f.Close(); err != nil {
		l.broken = fmt.Errorf("wal: marker migration rebind failed, reopen required: %w", err)
		return l.broken
	}
	nf, err := os.OpenFile(seg.path, os.O_RDWR, 0o644)
	if err != nil {
		l.broken = fmt.Errorf("wal: marker migration rebind failed, reopen required: %w", err)
		return l.broken
	}
	seg.f = nf
	for i := range seg.records {
		seg.records[i].offset += frameLen
	}
	ref := recordRef{
		kind:       kindPosition,
		firstIndex: index,
		lastIndex:  index,
		term:       term,
		offset:     segmentHeaderSize,
		length:     int32(frameLen),
	}
	seg.records = append([]recordRef{ref}, seg.records...)
	seg.firstIndex = index
	seg.size += frameLen
	if _, err := seg.f.Seek(seg.size, io.SeekStart); err != nil {
		l.broken = fmt.Errorf("wal: marker migration rebind failed, reopen required: %w", err)
		return l.broken
	}
	if err := l.rebuild(); err != nil {
		l.broken = fmt.Errorf("wal: rebuild after marker migration failed, reopen required: %w", err)
		return l.broken
	}
	return nil
}

// Reset implements storage.LogStore.
func (l *Log) Reset(index, term uint64) error {
	if l.closed {
		return errClosed
	}
	if l.broken != nil {
		return l.broken
	}
	return l.resetTo(index, term)
}

// resetTo writes a fresh marker-only segment and then drops every old
// segment. The new segment (highest number) is persisted FIRST — header,
// marker frame, fsync, SyncDir — and only then are the old segments deleted
// (ISSUE-20). A crash at any point leaves either the pre-operation log or
// the new marker as the last segment, never a fresh-empty directory.
func (l *Log) resetTo(index, term uint64) error {
	if err := l.newSegment(); err != nil {
		return err
	}
	seg := l.segments[len(l.segments)-1]
	payload := encodePosition(index, term)
	off := seg.size
	if err := codec.WriteFrame(seg.f, payload); err != nil {
		return err
	}
	frameLen := int64(codec.FrameSize(len(payload)))
	if err := seg.f.Sync(); err != nil {
		return err
	}
	// The marker is durable; drop the old segments now. A missing file is
	// fine (idempotent retry, ISSUE-28). Any other deletion failure leaves
	// memory and disk split with no safe way to continue: poison the Log
	// (same policy as the prependPosition rebind failure). After Close and
	// reopen the marker supersedes the leftover segments (ISSUE-27), so the
	// recovered state is exactly the new marker.
	old := l.segments[:len(l.segments)-1]
	for _, o := range old {
		_ = o.f.Close()
		o.f = nil // already closed; Close must not double-close on the broken path
		if err := os.Remove(o.path); err != nil && !errors.Is(err, os.ErrNotExist) {
			l.broken = fmt.Errorf("wal: reset segment cleanup failed, reopen required: %w", err)
			return l.broken
		}
	}
	l.segments = l.segments[len(l.segments)-1:]
	if err := fileutil.SyncDir(l.dir); err != nil {
		return err
	}
	seg.size += frameLen
	seg.records = append(seg.records, recordRef{
		kind:       kindPosition,
		firstIndex: index,
		lastIndex:  index,
		term:       term,
		offset:     off,
		length:     int32(frameLen),
	})
	seg.firstIndex = index
	seg.lastIndex = index
	seg.lastTerm = term
	l.firstIndex = index + 1
	l.lastIndex = index
	l.lastTerm = term
	l.hasPosition = true
	l.posIndex = index
	l.posTerm = term
	l.hasPosMarker = index > 0
	return nil
}

// FirstIndex implements storage.LogStore. It returns 0 when the Log is
// broken: the in-memory position no longer matches the disk and must not be
// trusted (ISSUE-29). Reopen to obtain a valid value.
func (l *Log) FirstIndex() uint64 {
	if l.closed || l.broken != nil {
		return 0
	}
	return l.firstIndex
}

// Last implements storage.LogStore. It returns (0, 0, false) when the Log is
// broken: the in-memory position no longer matches the disk and must not be
// trusted (ISSUE-29). Reopen to obtain a valid value.
func (l *Log) Last() (uint64, uint64, bool) {
	if l.closed || l.broken != nil {
		return 0, 0, false
	}
	return l.lastIndex, l.lastTerm, l.hasPosition
}

// Close implements storage.LogStore.
func (l *Log) Close() error {
	if l.closed {
		return nil // idempotent (ISSUE-19)
	}
	l.closed = true
	var err error
	for _, seg := range l.segments {
		if seg.f == nil {
			continue // closed earlier by a failed reset cleanup
		}
		if cerr := seg.f.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}
	l.segments = nil
	return err
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

func encodeEntries(entries []storage.Entry) []byte {
	var e codec.Encoder
	e.U64(recordTypeEntries)
	e.U64(uint64(len(entries)))
	for _, ent := range entries {
		e.U64(ent.Index)
		e.U64(ent.Term)
		e.U64(uint64(ent.Type))
		e.PutBytes(ent.Data)
	}
	return e.Bytes()
}

func encodePosition(index, term uint64) []byte {
	var e codec.Encoder
	e.U64(recordTypePosition)
	e.U64(index)
	e.U64(term)
	return e.Bytes()
}

func decodeRecord(payload []byte) (recordRef, []storage.Entry, error) {
	d := codec.NewDecoder(payload)
	typ, err := d.U64()
	if err != nil {
		return recordRef{}, nil, err
	}
	switch typ {
	case recordTypeEntries:
		n, err := d.U64()
		if err != nil {
			return recordRef{}, nil, err
		}
		if n == 0 {
			return recordRef{}, nil, codec.ErrCorrupt
		}
		ref := recordRef{kind: kindEntries}
		entries := make([]storage.Entry, 0, n)
		for i := uint64(0); i < n; i++ {
			index, err := d.U64()
			if err != nil {
				return recordRef{}, nil, err
			}
			term, err := d.U64()
			if err != nil {
				return recordRef{}, nil, err
			}
			et, err := d.U64()
			if err != nil {
				return recordRef{}, nil, err
			}
			data, err := d.Bytes()
			if err != nil {
				return recordRef{}, nil, err
			}
			if i == 0 {
				ref.firstIndex = index
			} else if index != ref.lastIndex+1 {
				return recordRef{}, nil, codec.ErrCorrupt
			}
			ref.lastIndex = index
			ref.term = term
			entries = append(entries, storage.Entry{
				Index: index,
				Term:  term,
				Type:  storage.EntryType(et),
				Data:  append([]byte(nil), data...),
			})
		}
		if err := d.Done(); err != nil {
			return recordRef{}, nil, err
		}
		return ref, entries, nil
	case recordTypePosition:
		index, err := d.U64()
		if err != nil {
			return recordRef{}, nil, err
		}
		term, err := d.U64()
		if err != nil {
			return recordRef{}, nil, err
		}
		if err := d.Done(); err != nil {
			return recordRef{}, nil, err
		}
		return recordRef{
			kind:       kindPosition,
			firstIndex: index,
			lastIndex:  index,
			term:       term,
		}, nil, nil
	default:
		return recordRef{}, nil, codec.ErrCorrupt
	}
}

func frameBytes(payload []byte) []byte {
	var buf bytes.Buffer
	buf.Grow(codec.FrameSize(len(payload)))
	_ = codec.WriteFrame(&buf, payload)
	return buf.Bytes()
}
