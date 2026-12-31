package wal

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/tt67wq/skiff/internal/storage"
)

func mkEntries(from uint64, n int, term uint64) []storage.Entry {
	out := make([]storage.Entry, 0, n)
	for i := 0; i < n; i++ {
		idx := from + uint64(i)
		out = append(out, storage.Entry{
			Index: idx,
			Term:  term,
			Type:  entryTypeFor(idx),
			Data:  entryDataFor(idx),
		})
	}
	return out
}

// entryTypeFor varies the entry type deterministically by index so every
// EntryType value round-trips through the log (ISSUE-10). Deterministic (not
// rng-driven) because other tests re-derive expected data from the index.
func entryTypeFor(idx uint64) storage.EntryType {
	return storage.EntryType(idx % 3)
}

// entryDataFor varies payload shape by index: empty, binary (all byte values
// including zeros and 0xff), and plain text (ISSUE-10).
func entryDataFor(idx uint64) []byte {
	switch idx % 3 {
	case 0:
		return nil // zero-length payload
	case 1:
		n := int(idx%17) + 1
		b := make([]byte, n)
		for i := range b {
			b[i] = byte(idx + uint64(i)*31)
		}
		return b
	default:
		return []byte(fmt.Sprintf("entry-%d", idx))
	}
}

func open(t *testing.T, dir string, segSize int64) *Log {
	t.Helper()
	l, err := Open(dir, Options{SegmentSize: segSize})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return l
}

func mustAppend(t *testing.T, l *Log, es []storage.Entry) {
	t.Helper()
	if err := l.Append(es); err != nil {
		t.Fatalf("Append: %v", err)
	}
}

func TestOpenEmpty(t *testing.T) {
	l := open(t, t.TempDir(), 0)
	defer l.Close()
	if _, _, ok := l.Last(); ok {
		t.Fatal("fresh log reports a position")
	}
	if l.FirstIndex() != 1 {
		t.Fatalf("FirstIndex = %d, want 1", l.FirstIndex())
	}
	es, err := l.Read(1, 10)
	if err != nil || len(es) != 0 {
		t.Fatalf("Read = %v, %v; want empty", es, err)
	}
	if _, err := l.Term(1); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("Term err = %v, want ErrNotFound", err)
	}
}

func TestAppendRead(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, 0)
	defer l.Close()

	mustAppend(t, l, mkEntries(1, 100, 1))
	if err := l.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	last, term, ok := l.Last()
	if !ok || last != 100 || term != 1 {
		t.Fatalf("Last = %d, %d, %v", last, term, ok)
	}
	if l.FirstIndex() != 1 {
		t.Fatalf("FirstIndex = %d", l.FirstIndex())
	}
	es, err := l.Read(1, 100)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(es) != 100 || es[0].Index != 1 || es[99].Index != 100 {
		t.Fatalf("Read returned %d entries", len(es))
	}
	for i, e := range es {
		if e.Index != uint64(i+1) || e.Term != 1 {
			t.Fatalf("entry %d = %+v", i, e)
		}
		if e.Type != entryTypeFor(uint64(i+1)) || !bytes.Equal(e.Data, entryDataFor(uint64(i+1))) {
			t.Fatalf("entry %d type/data = %v %q", i, e.Type, e.Data)
		}
	}
	// Sub-ranges.
	es, err = l.Read(50, 60)
	if err != nil || len(es) != 11 || es[0].Index != 50 || es[10].Index != 60 {
		t.Fatalf("Read(50,60) = %d entries, %v", len(es), err)
	}
	// to beyond last is clamped.
	es, err = l.Read(95, 1000)
	if err != nil || len(es) != 6 {
		t.Fatalf("Read(95,1000) = %d entries, %v", len(es), err)
	}
	// from beyond last is empty.
	es, err = l.Read(101, 200)
	if err != nil || len(es) != 0 {
		t.Fatalf("Read(101,200) = %d entries, %v", len(es), err)
	}
	// Term lookups.
	if tm, err := l.Term(50); err != nil || tm != 1 {
		t.Fatalf("Term(50) = %d, %v", tm, err)
	}
	if tm, err := l.Term(100); err != nil || tm != 1 {
		t.Fatalf("Term(100) = %d, %v", tm, err)
	}
	if _, err := l.Term(101); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("Term(101) err = %v", err)
	}
}

func TestReopen(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, 0)
	mustAppend(t, l, mkEntries(1, 10, 1))
	mustAppend(t, l, mkEntries(11, 5, 2))
	if err := l.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	l = open(t, dir, 0)
	defer l.Close()
	last, term, ok := l.Last()
	if !ok || last != 15 || term != 2 {
		t.Fatalf("Last = %d, %d, %v", last, term, ok)
	}
	es, err := l.Read(1, 15)
	if err != nil || len(es) != 15 {
		t.Fatalf("Read = %d, %v", len(es), err)
	}
	if es[10].Term != 2 || es[9].Term != 1 {
		t.Fatalf("term split wrong: %d %d", es[9].Term, es[10].Term)
	}
}

func TestAppendNonContiguous(t *testing.T) {
	l := open(t, t.TempDir(), 0)
	defer l.Close()
	mustAppend(t, l, mkEntries(1, 3, 1))
	if err := l.Append(mkEntries(5, 2, 1)); err == nil {
		t.Fatal("Append with a gap succeeded")
	}
	es := []storage.Entry{{Index: 4, Term: 1}, {Index: 6, Term: 1}}
	if err := l.Append(es); err == nil {
		t.Fatal("Append with a hole succeeded")
	}
	// The log is still usable after a rejected append.
	mustAppend(t, l, mkEntries(4, 2, 1))
}

func TestSegmentRollAndReadAcross(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, 200) // tiny segments force rolls
	mustAppend(t, l, mkEntries(1, 200, 1))
	if err := l.Sync(); err != nil {
		t.Fatal(err)
	}
	if len(l.segments) < 3 {
		t.Fatalf("only %d segments, want several", len(l.segments))
	}
	es, err := l.Read(1, 200)
	if err != nil || len(es) != 200 {
		t.Fatalf("Read across segments = %d, %v", len(es), err)
	}
	for i, e := range es {
		if e.Index != uint64(i+1) {
			t.Fatalf("entry %d has index %d", i, e.Index)
		}
	}
	l.Close()

	l = open(t, dir, 200)
	defer l.Close()
	es, err = l.Read(1, 200)
	if err != nil || len(es) != 200 {
		t.Fatalf("Read after reopen = %d, %v", len(es), err)
	}
}

func TestTruncateAfterRecordBoundary(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, 0)
	mustAppend(t, l, mkEntries(1, 10, 1))
	mustAppend(t, l, mkEntries(11, 10, 1))
	if err := l.TruncateAfter(10); err != nil {
		t.Fatalf("TruncateAfter: %v", err)
	}
	last, _, _ := l.Last()
	if last != 10 {
		t.Fatalf("Last = %d, want 10", last)
	}
	es, err := l.Read(1, 100)
	if err != nil || len(es) != 10 {
		t.Fatalf("Read = %d, %v", len(es), err)
	}
	// Appending after a truncation must work.
	mustAppend(t, l, mkEntries(11, 3, 2))
	es, err = l.Read(11, 13)
	if err != nil || len(es) != 3 || es[0].Term != 2 {
		t.Fatalf("Read after append = %v, %v", es, err)
	}
	l.Close()

	l = open(t, dir, 0)
	defer l.Close()
	last, term, _ := l.Last()
	if last != 13 || term != 2 {
		t.Fatalf("Last after reopen = %d, %d", last, term)
	}
	es, err = l.Read(1, 13)
	if err != nil || len(es) != 13 {
		t.Fatalf("Read after reopen = %d, %v", len(es), err)
	}
}

func TestTruncateAfterInsideRecord(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, 0)
	mustAppend(t, l, mkEntries(1, 20, 1)) // one record with 20 entries
	if err := l.TruncateAfter(7); err != nil {
		t.Fatalf("TruncateAfter: %v", err)
	}
	last, term, _ := l.Last()
	if last != 7 || term != 1 {
		t.Fatalf("Last = %d, %d", last, term)
	}
	es, err := l.Read(1, 20)
	if err != nil || len(es) != 7 {
		t.Fatalf("Read = %d, %v", len(es), err)
	}
	if _, err := l.Term(8); !errors.Is(err, storage.ErrNotFound) {
		t.Fatalf("Term(8) err = %v, want ErrNotFound", err)
	}
	l.Close()

	l = open(t, dir, 0)
	defer l.Close()
	es, err = l.Read(1, 20)
	if err != nil || len(es) != 7 {
		t.Fatalf("Read after reopen = %d, %v", len(es), err)
	}
	mustAppend(t, l, mkEntries(8, 2, 3))
	es, err = l.Read(8, 9)
	if err != nil || len(es) != 2 || es[0].Term != 3 {
		t.Fatalf("Read after append = %v, %v", es, err)
	}
}

func TestTruncateAfterDropsLaterSegments(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, 200)
	mustAppend(t, l, mkEntries(1, 100, 1))
	nseg := len(l.segments)
	if nseg < 2 {
		t.Fatalf("want several segments, got %d", nseg)
	}
	if err := l.TruncateAfter(5); err != nil {
		t.Fatalf("TruncateAfter: %v", err)
	}
	if len(l.segments) != 1 {
		t.Fatalf("%d segments left, want 1", len(l.segments))
	}
	l.Close()

	l = open(t, dir, 200)
	defer l.Close()
	es, err := l.Read(1, 100)
	if err != nil || len(es) != 5 {
		t.Fatalf("Read = %d, %v", len(es), err)
	}
}

func TestTruncateToZero(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, 0)
	mustAppend(t, l, mkEntries(1, 5, 1))
	if err := l.TruncateAfter(0); err != nil {
		t.Fatalf("TruncateAfter(0): %v", err)
	}
	last, _, ok := l.Last()
	if last != 0 || !ok {
		t.Fatalf("Last = %d, %v", last, ok)
	}
	if l.FirstIndex() != 1 {
		t.Fatalf("FirstIndex = %d", l.FirstIndex())
	}
	mustAppend(t, l, mkEntries(1, 2, 2))
	l.Close()

	l = open(t, dir, 0)
	defer l.Close()
	es, err := l.Read(1, 2)
	if err != nil || len(es) != 2 || es[0].Term != 2 {
		t.Fatalf("Read = %v, %v", es, err)
	}
}

func TestCompactBefore(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, 200)
	mustAppend(t, l, mkEntries(1, 100, 1))
	if err := l.CompactBefore(50); err != nil {
		t.Fatalf("CompactBefore: %v", err)
	}
	if l.FirstIndex() != 50 {
		t.Fatalf("FirstIndex = %d, want 50", l.FirstIndex())
	}
	if _, err := l.Read(49, 60); !errors.Is(err, storage.ErrCompacted) {
		t.Fatalf("Read below the boundary err = %v, want ErrCompacted", err)
	}
	es, err := l.Read(50, 60)
	if err != nil || len(es) != 11 {
		t.Fatalf("Read(50,60) = %d, %v", len(es), err)
	}
	if _, err := l.Term(10); !errors.Is(err, storage.ErrCompacted) {
		t.Fatalf("Term(10) err = %v, want ErrCompacted", err)
	}
	l.Close()

	l = open(t, dir, 200)
	defer l.Close()
	last, _, _ := l.Last()
	if last != 100 {
		t.Fatalf("Last after reopen = %d", last)
	}
	es, err = l.Read(50, 100)
	if err != nil || len(es) != 51 {
		t.Fatalf("Read after reopen = %d, %v", len(es), err)
	}
}

func TestReset(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, 0)
	mustAppend(t, l, mkEntries(1, 50, 1))
	if err := l.Reset(100, 7); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	last, term, ok := l.Last()
	if !ok || last != 100 || term != 7 {
		t.Fatalf("Last = %d, %d, %v", last, term, ok)
	}
	if l.FirstIndex() != 101 {
		t.Fatalf("FirstIndex = %d, want 101", l.FirstIndex())
	}
	if tm, err := l.Term(100); err != nil || tm != 7 {
		t.Fatalf("Term(100) = %d, %v", tm, err)
	}
	if _, err := l.Read(1, 50); !errors.Is(err, storage.ErrCompacted) {
		t.Fatalf("Read below reset point err = %v", err)
	}
	mustAppend(t, l, mkEntries(101, 3, 8))
	l.Close()

	l = open(t, dir, 0)
	defer l.Close()
	last, term, ok = l.Last()
	if !ok || last != 103 || term != 8 {
		t.Fatalf("Last after reopen = %d, %d, %v", last, term, ok)
	}
	if tm, err := l.Term(100); err != nil || tm != 7 {
		t.Fatalf("Term(100) after reopen = %d, %v", tm, err)
	}
	es, err := l.Read(101, 103)
	if err != nil || len(es) != 3 {
		t.Fatalf("Read after reopen = %d, %v", len(es), err)
	}
}

func TestTornTailIsTruncated(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, 0)
	mustAppend(t, l, mkEntries(1, 10, 1))
	if err := l.Sync(); err != nil {
		t.Fatal(err)
	}
	l.Close()

	seg := filepath.Join(dir, "000001.seg")
	f, err := os.OpenFile(seg, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{0x00, 0x00, 0x00, 0x10, 0xde, 0xad, 0xbe, 0xef, 1, 2}); err != nil {
		t.Fatal(err)
	}
	f.Close()

	l = open(t, dir, 0)
	defer l.Close()
	last, _, _ := l.Last()
	if last != 10 {
		t.Fatalf("Last = %d, want 10", last)
	}
	es, err := l.Read(1, 10)
	if err != nil || len(es) != 10 {
		t.Fatalf("Read = %d, %v", len(es), err)
	}
	// The file must have been truncated back to the last good record.
	fi, err := os.Stat(seg)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Size() != l.segments[0].size {
		t.Fatalf("file size %d, segment size %d", fi.Size(), l.segments[0].size)
	}
}

func TestCorruptLastRecordIsTruncated(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, 0)
	mustAppend(t, l, mkEntries(1, 10, 1))
	mustAppend(t, l, mkEntries(11, 10, 1))
	if err := l.Sync(); err != nil {
		t.Fatal(err)
	}
	l.Close()

	seg := filepath.Join(dir, "000001.seg")
	data, err := os.ReadFile(seg)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 0xff // break the crc of the last record
	if err := os.WriteFile(seg, data, 0o644); err != nil {
		t.Fatal(err)
	}

	l = open(t, dir, 0)
	defer l.Close()
	last, _, _ := l.Last()
	if last != 10 {
		t.Fatalf("Last = %d, want 10 (the corrupt record dropped)", last)
	}
	es, err := l.Read(1, 10)
	if err != nil || len(es) != 10 {
		t.Fatalf("Read = %d, %v", len(es), err)
	}
}

func TestCorruptMiddleSegmentFails(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, 200)
	mustAppend(t, l, mkEntries(1, 100, 1))
	if err := l.Sync(); err != nil {
		t.Fatal(err)
	}
	if len(l.segments) < 2 {
		t.Fatalf("want several segments, got %d", len(l.segments))
	}
	l.Close()

	seg := filepath.Join(dir, "000001.seg")
	data, err := os.ReadFile(seg)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 0xff
	if err := os.WriteFile(seg, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, Options{SegmentSize: 200}); err == nil {
		t.Fatal("Open succeeded on a corrupt non-last segment")
	}
}

func TestBadHeaderFails(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, 0)
	mustAppend(t, l, mkEntries(1, 3, 1))
	if err := l.Sync(); err != nil {
		t.Fatal(err)
	}
	l.Close()

	seg := filepath.Join(dir, "000001.seg")
	data, err := os.ReadFile(seg)
	if err != nil {
		t.Fatal(err)
	}
	data[0] = 'X'
	if err := os.WriteFile(seg, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, Options{}); err == nil {
		t.Fatal("Open succeeded on a segment with a bad header")
	}
}

func TestShortHeaderIsReset(t *testing.T) {
	dir := t.TempDir()
	// A crash right after creating the segment leaves a partial header.
	if err := os.WriteFile(filepath.Join(dir, "000001.seg"), []byte("SKIF"), 0o644); err != nil {
		t.Fatal(err)
	}
	l := open(t, dir, 0)
	defer l.Close()
	if _, _, ok := l.Last(); ok {
		t.Fatal("log reports a position after resetting a short header")
	}
	mustAppend(t, l, mkEntries(1, 2, 1))
	es, err := l.Read(1, 2)
	if err != nil || len(es) != 2 {
		t.Fatalf("Read = %d, %v", len(es), err)
	}
}

// TestLargeLogReopen fulfills the DoD "write 100k entries, close, reopen,
// read everything back" case (ISSUE-11: the DoD had no matching test).
func TestLargeLogReopen(t *testing.T) {
	if testing.Short() {
		t.Skip("100k-entry round trip skipped in -short mode")
	}
	dir := t.TempDir()
	l := open(t, dir, 0)
	const total = 100000
	for from := uint64(1); from <= total; from += 1000 {
		mustAppend(t, l, mkEntries(from, 1000, 1+from/10000))
	}
	if err := l.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	l = open(t, dir, 0)
	defer l.Close()
	if last, _, ok := l.Last(); !ok || last != total {
		t.Fatalf("Last = %d, %v; want %d", last, ok, total)
	}
	es, err := l.Read(1, total)
	if err != nil || len(es) != total {
		t.Fatalf("Read = %d entries, %v", len(es), err)
	}
	for i, e := range es {
		idx := uint64(i + 1)
		if e.Index != idx || e.Term != 1+((idx-1)/1000)/10 ||
			e.Type != entryTypeFor(idx) || !bytes.Equal(e.Data, entryDataFor(idx)) {
			t.Fatalf("entry %d mismatch: %+v", i, e)
		}
	}
}

// TestModel runs a random operation sequence against an in-memory model.
func TestModel(t *testing.T) {
	for seed := int64(0); seed < 20; seed++ {
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			runModel(t, seed)
		})
	}
}

type modelLog struct {
	entries map[uint64]storage.Entry
	first   uint64
	last    uint64
	lastT   uint64
	hasPos  bool

	// Position marker semantics mirrored from wal.Reset (ISSUE-11).
	posIndex     uint64
	posTerm      uint64
	hasPosMarker bool
}

func newModel() *modelLog {
	return &modelLog{entries: make(map[uint64]storage.Entry), first: 1}
}

func (m *modelLog) append(es []storage.Entry) {
	for _, e := range es {
		m.entries[e.Index] = e
	}
	if !m.hasPos {
		m.first = es[0].Index
	}
	m.last = es[len(es)-1].Index
	m.lastT = es[len(es)-1].Term
	m.hasPos = true
}

// reset mirrors wal.resetTo: everything is dropped, the position becomes the
// snapshot point. A (0,0) reset keeps the fresh-empty Term semantics.
func (m *modelLog) reset(index, term uint64) {
	m.entries = make(map[uint64]storage.Entry)
	m.first = index + 1
	m.last = index
	m.lastT = term
	m.hasPos = true
	m.posIndex = index
	m.posTerm = term
	m.hasPosMarker = index > 0
}

// truncateAfter mirrors wal.TruncateAfter, including the expected error for a
// boundary below the compaction frontier and the snapshot-point special case.
func (m *modelLog) truncateAfter(last uint64) error {
	if !m.hasPos || last >= m.last {
		return nil
	}
	if last > 0 && last < m.first {
		if !(m.hasPosMarker && last == m.posIndex) {
			return storage.ErrCompacted
		}
	}
	if last == 0 {
		m.reset(0, 0)
		return nil
	}
	if m.hasPosMarker && last == m.posIndex {
		// The snapshot-point fast path resolves the term via Term() BEFORE
		// taking the reset branch, exactly like the implementation.
		term, err := m.term(last)
		if err != nil {
			return err
		}
		m.reset(last, term)
		return nil
	}
	term := m.entries[last].Term
	for i := last + 1; i <= m.last; i++ {
		delete(m.entries, i)
	}
	m.last = last
	m.lastT = term
	return nil
}

func (m *modelLog) compactBefore(b uint64) {
	if !m.hasPos || b <= m.first {
		return
	}
	if b > m.last {
		b = m.last
	}
	// The entries stay in the map: compaction is logical, the physical
	// entries may still be present and a reopen lowers first again.
	m.first = b
}

func (m *modelLog) term(index uint64) (uint64, error) {
	if !m.hasPos || index > m.last {
		return 0, storage.ErrNotFound
	}
	if m.hasPosMarker && index == m.posIndex {
		return m.posTerm, nil
	}
	if index == m.last {
		return m.lastT, nil
	}
	if index < m.first {
		return 0, storage.ErrCompacted
	}
	e, ok := m.entries[index]
	if !ok {
		return 0, storage.ErrNotFound
	}
	return e.Term, nil
}

func (m *modelLog) read(from, to uint64) ([]storage.Entry, error) {
	if !m.hasPos || from > m.last || from > to {
		return nil, nil
	}
	if to > m.last {
		to = m.last
	}
	if from < m.first {
		return nil, storage.ErrCompacted
	}
	var out []storage.Entry
	for i := from; i <= to; i++ {
		if m.hasPos && i == m.posIndex {
			// The marker index is not an entry, including the (0,0) marker
			// (matches the implementation: Read never decodes position
			// records, and CompactBefore can clamp the frontier down onto
			// a marker-only log).
			continue
		}
		out = append(out, m.entries[i])
	}
	return out, nil
}

// checkErr requires the exact expected error identity, not just "some error"
// (ISSUE-14).
func checkErr(t *testing.T, step int, op string, err, want error) {
	t.Helper()
	if want == nil {
		if err != nil {
			t.Fatalf("step %d %s: unexpected error %v", step, op, err)
		}
		return
	}
	if !errors.Is(err, want) {
		t.Fatalf("step %d %s: err = %v, want %v", step, op, err, want)
	}
}

func runModel(t *testing.T, seed int64) {
	rng := rand.New(rand.NewSource(seed))
	dir := t.TempDir()
	l := open(t, dir, 256)
	defer func() { l.Close() }()
	m := newModel()

	for step := 0; step < 300; step++ {
		switch rng.Intn(10) {
		case 0, 1, 2, 3: // append
			n := rng.Intn(5) + 1
			var from uint64
			if _, _, ok := l.Last(); ok {
				from = l.lastIndex + 1
			} else {
				from = 1
			}
			es := mkEntries(from, n, uint64(step+1))
			if err := l.Append(es); err != nil {
				t.Fatalf("step %d Append: %v", step, err)
			}
			m.append(es)
		case 4: // truncate, including below-frontier and snapshot-point picks
			if !m.hasPos {
				continue
			}
			var last uint64
			switch rng.Intn(4) {
			case 0:
				last = rng.Uint64() % (m.last + 1)
			case 1: // below the compaction frontier: expect ErrCompacted
				last = rng.Uint64() % m.first
			case 2: // exactly the snapshot point when a marker exists
				if m.hasPosMarker {
					last = m.posIndex
				} else {
					last = rng.Uint64() % (m.last + 1)
				}
			default: // beyond last: no-op
				last = m.last + uint64(rng.Intn(5))
			}
			want := m.truncateAfter(last)
			err := l.TruncateAfter(last)
			checkErr(t, step, fmt.Sprintf("TruncateAfter(%d)", last), err, want)
		case 5: // compact, including boundary > last (clamped) and no-ops
			if !m.hasPos {
				continue
			}
			var b uint64
			switch rng.Intn(4) {
			case 0:
				b = rng.Uint64() % (m.last + 1)
			case 1: // beyond last: the implementation clamps to last
				b = m.last + 1 + uint64(rng.Intn(50))
			case 2: // exactly last: keep only the final entry
				b = m.last
			default: // at or below first: no-op
				b = rng.Uint64() % (m.first + 1)
			}
			if err := l.CompactBefore(b); err != nil {
				t.Fatalf("step %d CompactBefore(%d): %v", step, b, err)
			}
			m.compactBefore(b)
		case 6: // read and compare, sometimes from > to
			from := rng.Uint64() % (m.last + 2)
			to := from + uint64(rng.Intn(20))
			if from > 0 && rng.Intn(4) == 0 {
				to = from - 1 // from > to must return empty, no error
			}
			got, err := l.Read(from, to)
			want, werr := m.read(from, to)
			checkErr(t, step, fmt.Sprintf("Read(%d,%d)", from, to), err, werr)
			if werr != nil {
				continue
			}
			if len(got) != len(want) {
				t.Fatalf("step %d Read(%d,%d) = %d entries, want %d", step, from, to, len(got), len(want))
			}
			for i := range got {
				if got[i].Index != want[i].Index || got[i].Term != want[i].Term ||
					got[i].Type != want[i].Type || !bytes.Equal(got[i].Data, want[i].Data) {
					t.Fatalf("step %d entry %d = %+v, want %+v", step, i, got[i], want[i])
				}
			}
		case 7: // term comparison across the whole index space
			var idx uint64
			switch rng.Intn(5) {
			case 0:
				idx = rng.Uint64() % (m.last + 2) // includes last+1: ErrNotFound
			case 1:
				idx = m.posIndex
			case 2:
				if m.first > 0 {
					idx = m.first - 1
				}
			case 3:
				idx = m.last
			default:
				if m.first <= m.last {
					idx = m.first + rng.Uint64()%(m.last-m.first+1)
				} else {
					idx = m.last // marker-only log: no live entries
				}
			}
			got, err := l.Term(idx)
			want, werr := m.term(idx)
			checkErr(t, step, fmt.Sprintf("Term(%d)", idx), err, werr)
			if werr == nil && got != want {
				t.Fatalf("step %d Term(%d) = %d, want %d", step, idx, got, want)
			}
		case 8: // reset to a snapshot point (ahead of or below last)
			var idx uint64
			if rng.Intn(2) == 0 {
				idx = m.last + 1 + uint64(rng.Intn(100))
			} else {
				idx = rng.Uint64() % (m.last + 1)
			}
			term := uint64(step + 1)
			if err := l.Reset(idx, term); err != nil {
				t.Fatalf("step %d Reset(%d,%d): %v", step, idx, term, err)
			}
			m.reset(idx, term)
		default: // sync must succeed on a healthy log
			if err := l.Sync(); err != nil {
				t.Fatalf("step %d Sync: %v", step, err)
			}
		}
		// Occasionally reopen to check persistence.
		if step%37 == 0 {
			if err := l.Sync(); err != nil {
				t.Fatal(err)
			}
			if err := l.Close(); err != nil {
				t.Fatal(err)
			}
			l = open(t, dir, 256)
			// After a reopen the logical compaction boundary is lost: the
			// store reports the first physically present entry.
			if m.hasPos {
				// entries below the compaction boundary are still on disk
				first := l.FirstIndex()
				if first < m.first {
					m.first = first
				}
			}
			last, term, ok := l.Last()
			if ok != m.hasPos || (ok && (last != m.last || term != m.lastT)) {
				t.Fatalf("step %d reopen: Last = %d,%d,%v want %d,%d,%v",
					step, last, term, ok, m.last, m.lastT, m.hasPos)
			}
		}
	}
}
