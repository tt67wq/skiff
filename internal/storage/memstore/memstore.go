// Package memstore provides in-memory implementations of the storage
// interfaces for tests. Each store has optional fault hooks that make the
// Nth call fail, so upper layers can test their error paths.
package memstore

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"sort"

	"github.com/tt67wq/skiff/internal/storage"
)

// ErrInjected is returned by a fault hook.
var ErrInjected = errors.New("memstore: injected fault")

// errClosed is returned by every operation on a closed Log (ISSUE-40),
// mirroring wal's closed contract (ISSUE-19).
var errClosed = errors.New("memstore: log is closed")

// Log is an in-memory storage.LogStore.
type Log struct {
	// closed is set by Close. Every operation afterwards fails (or reports
	// the zero position), matching wal (ISSUE-19 / ISSUE-40).
	closed bool

	entries     map[uint64]storage.Entry
	firstIndex  uint64
	lastIndex   uint64
	lastTerm    uint64
	hasPosition bool

	// Position marker written by Reset, mirroring the wal position record:
	// Term(posIndex) keeps answering posTerm after appends, and
	// TruncateAfter(posIndex) falls back to the snapshot point. A (0,0)
	// marker carries no snapshot point (wal: hasPosMarker = index > 0).
	posIndex     uint64
	posTerm      uint64
	hasPosMarker bool

	// Fault hooks: fail the Nth call (1-based). Zero disables the hook.
	FailAppendN int
	FailSyncN   int
	FailTruncN  int
	appendCalls int
	syncCalls   int
	truncCalls  int
}

var _ storage.LogStore = (*Log)(nil)

// NewLog returns an empty in-memory log.
func NewLog() *Log {
	return &Log{entries: make(map[uint64]storage.Entry), firstIndex: 1}
}

// Append implements storage.LogStore.
func (l *Log) Append(entries []storage.Entry) error {
	if l.closed {
		return errClosed
	}
	l.appendCalls++
	if l.FailAppendN > 0 && l.appendCalls == l.FailAppendN {
		return ErrInjected
	}
	if len(entries) == 0 {
		return nil
	}
	want := l.nextIndex()
	if entries[0].Index != want {
		return fmt.Errorf("memstore: append starts at %d, want %d", entries[0].Index, want)
	}
	for i := 1; i < len(entries); i++ {
		if entries[i].Index != entries[i-1].Index+1 {
			return fmt.Errorf("memstore: non-contiguous append at %d", entries[i].Index)
		}
	}
	for _, e := range entries {
		cp := e
		cp.Data = append([]byte(nil), e.Data...)
		l.entries[cp.Index] = cp
	}
	if !l.hasPosition {
		l.firstIndex = entries[0].Index
	}
	l.lastIndex = entries[len(entries)-1].Index
	l.lastTerm = entries[len(entries)-1].Term
	l.hasPosition = true
	return nil
}

func (l *Log) nextIndex() uint64 {
	if l.hasPosition {
		return l.lastIndex + 1
	}
	return 1
}

// Sync implements storage.LogStore.
func (l *Log) Sync() error {
	if l.closed {
		return errClosed
	}
	l.syncCalls++
	if l.FailSyncN > 0 && l.syncCalls == l.FailSyncN {
		return ErrInjected
	}
	return nil
}

// Read implements storage.LogStore.
func (l *Log) Read(from, to uint64) ([]storage.Entry, error) {
	if l.closed {
		return nil, errClosed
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
	var out []storage.Entry
	for i := from; i <= to; i++ {
		e, ok := l.entries[i]
		if !ok {
			// wal reads whole records and filters by index; an index with
			// no entry (e.g. 0 at a (0,0) position marker) is simply absent,
			// not ErrNotFound. Read never reports ErrNotFound in wal.
			continue
		}
		e.Data = append([]byte(nil), e.Data...)
		out = append(out, e)
	}
	return out, nil
}

// Term implements storage.LogStore.
func (l *Log) Term(index uint64) (uint64, error) {
	if l.closed {
		return 0, errClosed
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
	e, ok := l.entries[index]
	if !ok {
		return 0, storage.ErrNotFound
	}
	return e.Term, nil
}

// TruncateAfter implements storage.LogStore.
func (l *Log) TruncateAfter(last uint64) error {
	if l.closed {
		return errClosed
	}
	l.truncCalls++
	if l.FailTruncN > 0 && l.truncCalls == l.FailTruncN {
		return ErrInjected
	}
	if !l.hasPosition || last >= l.lastIndex {
		return nil
	}
	if last > 0 && last < l.firstIndex {
		if !(l.hasPosMarker && last == l.posIndex) {
			return storage.ErrCompacted
		}
	}
	var term uint64
	if last > 0 {
		t, err := l.Term(last)
		if err != nil {
			return err
		}
		term = t
	}
	if l.hasPosMarker && last == l.posIndex {
		// Falling back to the snapshot point drops every entry (wal resetTo).
		l.Reset(last, term)
		return nil
	}
	for i := last + 1; i <= l.lastIndex; i++ {
		delete(l.entries, i)
	}
	l.lastIndex = last
	l.lastTerm = term
	l.hasPosition = true
	if last == 0 {
		l.firstIndex = 1
		l.posIndex = 0
		l.posTerm = 0
		l.hasPosMarker = false
	}
	return nil
}

// CompactBefore implements storage.LogStore.
func (l *Log) CompactBefore(boundary uint64) error {
	if l.closed {
		return errClosed
	}
	if !l.hasPosition || boundary <= l.firstIndex {
		return nil
	}
	if boundary > l.lastIndex {
		boundary = l.lastIndex
	}
	for i := l.firstIndex; i < boundary; i++ {
		delete(l.entries, i)
	}
	l.firstIndex = boundary
	return nil
}

// Reset implements storage.LogStore.
func (l *Log) Reset(index, term uint64) error {
	if l.closed {
		return errClosed
	}
	l.entries = make(map[uint64]storage.Entry)
	l.firstIndex = index + 1
	l.lastIndex = index
	l.lastTerm = term
	l.hasPosition = true
	l.posIndex = index
	l.posTerm = term
	l.hasPosMarker = index > 0
	return nil
}

// FirstIndex implements storage.LogStore. It returns 0 on a closed Log.
func (l *Log) FirstIndex() uint64 {
	if l.closed {
		return 0
	}
	return l.firstIndex
}

// Last implements storage.LogStore. It returns (0, 0, false) on a closed Log.
func (l *Log) Last() (uint64, uint64, bool) {
	if l.closed {
		return 0, 0, false
	}
	return l.lastIndex, l.lastTerm, l.hasPosition
}

// Close implements storage.LogStore. It is idempotent; afterwards every
// operation fails and FirstIndex/Last report the zero position (ISSUE-40,
// same contract as wal, ISSUE-19).
func (l *Log) Close() error {
	l.closed = true
	return nil
}

// Snapshot is an in-memory storage.SnapshotStore.
type Snapshot struct {
	metas map[uint64]storage.SnapshotMeta
	data  map[uint64][]byte

	// FailSaveN makes the Nth Save fail after writing part of the data.
	FailSaveN int
	saveCalls int
}

var _ storage.SnapshotStore = (*Snapshot)(nil)

// NewSnapshot returns an empty in-memory snapshot store.
func NewSnapshot() *Snapshot {
	return &Snapshot{
		metas: make(map[uint64]storage.SnapshotMeta),
		data:  make(map[uint64][]byte),
	}
}

// Save implements storage.SnapshotStore.
func (s *Snapshot) Save(meta storage.SnapshotMeta, fn func(w io.Writer) error) error {
	if meta.Index == 0 {
		// Same precondition as the on-disk store (ISSUE-7).
		return fmt.Errorf("memstore: invalid index 0")
	}
	s.saveCalls++
	if s.FailSaveN > 0 && s.saveCalls == s.FailSaveN {
		return ErrInjected
	}
	var buf bytes.Buffer
	if fn != nil {
		if err := fn(&buf); err != nil {
			return err
		}
	}
	m := meta
	m.Config = append([]byte(nil), meta.Config...)
	s.metas[meta.Index] = m
	s.data[meta.Index] = buf.Bytes()
	return nil
}

// Open implements storage.SnapshotStore.
func (s *Snapshot) Open() (storage.SnapshotMeta, io.ReadCloser, bool, error) {
	if len(s.metas) == 0 {
		return storage.SnapshotMeta{}, nil, false, nil
	}
	index := s.newest()
	m := s.metas[index]
	m.Config = append([]byte(nil), m.Config...)
	data := append([]byte(nil), s.data[index]...)
	return m, io.NopCloser(bytes.NewReader(data)), true, nil
}

func (s *Snapshot) newest() uint64 {
	var best uint64
	for i := range s.metas {
		if i > best {
			best = i
		}
	}
	return best
}

// List implements storage.SnapshotStore.
func (s *Snapshot) List() ([]storage.SnapshotMeta, error) {
	out := make([]storage.SnapshotMeta, 0, len(s.metas))
	for _, m := range s.metas {
		m.Config = append([]byte(nil), m.Config...)
		out = append(out, m)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Index < out[j].Index })
	return out, nil
}

// KeepOnly implements storage.SnapshotStore.
func (s *Snapshot) KeepOnly(index uint64) error {
	for i := range s.metas {
		if i != index {
			delete(s.metas, i)
			delete(s.data, i)
		}
	}
	return nil
}

// Meta is an in-memory storage.MetaStore.
type Meta struct {
	hs    storage.HardState
	has   bool
	fails int

	// FailSaveN makes the Nth Save fail.
	FailSaveN int
	saveCalls int
}

var _ storage.MetaStore = (*Meta)(nil)

// NewMeta returns an empty in-memory meta store.
func NewMeta() *Meta { return &Meta{} }

// Save implements storage.MetaStore.
func (m *Meta) Save(hs storage.HardState) error {
	m.saveCalls++
	if m.FailSaveN > 0 && m.saveCalls == m.FailSaveN {
		return ErrInjected
	}
	m.hs = hs
	m.has = true
	return nil
}

// Load implements storage.MetaStore.
func (m *Meta) Load() (storage.HardState, bool, error) {
	return m.hs, m.has, nil
}
