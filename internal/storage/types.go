// Package storage defines the data types and interfaces shared by the
// storage layer (wal, snapshot, meta) and the layers above it.
package storage

import (
	"errors"
	"io"
)

// EntryType tells the raft layer what an entry is.
type EntryType uint8

const (
	// EntryNormal is a normal command entry.
	EntryNormal EntryType = 0
	// EntryConfigChange is a membership change entry.
	EntryConfigChange EntryType = 1
	// EntryNoop is a leader no-op entry used to commit entries of earlier terms.
	EntryNoop EntryType = 2
)

// Entry is a single raft log entry.
type Entry struct {
	Index uint64
	Term  uint64
	Type  EntryType
	Data  []byte
}

// HardState is the small piece of state that must be persisted atomically.
type HardState struct {
	Term   uint64
	Vote   uint64
	Commit uint64
}

// SnapshotMeta is the metadata stored alongside snapshot data.
type SnapshotMeta struct {
	Index  uint64
	Term   uint64
	Config []byte
}

var (
	// ErrCompacted means the requested entry has been compacted away.
	ErrCompacted = errors.New("storage: entry compacted")
	// ErrNotFound means the requested entry does not exist.
	ErrNotFound = errors.New("storage: not found")
	// ErrCorrupt means the stored data is malformed.
	ErrCorrupt = errors.New("storage: corrupt data")
	// ErrVersion means a stored file uses an unsupported format version.
	ErrVersion = errors.New("storage: unsupported format version")
)

// LogStore is the raft log. It only deals with index/term numbers and knows
// nothing about raft logic. It is not safe for concurrent use.
//
// The caller must call Sync after Append before treating the entries as
// durable (sending messages, acknowledging a write, advancing commit).
type LogStore interface {
	// Append appends a contiguous run of entries that must follow Last()
	// directly. It only writes to the page cache; call Sync to make it durable.
	Append(entries []Entry) error
	// Sync flushes appended entries to disk.
	Sync() error
	// Read returns the entries with index in [from, to].
	//   from < FirstIndex() -> ErrCompacted
	//   to > Last()         -> clamped to Last()
	// The caller is responsible for bounding the range size: Read has no
	// internal limit and to = MaxUint64 reads the whole live log (ISSUE-9).
	// Fast backup (finding the first index of a conflicting term) is composed
	// by the layer above from Term + Read; L1 provides no FindConflict
	// primitive (ISSUE-9).
	Read(from, to uint64) ([]Entry, error)
	// Term returns the term of the entry at index.
	Term(index uint64) (uint64, error)
	// TruncateAfter drops every entry with index > last.
	TruncateAfter(last uint64) error
	// CompactBefore drops entries with index < boundary.
	CompactBefore(boundary uint64) error
	// Reset discards all entries and sets the log position to (index, term).
	Reset(index, term uint64) error
	// FirstIndex returns the index of the first available entry. After a
	// restart it may REGRESS below a previous CompactBefore boundary: the
	// compaction frontier is logical, recovery reports the first physically
	// present entry (allowed by the L1 contract; callers read from the
	// snapshot point + 1).
	FirstIndex() uint64
	// Last returns the last index and term; ok is false for a fresh empty log.
	Last() (index, term uint64, ok bool)
	// Close releases the log's resources and is idempotent. After Close,
	// Append/Sync/Read/Term/TruncateAfter/CompactBefore/Reset return an
	// error, FirstIndex returns 0 and Last returns (0, 0, false). memstore
	// and wal share this closed contract (ISSUE-19 / ISSUE-40).
	Close() error
}

// SnapshotStore stores full state machine snapshots.
type SnapshotStore interface {
	// Save writes a snapshot atomically; fn writes the state machine data.
	// Precondition: meta.Index > 0; Save rejects Index 0 with an error
	// (ISSUE-7).
	Save(meta SnapshotMeta, fn func(w io.Writer) error) error
	// Open opens the newest snapshot. ok is false when there is none.
	Open() (meta SnapshotMeta, r io.ReadCloser, ok bool, err error)
	// List returns the metadata of all valid snapshots, ascending by index.
	List() ([]SnapshotMeta, error)
	// KeepOnly deletes every snapshot except the one at index.
	KeepOnly(index uint64) error
}

// MetaStore stores the HardState in a single atomically replaced file.
// It has no Close: there is no resource to release (each Save is a complete
// atomic write; noted for interface symmetry, ISSUE-9).
type MetaStore interface {
	Save(HardState) error
	Load() (HardState, bool, error)
}
