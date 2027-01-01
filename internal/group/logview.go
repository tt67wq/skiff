package group

import (
	"github.com/tt67wq/skiff/internal/raft"
	"github.com/tt67wq/skiff/internal/storage"
	"github.com/tt67wq/skiff/internal/wal"
)

// walView adapts wal.Log to raft.LogView; Term at the snapshot point is
// answered from snapMeta (wal position marker also covers it after Reset).
type walView struct {
	log  *wal.Log
	snap storage.SnapshotMeta
}

var _ raft.LogView = walView{}

func (v walView) FirstIndex() uint64                           { return 0 }
func (v walView) LastIndex() uint64                            { return 0 }
func (v walView) Term(i uint64) (uint64, error)                { return 0, errNotImplemented }
func (v walView) Entries(f, t uint64) ([]storage.Entry, error) { return nil, errNotImplemented }

// overlayLog is the proposal-round staging view (§3.3.1).
type overlayLog struct {
	base  raft.LogView
	from  uint64
	added []storage.Entry
	hits  *uint64
}

var _ raft.LogView = (*overlayLog)(nil)

func newOverlayLog(base raft.LogView, hits *uint64) *overlayLog {
	return &overlayLog{base: base, hits: hits}
}

func (o *overlayLog) Add(es []storage.Entry)                       {}
func (o *overlayLog) FirstIndex() uint64                           { return 0 }
func (o *overlayLog) LastIndex() uint64                            { return 0 }
func (o *overlayLog) Term(i uint64) (uint64, error)                { return 0, errNotImplemented }
func (o *overlayLog) Entries(f, t uint64) ([]storage.Entry, error) { return nil, errNotImplemented }
