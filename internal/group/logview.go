package group

import (
	"github.com/tt67wq/skiff/internal/raft"
	"github.com/tt67wq/skiff/internal/storage"
)

// walView adapts wal.Log to raft.LogView; Term at the snapshot point is
// answered from snapMeta when the wal has no record there (§2.2).
type walView struct {
	log  logIO
	snap storage.SnapshotMeta
}

var _ raft.LogView = walView{}

func (v walView) FirstIndex() uint64 { return v.log.FirstIndex() }

func (v walView) LastIndex() uint64 {
	i, _, _ := v.log.Last()
	if i < v.snap.Index {
		return v.snap.Index
	}
	return i
}

func (v walView) Term(i uint64) (uint64, error) {
	if i == v.snap.Index && v.snap.Index > 0 {
		if t, err := v.log.Term(i); err == nil {
			return t, nil
		}
		return v.snap.Term, nil
	}
	return v.log.Term(i)
}

func (v walView) Entries(f, t uint64) ([]storage.Entry, error) {
	return v.log.Read(f, t)
}

// overlayLog is the proposal-round staging view (§3.3.1): base log plus
// this round's not-yet-persisted appends (contiguous, increasing).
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

// Add stages a contiguous append; a gap is a programming error (panic).
func (o *overlayLog) Add(es []storage.Entry) {
	if len(es) == 0 {
		return
	}
	if es[0].Index != o.LastIndex()+1 {
		panic("group: overlay Add not contiguous")
	}
	if len(o.added) == 0 {
		o.from = es[0].Index
	}
	for i := 1; i < len(es); i++ {
		if es[i].Index != es[i-1].Index+1 {
			panic("group: overlay Add not contiguous")
		}
	}
	o.added = append(o.added, es...)
}

func (o *overlayLog) FirstIndex() uint64 { return o.base.FirstIndex() }

func (o *overlayLog) LastIndex() uint64 {
	if len(o.added) > 0 {
		if o.hits != nil {
			(*o.hits)++
		}
		return o.from + uint64(len(o.added)) - 1
	}
	return o.base.LastIndex()
}

// Term counts a hit via LastIndex() AND the direct increment below, so a
// single overlay Term call adds 2 to hits — the counter is an approximate
// observation (docs v4 §3.3.1), not an exact call count.
func (o *overlayLog) Term(i uint64) (uint64, error) {
	if len(o.added) > 0 && i >= o.from && i <= o.LastIndex() {
		if o.hits != nil {
			(*o.hits)++
		}
		return o.added[i-o.from].Term, nil
	}
	return o.base.Term(i)
}

func (o *overlayLog) Entries(f, t uint64) ([]storage.Entry, error) {
	last := o.LastIndex()
	if t > last {
		t = last
	}
	if f > t {
		return nil, nil
	}
	var out []storage.Entry
	if len(o.added) == 0 || t < o.from {
		return o.base.Entries(f, t)
	}
	if f < o.from {
		b, err := o.base.Entries(f, o.from-1)
		if err != nil {
			return nil, err
		}
		out = append(out, b...)
	}
	lo := f
	if lo < o.from {
		lo = o.from
	}
	if o.hits != nil {
		(*o.hits)++
	}
	out = append(out, o.added[lo-o.from:t-o.from+1]...)
	return out, nil
}
