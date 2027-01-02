package group

import (
	"bytes"
	"io"

	"github.com/tt67wq/skiff/internal/raft"
)

// doPersist: MetaStore.Save on change, then Append + Sync (§3.3.2).
func (g *Group) doPersist(e raft.Effect) error {
	if e.HardState != g.hs {
		if err := g.meta.Save(e.HardState); err != nil {
			return err
		}
		g.hs = e.HardState
	}
	if len(e.Entries) > 0 {
		if err := g.log.Append(e.Entries); err != nil {
			return err
		}
		if err := g.log.Sync(); err != nil {
			return err
		}
	}
	return nil
}

// doCommit persists the advanced commit index (§3.3.2).
func (g *Group) doCommit(e raft.Effect) error {
	if e.Index <= g.hs.Commit {
		return nil
	}
	g.hs.Commit = e.Index
	return g.meta.Save(g.hs)
}

func (g *Group) doTruncate(e raft.Effect) error {
	return g.log.TruncateAfter(e.Index)
}

// doTakeSnapshot (§3.3.2, v5): SM implementing AsyncSnapshotter -> async
// path (Prepare on the loop, write on the worker, §3.11). Otherwise the
// v4 synchronous path, with CompactBefore now driven by the completion
// feedback SnapshotResult(idx,true) executed inline this round.
func (g *Group) doTakeSnapshot(e raft.Effect) error {
	if as, ok := g.cfg.SM.(AsyncSnapshotter); ok {
		return g.startAsyncSnapshot(e, as)
	}
	if err := g.snap.Save(e.Meta, g.cfg.SM.SaveSnapshot); err != nil {
		return err // no SnapshotResult on failure: State stops with us
	}
	if err := g.snap.KeepOnly(e.Meta.Index); err != nil {
		return err
	}
	g.snapMeta = e.Meta
	g.refreshBaseView()
	erfs := g.st.SnapshotResult(e.Meta.Index, true)
	if len(erfs) != 1 || erfs[0].Kind != raft.EffectCompactBefore {
		return errorString("group: SnapshotResult(true) shape mismatch")
	}
	if err := g.doCompact(erfs[0]); err != nil {
		return err
	}
	g.addStats(func(s *Stats) { s.SnapshotsTaken++ })
	return nil
}

func (g *Group) doCompact(e raft.Effect) error {
	return g.log.CompactBefore(e.Index)
}

// doReset installs a snapshot in the fixed P2-4 order (§3.5):
// Recover -> SnapSave -> LogReset -> MetaSave -> KeepOnly (Send after).
func (g *Group) doReset(e raft.Effect) error {
	if e.Snapshot == nil {
		return errorString("group: Reset without Snapshot")
	}
	// 0. (v5 §3.5) void an in-flight async snapshot FIRST: WriteTo is
	// reading the SM concurrently; RecoverFromSnapshot must not overlap.
	g.cancelPending()
	g.snapDataCache = nil // explicit invalidation (T-35 P2-3)
	// 1. SM recover; error stops here, nothing else touched
	if err := g.cfg.SM.RecoverFromSnapshot(bytes.NewReader(e.Snapshot.Data)); err != nil {
		return err
	}
	// 2. persist the snapshot BEFORE resetting the log (crash safety)
	data := e.Snapshot.Data
	if err := g.snap.Save(e.Snapshot.Meta, func(w io.Writer) error {
		_, err := w.Write(data)
		return err
	}); err != nil {
		return err
	}
	// 3. log position marker
	if err := g.log.Reset(e.Snapshot.Meta.Index, e.Snapshot.Meta.Term); err != nil {
		return err
	}
	// 4. commit = snapshot point
	g.hs.Commit = e.Snapshot.Meta.Index
	if g.hs.Term < e.Snapshot.Meta.Term {
		g.hs.Term = e.Snapshot.Meta.Term
		g.hs.Vote = 0 // old-term ballot voided (docs v4 §3.5 step 4, P2-3)
	}
	if err := g.meta.Save(g.hs); err != nil {
		return err
	}
	g.applied = e.Snapshot.Meta.Index
	g.snapMeta = e.Snapshot.Meta
	g.refreshBaseView()
	// 5. drop older snapshots
	if err := g.snap.KeepOnly(e.Snapshot.Meta.Index); err != nil {
		return err
	}
	// P3-4: installing a snapshot can remove self without an Apply event
	if !g.st.Voters()[g.cfg.NodeID] {
		g.removed = true
	}
	return nil
}
