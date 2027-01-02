package group

import (
	"errors"
	"io"

	"github.com/tt67wq/skiff/internal/raft"
)

// AsyncSnapshotter is the optional async-snapshot capability (docs/L4.md
// v5 §1/§3.11): a Config.SM implementing it moves snapshot WRITING off the
// loop goroutine. PrepareSnapshot runs on the loop (memory-only); WriteTo
// runs on the snapshot goroutine; Release runs on the loop exactly once
// after WriteTo returns. Type assertion is outermost-only (§3.11.1 #5).
type AsyncSnapshotter interface {
	PrepareSnapshot(idx uint64) (SnapshotView, error)
}

// SnapshotView is a frozen checkpoint of the SM at idx.
type SnapshotView interface {
	WriteTo(w io.Writer, stop <-chan struct{}) error
	Release()
}

// ErrSnapshotAborted marks a deliberate snapshot abort: WriteTo must
// return it (possibly %w-wrapped) once stop is closed; L4 discards and
// retries instead of fail-stopping (D-L4-17).
var ErrSnapshotAborted = errors.New("group: snapshot aborted")

// cancelWriter intercepts Writes after stop closes (§3.11.2 #2): an SM
// that ignores stop still gets ErrSnapshotAborted from the writer, so
// AtomicWriteStream deletes the temp file and never renames.
type cancelWriter struct {
	w    io.Writer
	stop <-chan struct{}
}

func (c *cancelWriter) Write(p []byte) (int, error) {
	select {
	case <-c.stop:
		return 0, ErrSnapshotAborted
	default:
	}
	return c.w.Write(p)
}

// startAsyncSnapshot handles EffectTakeSnapshot on the async path
// (§3.11.2 #1): Prepare on the loop, then ONE worker goroutine writing via
// SnapshotStore.Save. Values are captured; the worker never reads loop
// fields. Completion arrives on snapDoneCh (third select input).
func (g *Group) startAsyncSnapshot(e raft.Effect, as AsyncSnapshotter) error {
	if g.snapPending != nil {
		return errorString("group: TakeSnapshot while pending")
	}
	v, err := as.PrepareSnapshot(e.Meta.Index)
	if err != nil {
		return err
	}
	p := &pendingSnap{meta: e.Meta, view: v, stop: make(chan struct{})}
	g.snapPending = p
	store, m, stop := g.snap, e.Meta, p.stop
	go func() {
		err := store.Save(m, func(w io.Writer) error {
			return v.WriteTo(&cancelWriter{w: w, stop: stop}, stop)
		})
		g.snapDoneCh <- snapDone{idx: m.Index, err: err}
	}()
	return nil
}

// handleSnapDone processes one completion event (§3.11.2 #3). Success:
// adopt meta -> KeepOnly -> SnapshotResult(true) -> execEffects (the one
// CompactBefore). Abort: clear L3 in-flight, count, no fail-stop. Other
// errors: fail-stop (same semantics as a synchronous Save failure).
func (g *Group) handleSnapDone(res snapDone) {
	p := g.snapPending
	if p == nil || p.meta.Index != res.idx {
		// Normally unreachable (cancelPending drains first); keep an
		// observable trace instead of pure silence (T-35 P3-2).
		g.addStats(func(s *Stats) { s.SnapshotsFailed++ })
		return
	}
	g.snapPending = nil
	p.view.Release() // exactly once, every branch
	if res.err != nil {
		if errors.Is(res.err, ErrSnapshotAborted) {
			g.st.SnapshotResult(res.idx, false) // may be nil: already cleared
			g.addStats(func(s *Stats) { s.SnapshotsFailed++ })
			g.afterRound()
			return
		}
		g.fail(res.err)
		return
	}
	// success — order is fixed (§3.11.2 #3)
	g.snapMeta = p.meta
	g.refreshBaseView()
	g.snapDataCache = nil // explicit invalidation (T-35 P2-3)
	if err := g.snap.KeepOnly(p.meta.Index); err != nil {
		g.fail(err)
		return
	}
	effs := g.st.SnapshotResult(res.idx, true)
	if len(effs) != 1 || effs[0].Kind != raft.EffectCompactBefore {
		g.fail(errorString("group: SnapshotResult(true) shape mismatch"))
		return
	}
	if err := g.execEffects(effs); err != nil {
		return // execEffects already fail-stopped
	}
	g.afterRound()
	g.addStats(func(s *Stats) { s.SnapshotsTaken++ })
}

// cancelPending aborts an in-flight async snapshot and waits for the
// worker to converge (§3.11.4 / D-L4-18): close(stop) -> wait completion
// -> discard -> Release exactly once -> SnapshotResult(idx,false). Must
// run BEFORE SM.RecoverFromSnapshot (Reset step 0) and before SM.Close
// (loop defer). A completed-but-unadopted rename may leave a stale file;
// the following KeepOnly (Reset step 5) removes it.
func (g *Group) cancelPending() {
	p := g.snapPending
	if p == nil {
		return
	}
	close(p.stop)
	res := <-g.snapDoneCh // exactly one event: one worker in flight
	g.snapPending = nil
	p.view.Release()
	_ = res // discarded: Reset/Stop in progress, outcome irrelevant
	g.addStats(func(s *Stats) { s.SnapshotsFailed++ })
	g.st.SnapshotResult(p.meta.Index, false)
}
