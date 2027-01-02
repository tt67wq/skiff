package group

import (
	"errors"
	"fmt"
	"runtime"
	"testing"
	"time"

	"github.com/tt67wq/skiff/internal/raft"
	"github.com/tt67wq/skiff/internal/storage"
	"github.com/tt67wq/skiff/internal/wire"
)

// asyncSmallCfg: fast snapshot trigger for async subtests.
func asyncSmallCfg(id uint64) raft.Config {
	c := raftCfg(id)
	c.SnapshotCount = 5
	c.SnapshotCatchUpEntries = 2
	return c
}

// asyncOffloadsLoop (G14/G16): gate WriteTo; the loop must keep serving
// ProposeAndWait/ticks; Snap/FirstIndex must NOT move while in flight;
// after release the snapshot lands and compaction runs.
func asyncOffloadsLoop(t *testing.T) {
	sm := newAsyncSM()
	sm.gate = make(chan struct{})
	sm.entered = make(chan struct{})
	n := asyncTestNode(t, sm, asyncSmallCfg(1))
	defer n.g.Stop()
	nodes := []*testNode{n}
	tickAll(nodes, 40)
	// drive applies until the first PrepareSnapshot fires and WriteTo parks
	for i := 0; ; i++ {
		proposeWait(t, n, nodes, kv(i))
		select {
		case <-sm.entered:
			goto parked
		default:
		}
		if i > 30 {
			t.Fatal("WriteTo never entered")
		}
	}
parked:
	prep, rel, _ := sm.counters()
	if prep != 1 {
		t.Fatalf("PrepareSnapshot count = %d, want 1", prep)
	}
	snapBefore := n.g.Status().Snap
	fiBefore := walFirstIndex(t, n.dir)
	// G14: loop keeps working while WriteTo is parked
	for i := 100; i < 104; i++ {
		val := proposeWaitVal(t, n, nodes, kv(i))
		if val != fmt.Sprintf("%d", i) {
			t.Fatalf("ProposeAndWait during in-flight snapshot: got %v", val)
		}
	}
	// G16: no optimistic snapMeta / compaction while in flight
	if n.g.Status().Snap != snapBefore {
		t.Fatalf("Status.Snap moved while in flight: %d -> %d", snapBefore, n.g.Status().Snap)
	}
	if fi := walFirstIndex(t, n.dir); fi != fiBefore {
		t.Fatalf("FirstIndex moved while in flight: %d -> %d", fiBefore, fi)
	}
	// G1 exception: PrepareSnapshot runs ON the loop (its gid IS the
	// loop's); WriteTo must run on a DIFFERENT goroutine.
	sm.mu.Lock()
	pgid, wgids := sm.prepareGID, append([]uint64(nil), sm.writeGIDs...)
	sm.mu.Unlock()
	for _, w := range wgids {
		if w == pgid {
			t.Fatalf("WriteTo ran on the loop goroutine %d (G1 violation)", w)
		}
	}
	// release: snapshot lands, CompactBefore runs, Snap advances
	close(sm.gate)
	waitSnap(t, nodes, "snapshot adopted", func() bool { return n.g.Status().Snap > snapBefore })
	st := n.g.Stats()
	if st.SnapshotsTaken != 1 {
		t.Fatalf("SnapshotsTaken = %d, want 1", st.SnapshotsTaken)
	}
	waitSnap(t, nodes, "compaction", func() bool { return walFirstIndex(t, n.dir) > fiBefore })
	_, rel, _ = sm.counters()
	if rel != 1 {
		t.Fatalf("Release count = %d, want exactly 1", rel)
	}
	sm.mu.Lock()
	rgid := sm.releaseGID
	sm.mu.Unlock()
	if rgid != pgid {
		t.Fatalf("Release ran on goroutine %d, want loop %d", rgid, pgid)
	}
	// G6: exactly one snapshot file, meta == Status.Snap
	ss := openSnap(t, n.dir)
	metas, err := ss.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(metas) != 1 || metas[0].Index != n.g.Status().Snap {
		t.Fatalf("snapshot dir after adopt: %+v (snap=%d)", metas, n.g.Status().Snap)
	}
}

// asyncSingleFlight (G15): while one snapshot is in flight, advancing
// applied past 2x the threshold must NOT trigger a second Prepare; after
// completion the next threshold crossing triggers again.
func asyncSingleFlight(t *testing.T) {
	sm := newAsyncSM()
	sm.gate = make(chan struct{})
	sm.entered = make(chan struct{})
	n := asyncTestNode(t, sm, asyncSmallCfg(1))
	defer n.g.Stop()
	nodes := []*testNode{n}
	tickAll(nodes, 40)
	for i := 0; ; i++ {
		proposeWait(t, n, nodes, kv(i))
		select {
		case <-sm.entered:
			goto parked
		default:
		}
		if i > 30 {
			t.Fatal("WriteTo never entered")
		}
	}
parked:
	// advance > 2x SnapshotCount while in flight
	for i := 100; i < 112; i++ {
		proposeWait(t, n, nodes, kv(i))
	}
	prep, _, _ := sm.counters()
	if prep != 1 {
		t.Fatalf("second PrepareSnapshot while in flight: count=%d (G15)", prep)
	}
	close(sm.gate)
	waitSnap(t, nodes, "first adopt", func() bool { return n.g.Stats().SnapshotsTaken == 1 })
	// keep proposing: next threshold crossing must trigger snapshot #2
	for i := 200; i < 212; i++ {
		proposeWait(t, n, nodes, kv(i))
	}
	waitSnap(t, nodes, "second snapshot", func() bool { return n.g.Stats().SnapshotsTaken >= 2 })
	prep, rel, _ := sm.counters()
	if prep < 2 {
		t.Fatalf("no retrigger after completion: prepares=%d", prep)
	}
	if rel != prep {
		t.Fatalf("Release count = %d, want == prepares %d (exactly once per snapshot)", rel, prep)
	}
	// T-44 / m10: KeepOnly runs on EVERY adopt — after >=2 snapshots the
	// directory must hold exactly the current one (count>=2 means the
	// last handleSnapDone already passed KeepOnly: stable, not flaky).
	ss := openSnap(t, n.dir)
	metas, err := ss.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(metas) != 1 || metas[0].Index != n.g.Status().Snap {
		t.Fatalf("snapshot dir after >=2 adopts: %+v (snap=%d), want exactly 1 current file",
			metas, n.g.Status().Snap)
	}
}

// asyncSpontaneousAbort (D-L4-17): WriteTo returns ErrSnapshotAborted on
// its own -> no fail-stop, SnapshotsFailed++, Release once, retrigger works.
func asyncSpontaneousAbort(t *testing.T) {
	sm := newAsyncSM()
	sm.selfAbort = true
	n := asyncTestNode(t, sm, asyncSmallCfg(1))
	defer n.g.Stop()
	nodes := []*testNode{n}
	tickAll(nodes, 40)
	for i := 0; i < 8; i++ {
		proposeWait(t, n, nodes, kv(i))
	}
	waitSnap(t, nodes, "abort recorded", func() bool { return n.g.Stats().SnapshotsFailed >= 1 })
	if n.g.Status().Failed != nil {
		t.Fatalf("spontaneous abort must NOT fail-stop: %v", n.g.Status().Failed)
	}
	waitSnap(t, nodes, "release after abort", func() bool { _, r, _ := sm.counters(); return r >= 1 })
	// rearm: next threshold crossing takes a real snapshot
	sm.mu.Lock()
	sm.selfAbort = false
	sm.mu.Unlock()
	for i := 100; i < 112; i++ {
		proposeWait(t, n, nodes, kv(i))
	}
	waitSnap(t, nodes, "retrigger after abort", func() bool { return n.g.Stats().SnapshotsTaken >= 1 })
	if n.g.Status().Snap == 0 {
		t.Fatal("no snapshot after abort+retrigger")
	}
}

// asyncWriteErrorFailStop (D-L4-17): non-abort WriteTo error -> fail-stop.
func asyncWriteErrorFailStop(t *testing.T) {
	sm := newAsyncSM()
	sm.writeErr = errors.New("disk: injected write failure")
	n := asyncTestNode(t, sm, asyncSmallCfg(1))
	defer n.g.Stop()
	nodes := []*testNode{n}
	tickAll(nodes, 40)
	for i := 0; i < 8; i++ {
		if n.g.Status().Failed != nil {
			break
		}
		idx, err := n.g.Propose([]byte(kv(i)))
		if err == nil {
			awaitDriveOrFailed(t, n, idx)
		}
	}
	waitSnap(t, nodes, "fail-stop on write error", func() bool { return n.g.Status().Failed != nil })
	if !errors.Is(n.g.Status().Failed, sm.writeErr) && n.g.Status().Failed.Error() != sm.writeErr.Error() {
		t.Fatalf("Failed = %v, want injected write error", n.g.Status().Failed)
	}
	_, rel, _ := sm.counters()
	if rel != 1 {
		t.Fatalf("Release after write-error fail-stop = %d, want 1", rel)
	}
	if err := n.g.Stop(); err == nil {
		t.Fatal("Stop after fail returned nil")
	}
}

// asyncPrepareErrorFailStop: PrepareSnapshot error -> fail-stop (no worker).
func asyncPrepareErrorFailStop(t *testing.T) {
	sm := newAsyncSM()
	sm.prepErr = errors.New("sm: prepare injected")
	n := asyncTestNode(t, sm, asyncSmallCfg(1))
	defer n.g.Stop()
	nodes := []*testNode{n}
	tickAll(nodes, 40)
	for i := 0; i < 8; i++ {
		if n.g.Status().Failed != nil {
			break
		}
		idx, err := n.g.Propose([]byte(kv(i)))
		if err == nil {
			awaitDriveOrFailed(t, n, idx)
		}
	}
	waitSnap(t, nodes, "fail-stop on prepare error", func() bool { return n.g.Status().Failed != nil })
	_, rel, writes := sm.counters()
	if writes != 0 || rel != 0 {
		t.Fatalf("prepare error must not start a worker: writes=%d releases=%d", writes, rel)
	}
}

// asyncDowngradedComplete (T-35 P3-3): worker finishes FIRST (event queued,
// unprocessed), THEN a Reset arrives -> cancelPending discards the completed
// write, Release exactly once, stale file cleaned by KeepOnly, no fail-stop.
func asyncDowngradedComplete(t *testing.T) {
	sm := newAsyncSM()
	sm.gate = make(chan struct{})
	sm.entered = make(chan struct{})
	n := asyncTestNode(t, sm, asyncSmallCfg(1))
	defer n.g.Stop()
	nodes := []*testNode{n}
	tickAll(nodes, 40)
	// Deterministic worker-finished-first: wrap g.snap with a postSave
	// gate BEFORE the snapshot triggers (reqSwap must not race an
	// in-flight worker — it value-captures the OLD store). The worker's
	// Save RETURNS (file renamed) but the completion event is held back;
	// Reset then cancels a SUCCESSFUL write.
	post := make(chan struct{})
	saved := make(chan struct{})
	rs := &postSaveSnap{snapIO: n.g.snap, saved: saved, post: post}
	doneSwap := make(chan struct{})
	n.g.reqCh <- &request{kind: reqSwap, swap: &swapReq{rs: rs, done: doneSwap}}
	<-doneSwap
	for i := 0; ; i++ {
		proposeWait(t, n, nodes, kv(i))
		select {
		case <-sm.entered:
			goto parked
		default:
		}
		if i > 30 {
			t.Fatal("WriteTo never entered")
		}
	}
parked:
	close(sm.gate)
	<-saved // Save returned; completion event held back on post
	// craft an InstallSnapshot ahead of commit; queue it (inbox) then
	// release the parked loop: Reset's step-0 cancelPending must discard
	// the queued SUCCESS event (downgraded), not adopt it.
	curTerm := n.g.Status().Term
	meta := storage.SnapshotMeta{Index: n.g.Status().Applied + 2, Term: curTerm + 3,
		Config: encodeSoloVoters(1)}
	fresh := newSM()
	fresh.Update([]byte("reset=1"))
	ss := openSnap(t, n.dir)
	// save into a SCRATCH store to build Data without touching n's dir
	data := snapshotDataOf(t, fresh)
	n.g.Deliver([]wire.Message{{
		Type: wire.InstallSnapshot, From: 1, To: 1, Term: curTerm + 3,
		Snapshot: &wire.Snapshot{Meta: meta, Data: data},
	}})
	_ = ss
	// The loop is idle and the Reset is its ONLY input (no ticks fed):
	// it dequeues the Reset and blocks in cancelPending waiting for the
	// completion event. Give it time to get there, then release the
	// worker's SUCCESS send — it must be discarded, not adopted.
	time.Sleep(100 * time.Millisecond)
	close(post)
	waitSnap(t, nodes, "reset applied", func() bool { return n.g.Status().Term >= curTerm+3 })
	if n.g.Status().Failed != nil {
		t.Fatalf("downgraded completion must not fail-stop: %v", n.g.Status().Failed)
	}
	waitSnap(t, nodes, "release exactly once", func() bool { _, r, _ := sm.counters(); return r == 1 })
	st := n.g.Stats()
	if st.SnapshotsFailed != 1 {
		t.Fatalf("SnapshotsFailed = %d, want 1 (discarded success)", st.SnapshotsFailed)
	}
	if st.SnapshotsTaken != 0 {
		t.Fatalf("SnapshotsTaken = %d, want 0 (success was discarded)", st.SnapshotsTaken)
	}
	// stale file cleaned: only the Reset snapshot remains
	metas, err := ss.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(metas) != 1 || metas[0].Index != meta.Index {
		t.Fatalf("stale snapshot not cleaned: %+v (want only %d)", metas, meta.Index)
	}
}

// asyncAbortOnReset (G17): Reset while WriteTo is parked -> cancel waits
// for convergence, Release once, only the Reset snapshot remains, later
// snapshots work again.
func asyncAbortOnReset(t *testing.T) {
	sm := newAsyncSM()
	sm.gate = make(chan struct{})
	sm.entered = make(chan struct{})
	n := asyncTestNode(t, sm, asyncSmallCfg(1))
	defer n.g.Stop()
	nodes := []*testNode{n}
	tickAll(nodes, 40)
	for i := 0; ; i++ {
		proposeWait(t, n, nodes, kv(i))
		select {
		case <-sm.entered:
			goto parked
		default:
		}
		if i > 30 {
			t.Fatal("WriteTo never entered")
		}
	}
parked:
	curTerm := n.g.Status().Term
	meta := storage.SnapshotMeta{Index: n.g.Status().Applied + 2, Term: curTerm + 3,
		Config: encodeSoloVoters(1)}
	fresh := newSM()
	fresh.Update([]byte("reset=1"))
	data := snapshotDataOf(t, fresh)
	n.g.Deliver([]wire.Message{{
		Type: wire.InstallSnapshot, From: 1, To: 1, Term: curTerm + 3,
		Snapshot: &wire.Snapshot{Meta: meta, Data: data},
	}})
	// Reset's cancelPending closes stop; the parked WriteTo must observe
	// it and return ErrSnapshotAborted WITHOUT the gate ever opening.
	waitSnap(t, nodes, "reset applied (abort converged)", func() bool { return n.g.Status().Term >= curTerm+3 })
	if n.g.Status().Failed != nil {
		t.Fatalf("abort-on-reset must not fail-stop: %v", n.g.Status().Failed)
	}
	_, rel, _ := sm.counters()
	if rel != 1 {
		t.Fatalf("Release count = %d, want exactly 1", rel)
	}
	if n.g.Stats().SnapshotsFailed != 1 {
		t.Fatalf("SnapshotsFailed = %d, want 1", n.g.Stats().SnapshotsFailed)
	}
	ss := openSnap(t, n.dir)
	metas, err := ss.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(metas) != 1 || metas[0].Index != meta.Index {
		t.Fatalf("snapshot dir after abort-on-reset: %+v (want only %d)", metas, meta.Index)
	}
	// later snapshots work again; clear the gate so the NEXT WriteTo runs
	sm.mu.Lock()
	sm.gate = nil
	sm.mu.Unlock()
	for i := 100; i < 112; i++ {
		proposeWait(t, n, nodes, kv(i))
	}
	waitSnap(t, nodes, "snapshot after reset", func() bool { return n.g.Stats().SnapshotsTaken >= 1 })
}

// asyncAbortOnStop (G17/G9): Stop while WriteTo is parked -> Stop returns
// only after the worker converged; Release once; no goroutine leak.
func asyncAbortOnStop(t *testing.T) {
	before := runtime.NumGoroutine()
	sm := newAsyncSM()
	sm.gate = make(chan struct{})
	sm.entered = make(chan struct{})
	// install BEFORE Start: the first PrepareSnapshot captures it
	writeDone := make(chan error, 1)
	sm.writeDoneNext = writeDone
	n := asyncTestNode(t, sm, asyncSmallCfg(1))
	nodes := []*testNode{n}
	tickAll(nodes, 40)
	for i := 0; ; i++ {
		proposeWait(t, n, nodes, kv(i))
		select {
		case <-sm.entered:
			goto parked
		default:
		}
		if i > 30 {
			t.Fatal("WriteTo never entered")
		}
	}
parked:
	// Stop must return only AFTER the writer converged: Release (loop,
	// inside cancelPending) reports WriteTo's error on writeDone.
	stopped := make(chan error, 1)
	go func() { stopped <- n.g.Stop() }()
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatalf("Stop: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Stop never converged")
	}
	select {
	case werr := <-writeDone:
		if !errors.Is(werr, ErrSnapshotAborted) {
			t.Fatalf("WriteTo returned %v, want ErrSnapshotAborted", werr)
		}
	default:
		t.Fatal("Stop returned before the in-flight writer converged")
	}
	_, rel, _ := sm.counters()
	if rel != 1 {
		t.Fatalf("Release count = %d, want exactly 1", rel)
	}
	// goroutine hygiene: relay + worker gone (allow scheduler slack)
	deadline := time.Now().Add(3 * time.Second)
	for runtime.NumGoroutine() > before+2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if runtime.NumGoroutine() > before+2 {
		t.Fatalf("goroutine leak: before=%d after=%d", before, runtime.NumGoroutine())
	}
}

// awaitDriveOrFailed tolerates fail-stop while awaiting (error-injection
// subtests): returns when applied or failed.
func awaitDriveOrFailed(t *testing.T, n *testNode, idx uint64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for n.g.Status().Applied < idx && n.g.Status().Failed == nil {
		if time.Now().After(deadline) {
			t.Fatalf("await %d: timeout (status %+v)", idx, n.g.Status())
		}
		n.tickSure()
		time.Sleep(2 * time.Millisecond)
	}
}

// asyncStopIgnoringSM (T-44 / m13): the SM ignores stop entirely; only
// cancelWriter's Write interception (§3.11.2 #2 second line of defense)
// can converge it. Stop must still return, with ErrSnapshotAborted
// (%w-wrapped), Release exactly once, no fail-stop.
func asyncStopIgnoringSM(t *testing.T) {
	sm := newAsyncSM()
	sm.ignoreStop = true
	sm.entered = make(chan struct{})
	writeDone := make(chan error, 1)
	sm.writeDoneNext = writeDone // install BEFORE Start (first Prepare captures it)
	n := asyncTestNode(t, sm, asyncSmallCfg(1))
	nodes := []*testNode{n}
	tickAll(nodes, 40)
	for i := 0; ; i++ {
		proposeWait(t, n, nodes, kv(i))
		select {
		case <-sm.entered:
			goto writing
		default:
		}
		if i > 30 {
			t.Fatal("WriteTo never entered")
		}
	}
writing:
	stopped := make(chan error, 1)
	go func() { stopped <- n.g.Stop() }()
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatalf("Stop: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Stop never converged: cancelWriter stop interception missing")
	}
	select {
	case werr := <-writeDone:
		if !errors.Is(werr, ErrSnapshotAborted) {
			t.Fatalf("WriteTo returned %v, want wrapped ErrSnapshotAborted", werr)
		}
	default:
		t.Fatal("Stop returned before the stop-ignoring writer converged")
	}
	_, rel, _ := sm.counters()
	if rel != 1 {
		t.Fatalf("Release count = %d, want exactly 1", rel)
	}
	if n.g.Status().Failed != nil {
		t.Fatalf("abort must not fail-stop: %v", n.g.Status().Failed)
	}
	if n.g.Stats().SnapshotsFailed < 1 {
		t.Fatalf("SnapshotsFailed = %d, want >= 1", n.g.Stats().SnapshotsFailed)
	}
}
