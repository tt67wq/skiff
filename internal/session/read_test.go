package session

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tt67wq/skiff/internal/group"
)

func TestSyncReadSingleNode(t *testing.T) {
	n := single(t, nil)
	defer n.g.Stop()
	ns := []*testNode{n}
	tickAll(ns, 40)
	driveUntil(t, ns, "leader", func() bool { return n.g.Status().Applied >= 1 })
	r, err := NewReaderWithSeed(n.g, 12345)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	proposeWait(t, n, ns, string(EncodePlain([]byte("k=v1"))))
	// SyncRead needs ticks while waiting: drive in background
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			tickAll(ns, 1)
		}
	}()
	defer close(stop)
	ctx, cancel := context.WithTimeout(ctxBG(), 5*time.Second)
	defer cancel()
	v, err := r.SyncRead(ctx, []byte("k"))
	if err != nil || v != "v1" {
		t.Fatalf("SyncRead: v=%v err=%v want v1 (DoD3/S4)", v, err)
	}
	proposeWait(t, n, ns, string(EncodePlain([]byte("k=v2"))))
	v, err = r.SyncRead(ctx, []byte("k"))
	if err != nil || v != "v2" {
		t.Fatalf("SyncRead latest: v=%v err=%v want v2", v, err)
	}
}

func TestSyncReadFollower(t *testing.T) {
	ns := cluster3(t)
	defer func() {
		for _, n := range ns {
			n.g.Stop()
		}
	}()
	lead := waitLeader(t, ns)
	var fol *testNode
	for _, n := range ns {
		if n != lead {
			fol = n
			break
		}
	}
	proposeWait(t, lead, ns, string(EncodePlain([]byte("fk=fv"))))
	driveUntil(t, ns, "follower applied", func() bool { return fol.g.Status().Applied >= lead.g.Status().Applied })
	r, err := NewReaderWithSeed(fol.g, 777)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			tickAll(ns, 1)
		}
	}()
	defer close(stop)
	ctx, cancel := context.WithTimeout(ctxBG(), 5*time.Second)
	defer cancel()
	v, err := r.SyncRead(ctx, []byte("fk"))
	if err != nil || v != "fv" {
		t.Fatalf("follower SyncRead: v=%v err=%v (forward path)", v, err)
	}
}

func TestSyncReadCancelAndLateReady(t *testing.T) {
	// deterministic construction: single node whose Lookup parks on a
	// gate. A SyncRead reaches Ready, enters LookupAfter and parks the
	// loop INSIDE Lookup; a second read's Ready then queues up. Cancel
	// the second read via ctx timeout; release the gate: the late Ready
	// must be dropped by the pump, not poison a third read.
	sm := newSM()
	ps := &pauseSM{testSM: sm, gate: make(chan struct{}), entered: make(chan struct{})}
	n := startGated(t, ps)
	defer n.g.Stop()
	ns := []*testNode{n}
	tickAll(ns, 40)
	driveUntil(t, ns, "leader", func() bool { return n.g.Status().Applied >= 1 })
	// write a value through the plain path (Lookup not involved)
	idx, err := n.g.Propose(EncodePlain([]byte("lk=lv")))
	if err != nil {
		t.Fatal(err)
	}
	driveUntil(t, ns, "applied", func() bool { return n.g.Status().Applied >= idx })
	r, err := NewReaderWithSeed(n.g, 555)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	// read #1: parks inside Lookup (loop held), ctx generous
	type res struct {
		v   any
		err error
	}
	done1 := make(chan res, 1)
	go func() {
		v, err := r.SyncRead(ctxBG(), []byte("lk"))
		done1 <- res{v, err}
	}()
	// tick until read #1 is parked INSIDE Lookup: pauseSM signals entry
	// on entered; pending empties slightly earlier (pump delivery), so
	// wait for the actual gate park, then one more round for the loop
	// to be fully held.
	driveUntil(t, ns, "read1 entered Lookup", func() bool {
		select {
		case <-ps.entered:
			return true
		default:
			return false
		}
	})
	tickAll(ns, 2)
	// read #2: submitted while loop is parked; short ctx -> must time out
	ctx2, cancel2 := context.WithTimeout(ctxBG(), 50*time.Millisecond)
	defer cancel2()
	// read #2 runs in its own goroutine: RequestReadIndex submits with
	// context.Background (upstream quirk, see report) so the CALL blocks
	// until the loop frees — the caller ctx must still win the select.
	type res2 struct {
		v   any
		err error
	}
	done2 := make(chan res2, 1)
	go func() {
		v, err := r.SyncRead(ctx2, []byte("lk2"))
		done2 <- res2{v, err}
	}()
	var v2 any
	var err2 error
	select {
	case rr := <-done2:
		v2, err2 = rr.v, rr.err
	case <-time.After(2 * time.Second):
		t.Fatal("SyncRead ignored caller ctx while RequestReadIndex blocked (S5)")
	}
	if !errors.Is(err2, context.DeadlineExceeded) || v2 != nil {
		t.Fatalf("timed-out SyncRead: v=%v err=%v want (nil, DeadlineExceeded) — no stale value (S5)", v2, err2)
	}
	// the timeout branch must clean pending (double-delete): a leaked
	// entry would let a late Ready be delivered into a dead waiter and,
	// worse, keeps the map growing across timeouts.
	r.mu.Lock()
	np := len(r.pending)
	r.mu.Unlock()
	if np != 0 {
		t.Fatalf("pending not cleaned after timeout: %d (double-delete path)", np)
	}
	// release the gate: read #1 completes; the LATE Ready for read #2
	// (its readIndex was confirmed before cancel) must be dropped.
	close(ps.gate)
	select {
	case r1 := <-done1:
		if r1.err != nil || r1.v != "lv" {
			t.Fatalf("read1: v=%v err=%v", r1.v, r1.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("read1 never completed after gate release")
	}
	tickAll(ns, 20)
	// read #3 must be clean (late Ready dropped, not misdelivered)
	ctx3, cancel3 := context.WithTimeout(ctxBG(), 5*time.Second)
	defer cancel3()
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			tickAll(ns, 1)
		}
	}()
	defer close(stop)
	v3, err3 := r.SyncRead(ctx3, []byte("lk"))
	if err3 != nil || v3 != "lv" {
		t.Fatalf("read3 after late Ready: v=%v err=%v (poisoned)", v3, err3)
	}

	// P2-1: cancel-before-register must still end with a cancel AFTER the
	// reqRead is processed. Deterministic: gate RequestReadIndex itself so
	// the submit is provably unprocessed when the caller ctx expires.
	t.Run("SyncReadCancelBeforeRegister", func(t *testing.T) {
		n := single(t, nil)
		defer n.g.Stop()
		ns := []*testNode{n}
		tickAll(ns, 40)
		driveUntil(t, ns, "leader", func() bool { return n.g.Status().Applied >= 1 })
		r, err := NewReaderWithSeed(n.g, 4901)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()

		entered := make(chan struct{})
		release := make(chan struct{})
		var cancelAfterReturn int32
		var returned int32
		oldReq, oldCancel := requestReadIndex, cancelReadIndex
		defer func() { requestReadIndex, cancelReadIndex = oldReq, oldCancel }()
		var gateOnce sync.Once
		requestReadIndex = func(g *group.Group, id uint64) error {
			gateOnce.Do(func() {
				close(entered)
				<-release // loop has NOT seen reqRead yet
			})
			err := oldReq(g, id)
			atomic.StoreInt32(&returned, 1)
			return err
		}
		cancelReadIndex = func(g *group.Group, id uint64) {
			if atomic.LoadInt32(&returned) == 1 {
				atomic.AddInt32(&cancelAfterReturn, 1)
			}
			oldCancel(g, id)
		}

		ctx, cancel := context.WithTimeout(ctxBG(), 100*time.Millisecond)
		defer cancel()
		done := make(chan error, 1)
		go func() {
			v, err := r.SyncRead(ctx, []byte("k"))
			if v != nil {
				t.Errorf("timed-out read returned value %v", v)
			}
			done <- err
		}()
		<-entered // submit goroutine parked BEFORE RequestReadIndex runs
		select {
		case err := <-done:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("SyncRead: err=%v want DeadlineExceeded (S5 immediate)", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("SyncRead did not return promptly on ctx expiry (S5)")
		}
		// now let the submit through: reqRead registers AFTER the cancel
		close(release)
		driveUntil(t, ns, "compensating cancel", func() bool {
			return atomic.LoadInt32(&cancelAfterReturn) >= 1
		})
		// and the loop must actually process both requests: tick a while,
		// then a fresh read still works (no poisoned state)
		stop := make(chan struct{})
		go func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				tickAll(ns, 1)
			}
		}()
		defer close(stop)
		ctx2, cancel2 := context.WithTimeout(ctxBG(), 5*time.Second)
		defer cancel2()
		if v, err := r.SyncRead(ctx2, []byte("k")); err != nil || v != "" {
			t.Fatalf("fresh read after leak scenario: v=%v err=%v", v, err)
		}
	})

	// P3-2: leader isolated from both followers -> SyncRead must time out
	// with ctx.Err() and nil value, never a stale local value (S4, DoD-2).
	t.Run("SyncReadLeaderIsolated", func(t *testing.T) {
		ns, net := cluster3WithNet(t)
		defer func() {
			for _, n := range ns {
				n.g.Stop()
			}
		}()
		lead := waitLeader(t, ns)
		idx := proposeWait(t, lead, ns, string(EncodePlain([]byte("iso=v"))))
		var fol *testNode
		for _, n := range ns {
			if n != lead && fol == nil {
				fol = n
			}
		}
		// catch-up BEFORE partitioning (ticks alone drive replication)
		driveUntil(t, ns, "follower applied", func() bool {
			return fol.g.Status().Applied >= idx
		})
		// full isolation of the reader node: leader AND peer cut.
		// Message delivery wakes the loop without ticks, so leaving the
		// peer reachable would let the ticked follower collect a vote
		// and legitimately become leader (observed under -race).
		for _, n := range ns {
			if n != fol {
				net.Partition(1, fol.g.Status().NodeID, n.g.Status().NodeID)
			}
		}
		r, err := NewReaderWithSeed(fol.g, 4902)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		// Tick ONLY the follower under test: fully isolated (leader and
		// peer cut), it campaigns but can never collect a vote, so no
		// leader can confirm the read. Ticking all nodes / leaving the
		// peer reachable would let a new leader emerge and the read
		// would legitimately succeed (observed under -race).
		stop := make(chan struct{})
		go func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				fol.tickSure()
			}
		}()
		defer close(stop)
		ctx, cancel := context.WithTimeout(ctxBG(), 500*time.Millisecond)
		defer cancel()
		v, err := r.SyncRead(ctx, []byte("iso"))
		if !errors.Is(err, context.DeadlineExceeded) || v != nil {
			t.Fatalf("isolated SyncRead: v=%v err=%v want (nil, DeadlineExceeded) — no stale value (S4)", v, err)
		}
	})

	// P3-3: a Ready already buffered in ch must win over r.done (white-box:
	// waitReady invoked directly with a pre-filled ch and closed done —
	// exactly the state after pump delivers then exits).
	t.Run("ReaderReadyBeatsDone", func(t *testing.T) {
		n := single(t, nil)
		defer n.g.Stop()
		ns := []*testNode{n}
		tickAll(ns, 40)
		driveUntil(t, ns, "leader", func() bool { return n.g.Status().Applied >= 1 })
		idx, err := n.g.Propose(EncodePlain([]byte("rb=1")))
		if err != nil {
			t.Fatal(err)
		}
		driveUntil(t, ns, "applied", func() bool { return n.g.Status().Applied >= idx })
		// bare white-box Reader (no pump): exactly the post-delivery
		// state — done closed by pump exit, ch already holding the idx.
		r := &Reader{g: n.g, pending: make(map[uint64]chan uint64), done: make(chan struct{})}
		close(r.done)
		ch := make(chan uint64, 1)
		ch <- idx
		v, err := r.waitReady(ctxBG(), 7, ch, []byte("rb"))
		if err != nil || v != "1" {
			t.Fatalf("buffered Ready lost to r.done: v=%v err=%v want 1 (P3-3)", v, err)
		}
	})

	t.Run("PumpHoldsChAfterWaiterLeaves", subtestPumpHoldsCh)

}

func TestReaderLifecycle(t *testing.T) {
	n := single(t, nil)
	ns := []*testNode{n}
	tickAll(ns, 40)
	r1, err := NewReader(n.g)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewReader(n.g); !errors.Is(err, ErrReaderExists) {
		t.Fatalf("second NewReader: %v want ErrReaderExists", err)
	}
	if _, err := NewReaderWithSeed(n.g, 5); !errors.Is(err, ErrReaderExists) {
		t.Fatalf("WithSeed second: %v want ErrReaderExists", err)
	}
	if err := r1.Close(); err != nil {
		t.Fatal(err)
	}
	if err := r1.Close(); err != nil {
		t.Fatalf("Close not idempotent: %v", err)
	}
	if _, err := r1.SyncRead(ctxBG(), []byte("k")); !errors.Is(err, ErrReaderClosed) {
		t.Fatalf("SyncRead after Close: %v", err)
	}
	if _, err := r1.StaleRead(ctxBG(), []byte("k")); !errors.Is(err, ErrReaderClosed) {
		t.Fatalf("StaleRead after Close: %v", err)
	}
	r2, err := NewReader(n.g) // rebuild after Close
	if err != nil {
		t.Fatalf("rebuild after Close: %v", err)
	}
	defer r2.Close()
	// group Stop -> pump exits + registry entry removed (P2-2)
	n.g.Stop()
	driveUntil(t, ns, "pump deregisters", func() bool {
		readers.mu.Lock()
		_, ok := readers.m[n.g]
		readers.mu.Unlock()
		return !ok
	})
	if _, err := r2.SyncRead(ctxBG(), []byte("k")); err == nil {
		t.Fatal("SyncRead after group Stop returned nil err")
	}
}

func TestStaleRead(t *testing.T) {
	n := single(t, nil)
	defer n.g.Stop()
	ns := []*testNode{n}
	tickAll(ns, 40)
	driveUntil(t, ns, "leader", func() bool { return n.g.Status().Applied >= 1 })
	proposeWait(t, n, ns, string(EncodePlain([]byte("sk=sv"))))
	r, err := NewReaderWithSeed(n.g, 99)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	// S6: StaleRead works with NO ticks at all (immediate on loop) and
	// after the leader is gone (fail-stop path returns error, not old val)
	v, err := r.StaleRead(ctxBG(), []byte("sk"))
	if err != nil || v != "sv" {
		t.Fatalf("StaleRead: v=%v err=%v want sv (S6 immediate)", v, err)
	}

	t.Run("NoLeader", subtestStaleNoLeader)

}

func TestConcurrentReadsAndWrites(t *testing.T) {
	n := single(t, nil)
	defer n.g.Stop()
	ns := []*testNode{n}
	tickAll(ns, 40)
	driveUntil(t, ns, "leader", func() bool { return n.g.Status().Applied >= 1 })
	r, err := NewReaderWithSeed(n.g, 31)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			tickAll(ns, 1)
		}
	}()
	defer close(stop)
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 8; j++ {
				cmd := []byte{byte('a' + i), '=', byte('0' + j)}
				ctx, cancel := context.WithTimeout(ctxBG(), 5*time.Second)
				if _, err := n.g.ProposeAndWait(ctx, EncodePlain(cmd)); err != nil {
					t.Errorf("propose: %v", err)
				}
				if _, err := r.SyncRead(ctx, cmd[:1]); err != nil {
					t.Errorf("sync: %v", err)
				}
				if _, err := r.StaleRead(ctx, cmd[:1]); err != nil {
					t.Errorf("stale: %v", err)
				}
				cancel()
			}
		}(i)
	}
	wg.Wait()
	for i := 0; i < 6; i++ {
		k := string([]byte{byte('a' + i)})
		if n.sm.get(k) != "7" {
			t.Fatalf("key %s = %q want 7", k, n.sm.get(k))
		}
	}
}

// ---- async passthrough (§3.6, S9) ----

type innerAsyncSM struct {
	*testSM
	mu       sync.Mutex
	prepares int
	releases int
	writes   int
	prepGID  uint64
	relGID   uint64
	writeGID uint64
}

func (s *innerAsyncSM) PrepareSnapshot(idx uint64) (group.SnapshotView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.prepares++
	s.prepGID = gid()
	var buf bytes.Buffer
	if err := s.testSM.SaveSnapshot(&buf); err != nil {
		return nil, err
	}
	return &innerView{sm: s, data: buf.Bytes()}, nil
}

type innerView struct {
	sm   *innerAsyncSM
	data []byte
}

func (v *innerView) WriteTo(w io.Writer, stop <-chan struct{}) error {
	v.sm.mu.Lock()
	v.sm.writes++
	v.sm.writeGID = gid()
	v.sm.mu.Unlock()
	select {
	case <-stop:
		return group.ErrSnapshotAborted
	default:
	}
	_, err := w.Write(v.data)
	return err
}
func (v *innerView) Release() {
	v.sm.mu.Lock()
	defer v.sm.mu.Unlock()
	v.sm.releases++
	v.sm.relGID = gid()
}

func gid() uint64 {
	var buf [64]byte
	n := runtimeStack(buf[:])
	f := bytes.Fields(buf[:n])
	if len(f) >= 2 {
		var v uint64
		for _, c := range f[1] {
			if c < '0' || c > '9' {
				break
			}
			v = v*10 + uint64(c-'0')
		}
		return v
	}
	return 0
}

func TestAsyncSnapshotPassthrough(t *testing.T) {
	t.Run("trueAsyncDelegate", func(t *testing.T) {
		inner := &innerAsyncSM{testSM: newSM()}
		m := Wrap(inner)
		m.Update(EncodeRegister(7))
		m.Update(EncodeSession(7, 1, []byte("a=1")))
		loopGID := gid() // test goroutine plays the loop role here
		v, err := m.PrepareSnapshot(2)
		if err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		werr := make(chan error, 1)
		go func() { werr <- v.WriteTo(&buf, make(chan struct{})) }()
		if err := <-werr; err != nil {
			t.Fatal(err)
		}
		v.Release()
		inner.mu.Lock()
		p, rel, w, pg, rg, wg := inner.prepares, inner.releases, inner.writes, inner.prepGID, inner.relGID, inner.writeGID
		inner.mu.Unlock()
		if p != 1 || rel != 1 || w != 1 {
			t.Fatalf("delegate counts: prepares=%d releases=%d writes=%d (S9 exactly-once)", p, rel, w)
		}
		if pg != loopGID || rg != loopGID {
			t.Fatalf("Prepare/Release not on caller goroutine: %d/%d vs %d", pg, rg, loopGID)
		}
		if wg == loopGID {
			t.Fatal("WriteTo ran on the loop goroutine")
		}
		// round-trip: bytes restore same state, byte-equal to sync path
		var syncBuf bytes.Buffer
		if err := m.SaveSnapshot(&syncBuf); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(buf.Bytes(), syncBuf.Bytes()) {
			t.Fatal("async bytes != sync bytes (deterministic SM, S9)")
		}
		m2 := Wrap(newSM())
		if err := m2.RecoverFromSnapshot(bytes.NewReader(buf.Bytes())); err != nil {
			t.Fatalf("async restore: %v", err)
		}
		if v, _ := m2.Update(EncodeSession(7, 1, []byte("a=1"))); v != nil {
			t.Fatal("dedup table not in async snapshot")
		}
	})
	t.Run("downgraded", func(t *testing.T) {
		sm := newSM() // no AsyncSnapshotter
		m := Wrap(sm)
		m.Update(EncodeRegister(3))
		m.Update(EncodeSession(3, 1, []byte("d=1")))
		v, err := m.PrepareSnapshot(2)
		if err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		stop := make(chan struct{})
		werr := make(chan error, 1)
		go func() { werr <- v.WriteTo(&buf, stop) }()
		if err := <-werr; err != nil {
			t.Fatal(err)
		}
		v.Release() // must not panic; exactly once
		var syncBuf bytes.Buffer
		m.SaveSnapshot(&syncBuf)
		if !bytes.Equal(buf.Bytes(), syncBuf.Bytes()) {
			t.Fatal("downgraded bytes != sync bytes (S9)")
		}
		m2 := Wrap(newSM())
		if err := m2.RecoverFromSnapshot(bytes.NewReader(buf.Bytes())); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("stopAborts", func(t *testing.T) {
		m := Wrap(newSM())
		m.Update(EncodeRegister(1))
		v, err := m.PrepareSnapshot(1)
		if err != nil {
			t.Fatal(err)
		}
		stop := make(chan struct{})
		close(stop)
		err = v.WriteTo(io.Discard, stop)
		if !errors.Is(err, group.ErrSnapshotAborted) {
			t.Fatalf("closed stop: err=%v want ErrSnapshotAborted", err)
		}
		v.Release()
	})
	t.Run("closeForwards", func(t *testing.T) {
		sm := newSM()
		Wrap(sm).Close()
		sm.mu.Lock()
		c := sm.closed
		sm.mu.Unlock()
		if !c {
			t.Fatal("Machine.Close did not forward inner.Close")
		}
	})
}

// ---- T-48 signoff backfill: m11 / m17 killers ----

// m11 killer: pump holds ch (entry deleted) while the waiter has left
// via ctx — the send must not block the pump. Deterministic order:
// (1) gate the submit BEFORE RequestReadIndex runs; (2) cancel the
// waiter — its ctx branch gates inside cancelReadIndex BEFORE the
// pending delete, so it can never receive from ch again; (3) release
// the submit: the loop confirms, the pump grabs ch under r.mu, deletes
// the entry, unlocks, sends — with buffer 1 the send returns instantly,
// unbuffered it wedges the pump forever; (4) wait for the pump's delete
// (provably the pump's: the waiter is still gated), release the waiter;
// (5) a fresh SyncRead must succeed — proving the pump survived.
func subtestPumpHoldsCh(t *testing.T) {
	n := single(t, nil)
	defer n.g.Stop()
	ns := []*testNode{n}
	tickAll(ns, 40)
	driveUntil(t, ns, "leader", func() bool { return n.g.Status().Applied >= 1 })
	r, err := NewReaderWithSeed(n.g, 4811)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	oldReq, oldCancel := requestReadIndex, cancelReadIndex
	defer func() { requestReadIndex, cancelReadIndex = oldReq, oldCancel }()
	submitEntered := make(chan struct{})
	submitRelease := make(chan struct{})
	var submitOnce sync.Once
	requestReadIndex = func(g *group.Group, id uint64) error {
		submitOnce.Do(func() { close(submitEntered); <-submitRelease })
		return oldReq(g, id)
	}
	ctx, cancel := context.WithCancel(ctxBG())
	defer cancel()
	type res struct {
		v   any
		err error
	}
	done := make(chan res, 1)
	go func() {
		v, err := r.SyncRead(ctx, []byte("pk"))
		done <- res{v, err}
	}()
	select {
	case <-submitEntered: // pending registered, submit parked
	case <-time.After(3 * time.Second):
		t.Fatal("submit never entered")
	}
	r.mu.Lock()
	var id uint64
	for k := range r.pending {
		id = k
	}
	r.mu.Unlock()
	if id == 0 {
		t.Fatal("no pending entry")
	}
	cancelEntered := make(chan struct{})
	cancelRelease := make(chan struct{})
	var cancelOnce sync.Once
	var cancelCalls int32
	cancelReadIndex = func(g *group.Group, cid uint64) {
		if cid == id {
			cancelOnce.Do(func() { close(cancelEntered); <-cancelRelease })
			atomic.AddInt32(&cancelCalls, 1)
		}
		oldCancel(g, cid)
	}
	cancel() // waiter ctx branch: gates BEFORE its pending delete
	select {
	case <-cancelEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("waiter did not enter ctx branch")
	}
	close(submitRelease) // loop confirms; pump grabs+deletes+sends
	driveUntil(t, ns, "pump grabbed ch", func() bool {
		r.mu.Lock()
		_, ok := r.pending[id]
		r.mu.Unlock()
		return !ok
	})
	close(cancelRelease) // waiter leaves for good; ch has no receiver
	select {
	case rr := <-done:
		if !errors.Is(rr.err, context.Canceled) || rr.v != nil {
			t.Fatalf("gated waiter: v=%v err=%v want (nil, Canceled)", rr.v, rr.err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("waiter never returned after release")
	}
	// wait for the compensating cancel (2nd call for id) so the submit
	// goroutine is past its seam reads before we restore the variables
	// (restoring earlier races with read.go's abort-check — observed).
	driveUntil(t, ns, "compensating cancel done", func() bool {
		return atomic.LoadInt32(&cancelCalls) >= 2
	})
	requestReadIndex, cancelReadIndex = oldReq, oldCancel
	// pump must still be alive: a fresh read must succeed promptly.
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			tickAll(ns, 1)
		}
	}()
	defer close(stop)
	ctx2, cancel2 := context.WithTimeout(ctxBG(), 3*time.Second)
	defer cancel2()
	v, err := r.SyncRead(ctx2, []byte("pk"))
	if err != nil || v != "" {
		t.Fatalf("pump wedged after abandoned send (m11): v=%v err=%v", v, err)
	}
}

// m17 killer: with NO leader, StaleRead must still return the locally
// applied value immediately (S6 second half). Routing it through
// SyncRead would time out instead.
func subtestStaleNoLeader(t *testing.T) {
	ns := cluster3(t)
	defer func() {
		for _, n := range ns {
			n.g.Stop()
		}
	}()
	lead := waitLeader(t, ns)
	idx := proposeWait(t, lead, ns, string(EncodePlain([]byte("nl=old"))))
	var fol *testNode
	for _, n := range ns {
		if n != lead {
			fol = n
			break
		}
	}
	driveUntil(t, ns, "follower applied", func() bool { return fol.g.Status().Applied >= idx })
	lead.g.Stop() // no leader anymore
	r, err := NewReaderWithSeed(fol.g, 4817)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	ctx, cancel := context.WithTimeout(ctxBG(), 700*time.Millisecond)
	defer cancel()
	v, err := r.StaleRead(ctx, []byte("nl"))
	if err != nil || v != "old" {
		t.Fatalf("no-leader StaleRead: v=%v err=%v want (old, nil) — must not need a leader (S6)", v, err)
	}
}
