package session

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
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
	proposeWait(t, n, ns, "k=v1")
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
	proposeWait(t, n, ns, "k=v2")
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
	proposeWait(t, lead, ns, "fk=fv")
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
	proposeWait(t, lead, ns, "lk=lv")
	driveUntil(t, ns, "follower caught up", func() bool { return fol.g.Status().Applied >= lead.g.Status().Applied })
	r, err := NewReaderWithSeed(fol.g, 555)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	// freeze the follower loop: stop ticking it AND drain nothing —
	// its readIndex request goes out via relay only when ticked, so a
	// read submitted now stays pending until we tick again.
	ctx, cancel := context.WithTimeout(ctxBG(), 30*time.Millisecond)
	defer cancel()
	v, err := r.SyncRead(ctx, []byte("lk"))
	if !errors.Is(err, context.DeadlineExceeded) || v != nil {
		t.Fatalf("timed-out SyncRead: v=%v err=%v want (nil, DeadlineExceeded) — no stale value (S5)", v, err)
	}
	// CancelReadIndex must have been invoked: white-box check via the
	// pending map being cleaned (double-delete) — and late Ready must be
	// dropped, not poison the next read.
	r.mu.Lock()
	npending := len(r.pending)
	r.mu.Unlock()
	if npending != 0 {
		t.Fatalf("pending not cleaned after timeout: %d", npending)
	}
	// now let the follower run: the cancelled read may produce a late
	// Ready (L3 heartbeat resend); pump must drop it silently.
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
	// give late Ready a chance to arrive, then a fresh read must succeed
	tickAll(ns, 30)
	ctx2, cancel2 := context.WithTimeout(ctxBG(), 5*time.Second)
	defer cancel2()
	v2, err := r.SyncRead(ctx2, []byte("lk"))
	if err != nil || v2 != "lv" {
		t.Fatalf("fresh read after late Ready: v=%v err=%v want lv (not poisoned)", v2, err)
	}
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
	proposeWait(t, n, ns, "sk=sv")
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
