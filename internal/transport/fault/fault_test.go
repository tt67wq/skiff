package fault

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/tt67wq/skiff/internal/transport"
	"github.com/tt67wq/skiff/internal/transport/mem"
	"github.com/tt67wq/skiff/internal/wire"
)

func msg(from, to, seq uint64) wire.Message {
	return wire.Message{Type: wire.Heartbeat, ClusterID: 1, From: from, To: to, LogIndex: seq}
}

// safeRec is a mutex-guarded collector (delayed delivery runs on another
// goroutine).
type safeRec struct {
	mu   sync.Mutex
	seqs []uint64
}

func (r *safeRec) onMsg(msgs []wire.Message) {
	r.mu.Lock()
	for _, m := range msgs {
		r.seqs = append(r.seqs, m.LogIndex)
	}
	r.mu.Unlock()
}

func (r *safeRec) snapshot() []uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]uint64(nil), r.seqs...)
}

func (r *safeRec) waitN(t *testing.T, n int, within time.Duration) []uint64 {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		got := r.snapshot()
		if len(got) >= n {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d msgs, got %d", n, len(got))
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// pair builds a mem network with sender (1,1) and receiver (1,2) started.
func pair(t *testing.T) (*mem.Node, *mem.Node, *safeRec) {
	t.Helper()
	n := mem.New()
	s, r := n.Node(1, 1), n.Node(1, 2)
	rec := &safeRec{}
	if err := r.Start(rec.onMsg); err != nil {
		t.Fatalf("Start r: %v", err)
	}
	// sender intentionally not Started here: most tests call f.Start(nil)
	// which forwards to it; TestFaultStop leaves it un-started.
	return s, r, rec
}

func TestFaultDropsAndPartitions(t *testing.T) {
	s, _, rec := pair(t)
	f := NewFault(s, FaultOptions{SelfClusterID: 1, SelfNodeID: 1, DropPercent: 100, Seed: 1})
	if err := f.Start(nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	for i := uint64(0); i < 20; i++ {
		if err := f.Send(1, 2, []wire.Message{msg(1, 2, i)}); err != nil {
			t.Fatalf("DropPercent=100 Send = %v, want nil", err)
		}
	}
	if got := rec.snapshot(); len(got) != 0 {
		t.Fatalf("DropPercent=100 delivered %d msgs", len(got))
	}
	if err := f.Send(1, 2, nil); err != nil {
		t.Fatalf("empty Send = %v, want nil", err)
	}

	// partition pair (1,1)<->(1,2) cut; other pairs pass
	s2, _, rec2 := pair(t)
	f2 := NewFault(s2, FaultOptions{
		SelfClusterID: 1, SelfNodeID: 1, Seed: 1,
		PartitionPairs: [][2]Peer{{{ClusterID: 1, NodeID: 1}, {ClusterID: 1, NodeID: 2}}},
	})
	if err := f2.Start(nil); err != nil {
		t.Fatalf("Start f2: %v", err)
	}
	if err := f2.Send(1, 2, []wire.Message{msg(1, 2, 1)}); err != nil {
		t.Fatalf("partitioned Send = %v, want nil", err)
	}
	if got := rec2.snapshot(); len(got) != 0 {
		t.Fatalf("partitioned pair delivered %d", len(got))
	}
	// register (1,3); Self=(1,1) -> (1,3) is not in the pairs
	n3rec := &safeRec{}
	// reach the same Network via a fresh fault on a new pair is complex;
	// instead assert non-matching pair on a fresh network:
	s3, r3, rec3 := pair(t)
	_ = n3rec
	_ = r3
	f3 := NewFault(s3, FaultOptions{
		SelfClusterID: 1, SelfNodeID: 1, Seed: 1,
		PartitionPairs: [][2]Peer{{{ClusterID: 9, NodeID: 9}, {ClusterID: 9, NodeID: 8}}},
	})
	if err := f3.Start(nil); err != nil {
		t.Fatalf("Start f3: %v", err)
	}
	if err := f3.Send(1, 2, []wire.Message{msg(1, 2, 5)}); err != nil {
		t.Fatalf("non-matching pair Send: %v", err)
	}
	if got := rec3.snapshot(); len(got) != 1 || got[0] != 5 {
		t.Fatalf("non-matching pair should deliver, got %v", got)
	}
	// NewFault(nil) panics
	func() {
		defer func() {
			if recover() == nil {
				t.Errorf("NewFault(nil) should panic")
			}
		}()
		NewFault(nil, FaultOptions{})
	}()
}

func TestFaultDelayAsync(t *testing.T) {
	s, _, rec := pair(t)
	f := NewFault(s, FaultOptions{SelfClusterID: 1, SelfNodeID: 1, Delay: 50 * time.Millisecond, Seed: 1})
	if err := f.Start(nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	start := time.Now()
	if err := f.Send(1, 2, []wire.Message{msg(1, 2, 9)}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if d := time.Since(start); d > 5*time.Millisecond {
		t.Fatalf("Send with Delay blocked %v (>5ms)", d)
	}
	if got := rec.snapshot(); len(got) != 0 {
		t.Fatalf("delayed msg delivered immediately: %v", got)
	}
	deadline := time.Now().Add(2 * time.Second)
	for len(rec.snapshot()) == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("delayed msg never arrived within 2s")
		}
		time.Sleep(2 * time.Millisecond)
	}
	if elapsed := time.Since(start); elapsed < 50*time.Millisecond {
		t.Fatalf("msg arrived after %v (< Delay)", elapsed)
	}
	f.Stop() // must not leak the delay goroutine (already fired here)
}

func TestFaultReorderSeed(t *testing.T) {
	batch := make([]wire.Message, 64)
	for i := range batch {
		batch[i] = msg(1, 2, uint64(i))
	}
	original := append([]wire.Message(nil), batch...)

	send := func() []uint64 {
		s, _, rec := pair(t)
		f := NewFault(s, FaultOptions{SelfClusterID: 1, SelfNodeID: 1, Reorder: true, Seed: 42})
		if err := f.Start(nil); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer f.Stop()
		if err := f.Send(1, 2, batch); err != nil {
			t.Fatalf("Send: %v", err)
		}
		return rec.waitN(t, 64, 2*time.Second)
	}
	a, b := send(), send()
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("same seed diverged at %d: %d vs %d", i, a[i], b[i])
		}
	}
	same := true
	for i, s := range a {
		if s != uint64(i) {
			same = false
			break
		}
	}
	if same {
		t.Fatalf("Reorder=true left input order unchanged (seed 42)")
	}
	// caller's slice must not be touched
	for i := range original {
		if batch[i].LogIndex != original[i].LogIndex {
			t.Fatalf("caller slice reordered at %d: %d vs %d", i, batch[i].LogIndex, original[i].LogIndex)
		}
	}
}

func TestFaultStop(t *testing.T) {
	s, r, _ := pair(t)
	f := NewFault(s, FaultOptions{SelfClusterID: 1, SelfNodeID: 1})
	if err := f.Start(nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	f.Stop()
	f.Stop() // idempotent
	// inner sender is stopped now
	if err := s.Send(1, 2, []wire.Message{msg(1, 2, 1)}); !errors.Is(err, transport.ErrStopped) {
		t.Fatalf("inner Send after f.Stop = %v, want ErrStopped", err)
	}
	// fault Send forwards the inner error
	if err := f.Send(1, 2, []wire.Message{msg(1, 2, 1)}); !errors.Is(err, transport.ErrStopped) {
		t.Fatalf("fault Send after Stop = %v, want ErrStopped", err)
	}
	_ = r
}
