package mem

import (
	"errors"
	"runtime"
	"testing"

	"github.com/tt67wq/skiff/internal/transport"
	"github.com/tt67wq/skiff/internal/wire"
)

func msg(from, to, seq uint64) wire.Message {
	return wire.Message{
		Type: wire.MessageType(seq%12 + 1), ClusterID: 1, From: from, To: to,
		Term: seq + 1, LogIndex: seq, Commit: seq + 2,
	}
}

// recorder collects delivered messages keyed by (from,to).
type recorder struct {
	byPair map[[2]uint64][]uint64 // seq order per direction
	total  int
}

func newRecorder() *recorder { return &recorder{byPair: make(map[[2]uint64][]uint64)} }

func (r *recorder) onMsg(msgs []wire.Message) {
	for _, m := range msgs {
		k := [2]uint64{m.From, m.To}
		r.byPair[k] = append(r.byPair[k], m.LogIndex)
		r.total++
	}
}

func TestMemThreeNodesExchange(t *testing.T) {
	before := runtime.NumGoroutine()
	n := New()
	recs := [4]*recorder{nil, newRecorder(), newRecorder(), newRecorder()}
	nodes := [4]*Node{}
	for id := uint64(1); id <= 3; id++ {
		nodes[id] = n.Node(1, id)
		if err := nodes[id].Start(recs[id].onMsg); err != nil {
			t.Fatalf("Start %d: %v", id, err)
		}
	}
	// each node sends 200 msgs to each of the other two; delivery must be
	// synchronous: the recipient's count already grew when Send returns.
	for from := uint64(1); from <= 3; from++ {
		for to := uint64(1); to <= 3; to++ {
			if from == to {
				continue
			}
			for seq := uint64(0); seq < 200; seq++ {
				want := recs[to].total + 1
				if err := nodes[from].Send(1, to, []wire.Message{msg(from, to, seq)}); err != nil {
					t.Fatalf("Send %d->%d seq %d: %v", from, to, seq, err)
				}
				if recs[to].total != want {
					t.Fatalf("Send %d->%d seq %d: not delivered synchronously (total=%d want %d)", from, to, seq, recs[to].total, want)
				}
			}
		}
	}
	for to := uint64(1); to <= 3; to++ {
		if recs[to].total != 400 {
			t.Fatalf("node %d received %d, want 400", to, recs[to].total)
		}
		for from := uint64(1); from <= 3; from++ {
			if from == to {
				continue
			}
			seqs := recs[to].byPair[[2]uint64{from, to}]
			if len(seqs) != 200 {
				t.Fatalf("pair %d->%d: %d msgs, want 200", from, to, len(seqs))
			}
			for i, s := range seqs {
				if s != uint64(i) {
					t.Fatalf("pair %d->%d out of order at %d: seq %d", from, to, i, s)
				}
			}
		}
	}
	for id := uint64(1); id <= 3; id++ {
		nodes[id].Stop()
	}
	if after := runtime.NumGoroutine(); after > before {
		t.Fatalf("goroutines grew: %d -> %d (mem must not spawn any)", before, after)
	}
}

func TestMemPartitionHeal(t *testing.T) {
	n := New()
	recs := [4]*recorder{nil, newRecorder(), newRecorder(), newRecorder()}
	nodes := [4]*Node{}
	for id := uint64(1); id <= 3; id++ {
		nodes[id] = n.Node(1, id)
		if err := nodes[id].Start(recs[id].onMsg); err != nil {
			t.Fatalf("Start: %v", err)
		}
	}
	n.Partition(1, 1, 2)
	n.Partition(1, 1, 2) // idempotent
	// cut pair: silent nil, nothing delivered, both directions
	if err := nodes[1].Send(1, 2, []wire.Message{msg(1, 2, 1)}); err != nil {
		t.Fatalf("partitioned 1->2 Send = %v, want nil", err)
	}
	if err := nodes[2].Send(1, 1, []wire.Message{msg(2, 1, 1)}); err != nil {
		t.Fatalf("partitioned 2->1 Send = %v, want nil", err)
	}
	if recs[1].total != 0 || recs[2].total != 0 {
		t.Fatalf("partitioned pair delivered: %d %d", recs[1].total, recs[2].total)
	}
	// 1<->3 unaffected
	if err := nodes[1].Send(1, 3, []wire.Message{msg(1, 3, 7)}); err != nil {
		t.Fatalf("1->3: %v", err)
	}
	if err := nodes[3].Send(1, 1, []wire.Message{msg(3, 1, 8)}); err != nil {
		t.Fatalf("3->1: %v", err)
	}
	if recs[3].total != 1 || recs[1].total != 1 {
		t.Fatalf("healthy pair lost msgs: %d %d", recs[1].total, recs[3].total)
	}
	n.Heal(1, 1, 2)
	n.Heal(1, 1, 2) // idempotent
	if err := nodes[1].Send(1, 2, []wire.Message{msg(1, 2, 2)}); err != nil {
		t.Fatalf("healed 1->2: %v", err)
	}
	if err := nodes[2].Send(1, 1, []wire.Message{msg(2, 1, 2)}); err != nil {
		t.Fatalf("healed 2->1: %v", err)
	}
	if recs[2].total != 1 || recs[1].total != 2 {
		t.Fatalf("after heal: node1=%d node2=%d, want 2/1", recs[1].total, recs[2].total)
	}
}

func TestMemLifecycle(t *testing.T) {
	n := New()
	a := n.Node(1, 1)
	m := []wire.Message{msg(1, 2, 1)}
	if err := a.Send(1, 2, m); !errors.Is(err, transport.ErrStopped) {
		t.Fatalf("Send before Start = %v, want ErrStopped", err)
	}
	if err := a.Send(1, 2, nil); err != nil {
		t.Fatalf("empty Send before Start = %v, want nil", err)
	}
	if err := a.Start(nil); err != nil {
		t.Fatalf("Start(nil): %v", err)
	}
	// implementation choice: second Start returns an error (not no-op),
	// mirroring TCP's "already started" style.
	if err := a.Start(nil); err == nil {
		t.Fatalf("second Start should return error")
	}
	// unregistered target
	if err := a.Send(1, 99, m); !errors.Is(err, transport.ErrUnreachable) {
		t.Fatalf("Send to unregistered = %v, want ErrUnreachable", err)
	}
	// registered but nil-onMsg target: no panic, delivered-and-dropped
	b := n.Node(1, 2)
	if err := b.Start(nil); err != nil {
		t.Fatalf("Start b: %v", err)
	}
	if err := a.Send(1, 2, m); err != nil {
		t.Fatalf("Send to nil-onMsg target = %v, want nil", err)
	}
	// stopped target -> ErrUnreachable
	b.Stop()
	b.Stop() // idempotent
	if err := a.Send(1, 2, m); !errors.Is(err, transport.ErrUnreachable) {
		t.Fatalf("Send to stopped target = %v, want ErrUnreachable", err)
	}
	// sender stopped -> ErrStopped
	a.Stop()
	a.Stop()
	if err := a.Send(1, 2, m); !errors.Is(err, transport.ErrStopped) {
		t.Fatalf("Send after sender Stop = %v, want ErrStopped", err)
	}
	if err := a.Send(1, 2, nil); err != nil {
		t.Fatalf("empty Send after Stop = %v, want nil", err)
	}

	// re-entrancy: onMsg sends back; must not recurse, all msgs delivered.
	n2 := New()
	x, y := n2.Node(1, 1), n2.Node(1, 2)
	var gotY, gotX []uint64
	var depth, maxDepth int
	if err := y.Start(func(msgs []wire.Message) {
		depth++
		if depth > maxDepth {
			maxDepth = depth
		}
		for _, mm := range msgs {
			gotY = append(gotY, mm.LogIndex)
			if mm.LogIndex < 3 { // echo the first three back
				if err := y.Send(1, 1, []wire.Message{msg(2, 1, mm.LogIndex+100)}); err != nil {
					t.Errorf("re-entrant Send: %v", err)
				}
			}
		}
		depth--
	}); err != nil {
		t.Fatalf("Start y: %v", err)
	}
	if err := x.Start(func(msgs []wire.Message) {
		for _, mm := range msgs {
			gotX = append(gotX, mm.LogIndex)
		}
	}); err != nil {
		t.Fatalf("Start x: %v", err)
	}
	for seq := uint64(0); seq < 5; seq++ {
		if err := x.Send(1, 2, []wire.Message{msg(1, 2, seq)}); err != nil {
			t.Fatalf("Send seq %d: %v", seq, err)
		}
	}
	if len(gotY) != 5 || len(gotX) != 3 {
		t.Fatalf("re-entrant delivery: gotY=%v gotX=%v, want 5/3", gotY, gotX)
	}
	if maxDepth != 1 {
		t.Fatalf("onMsg recursed: max depth %d, want 1", maxDepth)
	}
	for i, s := range gotY {
		if s != uint64(i) {
			t.Fatalf("gotY out of order: %v", gotY)
		}
	}
	for i, want := range []uint64{100, 101, 102} {
		if gotX[i] != want {
			t.Fatalf("gotX = %v, want [100 101 102]", gotX)
		}
	}
}

func TestMemDropRateSeed(t *testing.T) {
	run := func(seed int64, rate float64, n int) []bool {
		net := New()
		net.SetSeed(seed)
		net.DropRate(rate)
		s, r := net.Node(1, 1), net.Node(1, 2)
		var got []bool
		seen := 0
		if err := r.Start(func(msgs []wire.Message) { seen += len(msgs) }); err != nil {
			t.Fatalf("Start: %v", err)
		}
		if err := s.Start(nil); err != nil {
			t.Fatalf("Start: %v", err)
		}
		for i := 0; i < n; i++ {
			before := seen
			if err := s.Send(1, 2, []wire.Message{msg(1, 2, uint64(i))}); err != nil {
				t.Fatalf("Send: %v", err)
			}
			got = append(got, seen > before)
		}
		return got
	}
	all := run(1, 1, 50)
	for i, ok := range all {
		if ok {
			t.Fatalf("DropRate(1): msg %d delivered", i)
		}
	}
	none := run(1, 0, 50)
	for i, ok := range none {
		if !ok {
			t.Fatalf("DropRate(0): msg %d dropped", i)
		}
	}
	a, b := run(42, 0.5, 200), run(42, 0.5, 200)
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("same seed diverged at %d", i)
		}
	}
	dropped := 0
	for _, ok := range a {
		if !ok {
			dropped++
		}
	}
	if dropped == 0 || dropped == len(a) {
		t.Fatalf("DropRate(0.5) degenerate: %d/%d dropped", dropped, len(a))
	}
	// out-of-range clamp: -1 -> 0 (all delivered), 2 -> 1 (all dropped)
	for i, ok := range run(7, -1, 20) {
		if !ok {
			t.Fatalf("DropRate(-1) clamped to 0: msg %d dropped", i)
		}
	}
	for i, ok := range run(7, 2, 20) {
		if ok {
			t.Fatalf("DropRate(2) clamped to 1: msg %d delivered", i)
		}
	}
}
