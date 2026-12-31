package mem

import (
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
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

	// FIFO under re-entrant backlog (T-19R P2-1 M2): the exchange above never
	// queues more than one batch, so FIFO vs LIFO is indistinguishable there.
	// Here b's callback enqueues a self-delivery and two batches for c while
	// the outer drain is running: queue depth > 1 per target, order must hold.
	n2 := New()
	a2, b2, c2 := n2.Node(1, 1), n2.Node(1, 2), n2.Node(1, 3)
	var gotB, gotC []uint64
	if err := b2.Start(func(msgs []wire.Message) {
		for _, m := range msgs {
			gotB = append(gotB, m.LogIndex)
			if m.LogIndex == 0 {
				if err := b2.Send(1, 2, []wire.Message{msg(2, 2, 1)}); err != nil {
					t.Errorf("re-entrant self Send: %v", err)
				}
				if err := b2.Send(1, 3, []wire.Message{msg(2, 3, 10)}); err != nil {
					t.Errorf("re-entrant Send c10: %v", err)
				}
				if err := b2.Send(1, 3, []wire.Message{msg(2, 3, 11)}); err != nil {
					t.Errorf("re-entrant Send c11: %v", err)
				}
			}
		}
	}); err != nil {
		t.Fatalf("Start b2: %v", err)
	}
	if err := c2.Start(func(msgs []wire.Message) {
		for _, m := range msgs {
			gotC = append(gotC, m.LogIndex)
		}
	}); err != nil {
		t.Fatalf("Start c2: %v", err)
	}
	if err := a2.Start(nil); err != nil {
		t.Fatalf("Start a2: %v", err)
	}
	if err := a2.Send(1, 2, []wire.Message{msg(1, 2, 0)}); err != nil {
		t.Fatalf("Send a2: %v", err)
	}
	if len(gotB) != 2 || gotB[0] != 0 || gotB[1] != 1 {
		t.Fatalf("backlog FIFO to self: gotB=%v, want [0 1]", gotB)
	}
	if len(gotC) != 2 || gotC[0] != 10 || gotC[1] != 11 {
		t.Fatalf("backlog FIFO to third node: gotC=%v, want [10 11]", gotC)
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

// TestMemConcurrentSendNoLoss pins the P1-1 atomicity contract: once every
// concurrent Send has returned nil, every batch must be delivered — the
// empty-check and the draining=false clear must happen in one lock section,
// or a tail-window enqueue is orphaned (T-19R P1-1). 32 senders × 1000 rounds,
// barrier-synchronized per round; after each round's barrier the delivered
// count must equal the previous count + 8 (each Send returned nil).
func TestMemConcurrentSendNoLoss(t *testing.T) {
	// 32 senders × 1000 rounds: on the pre-fix implementation a single
	// no-race -count=1 run fails 30/30 trials (T-24 red-form requirement);
	// the collector id is far outside the sender range to avoid collisions.
	const senders, rounds = 32, 1000
	n := New()
	col := n.Node(1, 1000000)
	var mu sync.Mutex
	got := make(map[uint64]int)
	total := 0
	if err := col.Start(func(msgs []wire.Message) {
		mu.Lock()
		for _, m := range msgs {
			got[m.LogIndex]++
			total++
		}
		mu.Unlock()
	}); err != nil {
		t.Fatalf("Start collector: %v", err)
	}
	ss := make([]*Node, senders)
	for i := range ss {
		ss[i] = n.Node(1, uint64(i+1))
		if err := ss[i].Start(nil); err != nil {
			t.Fatalf("Start sender %d: %v", i, err)
		}
	}
	for round := 0; round < rounds; round++ {
		mu.Lock()
		before := total
		mu.Unlock()
		gate := make(chan struct{})
		var wg sync.WaitGroup
		for i := 0; i < senders; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-gate
				seq := uint64(round*senders + i)
				if err := ss[i].Send(1, 1000000, []wire.Message{msg(uint64(i+1), 1000000, seq)}); err != nil {
					t.Errorf("round %d sender %d: Send: %v", round, i, err)
				}
			}(i)
		}
		close(gate) // barrier: all 8 Send at once
		wg.Wait()   // every Send returned nil ⇒ every batch delivered
		mu.Lock()
		if total != before+senders {
			mu.Unlock()
			t.Fatalf("round %d: all Sends returned nil but delivered %d, want %d (orphaned batch)", round, total-before, senders)
		}
		mu.Unlock()
	}
	mu.Lock()
	defer mu.Unlock()
	for seq, c := range got {
		if c != 1 {
			t.Fatalf("seq %d delivered %d times, want exactly 1", seq, c)
		}
	}
	if len(got) != senders*rounds {
		t.Fatalf("distinct seqs %d, want %d", len(got), senders*rounds)
	}
}

// TestMemReentrantNoRecursion kills the "remove re-entrancy guard" mutant:
// a per-node depth counter cannot see recursion across nodes (T-19R P2-1 M1
// survived because y's echo never re-entered y). Here the active-callback
// counter spans ALL nodes: with the trampoline it never exceeds 1; with
// recursive drain x.onMsg runs inside y.onMsg and it hits 2.
func TestMemReentrantNoRecursion(t *testing.T) {
	n := New()
	x, y := n.Node(1, 1), n.Node(1, 2)
	var active, maxActive int
	var events []string
	enter := func() {
		active++
		if active > maxActive {
			maxActive = active
		}
	}
	if err := y.Start(func(msgs []wire.Message) {
		enter()
		defer func() { active-- }()
		for _, m := range msgs {
			events = append(events, fmt.Sprintf("y%d", m.LogIndex))
			if err := y.Send(1, 1, []wire.Message{msg(2, 1, m.LogIndex+100)}); err != nil {
				t.Errorf("re-entrant Send: %v", err)
			}
		}
	}); err != nil {
		t.Fatalf("Start y: %v", err)
	}
	if err := x.Start(func(msgs []wire.Message) {
		enter()
		defer func() { active-- }()
		for _, m := range msgs {
			events = append(events, fmt.Sprintf("x%d", m.LogIndex))
		}
	}); err != nil {
		t.Fatalf("Start x: %v", err)
	}
	for seq := uint64(0); seq < 3; seq++ {
		if err := x.Send(1, 2, []wire.Message{msg(1, 2, seq)}); err != nil {
			t.Fatalf("Send %d: %v", seq, err)
		}
	}
	if maxActive != 1 {
		t.Fatalf("onMsg nested across nodes: max active %d, want 1 (trampoline must not recurse)", maxActive)
	}
	// each echo is delivered only after the echoing callback returned
	want := []string{"y0", "x100", "y1", "x101", "y2", "x102"}
	if len(events) != len(want) {
		t.Fatalf("events %v, want %v", events, want)
	}
	for i := range want {
		if events[i] != want[i] {
			t.Fatalf("event %d = %s, want %s (full: %v)", i, events[i], want[i], events)
		}
	}
}

// TestMemStopClearsInbox pins the FIRST line of defense (T-19R P3-1): Stop
// must remove the stopped node's pending inbox entries from the network
// queue itself, not rely on the drain-side stopped check. White-box: the
// queue is inspected inside the re-entrant callback, right after c.Stop(),
// while c's batches are still queued.
func TestMemStopClearsInbox(t *testing.T) {
	n := New()
	a, b, c, d := n.Node(1, 1), n.Node(1, 2), n.Node(1, 3), n.Node(1, 4)
	var gotC, gotD []uint64
	if err := c.Start(func(msgs []wire.Message) {
		for _, m := range msgs {
			gotC = append(gotC, m.LogIndex)
		}
	}); err != nil {
		t.Fatalf("Start c: %v", err)
	}
	if err := d.Start(func(msgs []wire.Message) {
		for _, m := range msgs {
			gotD = append(gotD, m.LogIndex)
		}
	}); err != nil {
		t.Fatalf("Start d: %v", err)
	}
	if err := b.Start(func(msgs []wire.Message) {
		// re-entrant backlog: c has two queued batches, d one
		if err := b.Send(1, 3, []wire.Message{msg(2, 3, 1)}); err != nil {
			t.Errorf("Send c1: %v", err)
		}
		if err := b.Send(1, 3, []wire.Message{msg(2, 3, 2)}); err != nil {
			t.Errorf("Send c2: %v", err)
		}
		if err := b.Send(1, 4, []wire.Message{msg(2, 4, 3)}); err != nil {
			t.Errorf("Send d: %v", err)
		}
		c.Stop() // c's inbox is still queued in the outer drain
		n.mu.Lock()
		for _, dv := range n.queue {
			if dv.target == c {
				n.mu.Unlock()
				t.Fatalf("Stop left a pending delivery for the stopped node in the queue")
			}
		}
		n.mu.Unlock()
	}); err != nil {
		t.Fatalf("Start b: %v", err)
	}
	if err := a.Start(nil); err != nil {
		t.Fatalf("Start a: %v", err)
	}
	if err := a.Send(1, 2, []wire.Message{msg(1, 2, 0)}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if len(gotC) != 0 {
		t.Fatalf("stopped node received %v, want nothing", gotC)
	}
	if len(gotD) != 1 || gotD[0] != 3 {
		t.Fatalf("healthy node got %v, want [3]", gotD)
	}
	n.mu.Lock()
	ql := len(n.queue)
	n.mu.Unlock()
	if ql != 0 {
		t.Fatalf("queue not drained: %d entries left", ql)
	}
}

// TestMemDrainReturnNoConcurrentOnMsg pins the defer-window fix (T-24):
// after drain's empty-check clears draining and unlocks, the returning
// drainer must NOT clear draining again — a second Send may already own the
// flag, and clobbering it lets a third Send start a concurrent drain
// (same-node onMsg concurrency, breaking the trampoline's serial promise).
// Deterministic via testHookDrainReturn: no sleeps, pure channel handoffs.
func TestMemDrainReturnNoConcurrentOnMsg(t *testing.T) {
	n := New()
	a, b, c, col := n.Node(1, 1), n.Node(1, 2), n.Node(1, 3), n.Node(1, 9)
	var active, maxActive, delivered atomic.Int32
	if err := col.Start(func(msgs []wire.Message) {
		cur := active.Add(1)
		for {
			old := maxActive.Load()
			if cur <= old || maxActive.CompareAndSwap(old, cur) {
				break
			}
		}
		delivered.Add(int32(len(msgs)))
		if msgs[0].LogIndex == 2 {
			entered2 <- struct{}{}
			<-releaseB // hold B inside onMsg while A returns and C sends
		}
		active.Add(-1)
	}); err != nil {
		t.Fatalf("Start col: %v", err)
	}
	for _, s := range []*Node{a, b, c} {
		if err := s.Start(nil); err != nil {
			t.Fatalf("Start sender: %v", err)
		}
	}
	hookReached := make(chan struct{})
	releaseA := make(chan struct{})
	entered2 = make(chan struct{})
	releaseB = make(chan struct{})
	aDone := make(chan struct{})
	var hookOnce bool
	testHookDrainReturn = func() {
		if !hookOnce { // suspend only A's first drain return
			hookOnce = true
			close(hookReached)
			<-releaseA
		}
	}
	defer func() { testHookDrainReturn = nil }()

	// A: Send msg1; its drain delivers, sees empty, clears draining,
	// unlocks, then hangs in the hook BEFORE returning.
	go func() {
		defer close(aDone)
		if err := a.Send(1, 9, []wire.Message{msg(1, 9, 1)}); err != nil {
			t.Errorf("A Send: %v", err)
		}
	}()
	<-hookReached
	// B: Send msg2 in A's post-unlock window. B must see draining==false,
	// take ownership and block inside onMsg.
	bDone := make(chan struct{})
	go func() {
		defer close(bDone)
		if err := b.Send(1, 9, []wire.Message{msg(2, 9, 2)}); err != nil {
			t.Errorf("B Send: %v", err)
		}
	}()
	<-entered2
	// Let A finish returning. Buggy defer clears B's draining flag here.
	close(releaseA)
	<-aDone
	// C: Send msg3. With the flag clobbered, C starts a SECOND drain and
	// runs onMsg concurrently with B (maxActive hits 2 before C.Send even
	// returns). With the fix, C only enqueues.
	if err := c.Send(1, 9, []wire.Message{msg(3, 9, 3)}); err != nil {
		t.Fatalf("C Send: %v", err)
	}
	if maxActive.Load() > 1 {
		close(releaseB)
		<-bDone
		t.Fatalf("onMsg ran CONCURRENTLY for same node: maxActive=%d (returning drain clobbered draining)", maxActive.Load())
	}
	close(releaseB)
	<-bDone
	if got := delivered.Load(); got != 3 {
		t.Fatalf("delivered %d, want 3", got)
	}
	if maxActive.Load() != 1 {
		t.Fatalf("maxActive=%d, want 1", maxActive.Load())
	}
}

// entered2/releaseB hand off between the collector callback and the test
// body in TestMemDrainReturnNoConcurrentOnMsg (package-level so the closure
// installed via Start can see them; only that test uses them).
var entered2, releaseB chan struct{}

// TestMemPanicKeepsNetworkUsable pins the panic-path cleanup: an onMsg panic
// propagates to the Send caller (no recover), and the network stays usable —
// draining must be cleared so the next Send delivers synchronously.
func TestMemPanicKeepsNetworkUsable(t *testing.T) {
	n := New()
	s, r := n.Node(1, 1), n.Node(1, 2)
	var got []uint64
	boom := true
	if err := r.Start(func(msgs []wire.Message) {
		if boom {
			panic("onMsg boom")
		}
		for _, m := range msgs {
			got = append(got, m.LogIndex)
		}
	}); err != nil {
		t.Fatalf("Start r: %v", err)
	}
	if err := s.Start(nil); err != nil {
		t.Fatalf("Start s: %v", err)
	}
	func() {
		defer func() {
			if rec := recover(); rec == nil {
				t.Fatalf("onMsg panic did not propagate to Send caller")
			}
		}()
		_ = s.Send(1, 2, []wire.Message{msg(1, 2, 1)})
	}()
	boom = false
	if err := s.Send(1, 2, []wire.Message{msg(1, 2, 2)}); err != nil {
		t.Fatalf("Send after panic: %v", err)
	}
	if len(got) != 1 || got[0] != 2 {
		t.Fatalf("network unusable after panic: got %v, want [2] (draining stuck?)", got)
	}
}
