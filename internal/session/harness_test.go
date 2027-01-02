package session

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/tt67wq/skiff/internal/group"
	"github.com/tt67wq/skiff/internal/raft"
	"github.com/tt67wq/skiff/internal/transport/mem"
	"github.com/tt67wq/skiff/internal/wire"
)

// ---- deterministic test SM: sorted serialization, idempotent set ----

type testSM struct {
	mu     sync.Mutex
	vals   map[string]string
	calls  int // Update invocations (dedup assertions)
	closed bool
}

func newSM() *testSM { return &testSM{vals: make(map[string]string)} }

func (s *testSM) Update(cmd []byte) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	k, v, ok := bytes.Cut(cmd, []byte("="))
	if !ok {
		return nil, nil
	}
	s.vals[string(k)] = string(v)
	return string(v), nil
}

func (s *testSM) Lookup(cmd []byte) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.vals[string(cmd)], nil
}

func (s *testSM) SaveSnapshot(w io.Writer) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := make([]string, 0, len(s.vals))
	for k := range s.vals {
		keys = append(keys, k)
	}
	sort.Strings(keys) // deterministic byte output (S9)
	var buf bytes.Buffer
	binary.Write(&buf, binary.LittleEndian, uint64(len(keys)))
	for _, k := range keys {
		v := s.vals[k]
		binary.Write(&buf, binary.LittleEndian, uint64(len(k)))
		buf.WriteString(k)
		binary.Write(&buf, binary.LittleEndian, uint64(len(v)))
		buf.WriteString(v)
	}
	_, err := w.Write(buf.Bytes())
	return err
}

func (s *testSM) RecoverFromSnapshot(r io.Reader) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	rd := bytes.NewReader(data)
	var n uint64
	if err := binary.Read(rd, binary.LittleEndian, &n); err != nil {
		return err
	}
	s.vals = make(map[string]string)
	for i := uint64(0); i < n; i++ {
		var ln uint64
		binary.Read(rd, binary.LittleEndian, &ln)
		k := make([]byte, ln)
		io.ReadFull(rd, k)
		binary.Read(rd, binary.LittleEndian, &ln)
		v := make([]byte, ln)
		io.ReadFull(rd, v)
		s.vals[string(k)] = string(v)
	}
	return nil
}

func (s *testSM) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return nil
}

func (s *testSM) get(k string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.vals[k]
}

func (s *testSM) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// ---- mem-network group harness (bounded loops, no real-time waits) ----

type testNode struct {
	g     *group.Group
	sm    *testSM
	mach  *Machine
	ticks chan struct{}
	node  *mem.Node
	dir   string
}

func rcfg(id uint64) raft.Config {
	return raft.Config{ID: id, ElectionTick: 10, HeartbeatTick: 1,
		SnapshotCount: 10000, SnapshotCatchUpEntries: 5000}
}

func startNode(t *testing.T, net *mem.Network, id uint64, peers map[uint64]string, sm *testSM) *testNode {
	t.Helper()
	if sm == nil {
		sm = newSM()
	}
	ticks := make(chan struct{}, 1)
	node := net.Node(1, id)
	mach := Wrap(sm)
	g, err := group.New(group.Config{
		ClusterID: 1, NodeID: id, Dir: t.TempDir(), Peers: peers,
		Raft: rcfg(id), SM: mach, Transport: node, Ticks: ticks, Salt: 42,
	})
	if err != nil {
		t.Fatalf("group.New: %v", err)
	}
	relay := make(chan []wire.Message, 4096)
	go func() {
		for msgs := range relay {
			g.Deliver(msgs)
		}
	}()
	if err := node.Start(func(msgs []wire.Message) {
		cp := make([]wire.Message, len(msgs))
		copy(cp, msgs)
		relay <- cp
	}); err != nil {
		t.Fatalf("mem Start: %v", err)
	}
	if err := g.Start(); err != nil {
		t.Fatalf("group Start: %v", err)
	}
	return &testNode{g: g, sm: sm, mach: mach, ticks: ticks, node: node}
}

func single(t *testing.T, sm *testSM) *testNode {
	t.Helper()
	return startNode(t, mem.New(), 1, map[uint64]string{1: "n1"}, sm)
}

func cluster3(t *testing.T) []*testNode {
	t.Helper()
	ns, _ := cluster3WithNet(t)
	return ns
}

func cluster3WithNet(t *testing.T) ([]*testNode, *mem.Network) {
	t.Helper()
	net := mem.New()
	peers := map[uint64]string{1: "n1", 2: "n2", 3: "n3"}
	ns := make([]*testNode, 3)
	for i := uint64(1); i <= 3; i++ {
		ns[i-1] = startNode(t, net, i, peers, nil)
	}
	return ns, net
}

// tickSure feeds one tick with a bounded wait: if the loop is stalled
// (e.g. a red-phase stub fails the group), give up instead of hanging.
func (n *testNode) tickSure() {
	timer := time.NewTimer(50 * time.Millisecond)
	defer timer.Stop()
	select {
	case n.ticks <- struct{}{}:
	case <-timer.C:
	}
}

func tickAll(ns []*testNode, rounds int) {
	for i := 0; i < rounds; i++ {
		for _, n := range ns {
			n.tickSure()
		}
	}
}

// driveUntil ticks all nodes until cond or a bounded round budget.
func driveUntil(t *testing.T, ns []*testNode, what string, cond func() bool) {
	t.Helper()
	for i := 0; i < 20000; i++ {
		if cond() {
			return
		}
		tickAll(ns, 1)
	}
	t.Fatalf("driveUntil(%s): budget exhausted", what)
}

func waitLeader(t *testing.T, ns []*testNode) *testNode {
	t.Helper()
	// break election-timer symmetry deterministically: tick node 1 more
	for i := 0; i < 30; i++ {
		ns[0].tickSure()
	}
	var lead *testNode
	driveUntil(t, ns, "leader", func() bool {
		for _, n := range ns {
			if n.g.Status().Role == raft.Leader {
				lead = n
				return true
			}
		}
		return false
	})
	return lead
}

func proposeWait(t *testing.T, n *testNode, ns []*testNode, cmd string) uint64 {
	t.Helper()
	idx, err := n.g.Propose([]byte(cmd))
	if err != nil {
		t.Fatalf("Propose(%s): %v", cmd, err)
	}
	awaitApplied(t, n, ns, idx)
	return idx
}

// awaitApplied ticks in the test goroutine while a helper goroutine runs
// ProposeAndWait/AwaitApplied; bounded rounds, Fatal with state.
func awaitApplied(t *testing.T, n *testNode, ns []*testNode, idx uint64) {
	t.Helper()
	driveUntil(t, ns, "applied", func() bool {
		st := n.g.Status()
		return st.Applied >= idx || st.Failed != nil
	})
	if st := n.g.Status(); st.Failed != nil {
		t.Fatalf("group failed: %v", st.Failed)
	}
}

// waitProposeAndWait runs ProposeAndWait in a goroutine (it blocks on the
// loop) while the test goroutine keeps ticking; returns (val, err).
func waitProposeAndWait(t *testing.T, n *testNode, ns []*testNode, cmd []byte) (any, error) {
	t.Helper()
	type res struct {
		v   any
		err error
	}
	done := make(chan res, 1)
	go func() {
		v, err := n.g.ProposeAndWait(ctxBG(), cmd)
		done <- res{v, err}
	}()
	for i := 0; i < 20000; i++ {
		select {
		case r := <-done:
			return r.v, r.err
		default:
		}
		tickAll(ns, 1)
		if st := n.g.Status(); st.Failed != nil {
			t.Fatalf("group failed while waiting propose: %v", st.Failed)
		}
	}
	t.Fatalf("waitProposeAndWait(%q): budget exhausted st=%+v", cmd, n.g.Status())
	return nil, nil
}

func ctxBG() context.Context { return context.Background() }

func uvarintOf(v uint64) []byte { return binary.AppendUvarint(nil, v) }

func runtimeStack(buf []byte) int { return runtime.Stack(buf, false) }

// strictSM rejects trailing bytes after its own blob (real SMs on the
// group recover path get the raw stream, §3.3).
type strictSM struct{ *testSM }

func (s *strictSM) RecoverFromSnapshot(r io.Reader) error {
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	rd := bytes.NewReader(data)
	if err := s.testSM.RecoverFromSnapshot(rd); err != nil {
		return err
	}
	if rd.Len() != 0 {
		return io.ErrUnexpectedEOF
	}
	return nil
}

// shortSM consumes fewer bytes than written, leaving a tail for the
// Machine-side EOF probe.
type shortSM struct{ *testSM }

func (s *shortSM) RecoverFromSnapshot(r io.Reader) error {
	var one [1]byte
	_, err := r.Read(one[:])
	return err
}

// fixedSM has a constant-size snapshot blob (8-byte count), so appending
// a tail keeps it recoverable and the tail reaches the strict check.
type fixedSM struct{ *testSM }

func (s *fixedSM) SaveSnapshot(w io.Writer) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], uint64(len(s.vals)))
	_, err := w.Write(b[:])
	return err
}

func (s *fixedSM) RecoverFromSnapshot(r io.Reader) error {
	var b [8]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return err
	}
	return nil // fixed-size blob: anything after is trailing
}

// pauseSM gates Lookup so a read can be parked deterministically.
// entered fires once when the gated Lookup is actually entered.
type pauseSM struct {
	*testSM
	gate    chan struct{}
	entered chan struct{}
	once    sync.Once
}

func (s *pauseSM) Lookup(cmd []byte) (any, error) {
	if s.gate != nil && string(cmd) == "lk" {
		s.once.Do(func() { close(s.entered) })
		<-s.gate
	}
	return s.testSM.Lookup(cmd)
}

// startGated starts a single-node group whose Machine wraps ps (Lookup
// gated); n.sm still points at the embedded testSM.
func startGated(t *testing.T, ps *pauseSM) *testNode {
	t.Helper()
	ticks := make(chan struct{}, 1)
	net := mem.New()
	node := net.Node(1, 1)
	mach := Wrap(ps)
	g, err := group.New(group.Config{
		ClusterID: 1, NodeID: 1, Dir: t.TempDir(), Peers: map[uint64]string{1: "n1"},
		Raft: rcfg(1), SM: mach, Transport: node, Ticks: ticks, Salt: 42,
	})
	if err != nil {
		t.Fatalf("group.New: %v", err)
	}
	relay := make(chan []wire.Message, 4096)
	go func() {
		for msgs := range relay {
			g.Deliver(msgs)
		}
	}()
	if err := node.Start(func(msgs []wire.Message) {
		cp := make([]wire.Message, len(msgs))
		copy(cp, msgs)
		relay <- cp
	}); err != nil {
		t.Fatalf("mem Start: %v", err)
	}
	if err := g.Start(); err != nil {
		t.Fatalf("group Start: %v", err)
	}
	return &testNode{g: g, sm: ps.testSM, mach: mach, ticks: ticks, node: node}
}
