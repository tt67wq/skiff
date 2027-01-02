package group

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/tt67wq/skiff/internal/meta"
	"github.com/tt67wq/skiff/internal/raft"
	"github.com/tt67wq/skiff/internal/snapshot"
	"github.com/tt67wq/skiff/internal/storage"
	"github.com/tt67wq/skiff/internal/transport/mem"
	"github.com/tt67wq/skiff/internal/wal"
	"github.com/tt67wq/skiff/internal/wire"
)

// ---- test SM: idempotent set semantics ----

type testSM struct {
	mu            sync.Mutex
	vals          map[string]string
	calls         int
	failUpd       bool
	failSave      bool
	failRec       bool
	events        *[]string     // optional shared recorder
	parkLookup    chan struct{} // non-nil: Lookup blocks until closed
	lookupEntered chan struct{} // closed when Lookup parks
}

func newSM() *testSM { return &testSM{vals: make(map[string]string)} }

func (s *testSM) Update(cmd []byte) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failUpd {
		return nil, errors.New("sm: update injected")
	}
	s.calls++
	if s.events != nil {
		*s.events = append(*s.events, "update")
	}
	k, v, ok := bytes.Cut(cmd, []byte("="))
	if !ok {
		return nil, fmt.Errorf("sm: bad cmd %q", cmd)
	}
	s.vals[string(k)] = string(v) // idempotent: set, not append
	return string(v), nil
}

func (s *testSM) Lookup(cmd []byte) (any, error) {
	s.mu.Lock()
	park := s.parkLookup
	entered := s.lookupEntered
	s.parkLookup = nil
	s.lookupEntered = nil
	s.mu.Unlock()
	if park != nil {
		if entered != nil {
			close(entered)
		}
		<-park
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.vals[string(cmd)], nil
}

func (s *testSM) SaveSnapshot(w io.Writer) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failSave {
		return errors.New("sm: save injected")
	}
	if s.events != nil {
		*s.events = append(*s.events, "smsave")
	}
	var buf bytes.Buffer
	binary.Write(&buf, binary.LittleEndian, uint64(len(s.vals)))
	for k, v := range s.vals {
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
	if s.failRec {
		return errors.New("sm: recover injected")
	}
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

func (s *testSM) Close() error { return nil }

func (s *testSM) get(k string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.vals[k]
}

func (s *testSM) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.vals)
}

// ---- fake sender ----

type fakeSender struct {
	mu      sync.Mutex
	batches [][]wire.Message
	events  *[]string
}

func (f *fakeSender) Send(clusterID, to uint64, msgs []wire.Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.events != nil {
		*f.events = append(*f.events, "send")
	}
	cp := make([]wire.Message, len(msgs))
	copy(cp, msgs)
	f.batches = append(f.batches, cp)
	return nil
}

func (f *fakeSender) all() [][]wire.Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([][]wire.Message, len(f.batches))
	copy(out, f.batches)
	return out
}

// ---- mem network harness ----

type testNode struct {
	g      *Group
	sm     *testSM
	ticks  chan struct{}
	node   *mem.Node
	dir    string
	pause  chan struct{}
	resume chan struct{}
}

func raftCfg(id uint64) raft.Config {
	return raft.Config{
		ID: id, ElectionTick: 10, HeartbeatTick: 1,
		SnapshotCount: 10000, SnapshotCatchUpEntries: 5000,
	}
}

func startMemNode(t *testing.T, net *mem.Network, id uint64, peers map[uint64]string, dir string, rc raft.Config, sm StateMachine) *testNode {
	t.Helper()
	if sm == nil {
		sm = newSM()
	} else if ts, ok := sm.(*testSM); ok && ts == nil {
		sm = newSM()
	}
	ticks := make(chan struct{}, 1)
	node := net.Node(1, id)
	g, err := New(Config{
		ClusterID: 1, NodeID: id, Dir: dir, Peers: peers,
		Raft: rc, SM: sm, Transport: node, Ticks: ticks, Salt: 42,
		WalSegmentSize: 64,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	// per-node relay (D-L4-12 shape): onMsg never blocks the mem
	// trampoline; pausing the relay buffers instead of dropping
	relay := make(chan []wire.Message, 4096)
	pause := make(chan struct{})
	resume := make(chan struct{})
	go func() {
		paused := false
		for {
			if paused {
				<-resume
				paused = false
			}
			select {
			case <-pause:
				paused = true
				continue
			case msgs, ok := <-relay:
				if !ok {
					return
				}
				g.Deliver(msgs)
			}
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
	ts, _ := sm.(*testSM)
	if gs, ok := sm.(*gatedSM); ok {
		ts = gs.testSM
	}
	if as, ok := sm.(*asyncSM); ok {
		ts = as.testSM
	}
	return &testNode{g: g, sm: ts, ticks: ticks, node: node, dir: dir,
		pause: pause, resume: resume}
}

func (n *testNode) tick(times int) {
	for i := 0; i < times; i++ {
		select {
		case n.ticks <- struct{}{}:
		default: // full: drop like L6 would
		}
	}
}

// tickSure delivers a tick with GUARANTEED consumption (blocking send):
// test driver semantics — under load the cap-1 channel would drop ticks
// and commit would never finalize.
func (n *testNode) tickSure() {
	select {
	case n.ticks <- struct{}{}:
	case <-n.g.done:
	}
}

// tickAll drives every node one tick, waiting between rounds so the
// synchronous mem trampoline settles.
func tickAll(nodes []*testNode, rounds int) {
	for i := 0; i < rounds; i++ {
		for _, n := range nodes {
			if n == nil {
				continue
			}
			n.tick(1)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// primeElection ticks the LAST node alone past its election deadline so
// its lease check passes when a peer's PreVote arrives. L3's stepPreVote
// requires the RECEIVER's timer to be expired; ticking all nodes in
// lockstep keeps every receiver's timer fresh at every PreVote arrival
// (2-node livelock: both campaign, both reject, both rebase together).
// Priming one node breaks the symmetry deterministically.
func primeElection(nodes []*testNode) {
	var last *testNode
	for _, n := range nodes {
		if n != nil {
			last = n
		}
	}
	if last == nil {
		return
	}
	for j := 0; j < 25; j++ {
		last.ticks <- struct{}{}
		time.Sleep(time.Millisecond)
	}
	// drive the OTHER nodes (not the primed one) until a leader emerges:
	// the primed node's lease is expired, so it grants their PreVotes;
	// its own campaign was denied back to Follower with a fresh deadline.
	var others []*testNode
	for _, n := range nodes {
		if n != nil && n != last {
			others = append(others, n)
		}
	}
	if len(others) == 0 {
		return // single node: its own ticks elect it
	}
	deadline := time.Now().Add(15 * time.Second)
	rounds := 0
	for time.Now().Before(deadline) {
		for _, n := range nodes {
			if n == nil {
				continue
			}
			if n.g.Status().Role == raft.Leader {
				return
			}
		}
		for _, n := range others {
			n.tickSure()
			time.Sleep(time.Millisecond)
		}
		rounds++
	}
	// no leader yet: not fatal here — waitLeader keeps driving with its
	// own budget; this only primes the symmetry break
	_ = rounds
}

func waitLeader(t *testing.T, nodes []*testNode, budget int) *testNode {
	t.Helper()
	primeElection(nodes)
	// wall-clock budget (P2-2): the old round-count budget starved under
	// load because tickAll DROPS ticks when the cap-1 channel is full.
	// tickSure blocks until consumed; 15s absorbs scheduler jitter.
	deadline := time.Now().Add(15 * time.Second)
	rounds := 0
	for time.Now().Before(deadline) {
		for _, n := range nodes {
			if n == nil {
				continue
			}
			if n.g.Status().Role == raft.Leader {
				return n
			}
		}
		for _, n := range nodes {
			if n != nil {
				n.tickSure()
			}
		}
		rounds++
		time.Sleep(2 * time.Millisecond)
	}
	var roles []string
	for _, n := range nodes {
		if n != nil {
			st := n.g.Status()
			roles = append(roles, fmt.Sprintf("n%d role=%d term=%d", st.NodeID, st.Role, st.Term))
		}
	}
	t.Fatalf("no leader within budget: rounds=%d (budget hint %d), %v", rounds, budget, roles)
	return nil
}

func proposeWait(t *testing.T, n *testNode, nodes []*testNode, cmd string) uint64 {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		idx, err := n.g.Propose([]byte(cmd))
		if err == nil {
			// commit finalizes on a subsequent leader tick / follower ack
			// (L3 semantics); drive ticks while awaiting
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- n.g.AwaitApplied(ctx, idx) }()
			deadline := time.Now().Add(3 * time.Second)
			var aerr error
		await:
			for {
				select {
				case aerr = <-done:
					break await
				default:
				}
				if time.Now().After(deadline) {
					cancel()
					t.Fatalf("AwaitApplied(%d): timeout", idx)
				}
				for _, tn := range nodes {
					if tn != nil {
						tn.tickSure()
					}
				}
				time.Sleep(2 * time.Millisecond)
			}
			cancel()
			if aerr != nil {
				t.Fatalf("AwaitApplied(%d): %v", idx, aerr)
			}
			return idx
		}
		var nl ErrNotLeader
		if !errors.As(err, &nl) {
			t.Fatalf("Propose: %v", err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("Propose never accepted: %v", err)
		}
		tickAll(nodes, 1)
	}
}

// ---- recording stores (embed real, count + record order) ----

type recLog struct {
	*wal.Log
	mu         sync.Mutex
	syncs      int
	events     *[]string
	failAppend bool
	failSync   bool
}

func (r *recLog) Append(es []storage.Entry) error {
	if r.failAppend {
		return errors.New("log: append injected")
	}
	return r.Log.Append(es)
}

func (r *recLog) Sync() error {
	r.mu.Lock()
	r.syncs++
	if r.events != nil {
		*r.events = append(*r.events, "sync")
	}
	r.mu.Unlock()
	if r.failSync {
		return errors.New("log: sync injected")
	}
	return r.Log.Sync()
}

func (r *recLog) Reset(i, tm uint64) error {
	if r.events != nil {
		*r.events = append(*r.events, "logreset")
	}
	return r.Log.Reset(i, tm)
}

func (r *recLog) syncCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.syncs
}

type recMeta struct {
	*meta.Store
	mu       sync.Mutex
	saves    int
	events   *[]string
	failSave bool
}

func (r *recMeta) Save(hs storage.HardState) error {
	r.mu.Lock()
	r.saves++
	if r.events != nil {
		*r.events = append(*r.events, "metasave")
	}
	r.mu.Unlock()
	if r.failSave {
		return errors.New("meta: save injected")
	}
	return r.Store.Save(hs)
}

func (r *recMeta) saveCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.saves
}

type recSnap struct {
	*snapshot.Store
	events *[]string
}

func (r *recSnap) Save(m storage.SnapshotMeta, fn func(io.Writer) error) error {
	if r.events != nil {
		*r.events = append(*r.events, "snapsave")
	}
	return r.Store.Save(m, fn)
}

// swapStores replaces the loop's stores with recording wrappers via a
// request round-trip (loop-only mutation, race-free).
func swapStores(t *testing.T, g *Group, events *[]string) (*recLog, *recMeta, *recSnap) {
	t.Helper()
	rl := &recLog{Log: g.log.(*wal.Log), events: events}
	rm := &recMeta{Store: g.meta.(*meta.Store), events: events}
	rs := &recSnap{Store: g.snap.(*snapshot.Store), events: events}
	done := make(chan struct{})
	g.reqCh <- &request{kind: reqSwap, swap: &swapReq{rl: rl, rm: rm, rs: rs, done: done}}
	<-done
	return rl, rm, rs
}

// swapReq is declared in request.go's test surface via this file.

// awaitDrive waits for index to be applied while driving ticks (commit
// finalizes on later ticks/acks, L3 semantics).
func awaitDrive(t *testing.T, n *testNode, nodes []*testNode, index uint64) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- n.g.AwaitApplied(ctx, index) }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("AwaitApplied(%d): %v", index, err)
			}
			return
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("AwaitApplied(%d): timeout (status %+v)", index, n.g.Status())
		}
		for _, tn := range nodes {
			if tn != nil {
				tn.tickSure()
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// startMemCluster builds n nodes with per-node raft configs.
func startMemCluster(t *testing.T, net *mem.Network, cfgs map[uint64]raft.Config, peers map[uint64]string) []*testNode {
	t.Helper()
	var nodes []*testNode
	for id := uint64(1); id <= uint64(len(cfgs)); id++ {
		nodes = append(nodes, startMemNode(t, net, id, peers, t.TempDir(), cfgs[id], nil))
	}
	return nodes
}

// smallCfgs gives EVERY node the fast-snapshot config so whichever wins
// the election still snapshots quickly.
func smallCfgs(n int) map[uint64]raft.Config {
	m := make(map[uint64]raft.Config, n)
	for id := uint64(1); id <= uint64(n); id++ {
		c := raftCfg(id)
		c.SnapshotCount = 4
		c.SnapshotCatchUpEntries = 1
		m[id] = c
	}
	return m
}
