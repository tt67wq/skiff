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
	mu       sync.Mutex
	vals     map[string]string
	calls    int
	failUpd  bool
	failSave bool
	failRec  bool
	events   *[]string // optional shared recorder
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
	g     *Group
	sm    *testSM
	ticks chan struct{}
	node  *mem.Node
	dir   string
}

func raftCfg(id uint64) raft.Config {
	return raft.Config{
		ID: id, ElectionTick: 10, HeartbeatTick: 1,
		SnapshotCount: 10000, SnapshotCatchUpEntries: 5000,
	}
}

func startMemNode(t *testing.T, net *mem.Network, id uint64, peers map[uint64]string, dir string, rc raft.Config, sm *testSM) *testNode {
	t.Helper()
	if sm == nil {
		sm = newSM()
	}
	ticks := make(chan struct{}, 1)
	node := net.Node(1, id)
	g, err := New(Config{
		ClusterID: 1, NodeID: id, Dir: dir, Peers: peers,
		Raft: rc, SM: sm, Transport: node, Ticks: ticks, Salt: 42,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := node.Start(func(msgs []wire.Message) { g.Deliver(msgs) }); err != nil {
		t.Fatalf("mem Start: %v", err)
	}
	if err := g.Start(); err != nil {
		t.Fatalf("group Start: %v", err)
	}
	return &testNode{g: g, sm: sm, ticks: ticks, node: node, dir: dir}
}

func (n *testNode) tick(times int) {
	for i := 0; i < times; i++ {
		select {
		case n.ticks <- struct{}{}:
		default: // full: drop like L6 would
		}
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

func waitLeader(t *testing.T, nodes []*testNode, budget int) *testNode {
	t.Helper()
	for i := 0; i < budget; i++ {
		for _, n := range nodes {
			if n == nil {
				continue
			}
			if n.g.Status().Role == raft.Leader {
				return n
			}
		}
		tickAll(nodes, 1)
	}
	t.Fatal("no leader within budget")
	return nil
}

func proposeWait(t *testing.T, n *testNode, nodes []*testNode, cmd string) uint64 {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		idx, err := n.g.Propose([]byte(cmd))
		if err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			err = n.g.AwaitApplied(ctx, idx)
			cancel()
			if err != nil {
				t.Fatalf("AwaitApplied(%d): %v", idx, err)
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
	rl := &recLog{Log: g.log, events: events}
	rm := &recMeta{Store: g.meta, events: events}
	rs := &recSnap{Store: g.snap, events: events}
	done := make(chan struct{})
	g.reqCh <- &request{kind: reqSwap, swap: &swapReq{rl: rl, rm: rm, rs: rs, done: done}}
	<-done
	return rl, rm, rs
}

// swapReq is declared in request.go's test surface via this file.
