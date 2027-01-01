package group

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/tt67wq/skiff/internal/raft"
	"github.com/tt67wq/skiff/internal/transport"
	"github.com/tt67wq/skiff/internal/wire"
)

type tcpCluster struct {
	mu    sync.Mutex
	addrs map[uint64]string
	nodes map[uint64]*tcpNode
	dirs  map[uint64]string
	t     *testing.T
}

type tcpNode struct {
	*testNode
	tr    *transport.TCP
	inbox chan []wire.Message
}

func (c *tcpCluster) resolve(clusterID, nodeID uint64) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	a, ok := c.addrs[nodeID]
	if !ok {
		return "", fmt.Errorf("no addr for %d", nodeID)
	}
	return a, nil
}

func (c *tcpCluster) start(id uint64, dir string) *tcpNode {
	c.t.Helper()
	tr, err := transport.New("127.0.0.1:0", c.resolve, transport.Options{})
	if err != nil {
		c.t.Fatalf("transport.New: %v", err)
	}
	sm := newSM()
	ticks := make(chan struct{}, 1)
	g, err := New(Config{
		ClusterID: 7, NodeID: id, Dir: dir,
		Peers: map[uint64]string{1: "n1", 2: "n2", 3: "n3"},
		Raft:  raftCfg(id), SM: sm, Transport: tr, Ticks: ticks, Salt: 99,
	})
	if err != nil {
		c.t.Fatalf("New: %v", err)
	}
	tn := &tcpNode{
		testNode: &testNode{g: g, sm: sm, ticks: ticks, dir: dir},
		tr:       tr,
		inbox:    make(chan []wire.Message, 4096),
	}
	// per-group delivery goroutine (D-L4-12 shape)
	go func() {
		for msgs := range tn.inbox {
			g.Deliver(msgs)
		}
	}()
	if err := tr.Start(func(msgs []wire.Message) {
		cp := make([]wire.Message, len(msgs))
		copy(cp, msgs)
		tn.inbox <- cp
	}); err != nil {
		c.t.Fatalf("tr.Start: %v", err)
	}
	if err := g.Start(); err != nil {
		c.t.Fatalf("g.Start: %v", err)
	}
	c.mu.Lock()
	c.addrs[id] = tr.Addr()
	c.nodes[id] = tn
	c.dirs[id] = dir
	c.mu.Unlock()
	return tn
}

func (c *tcpCluster) kill(id uint64) {
	c.mu.Lock()
	tn := c.nodes[id]
	delete(c.nodes, id)
	delete(c.addrs, id)
	c.mu.Unlock()
	if tn != nil {
		tn.g.Stop()
		tn.tr.Stop()
		close(tn.inbox)
	}
}

func (c *tcpCluster) live() []*testNode {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []*testNode
	for _, id := range []uint64{1, 2, 3} {
		if tn, ok := c.nodes[id]; ok {
			out = append(out, tn.testNode)
		}
	}
	return out
}

func (c *tcpCluster) tick(rounds int) {
	tickAll(c.live(), rounds)
	time.Sleep(3 * time.Millisecond)
}

func (c *tcpCluster) waitLeader(budget int) *tcpNode {
	c.t.Helper()
	for i := 0; i < budget; i++ {
		c.mu.Lock()
		var lead *tcpNode
		for _, tn := range c.nodes {
			if tn.g.Status().Role == raft.Leader {
				lead = tn
				break
			}
		}
		c.mu.Unlock()
		if lead != nil {
			return lead
		}
		c.tick(1)
	}
	c.t.Fatal("no TCP leader within budget")
	return nil
}

func (c *tcpCluster) proposeWait(lead *tcpNode, cmd string) uint64 {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		idx, err := lead.g.Propose([]byte(cmd))
		if err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err = lead.g.AwaitApplied(ctx, idx)
			cancel()
			if err != nil {
				c.t.Fatalf("tcp await(%d): %v", idx, err)
			}
			return idx
		}
		var nl ErrNotLeader
		if !errors.As(err, &nl) {
			c.t.Fatalf("tcp propose: %v", err)
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("tcp propose never accepted: %v", err)
		}
		c.tick(1)
	}
}

func newTCPCluster(t *testing.T) *tcpCluster {
	c := &tcpCluster{
		addrs: map[uint64]string{}, nodes: map[uint64]*tcpNode{},
		dirs: map[uint64]string{}, t: t,
	}
	for i := uint64(1); i <= 3; i++ {
		c.start(i, t.TempDir())
	}
	t.Cleanup(func() {
		for _, id := range []uint64{1, 2, 3} {
			c.kill(id)
		}
	})
	return c
}

func TestThreeNodeTCP(t *testing.T) {
	c := newTCPCluster(t)
	lead := c.waitLeader(300)
	for i := 0; i < 5; i++ {
		c.proposeWait(lead, fmt.Sprintf("t%d=%d", i, i))
	}
	last := lead.g.Status().Applied
	deadline := time.Now().Add(8 * time.Second)
	for {
		done := true
		for _, n := range c.live() {
			if n.g.Status().Applied < last {
				done = false
			}
		}
		if done {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("SMs did not converge over TCP")
		}
		c.tick(1)
	}
	for _, n := range c.live() {
		for i := 0; i < 5; i++ {
			k := fmt.Sprintf("t%d", i)
			if n.sm.get(k) != fmt.Sprintf("%d", i) {
				t.Fatalf("node %d missing %s", n.g.Status().NodeID, k)
			}
		}
	}
}

func TestKillOneNodeStillWorks(t *testing.T) {
	c := newTCPCluster(t)
	lead := c.waitLeader(300)
	lid := lead.g.Status().NodeID
	c.proposeWait(lead, "phase1=a")
	// kill one follower; leader + remaining follower still form quorum
	var victim uint64
	for _, id := range []uint64{1, 2, 3} {
		if id != lid {
			victim = id
			break
		}
	}
	c.kill(victim)
	c.proposeWait(lead, "phase2=b")
	// restart the victim from its dir (recovery over TCP), then kill the
	// leader: the remaining two must re-elect and accept writes
	c.start(victim, c.dirs[victim])
	deadline := time.Now().Add(8 * time.Second)
	for {
		c.mu.Lock()
		vn := c.nodes[victim]
		c.mu.Unlock()
		if vn.g.Status().Applied >= lead.g.Status().Applied {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("restarted victim never caught up")
		}
		c.tick(1)
	}
	c.kill(lid)
	var newLead *tcpNode
	for i := 0; i < 300; i++ {
		for _, n := range c.live() {
			if n.g.Status().Role == raft.Leader {
				c.mu.Lock()
				newLead = c.nodes[n.g.Status().NodeID]
				c.mu.Unlock()
				break
			}
		}
		if newLead != nil {
			break
		}
		c.tick(1)
	}
	if newLead == nil {
		t.Fatal("remaining two nodes never re-elected")
	}
	c.proposeWait(newLead, "phase3=c")
	for _, n := range c.live() {
		if n.sm.get("phase1") != "a" || n.sm.get("phase2") != "b" || n.sm.get("phase3") != "c" {
			t.Fatalf("node %d lost writes: %q %q %q", n.g.Status().NodeID,
				n.sm.get("phase1"), n.sm.get("phase2"), n.sm.get("phase3"))
		}
	}
}
