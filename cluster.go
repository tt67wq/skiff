package skiff

import (
	"context"
	"fmt"
	"path/filepath"

	"github.com/tt67wq/skiff/internal/group"
	"github.com/tt67wq/skiff/internal/raft"
	"github.com/tt67wq/skiff/internal/session"
	"github.com/tt67wq/skiff/internal/wire"
)

// cluster is one registered group: L4 group + L5 reader + tick chan +
// deliver queue/goroutine + address table (§1).
type cluster struct {
	g            *group.Group
	r            *session.Reader
	ticks        chan struct{}
	deliverCh    chan []wire.Message
	deliverDone  chan struct{}
	nodes        map[uint64]string
	cfg          ClusterConfig
	droppedTicks uint64
}

// StartCluster bootstraps or recovers one cluster (§3.3). Synchronous
// return means the group loop is running and the Reader is built.
// Restart: same cid/nid/Dir + NEW SM instance; Members MUST match the
// first start (§3.3 P2-2). Join: Members = target membership incl. self,
// Nodes = full address table (D-L6-11).
func (h *Host) StartCluster(cfg ClusterConfig) error {
	if err := cfg.validate(); err != nil {
		return err
	}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return ErrHostClosed
	}
	if _, ok := h.clusters[cfg.ClusterID]; ok {
		h.mu.Unlock()
		return ErrClusterExists
	}
	h.startWG.Add(1) // Close drains in-flight starts (T-52 P2-1)
	h.mu.Unlock()
	defer h.startWG.Done()
	c := &cluster{
		cfg:         cfg,
		ticks:       make(chan struct{}, 1),
		deliverCh:   make(chan []wire.Message, 64),
		deliverDone: make(chan struct{}),
		nodes:       make(map[uint64]string, len(cfg.Nodes)),
	}
	for k, v := range cfg.Nodes {
		c.nodes[k] = v
	}
	dir := filepath.Join(h.cfg.Dir, fmt.Sprintf("%d-%d", cfg.ClusterID, cfg.NodeID))
	g, err := group.New(group.Config{
		ClusterID: cfg.ClusterID, NodeID: cfg.NodeID, Dir: dir,
		Peers: cfg.peers(), Raft: cfg.raftConfig(),
		SM: session.Wrap(cfg.SM), Transport: h.tr, Ticks: c.ticks,
		Salt: h.cfg.Salt, MaxBatch: cfg.MaxBatch, WalSegmentSize: cfg.WalSegmentSize,
	})
	if err != nil {
		return err // no resources yet (H5)
	}
	if err := g.Start(); err != nil {
		return err // L4 cleaned up its own recovery failure
	}
	r, err := session.NewReader(g)
	if err != nil {
		g.Stop()
		return err
	}
	c.g, c.r = g, r
	h.mu.Lock()
	if h.closed { // Close raced the start: roll back fully
		h.mu.Unlock()
		r.Close()
		g.Stop()
		return ErrHostClosed
	}
	if _, ok := h.clusters[cfg.ClusterID]; ok { // concurrent duplicate
		h.mu.Unlock()
		r.Close()
		g.Stop()
		return ErrClusterExists
	}
	h.clusters[cfg.ClusterID] = c
	h.mu.Unlock()
	// deliver goroutine starts AFTER registration (§3.3 H5 note)
	h.deliverWG.Add(1)
	go func() {
		defer h.deliverWG.Done()
		defer close(c.deliverDone)
		for batch := range c.deliverCh {
			c.g.Deliver(batch)
		}
	}()
	return nil
}

// StopCluster: nid must match the registered NodeID. Order is fixed
// (§3.5): unregister -> close deliverCh + wait deliver goroutine ->
// r.Close() -> g.Stop().
func (h *Host) StopCluster(clusterID, nodeID uint64) error {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return ErrHostClosed
	}
	c := h.clusters[clusterID]
	if c == nil {
		h.mu.Unlock()
		return ErrUnknownCluster
	}
	if c.cfg.NodeID != nodeID {
		h.mu.Unlock()
		return ErrNodeMismatch
	}
	delete(h.clusters, clusterID)
	h.mu.Unlock()
	return h.stopCluster(c)
}

// stopCluster runs the fixed stop order on an already-unregistered
// cluster. Waiting for the deliver goroutine cannot deadlock: g.Stop
// has not run, the loop still drains the inbox (§3.2 P2-1).
func (h *Host) stopCluster(c *cluster) error {
	close(c.deliverCh)
	<-c.deliverDone
	c.r.Close() // Reader first: pump gets ErrReaderClosed, not ErrStopped
	return c.g.Stop()
}

// Propose wraps cmd in a plain envelope and waits for apply (§2.1.1).
// Client exit: encode session.EncodeUnregister(clientID) and Propose it
// so the dedup table entry is reclaimed (§2.1.1; Host does not do this
// automatically — the caller decides when a client is gone).
func (h *Host) Propose(ctx context.Context, clusterID uint64, cmd []byte) (Result, error) {
	c, err := h.lookup(clusterID)
	if err != nil {
		return nil, err
	}
	return c.g.ProposeAndWait(ctx, session.EncodePlain(cmd))
}

// ProposeSession is the docs/L5.md §7 pseudocode verbatim: Next ->
// ProposeAndWait(EncodeSession) -> Confirm only on success. Retry with
// the same handle reuses the in-flight sid (C1).
func (h *Host) ProposeSession(ctx context.Context, clusterID uint64, s *Session, cmd []byte) error {
	c, err := h.lookup(clusterID)
	if err != nil {
		return err
	}
	if s == nil {
		return fmt.Errorf("skiff: nil session")
	}
	if s.ClusterID != clusterID {
		return fmt.Errorf("skiff: session cluster mismatch")
	}
	cid, sid := s.Next()
	_, err = c.g.ProposeAndWait(ctx, session.EncodeSession(cid, sid, cmd))
	if err == nil {
		s.Confirm(sid)
	}
	return err
}

// SyncRead is a linearizable read (follower-capable, L5 three-step).
func (h *Host) SyncRead(ctx context.Context, clusterID uint64, cmd []byte) (Result, error) {
	c, err := h.lookup(clusterID)
	if err != nil {
		return nil, err
	}
	return c.r.SyncRead(ctx, cmd)
}

// StaleRead reads locally applied state immediately (no ctx per PLAN,
// D-L6-7; may be behind/uncommitted — caller's informed choice).
func (h *Host) StaleRead(clusterID uint64, cmd []byte) (Result, error) {
	c, err := h.lookup(clusterID)
	if err != nil {
		return nil, err
	}
	return c.r.StaleRead(context.Background(), cmd)
}

// AddNode: write the address table first, propose CCAddNode, wait for
// APPLY (§2.3). Proposal failure/timeout rolls the address entry back.
func (h *Host) AddNode(ctx context.Context, clusterID, nodeID uint64, addr string) error {
	if nodeID == 0 || addr == "" {
		return fmt.Errorf("skiff: invalid AddNode args")
	}
	c, err := h.lookup(clusterID)
	if err != nil {
		return err
	}
	h.mu.Lock()
	_, existed := c.nodes[nodeID]
	old := c.nodes[nodeID]
	c.nodes[nodeID] = addr
	h.mu.Unlock()
	idx, err := c.g.ProposeConfigChange(raft.ConfigChange{Kind: raft.CCAddNode, NodeID: nodeID, Addr: addr})
	if err == nil {
		err = c.g.AwaitApplied(ctx, idx)
	}
	if err != nil {
		h.mu.Lock()
		if existed {
			c.nodes[nodeID] = old
		} else {
			delete(c.nodes, nodeID)
		}
		h.mu.Unlock()
	}
	return err
}

// RemoveNode: CCRemoveNode + AwaitApplied; the address entry is deleted
// only AFTER apply (the departing node still needs entries, §2.1).
func (h *Host) RemoveNode(ctx context.Context, clusterID, nodeID uint64) error {
	if nodeID == 0 {
		return fmt.Errorf("skiff: invalid RemoveNode args")
	}
	c, err := h.lookup(clusterID)
	if err != nil {
		return err
	}
	idx, err := c.g.ProposeConfigChange(raft.ConfigChange{Kind: raft.CCRemoveNode, NodeID: nodeID})
	if err != nil {
		return err
	}
	if err := c.g.AwaitApplied(ctx, idx); err != nil {
		return err
	}
	h.mu.Lock()
	delete(c.nodes, nodeID)
	h.mu.Unlock()
	return nil
}
