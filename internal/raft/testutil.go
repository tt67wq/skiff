package raft

import (
	"github.com/tt67wq/skiff/internal/storage"
	"github.com/tt67wq/skiff/internal/storage/memstore"
	"github.com/tt67wq/skiff/internal/transport"
	"github.com/tt67wq/skiff/internal/transport/mem"
	"github.com/tt67wq/skiff/internal/wire"
)

// memTransport adapts one mem.Node to transport.Transport so the harness
// uses L2's in-memory network (docs/L3.md §7). Start pre-registers the
// callback on the underlying node.
type memTransport struct{ n *mem.Node }

var _ transport.Transport = memTransport{}

func (m memTransport) Start(onMsg func([]wire.Message)) error { return m.n.Start(onMsg) }
func (m memTransport) Send(clusterID, to uint64, msgs []wire.Message) error {
	return m.n.Send(clusterID, to, msgs)
}
func (m memTransport) Stop() { m.n.Stop() }

// peer is one harness node: State + in-memory log + apply recorder.
type peer struct {
	s       *State
	log     *memstore.Log
	view    MemLog
	applied []storage.Entry
	ready   []Effect
	hs      storage.HardState
	snap    storage.SnapshotMeta
	tr      memTransport
}

// cluster is a deterministic single-goroutine harness: N States wired by
// transport/mem, effects executed synchronously in returned order.
type cluster struct {
	net      *mem.Network
	peers    map[uint64]*peer
	ids      []uint64
	now      uint64
	depth    int
	maxDepth int
	outbox   []sentMsg
}

func newCluster(cfgs map[uint64]Config, addrs map[uint64]string) *cluster {
	c := &cluster{net: mem.New(), peers: make(map[uint64]*peer)}
	for id := range cfgs {
		c.ids = append(c.ids, id)
	}
	sortU64(c.ids)
	for _, id := range c.ids {
		l := memstore.NewLog()
		p := &peer{log: l, view: MemLog{L: l}, tr: memTransport{c.net.Node(1, id)}}
		cfg := cfgs[id]
		p.s = NewState(cfg, addrs, p.view, storage.HardState{}, storage.SnapshotMeta{})
		c.peers[id] = p
	}
	for _, id := range c.ids {
		p := c.peers[id]
		if err := p.tr.Start(func(msgs []wire.Message) {
			for _, m := range msgs {
				m.ClusterID = 1
				c.deliver(id, m)
			}
		}); err != nil {
			panic(err)
		}
	}
	return c
}

func sortU64(a []uint64) {
	for i := 1; i < len(a); i++ {
		for j := i; j > 0 && a[j] < a[j-1]; j-- {
			a[j], a[j-1] = a[j-1], a[j]
		}
	}
}

// deliver steps one message into a node and executes its effects.
func (c *cluster) deliver(to uint64, m wire.Message) {
	c.depth++
	if c.depth > c.maxDepth {
		c.maxDepth = c.depth
	}
	if c.depth > 64 {
		c.depth--
		return
	}
	p := c.peers[to]
	c.exec(p, p.s.Step(m))
	c.depth--
	if c.depth == 0 {
		c.flushOutbox()
	}
}

type sentMsg struct {
	from *peer
	e    Effect
}

func (c *cluster) flushOutbox() {
	for len(c.outbox) > 0 {
		batch := c.outbox
		c.outbox = nil
		for _, sm := range batch {
			c.depth++
			if c.depth > 64 {
				c.depth--
				continue
			}
			c.sendNow(sm.from, sm.e)
			c.depth--
		}
	}
}

// step sends one message directly (bypasses the network; used to construct
// partitions and injected/stale messages).
func (c *cluster) step(to uint64, m wire.Message) []Effect {
	p := c.peers[to]
	effs := p.s.Step(m)
	c.exec(p, effs)
	return effs
}

func (c *cluster) tick() { c.now++; c.tickTo(c.now) }

func (c *cluster) tickTo(now uint64) {
	c.now = now
	// Phase 1: compute every node's Tick effects with clocks aligned but
	// WITHOUT executing them (no messages on the wire yet).
	var pend [][]Effect
	for _, id := range c.ids {
		pend = append(pend, c.peers[id].s.Tick(now))
	}
	// Phase 2: execute in id order; synchronous delivery sees every peer's
	// clock already at 'now' (L4 injects the tick before processing effects).
	for i, id := range c.ids {
		c.exec(c.peers[id], pend[i])
	}
}

func (c *cluster) propose(id uint64, cmd []byte) (uint64, []Effect) {
	p := c.peers[id]
	idx, effs := p.s.Propose(cmd)
	c.exec(p, effs)
	return idx, effs
}

func (c *cluster) proposeCC(id uint64, cc ConfigChange) (uint64, []Effect) {
	p := c.peers[id]
	idx, effs := p.s.ProposeConfigChange(cc)
	c.exec(p, effs)
	return idx, effs
}

func (c *cluster) readIndex(id, ctx uint64) []Effect {
	p := c.peers[id]
	effs := p.s.RequestReadIndex(ctx)
	c.exec(p, effs)
	return effs
}

// exec executes effects in returned order (docs/L3.md §2.3), recording
// applies and forwarding sends through the mem network synchronously.
func (c *cluster) exec(p *peer, effs []Effect) {
	for _, e := range effs {
		switch e.Kind {
		case EffectPersist:
			p.hs = e.HardState
			if len(e.Entries) > 0 {
				if err := p.log.Append(e.Entries); err != nil {
					panic(err)
				}
				if err := p.log.Sync(); err != nil {
					panic(err)
				}
			}
		case EffectTruncateAfter:
			if err := p.log.TruncateAfter(e.Index); err != nil {
				panic(err)
			}
		case EffectReset:
			if err := p.log.Reset(e.Index, e.Term); err != nil {
				panic(err)
			}
			p.snap = e.Snapshot.Meta
		case EffectCommit:
			p.hs.Commit = e.Index
		case EffectApply:
			p.applied = append(p.applied, e.Entries...)
		case EffectTakeSnapshot:
			// v5 §10 #7: simulate a synchronous L4 — adopt via the
			// completion feedback and run its CompactBefore inline (no
			// c.exec recursion: flushOutbox must not reorder same-batch
			// Sends).
			p.snap = e.Meta
			res := p.s.SnapshotResult(e.Index, true)
			if len(res) != 1 || res[0].Kind != EffectCompactBefore {
				panic("raft: SnapshotResult(true) must return one CompactBefore")
			}
			if err := p.log.CompactBefore(res[0].Index); err != nil {
				panic(err)
			}
		case EffectCompactBefore:
			if err := p.log.CompactBefore(e.Index); err != nil {
				panic(err)
			}
		case EffectSend:
			// Two-phase message handling (L4 model): Step runs to
			// completion first (all local effects, incl. Persist/Apply,
			// execute), THEN messages hit the wire. The synchronous mem
			// trampoline would otherwise deliver mid-Step, letting the
			// peer observe half-executed effects.
			c.outbox = append(c.outbox, sentMsg{from: p, e: e})
		case EffectReadyToRead:
			p.ready = append(p.ready, e) // L5 stand-in
		}
	}
	if c.depth == 0 {
		c.flushOutbox()
	}
}

func (c *cluster) sendNow(p *peer, e Effect) {
	m := e.Msg
	m.ClusterID = 1
	if m.Type == wire.InstallSnapshot && m.Snapshot != nil && m.Snapshot.Data == nil {
		m.Snapshot.Data = []byte("snap-data") // L4 fills Data (test stand-in)
	}
	// Send failure is a drop (L2 contract): raft retries via ticks.
	_ = p.tr.Send(1, e.To, []wire.Message{m})
}

// leader returns the id of the unique Leader, or 0.
func (c *cluster) leader() uint64 {
	var l uint64
	for _, id := range c.ids {
		if c.peers[id].s.Role() == Leader {
			if l != 0 {
				panic("two leaders")
			}
			l = id
		}
	}
	return l
}

// runUntilLeader ticks until a leader exists, then one more tick so the
// leader's noop commit finalizes (Persist entries reach LogView only after
// execution).
func (c *cluster) runUntilLeader(budget int) uint64 {
	for i := 0; i < budget; i++ {
		if l := c.leader(); l != 0 {
			c.tick()
			return c.leader()
		}
		c.tick()
	}
	return c.leader()
}
