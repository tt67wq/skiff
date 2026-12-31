// Package mem provides an in-memory virtual network for L3 cluster tests
// (docs/L2.md §6): one shared Network hub, one Transport-implementing Node
// handle per raft node.
//
// Delivery is a synchronous trampoline: Send places the batch into a
// network-level FIFO and drains it in the caller's goroutine, so onMsg runs
// synchronously inside Send and a single-goroutine harness is fully
// deterministic. A re-entrant Send (from inside onMsg) only enqueues; the
// outer drain delivers it — onMsg never recurses.
//
// No background goroutines are ever started. msgs is NOT copied: the sender
// must not mutate the batch after Send returns (raft Effects produce fresh
// messages, so this is natural). Ordering: FIFO per target and arrival order
// across targets; concurrent Sends are mutex-protected but cross-goroutine
// global ordering is not guaranteed. An onMsg panic propagates to the Send
// caller (no recover).
package mem

import (
	"errors"
	"math/rand"
	"sync"
	"time"

	"github.com/tt67wq/skiff/internal/transport"
	"github.com/tt67wq/skiff/internal/wire"
)

type nodeKey struct{ clusterID, nodeID uint64 }

type pairKey struct {
	clusterID uint64
	a, b      uint64 // normalized: a <= b
}

func normPair(clusterID, a, b uint64) pairKey {
	if a > b {
		a, b = b, a
	}
	return pairKey{clusterID, a, b}
}

type delivery struct {
	target *Node
	msgs   []wire.Message
}

// Network is the shared virtual network connecting Nodes.
type Network struct {
	mu         sync.Mutex
	nodes      map[nodeKey]*Node
	partitions map[pairKey]bool
	dropRate   float64
	rng        *rand.Rand
	queue      []delivery // network-level FIFO, arrival order across targets
	draining   bool
}

// New creates an empty virtual network with a randomly seeded drop source.
func New() *Network {
	return &Network{
		nodes:      make(map[nodeKey]*Node),
		partitions: make(map[pairKey]bool),
		rng:        rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

// Node creates and registers a node. Registering the same (clusterID,
// nodeID) twice panics (programming error).
func (n *Network) Node(clusterID, nodeID uint64) *Node {
	n.mu.Lock()
	defer n.mu.Unlock()
	k := nodeKey{clusterID, nodeID}
	if _, ok := n.nodes[k]; ok {
		panic("mem: duplicate node registration")
	}
	d := &Node{net: n, key: k}
	n.nodes[k] = d
	return d
}

// Partition cuts both directions between a and b. Idempotent.
func (n *Network) Partition(clusterID, a, b uint64) {
	n.mu.Lock()
	n.partitions[normPair(clusterID, a, b)] = true
	n.mu.Unlock()
}

// Heal restores connectivity between a and b. Idempotent.
func (n *Network) Heal(clusterID, a, b uint64) {
	n.mu.Lock()
	delete(n.partitions, normPair(clusterID, a, b))
	n.mu.Unlock()
}

// DropRate sets the global drop probability, clamped to [0,1].
func (n *Network) DropRate(p float64) {
	if p < 0 {
		p = 0
	}
	if p > 1 {
		p = 1
	}
	n.mu.Lock()
	n.dropRate = p
	n.mu.Unlock()
}

// SetSeed makes the DropRate draws deterministic (only affects drops).
func (n *Network) SetSeed(seed int64) {
	n.mu.Lock()
	n.rng = rand.New(rand.NewSource(seed))
	n.mu.Unlock()
}

// Node is one endpoint of the virtual network; it implements
// transport.Transport.
type Node struct {
	net     *Network
	key     nodeKey
	onMsg   func([]wire.Message) // guarded by net.mu
	started bool
	stopped bool
}

var _ transport.Transport = (*Node)(nil)

// Start registers the node's message callback. onMsg may be nil (batches
// are then dropped). A second Start returns an error (mirrors TCP's
// "already started"); Start after Stop returns transport.ErrStopped.
func (d *Node) Start(onMsg func(msgs []wire.Message)) error {
	d.net.mu.Lock()
	defer d.net.mu.Unlock()
	if d.stopped {
		return transport.ErrStopped
	}
	if d.started {
		return errors.New("mem: already started")
	}
	d.onMsg = onMsg
	d.started = true
	return nil
}

// Send delivers msgs to (clusterID, to). Semantics (conductor-fixed):
//   - empty msgs -> nil in any state;
//   - not started / stopped sender -> transport.ErrStopped;
//   - unregistered or stopped target -> transport.ErrUnreachable;
//   - partitioned pair or DropRate hit -> silent drop, nil;
//   - otherwise enqueue + synchronous trampoline drain (see package doc).
func (d *Node) Send(clusterID, to uint64, msgs []wire.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	n := d.net
	n.mu.Lock()
	if !d.started || d.stopped {
		n.mu.Unlock()
		return transport.ErrStopped
	}
	target := n.nodes[nodeKey{clusterID, to}]
	if target == nil || target.stopped {
		n.mu.Unlock()
		return transport.ErrUnreachable
	}
	// Partition(clusterID, a, b) cuts the pair WITHIN that cluster only.
	// A cross-cluster Send (sender's clusterID != target clusterID) skips
	// the check: the sender is not a member of the partitioned cluster, so
	// the intra-cluster cut does not apply to it (T-19R P3-2, behavior kept).
	if n.partitions[normPair(clusterID, d.key.nodeID, to)] && d.key.clusterID == clusterID {
		n.mu.Unlock()
		return nil
	}
	if n.dropRate > 0 && n.rng.Float64() < n.dropRate {
		n.mu.Unlock()
		return nil
	}
	n.queue = append(n.queue, delivery{target: target, msgs: msgs})
	if n.draining {
		// Re-entrant Send: the outer drain will deliver; never recurse.
		n.mu.Unlock()
		return nil
	}
	n.draining = true
	n.mu.Unlock()
	n.drain()
	return nil
}

// testHookDrainReturn, when non-nil, runs in drain after the empty-check
// has unlocked and before returning. Test-only synchronization point;
// nil in production (no behavior change).
var testHookDrainReturn func()

// drain delivers queued batches in the caller's goroutine until empty.
// The empty-check and the draining=false clear happen in ONE lock section:
// a concurrent Send that enqueues after we observed empty must see
// draining==false and start its own drain, or its batch would be orphaned
// (Send returned nil = delivered). The defer only covers the panic path.
func (n *Network) drain() {
	// cleared records that the normal exit already cleared draining under
	// the empty-check lock. The defer must NOT clear it again: between the
	// empty-unlock and this return, a concurrent Send may have taken
	// ownership (draining=true); clobbering it would let a third Send start
	// a second, concurrent drain — same-node onMsg concurrency (T-24).
	cleared := false
	defer func() {
		if !cleared {
			// Panic path only: onMsg panicked and propagates; clear the
			// flag so the network stays usable.
			n.mu.Lock()
			n.draining = false
			n.mu.Unlock()
		}
	}()
	for {
		n.mu.Lock()
		if len(n.queue) == 0 {
			n.draining = false
			cleared = true
			n.mu.Unlock()
			if testHookDrainReturn != nil {
				testHookDrainReturn()
			}
			return
		}
		d := n.queue[0]
		n.queue = n.queue[1:]
		onMsg := d.target.onMsg
		stopped := d.target.stopped
		n.mu.Unlock()
		if stopped || onMsg == nil {
			continue // stopped target / nil callback: drop, no panic
		}
		onMsg(d.msgs)
	}
}

// Stop is idempotent. It marks the node stopped and drops its undelivered
// inbox residue (never delivered). Sends to this node afterwards return
// transport.ErrUnreachable; sends from it return transport.ErrStopped.
func (d *Node) Stop() {
	n := d.net
	n.mu.Lock()
	defer n.mu.Unlock()
	if d.stopped {
		return
	}
	d.stopped = true
	kept := n.queue[:0]
	for _, dv := range n.queue {
		if dv.target != d {
			kept = append(kept, dv)
		}
	}
	n.queue = kept
}
