// Package fault wraps any transport.Transport with drop / delay / reorder /
// partition injection (docs/L2.md §6). It owns no connections; Stop simply
// forwards to the inner transport (idempotence is the inner's job).
//
// Draw order per Send: partition check, DropPercent, Reorder. One mutex-
// guarded *rand.Rand feeds both Drop and Reorder; Seed != 0 makes the whole
// sequence deterministic. Reorder copies the OUTER slice before shuffling
// (the caller's slice is never touched); Message-internal slices are not
// deep-copied — same no-mutation constraint as mem.
package fault

import (
	"math/rand"
	"sync"
	"time"

	"github.com/tt67wq/skiff/internal/transport"
	"github.com/tt67wq/skiff/internal/wire"
)

// Peer identifies one endpoint of a partition pair.
type Peer struct{ ClusterID, NodeID uint64 }

// FaultOptions configures the fault injection.
type FaultOptions struct {
	SelfClusterID  uint64 // this node's identity (for PartitionPairs)
	SelfNodeID     uint64
	DropPercent    int           // 0..100, clamped
	Delay          time.Duration // >0: asynchronous delayed delivery
	Reorder        bool          // shuffle within each batch (copied slice)
	PartitionPairs [][2]Peer     // bidirectional cuts involving Self
	Seed           int64         // 0 = random seed; non-zero deterministic
}

// Fault implements transport.Transport by wrapping an inner transport.
type Fault struct {
	inner transport.Transport
	opts  FaultOptions
	pairs map[[2]Peer]bool // normalized pairs for lookup
	mu    sync.Mutex       // guards rng
	rng   *rand.Rand
}

var _ transport.Transport = (*Fault)(nil)

func normPair(a, b Peer) [2]Peer {
	if a.ClusterID > b.ClusterID || (a.ClusterID == b.ClusterID && a.NodeID > b.NodeID) {
		a, b = b, a
	}
	return [2]Peer{a, b}
}

// NewFault wraps t. t == nil panics (programming error). DropPercent is
// clamped to [0,100]; PartitionPairs are normalized for bidirectional match.
func NewFault(t transport.Transport, opts FaultOptions) *Fault {
	if t == nil {
		panic("fault: nil inner transport")
	}
	if opts.DropPercent < 0 {
		opts.DropPercent = 0
	}
	if opts.DropPercent > 100 {
		opts.DropPercent = 100
	}
	seed := opts.Seed
	if seed == 0 {
		seed = time.Now().UnixNano()
	}
	pairs := make(map[[2]Peer]bool, len(opts.PartitionPairs))
	for _, p := range opts.PartitionPairs {
		pairs[normPair(p[0], p[1])] = true
	}
	return &Fault{
		inner: t,
		opts:  opts,
		pairs: pairs,
		rng:   rand.New(rand.NewSource(seed)),
	}
}

// Start stores onMsg and forwards it to the inner transport; errors pass
// through unchanged.
func (f *Fault) Start(onMsg func(msgs []wire.Message)) error {
	return f.inner.Start(onMsg)
}

// Send applies injection then forwards:
//  1. empty msgs -> nil (inner untouched);
//  2. (Self) <-> (clusterID,to) in PartitionPairs -> silent drop, nil;
//  3. DropPercent draw hit -> silent drop, nil;
//  4. Reorder -> copy outer slice, shuffle;
//  5. Delay > 0 -> goroutine sleeps then inner.Send (Send returns nil
//     immediately; the delayed inner error is dropped);
//     otherwise inner.Send's result passes through.
func (f *Fault) Send(clusterID, to uint64, msgs []wire.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	self := Peer{f.opts.SelfClusterID, f.opts.SelfNodeID}
	if f.pairs[normPair(self, Peer{clusterID, to})] {
		return nil
	}
	batch := msgs
	f.mu.Lock()
	drop := f.opts.DropPercent > 0 && f.rng.Intn(100) < f.opts.DropPercent
	if !drop && f.opts.Reorder {
		batch = append([]wire.Message(nil), msgs...)
		f.rng.Shuffle(len(batch), func(i, j int) { batch[i], batch[j] = batch[j], batch[i] })
	}
	f.mu.Unlock()
	if drop {
		return nil
	}
	if f.opts.Delay > 0 {
		go func() {
			time.Sleep(f.opts.Delay)
			_ = f.inner.Send(clusterID, to, batch) // delayed errors dropped
		}()
		return nil
	}
	return f.inner.Send(clusterID, to, batch)
}

// Stop forwards to the inner transport (idempotent there).
func (f *Fault) Stop() { f.inner.Stop() }
