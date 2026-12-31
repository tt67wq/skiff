// Package fault wraps any transport.Transport with drop / delay / reorder /
// partition injection (docs/L2.md §6). It owns no connections; Stop simply
// forwards to the inner transport.
package fault

import (
	"time"

	"github.com/tt67wq/skiff/internal/transport"
)

// Peer identifies one endpoint of a partition pair.
type Peer struct{ ClusterID, NodeID uint64 }

// FaultOptions configures the fault injection. Seed != 0 makes Drop and
// Reorder draws deterministic.
type FaultOptions struct {
	SelfClusterID  uint64 // this node's identity (for PartitionPairs)
	SelfNodeID     uint64
	DropPercent    int           // 0..100, clamped
	Delay          time.Duration // >0: asynchronous delayed delivery
	Reorder        bool          // shuffle within each batch (copied slice)
	PartitionPairs [][2]Peer     // bidirectional cuts involving Self
	Seed           int64         // 0 = random seed
}

// Fault implements transport.Transport by wrapping an inner transport.
type Fault struct{}

var _ transport.Transport = (*Fault)(nil)

// NewFault wraps t. t == nil panics (programming error).
func NewFault(t transport.Transport, opts FaultOptions) *Fault { panic("fault: not implemented") }
