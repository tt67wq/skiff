// Package mem provides an in-memory virtual network for L3 cluster tests
// (docs/L2.md §6): one shared Network hub, one Transport-implementing Node
// handle per raft node. Delivery is a synchronous trampoline: onMsg runs in
// the caller's goroutine, so a single-goroutine harness is fully
// deterministic. No background goroutines are ever started.
package mem

import (
	"github.com/tt67wq/skiff/internal/transport"
	"github.com/tt67wq/skiff/internal/wire"
)

// Network is the shared virtual network connecting Nodes.
type Network struct{}

// New creates an empty virtual network.
func New() *Network { return &Network{} }

// Node creates and registers a node. Registering the same (clusterID,
// nodeID) twice panics (programming error).
func (n *Network) Node(clusterID, nodeID uint64) *Node { panic("mem: not implemented") }

// Partition cuts both directions between a and b. Idempotent.
func (n *Network) Partition(clusterID, a, b uint64) {}

// Heal restores connectivity between a and b. Idempotent.
func (n *Network) Heal(clusterID, a, b uint64) {}

// DropRate sets the global drop probability, clamped to [0,1].
func (n *Network) DropRate(p float64) {}

// SetSeed makes the DropRate draws deterministic.
func (n *Network) SetSeed(seed int64) {}

// Node is one endpoint; it implements transport.Transport.
type Node struct{}

var _ transport.Transport = (*Node)(nil)

// Start registers the node's message callback.
func (d *Node) Start(onMsg func(msgs []wire.Message)) error { return errStub }

// Send delivers msgs synchronously (see package doc for full semantics).
func (d *Node) Send(clusterID, to uint64, msgs []wire.Message) error { return errStub }

// Stop is idempotent; it drops the node's undelivered inbox.
func (d *Node) Stop() {}
