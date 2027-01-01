// Package group is the L4 driver layer (docs/L4.md): one goroutine per
// group turns L3's []Effect into real L1/L2 IO and feeds client requests
// into the L3 pure-function state machine.
package group

import (
	"context"
	"errors"
	"io"
	"sync"

	"github.com/tt67wq/skiff/internal/meta"
	"github.com/tt67wq/skiff/internal/raft"
	"github.com/tt67wq/skiff/internal/snapshot"
	"github.com/tt67wq/skiff/internal/storage"
	"github.com/tt67wq/skiff/internal/wal"
	"github.com/tt67wq/skiff/internal/wire"
)

// Config configures a Group (docs/L4.md §1).
type Config struct {
	ClusterID uint64
	NodeID    uint64
	Dir       string
	Peers     map[uint64]string
	Raft      raft.Config
	SM        StateMachine
	Transport Sender
	Ticks     <-chan struct{}
	Salt      uint64
	MaxBatch  int
}

// StateMachine is the application state machine (PLAN §2).
//
// Update MUST be deterministic AND idempotent: recovery replays committed
// entries after the snapshot point, so the same entry can be handed to
// Update twice (docs/L4.md §1, P2-1a). Determinism alone is not enough —
// an append-only list would double. L4 only guarantees in-index-order,
// single-goroutine calls.
type StateMachine interface {
	Update(cmd []byte) (any, error)
	Lookup(cmd []byte) (any, error)
	SaveSnapshot(w io.Writer) error
	RecoverFromSnapshot(r io.Reader) error
	Close() error
}

// Sender is the subset of transport.Transport L4 needs (Send never blocks).
type Sender interface {
	Send(clusterID, to uint64, msgs []wire.Message) error
}

// ReadReady is a confirmed read point handed to L5.
type ReadReady struct{ Index, Ctx uint64 }

// Status is a read-only snapshot of the group state.
type Status struct {
	NodeID, Term, LeaderID uint64
	Role                   raft.Role
	Commit, Applied, Snap  uint64
	Failed                 error
}

// Stats are read-only counters (docs/L4.md §2.1).
type Stats struct {
	ProposalRounds uint64
	MergedRequests uint64
	DroppedTicks   uint64
	SendFails      uint64
	InboxBlocks    uint64
	OverlayHits    uint64
	DroppedDeliver uint64
}

var (
	// ErrStopped is returned by every method after Stop.
	ErrStopped = errors.New("group: stopped")
	// ErrRemoved is the Failed value when the node removed itself.
	ErrRemoved = errors.New("group: removed")
	// ErrFailed is returned to waiters after a fail-stop.
	ErrFailed = errors.New("group: failed")
	// errNotImplemented is the red-skeleton placeholder.
	errNotImplemented = errors.New("group: not implemented")
)

// ErrNotLeader reports a proposal to a non-leader; LeaderID is the last
// known leader (0 = unknown).
type ErrNotLeader struct{ LeaderID uint64 }

func (e ErrNotLeader) Error() string { return "group: not leader" }

// Group drives one raft group on a single loop goroutine.
type Group struct {
	cfg Config

	mu      sync.Mutex // guards lifecycle flags + stats + status cache
	started bool
	stopped bool
	failed  error

	inbox  chan []wire.Message
	reqCh  chan *request
	stopCh chan struct{}
	done   chan struct{}

	// loop-only state (D4):
	st      *raft.State
	log     *wal.Log
	meta    *meta.Store
	snap    *snapshot.Store
	hs      storage.HardState
	applied uint64
	snapIdx uint64
	now     uint64
	view    raft.LogView

	waiters    map[uint64][]chan applyResult
	awaiters   map[uint64][]chan error
	lookups    []*lookupJob
	readyQ     []ReadReady
	readyWait  []chan readyResult
	pendingReq *request

	stats       Stats
	statusCache Status
	removedAt   uint64
}

type applyResult struct {
	val any
	err error
}

type readyResult struct {
	rr  ReadReady
	err error
}

type lookupJob struct {
	index uint64
	cmd   []byte
	ctx   context.Context
	reply chan applyResult
}

// New validates cfg and builds the Group; no IO (docs/L4.md §2.1).
func New(cfg Config) (*Group, error) {
	if cfg.NodeID == 0 || cfg.ClusterID == 0 || cfg.Dir == "" || cfg.SM == nil || cfg.Transport == nil {
		return nil, errors.New("group: invalid Config")
	}
	if cfg.MaxBatch <= 0 {
		cfg.MaxBatch = 64
	}
	return &Group{
		cfg:      cfg,
		inbox:    make(chan []wire.Message, 256),
		reqCh:    make(chan *request, 256),
		stopCh:   make(chan struct{}),
		done:     make(chan struct{}),
		waiters:  make(map[uint64][]chan applyResult),
		awaiters: make(map[uint64][]chan error),
	}, nil
}

// Start recovers (§3.1) then launches the loop goroutine.
func (g *Group) Start() error { return errNotImplemented }

// Stop is idempotent; it serializes through the loop (§3.10).
func (g *Group) Stop() error { return errNotImplemented }

// Deliver hands inbound batches to the loop; blocking backpressure (§2.5).
func (g *Group) Deliver(msgs []wire.Message) {}

// Leader returns the current leader id (0, false when unknown).
func (g *Group) Leader() (uint64, bool) { return 0, false }

// Status returns a read-only snapshot.
func (g *Group) Status() Status { return Status{} }

// Stats returns read-only counters.
func (g *Group) Stats() Stats { return Stats{} }
