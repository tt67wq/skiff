// Package group is the L4 driver layer (docs/L4.md): one goroutine per
// group turns L3's []Effect into real L1/L2 IO and feeds client requests
// into the L3 pure-function state machine.
package group

import (
	"context"
	"errors"
	"io"
	"sync"

	"github.com/tt67wq/skiff/internal/raft"
	"github.com/tt67wq/skiff/internal/storage"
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
	// WalSegmentSize overrides the wal segment roll size (0 = L1 default
	// 64 MiB). Small values let compaction drop whole segments sooner.
	WalSegmentSize int64
}

// StateMachine is the application state machine (PLAN §2).
//
// Update MUST be deterministic AND idempotent: recovery replays committed
// entries after the snapshot point, so the same entry can be handed to
// Update twice (docs/L4.md §1, P2-1a). L4 only guarantees in-index-order,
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
	ProposalRounds  uint64
	MergedRequests  uint64
	SendFails       uint64
	InboxBlocks     uint64
	OverlayHits     uint64
	DroppedDeliver  uint64
	SnapshotsTaken  uint64 // adopted async/sync snapshots (v5 D-L4-20)
	SnapshotsFailed uint64 // aborted or discarded snapshots (v5 D-L4-20)
}

var (
	// ErrStopped is returned by every method after a normal Stop.
	ErrStopped = errors.New("group: stopped")
	// ErrRemoved is the Failed value when the node removed itself.
	ErrRemoved = errors.New("group: removed")
	// ErrFailed is the fallback error for waiters after a fail-stop.
	ErrFailed = errors.New("group: failed")
	// ErrInvalidConfig reports a bad Config at New.
	ErrInvalidConfig = errors.New("group: invalid Config")
	// ErrRejected reports an L3-rejected proposal (pending config, etc.).
	ErrRejected = errors.New("group: proposal rejected")
)

// ErrNotLeader reports a proposal to a non-leader; LeaderID is the last
// known leader (0 = unknown).
type ErrNotLeader struct{ LeaderID uint64 }

func (e ErrNotLeader) Error() string { return "group: not leader" }

// logIO is the mutation surface the loop needs; both *wal.Log and test
// recording wrappers satisfy it. Reads go through the view adapter.
type logIO interface {
	Append(entries []storage.Entry) error
	Sync() error
	TruncateAfter(last uint64) error
	CompactBefore(boundary uint64) error
	Reset(index, term uint64) error
	FirstIndex() uint64
	Last() (uint64, uint64, bool)
	Term(index uint64) (uint64, error)
	Read(from, to uint64) ([]storage.Entry, error)
	Close() error
}

// metaIO / snapIO mirror storage.MetaStore / storage.SnapshotStore.
type metaIO interface {
	Save(hs storage.HardState) error
	Load() (storage.HardState, bool, error)
}

type snapIO interface {
	Save(meta storage.SnapshotMeta, fn func(io.Writer) error) error
	Open() (storage.SnapshotMeta, io.ReadCloser, bool, error)
	KeepOnly(index uint64) error
}

// viewSwitch is the LogView injected into L3: it points at the wal adapter
// normally and at the overlay during a proposal round (§3.3.1). L3 keeps
// the interface value; L4 swaps the target on the loop goroutine only.
type viewSwitch struct{ cur raft.LogView }

func (v *viewSwitch) FirstIndex() uint64                           { return v.cur.FirstIndex() }
func (v *viewSwitch) LastIndex() uint64                            { return v.cur.LastIndex() }
func (v *viewSwitch) Term(i uint64) (uint64, error)                { return v.cur.Term(i) }
func (v *viewSwitch) Entries(f, t uint64) ([]storage.Entry, error) { return v.cur.Entries(f, t) }

// Group drives one raft group on a single loop goroutine.
type Group struct {
	cfg Config

	mu      sync.Mutex // lifecycle flags + stats + status cache
	started bool
	stopped bool
	failed  error
	stats   Stats
	status  Status

	inbox  chan []wire.Message
	reqCh  chan *request
	stopCh chan struct{}
	done   chan struct{}

	// loop-only state (D4):
	st       *raft.State
	log      logIO
	meta     metaIO
	snap     snapIO
	sender   Sender
	hs       storage.HardState
	snapMeta storage.SnapshotMeta
	applied  uint64
	now      uint64
	vs       *viewSwitch
	baseView raft.LogView

	waiters    map[uint64][]chan applyResult
	awaiters   map[uint64][]chan error
	lookups    []*lookupJob
	readyQ     []ReadReady
	readyWait  []chan readyResult
	pendingReq *request
	removed    bool

	overlayHits uint64
	// roundValues records index -> SM.Update result for the CURRENT round
	// (cleared at execEffects start): same-round ProposeAndWait waiters
	// answer from their OWN index, never the round's last value (P1-1).
	roundValues map[uint64]any

	snapDataCache *wire.Snapshot // per-round InstallSnapshot data cache

	// v5 async snapshot (docs/L4.md §3.11): loop-only in-flight state +
	// completion events (third select input).
	snapPending *pendingSnap
	snapDoneCh  chan snapDone
}

// pendingSnap tracks one in-flight async snapshot (§3.11.2).
type pendingSnap struct {
	meta storage.SnapshotMeta
	view SnapshotView
	stop chan struct{}
}

// snapDone is the worker's completion event (§3.11.2).
type snapDone struct {
	idx uint64
	err error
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
		return nil, ErrInvalidConfig
	}
	if cfg.MaxBatch <= 0 {
		cfg.MaxBatch = 64
	}
	g := &Group{
		cfg:        cfg,
		inbox:      make(chan []wire.Message, 256),
		reqCh:      make(chan *request, 256),
		stopCh:     make(chan struct{}),
		done:       make(chan struct{}),
		waiters:    make(map[uint64][]chan applyResult),
		awaiters:   make(map[uint64][]chan error),
		snapDoneCh: make(chan snapDone, 1),
		sender:     cfg.Transport,
	}
	g.status.NodeID = cfg.NodeID
	return g, nil
}

// Start recovers (§3.1) then launches the loop goroutine.
func (g *Group) Start() error {
	g.mu.Lock()
	if g.started {
		g.mu.Unlock()
		return errors.New("group: already started")
	}
	g.started = true
	g.mu.Unlock()
	if err := g.recoverState(); err != nil {
		g.mu.Lock()
		g.stopped = true
		g.failed = err
		g.mu.Unlock()
		close(g.done)
		return err
	}
	go g.loop()
	return nil
}

// Stop is idempotent; it serializes through the loop (§3.10, P3-5).
func (g *Group) Stop() error {
	g.mu.Lock()
	if !g.started {
		g.mu.Unlock()
		return ErrStopped
	}
	if !g.stopped {
		g.stopped = true
		close(g.stopCh)
	}
	g.mu.Unlock()
	<-g.done
	g.mu.Lock()
	failed := g.failed
	g.mu.Unlock()
	if failed != nil {
		return failed // D-L4-9
	}
	return nil
}

// Deliver hands inbound batches to the loop; blocking backpressure (§2.5).
func (g *Group) Deliver(msgs []wire.Message) {
	g.mu.Lock()
	if !g.started || g.stopped {
		g.stats.DroppedDeliver++
		g.mu.Unlock()
		return
	}
	g.mu.Unlock()
	select {
	case g.inbox <- msgs:
	default:
		g.mu.Lock()
		g.stats.InboxBlocks++
		g.mu.Unlock()
		select {
		case g.inbox <- msgs:
		case <-g.stopCh:
			g.mu.Lock()
			g.stats.DroppedDeliver++
			g.mu.Unlock()
		}
	}
}

// Leader returns the current leader id (0, false when unknown).
func (g *Group) Leader() (uint64, bool) {
	st := g.Status()
	return st.LeaderID, st.LeaderID != 0
}

// Status returns a read-only snapshot.
func (g *Group) Status() Status {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.status
}

// Stats returns read-only counters.
func (g *Group) Stats() Stats {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.stats
}

// publishStatus refreshes the mutex-guarded status cache (loop only).
func (g *Group) publishStatus() {
	g.mu.Lock()
	g.status = Status{
		NodeID:   g.cfg.NodeID,
		Term:     g.st.Term(),
		LeaderID: g.st.LeaderID(),
		Role:     g.st.Role(),
		Commit:   g.st.CommitIndex(),
		Applied:  g.applied,
		Snap:     g.snapMeta.Index,
		Failed:   g.failed,
	}
	g.mu.Unlock()
}

func (g *Group) addStats(fn func(*Stats)) {
	g.mu.Lock()
	fn(&g.stats)
	g.mu.Unlock()
}

// fail records the failure, wakes every waiter and signals the loop to
// exit; resource close happens after the loop returns (§3.10).
func (g *Group) fail(err error) {
	g.mu.Lock()
	if g.failed == nil {
		g.failed = err
	}
	failed := g.failed
	g.mu.Unlock()
	g.releaseAllWaiters(failed)
	g.mu.Lock()
	if !g.stopped {
		g.stopped = true
		close(g.stopCh)
	}
	g.status.Failed = failed
	g.mu.Unlock()
}

func (g *Group) releaseAllWaiters(err error) {
	if err == nil {
		err = ErrFailed
	}
	for idx, chs := range g.waiters {
		for _, ch := range chs {
			ch <- applyResult{nil, err}
		}
		delete(g.waiters, idx)
	}
	for idx, chs := range g.awaiters {
		for _, ch := range chs {
			ch <- err
		}
		delete(g.awaiters, idx)
	}
	for _, j := range g.lookups {
		j.reply <- applyResult{nil, err}
	}
	g.lookups = nil
	for _, ch := range g.readyWait {
		ch <- readyResult{err: err}
	}
	g.readyWait = nil
}

// requestErr is the error every request method returns once the group is
// no longer serving (§3.10: failed first, then stopped).
func (g *Group) requestErr() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.failed != nil {
		return g.failed
	}
	if !g.started || g.stopped {
		return ErrStopped
	}
	return nil
}

// submit sends a request to the loop and waits for the reply (or ctx/stop).
func (g *Group) submit(req *request, ctx context.Context) (reqResult, error) {
	if err := g.requestErr(); err != nil {
		return reqResult{}, err
	}
	req.ctx = ctx
	req.reply = make(chan reqResult, 1)
	select {
	case g.reqCh <- req:
	case <-g.stopCh:
		return reqResult{}, g.requestErrOrStopped()
	case <-ctx.Done():
		return reqResult{}, ctx.Err()
	}
	select {
	case res := <-req.reply:
		return res, res.err
	case <-g.stopCh:
		// the loop may still deliver a reply for an already-run request
		select {
		case res := <-req.reply:
			return res, res.err
		default:
		}
		return reqResult{}, g.requestErrOrStopped()
	case <-ctx.Done():
		return reqResult{}, ctx.Err()
	}
}

func (g *Group) requestErrOrStopped() error {
	if err := g.requestErr(); err != nil {
		return err
	}
	return ErrStopped
}

// refreshBaseView rebuilds the wal adapter after snapMeta changed so Term
// at the new snapshot point is answerable (loop only).
func (g *Group) refreshBaseView() {
	g.baseView = walView{log: g.log, snap: g.snapMeta}
	if _, ok := g.vs.cur.(walView); ok {
		g.vs.cur = g.baseView
	}
}
