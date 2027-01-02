package skiff

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/tt67wq/skiff/internal/fileutil"
	"github.com/tt67wq/skiff/internal/session"
	"github.com/tt67wq/skiff/internal/transport"
	"github.com/tt67wq/skiff/internal/wire"
)

var (
	ErrHostClosed     = errors.New("skiff: host closed")
	ErrClusterExists  = errors.New("skiff: cluster already started")
	ErrUnknownCluster = errors.New("skiff: unknown cluster")
	ErrNodeMismatch   = errors.New("skiff: node mismatch")
)

// Host is one process-level multi-group registry + one shared transport
// + one tick source (docs/L6.md). All methods are concurrency-safe; h.mu
// guards only registry lookups (the *cluster pointer is used after
// unlock). After Close returns, NEW calls get ErrHostClosed; in-flight
// calls get the L4/L5 stop errors (ErrStopped/ErrReaderClosed).
type Host struct {
	mu       sync.Mutex
	cfg      HostConfig
	clusters map[uint64]*cluster
	tr       transport.Transport
	selfTr   bool // self-built transport (Close stops it; injected too per §3.2)
	closed   bool

	tickDone  chan struct{}
	tickWG    sync.WaitGroup
	deliverWG sync.WaitGroup
	startWG   sync.WaitGroup // in-flight StartCluster; Close drains it (T-52 P2-1)
	closeDone chan struct{}  // closed when the FIRST Close fully finished
	firstErr  error

	droppedUnknown uint64
	droppedFull    map[uint64]uint64
}

// NewHost validates cfg, creates the data root, builds/starts the shared
// transport and the tick fan-out (§1 steps 1-6, D-L6-12).
func NewHost(cfg HostConfig) (*Host, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if err := fileutil.MkdirAll(cfg.Dir); err != nil {
		return nil, err
	}
	h := &Host{
		cfg:         cfg,
		clusters:    make(map[uint64]*cluster),
		tickDone:    make(chan struct{}),
		closeDone:   make(chan struct{}),
		droppedFull: make(map[uint64]uint64),
	}
	if cfg.Transport != nil {
		h.tr = cfg.Transport
	} else {
		tr, err := transport.New(cfg.ListenAddr, h.addrFunc, transport.Options{OnUnreachable: cfg.OnUnreachable})
		if err != nil {
			return nil, err
		}
		h.tr = tr
		h.selfTr = true
	}
	// injected substitutes are Started too (mem.Node registers onMsg here)
	if err := h.tr.Start(h.onMsg); err != nil {
		if h.selfTr {
			h.tr.Stop()
		}
		return nil, err
	}
	h.tickWG.Add(1)
	go h.tickLoop()
	return h, nil
}

// Addr returns the shared transport's actual listen address (backfill
// for ":0"); injected substitutes always return "" (§2.1).
func (h *Host) Addr() string {
	if h.selfTr {
		if a, ok := h.tr.(interface{ Addr() string }); ok {
			return a.Addr()
		}
	}
	return ""
}

func (h *Host) addrFunc(cid, nid uint64) (string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if c := h.clusters[cid]; c != nil {
		if addr, ok := c.nodes[nid]; ok {
			return addr, nil
		}
	}
	return "", fmt.Errorf("skiff: unknown peer (%d,%d)", cid, nid)
}

// onMsg runs on transport connection goroutines: registry lookup +
// non-blocking enqueue ONLY (H3). Full queue -> drop the batch and count;
// raft tick retransmission heals (§3.2).
func (h *Host) onMsg(msgs []wire.Message) {
	h.mu.Lock()
	byC := map[uint64][]wire.Message{}
	for _, m := range msgs {
		byC[m.ClusterID] = append(byC[m.ClusterID], m)
	}
	for cid, batch := range byC {
		c := h.clusters[cid]
		if c == nil {
			h.droppedUnknown++
			continue
		}
		select {
		case c.deliverCh <- batch:
		default:
			h.droppedFull[cid]++
		}
	}
	h.mu.Unlock()
}

// tickLoop fans one tick source out to every cluster's buffered-1 chan;
// full -> drop + count (§3.4). Never closes c.ticks (P3-3).
func (h *Host) tickLoop() {
	defer h.tickWG.Done()
	var ticks <-chan time.Time
	var ticker *time.Ticker
	if h.cfg.Ticks != nil {
		ticks = h.cfg.Ticks
	} else {
		ticker = time.NewTicker(h.cfg.TickInterval) // the ONLY time source in production (§3.4)
		defer ticker.Stop()
		ticks = ticker.C
	}
	for {
		select {
		case <-h.tickDone:
			return
		case _, ok := <-ticks:
			if !ok {
				return
			}
		}
		h.mu.Lock()
		cs := make([]*cluster, 0, len(h.clusters))
		for _, c := range h.clusters {
			cs = append(cs, c)
		}
		h.mu.Unlock()
		for _, c := range cs {
			select {
			case c.ticks <- struct{}{}:
			default:
				c.droppedTicks++
			}
		}
	}
}

// lookup returns the cluster pointer under h.mu; the caller uses it
// after unlock (L4/L5 own their concurrency contracts).
func (h *Host) lookup(cid uint64) (*cluster, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, ErrHostClosed
	}
	c := h.clusters[cid]
	if c == nil {
		return nil, ErrUnknownCluster
	}
	return c, nil
}

// Leader reports the last-known leader (L4 round-end snapshot, may lag
// one round). Unknown cluster / closed host -> (0,false).
func (h *Host) Leader(clusterID uint64) (uint64, bool) {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return 0, false
	}
	c := h.clusters[clusterID]
	h.mu.Unlock()
	if c == nil {
		return 0, false
	}
	return c.g.Leader()
}

// Close is idempotent: mark closed, drain in-flight StartCluster calls,
// stop every cluster serially (first error kept, all stopped), stop
// transport, stop fan-out, wait for all deliver goroutines (§3.5).
// Concurrent callers ALL wait for the first Close to finish before
// returning (T-52 P2-1: "Close returned => resources reclaimed" holds
// for every caller, not just the first).
func (h *Host) Close() error {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		<-h.closeDone // concurrent Close waits for the first to finish
		return h.closeErr()
	}
	h.closed = true
	h.mu.Unlock()
	// Drain in-flight StartCluster: after closed is set, any Start that
	// already passed its first check sees closed at registration and
	// rolls back; startWG.Wait guarantees no Start is still building
	// when we snapshot the registry (no ghost cluster after Close).
	h.startWG.Wait()
	h.mu.Lock()
	cs := make([]*cluster, 0, len(h.clusters))
	for _, c := range h.clusters {
		cs = append(cs, c)
	}
	h.clusters = make(map[uint64]*cluster)
	h.mu.Unlock()
	var firstErr error
	for _, c := range cs {
		if err := h.stopCluster(c); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	h.tr.Stop()
	close(h.tickDone)
	h.tickWG.Wait()
	h.deliverWG.Wait()
	h.mu.Lock()
	h.firstErr = firstErr
	h.mu.Unlock()
	close(h.closeDone)
	return firstErr
}

func (h *Host) closeErr() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.firstErr
}

// GetSession registers a fresh client and waits for the register entry
// to APPLY before returning the handle (§2.1.1). Failure returns no
// handle; retry regenerates the ClientID (late register is harmless).
func (h *Host) GetSession(ctx context.Context, clusterID uint64) (*Session, error) {
	c, err := h.lookup(clusterID)
	if err != nil {
		return nil, err
	}
	clientID, err := newClientID()
	if err != nil {
		return nil, err
	}
	if _, err := c.g.ProposeAndWait(ctx, session.EncodeRegister(clientID)); err != nil {
		return nil, err
	}
	return session.NewSession(clusterID, clientID)
}

func newClientID() (uint64, error) {
	var b [8]byte
	for i := 0; i < 2; i++ {
		if _, err := rand.Read(b[:]); err != nil {
			return 0, err
		}
		if v := binary.LittleEndian.Uint64(b[:]); v != 0 {
			return v, nil
		}
	}
	return 0, errors.New("skiff: cannot generate non-zero clientID")
}
