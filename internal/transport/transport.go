package transport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tt67wq/skiff/internal/codec"
	"github.com/tt67wq/skiff/internal/wire"
)

// Transport is the L2 delivery interface (docs/L2.md §4).
type Transport interface {
	// Start begins listening; onMsg is called from connection goroutines,
	// synchronously per connection, in arrival order.
	Start(onMsg func(msgs []wire.Message)) error
	// Send enqueues msgs without blocking; an error means the batch was
	// dropped (raft retries on its next tick).
	Send(clusterID, to uint64, msgs []wire.Message) error
	// Stop shuts everything down and waits for all goroutines. Idempotent.
	Stop()
}

// AddrFunc maps (clusterID, nodeID) to a "host:port" address.
type AddrFunc func(clusterID, nodeID uint64) (string, error)

// Options configures a TCP transport. The zero value selects all defaults:
// DialTimeout 3s, WriteTimeout 5s, QueueSize 64, ReconnectMin 100ms,
// ReconnectMax 5s (clamped up to ReconnectMin if smaller).
type Options struct {
	DialTimeout   time.Duration
	WriteTimeout  time.Duration
	QueueSize     int
	ReconnectMin  time.Duration
	ReconnectMax  time.Duration
	OnUnreachable func(clusterID, nodeID uint64) // optional, nil is fine
}

var (
	// ErrQueueFull means the peer's queue is full; the batch was dropped.
	ErrQueueFull = errors.New("transport: queue is full")
	// ErrUnreachable means the peer is in reconnect backoff; nothing queued.
	ErrUnreachable = errors.New("transport: unreachable")
	// ErrStopped means Send was called before Start or after Stop.
	ErrStopped = errors.New("transport: stopped")
)

var _ Transport = (*TCP)(nil)

type peerKey struct {
	clusterID uint64
	nodeID    uint64
}

// outbound is one lazily created per-peer writer with its queue.
type outbound struct {
	key         peerKey
	queue       chan []wire.Message
	unreachable atomic.Bool // true while dialing/backoff; Send sees ErrUnreachable
}

// TCP is the TCP implementation of Transport (docs/L2.md §5).
type TCP struct {
	addr    string
	resolve AddrFunc
	opts    Options

	mu       sync.Mutex // guards lifecycle fields + peers map (never held over IO)
	started  bool
	stopped  bool
	listener net.Listener
	onMsg    func([]wire.Message)
	peers    map[peerKey]*outbound
	conns    map[net.Conn]struct{} // all live conns, for Stop to close

	stop   chan struct{}
	ctx    context.Context // canceled by Stop; makes in-flight dials abortable
	cancel context.CancelFunc
	wg     sync.WaitGroup // every goroutine spawned by this transport
}

// New creates a TCP transport. It does not listen; listening happens in Start.
// resolve must be non-nil and addr non-empty.
func New(addr string, resolve AddrFunc, opts Options) (*TCP, error) {
	if resolve == nil {
		return nil, errors.New("transport: nil resolve")
	}
	if addr == "" {
		return nil, errors.New("transport: empty addr")
	}
	if opts.DialTimeout <= 0 {
		opts.DialTimeout = 3 * time.Second
	}
	if opts.WriteTimeout <= 0 {
		opts.WriteTimeout = 5 * time.Second
	}
	if opts.QueueSize <= 0 {
		opts.QueueSize = 64
	}
	if opts.ReconnectMin <= 0 {
		opts.ReconnectMin = 100 * time.Millisecond
	}
	if opts.ReconnectMax <= 0 {
		opts.ReconnectMax = 5 * time.Second
	}
	if opts.ReconnectMax < opts.ReconnectMin {
		opts.ReconnectMax = opts.ReconnectMin
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &TCP{
		addr:    addr,
		resolve: resolve,
		opts:    opts,
		peers:   make(map[peerKey]*outbound),
		conns:   make(map[net.Conn]struct{}),
		stop:    make(chan struct{}),
		ctx:     ctx,
		cancel:  cancel,
	}, nil
}

// Start listens on the configured address. Calling it twice, or after Stop,
// returns an error. onMsg may be nil: incoming batches are then read,
// validated and dropped.
func (t *TCP) Start(onMsg func(msgs []wire.Message)) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stopped {
		return ErrStopped
	}
	if t.started {
		return errors.New("transport: already started")
	}
	ln, err := net.Listen("tcp", t.addr)
	if err != nil {
		return err // stays un-started; Start may be retried
	}
	t.listener = ln
	t.onMsg = onMsg
	t.started = true
	t.wg.Add(1)
	go t.acceptLoop(ln)
	return nil
}

// Addr returns the listener's actual address after a successful Start;
// "" before Start and after Stop.
func (t *TCP) Addr() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.listener == nil {
		return ""
	}
	return t.listener.Addr().String()
}

// Send enqueues msgs for (clusterID, to) without blocking and without IO.
// Order of checks (conductor-fixed): empty slice -> nil in any state;
// not started / stopped -> ErrStopped; resolve error -> wrapped %w error;
// peer in backoff -> ErrUnreachable; full queue -> ErrQueueFull.
func (t *TCP) Send(clusterID, to uint64, msgs []wire.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	t.mu.Lock()
	if !t.started || t.stopped {
		t.mu.Unlock()
		return ErrStopped
	}
	t.mu.Unlock()

	if _, err := t.resolve(clusterID, to); err != nil {
		return fmt.Errorf("transport: resolve (%d,%d): %w", clusterID, to, err)
	}

	t.mu.Lock()
	if t.stopped {
		t.mu.Unlock()
		return ErrStopped
	}
	key := peerKey{clusterID, to}
	p := t.peers[key]
	if p == nil {
		p = &outbound{key: key, queue: make(chan []wire.Message, t.opts.QueueSize)}
		t.peers[key] = p
		t.wg.Add(1)
		go t.writeLoop(p)
	}
	t.mu.Unlock()

	if p.unreachable.Load() {
		return ErrUnreachable
	}
	return enqueue(p.queue, msgs)
}

// enqueue is the non-blocking queue insert (white-box tested).
func enqueue(q chan []wire.Message, msgs []wire.Message) error {
	select {
	case q <- msgs:
		return nil
	default:
		return ErrQueueFull
	}
}

// Stop closes the listener and every connection, wakes all goroutines and
// waits for them. Idempotent; a no-op before Start. Start after Stop fails.
func (t *TCP) Stop() {
	t.mu.Lock()
	if t.stopped {
		t.mu.Unlock()
		return
	}
	t.stopped = true
	close(t.stop)
	t.cancel() // abort in-flight DialContext calls (P3-1: Stop must not wait DialTimeout)
	if t.listener != nil {
		t.listener.Close()
		t.listener = nil
	}
	for c := range t.conns {
		c.Close()
	}
	t.mu.Unlock()
	t.wg.Wait()
}

// trackConn registers a live connection so Stop can close it. Returns false
// if the transport is already stopping (caller must close c itself).
func (t *TCP) trackConn(c net.Conn) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stopped {
		return false
	}
	t.conns[c] = struct{}{}
	return true
}

func (t *TCP) untrackConn(c net.Conn) {
	t.mu.Lock()
	delete(t.conns, c)
	t.mu.Unlock()
}

func (t *TCP) acceptLoop(ln net.Listener) {
	defer t.wg.Done()
	for {
		conn, err := ln.Accept()
		if err != nil {
			// Only a closed listener ends the loop. Temporary errors
			// (EMFILE / ECONNABORTED style) must not silently stop serving
			// (T-18R P2-1): back off briefly, interruptible by Stop, retry.
			if errors.Is(err, net.ErrClosed) {
				return
			}
			select {
			case <-t.stop:
				return
			default:
			}
			if !t.sleepBackoff(5 * time.Millisecond) {
				return
			}
			continue
		}
		if !t.trackConn(conn) {
			conn.Close()
			return
		}
		t.wg.Add(1)
		go t.readLoop(conn)
	}
}

// helloPayload builds the first-frame payload:
// U64(clusterID) | U64(nodeID) | uvarint wire.ProtocolVersion.
func helloPayload(clusterID, nodeID uint64) []byte {
	var e codec.Encoder
	e.U64(clusterID)
	e.U64(nodeID)
	e.U64(wire.ProtocolVersion)
	return e.Bytes()
}

// readHello reads and validates the hello frame, including the protocol
// version: a mismatch returns wire.ErrVersion (readLoop closes the connection
// without calling onMsg); an old two-field hello yields codec.ErrShort.
// Identity is informational only; message From fields are never overridden.
func readHello(conn net.Conn) (clusterID, nodeID uint64, err error) {
	payload, err := codec.ReadFrame(conn, 64)
	if err != nil {
		return 0, 0, err
	}
	d := codec.NewDecoder(payload)
	if clusterID, err = d.U64(); err != nil {
		return 0, 0, err
	}
	if nodeID, err = d.U64(); err != nil {
		return 0, 0, err
	}
	version, err := d.U64()
	if err != nil {
		return 0, 0, err
	}
	if version != wire.ProtocolVersion {
		return 0, 0, wire.ErrVersion
	}
	if err = d.Done(); err != nil {
		return 0, 0, err
	}
	return clusterID, nodeID, nil
}

func (t *TCP) readLoop(conn net.Conn) {
	defer t.wg.Done()
	defer t.untrackConn(conn)
	defer conn.Close()
	if _, _, err := readHello(conn); err != nil {
		return // bad hello: close, never call onMsg
	}
	for {
		msgs, err := wire.ReadBatch(conn, 0)
		if err != nil {
			return // any frame error closes the connection; partial batch dropped
		}
		if t.onMsg != nil {
			t.onMsg(msgs) // synchronous, per-connection arrival order
		}
		select {
		case <-t.stop:
			return
		default:
		}
	}
}

// writeLoop owns one outbound peer: dial with backoff, hello, drain queue.
// The address is re-resolved before every dial attempt so a restarted peer
// on a new port is picked up (Send's resolve only surfaces caller errors).
func (t *TCP) writeLoop(p *outbound) {
	defer t.wg.Done()
	backoff := t.opts.ReconnectMin
	var conn net.Conn
	closeConn := func() {
		if conn != nil {
			t.untrackConn(conn)
			conn.Close()
			conn = nil
		}
	}
	defer closeConn()

	for {
		select {
		case <-t.stop:
			return
		default:
		}
		if conn == nil {
			// The unreachable flag is set only on failure: while the first
			// dial is in flight Send may still enqueue (queue absorbs it).
			addr, err := t.resolve(p.key.clusterID, p.key.nodeID)
			var c net.Conn
			if err == nil {
				// DialContext with the Stop-cancelable ctx: Stop aborts an
				// in-flight dial immediately instead of waiting DialTimeout.
				d := net.Dialer{Timeout: t.opts.DialTimeout}
				c, err = d.DialContext(t.ctx, "tcp", addr)
			}
			if err != nil {
				t.notifyUnreachable(p)
				if !t.sleepBackoff(backoff) {
					return
				}
				backoff *= 2
				if backoff > t.opts.ReconnectMax {
					backoff = t.opts.ReconnectMax
				}
				continue
			}
			if !t.trackConn(c) {
				c.Close()
				return
			}
			conn = c
			conn.SetWriteDeadline(time.Now().Add(t.opts.WriteTimeout))
			if err := codec.WriteFrame(conn, helloPayload(p.key.clusterID, p.key.nodeID)); err != nil {
				closeConn()
				t.notifyUnreachable(p)
				backoff = t.opts.ReconnectMin
				if !t.sleepBackoff(backoff) {
					return
				}
				backoff *= 2
				continue
			}
			backoff = t.opts.ReconnectMin
			p.unreachable.Store(false)
		}

		// Connected: block for one batch, then drain what's already queued,
		// stopping once the accumulated count reaches wire.MaxBatchMsgs.
		// The batch may exceed 256 by the last drained slice; WriteBatch
		// splits it into multiple frames, so nothing is dropped and nothing
		// is put back into the queue.
		var batch []wire.Message
		select {
		case <-t.stop:
			return
		case msgs := <-p.queue:
			batch = msgs
		}
	drain:
		for len(batch) < wire.MaxBatchMsgs {
			select {
			case msgs := <-p.queue:
				batch = append(batch, msgs...)
			default:
				break drain
			}
		}
		conn.SetWriteDeadline(time.Now().Add(t.opts.WriteTimeout))
		if err := wire.WriteBatch(conn, batch); err != nil {
			closeConn() // batch dropped; raft retries
			t.notifyUnreachable(p)
			backoff = t.opts.ReconnectMin
			if !t.sleepBackoff(backoff) {
				return
			}
			backoff *= 2
			continue
		}
	}
}

func (t *TCP) notifyUnreachable(p *outbound) {
	p.unreachable.Store(true)
	if t.opts.OnUnreachable != nil {
		t.opts.OnUnreachable(p.key.clusterID, p.key.nodeID)
	}
}

// sleepBackoff waits d, interruptible by Stop. Returns false if stopping.
func (t *TCP) sleepBackoff(d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-t.stop:
		return false
	}
}
