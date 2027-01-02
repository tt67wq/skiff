package session

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"sync"

	"github.com/tt67wq/skiff/internal/group"
)

var (
	ErrReaderExists = errors.New("session: reader already exists for group")
	ErrReaderClosed = errors.New("session: reader closed")
)

var errTrailingSnapshot = errors.New("session: trailing bytes after inner snapshot")

// one Reader per group (§3.4): package-level registry, both constructors.
var readers = struct {
	mu sync.Mutex
	m  map[*group.Group]struct{}
}{m: make(map[*group.Group]struct{})}

// Reader serves linearizable reads on one group. Concurrent-safe.
// One per group; Close is idempotent; terminal errors are sticky (§3.4).
type Reader struct {
	g       *group.Group
	mu      sync.Mutex
	pending map[uint64]chan uint64 // id -> ready index (buffered 1)
	err     error                  // sticky terminal error (Close/Stop/fail)
	closed  bool
	seed    uint64
	counter uint64
	cancel  context.CancelFunc
	done    chan struct{}
}

func NewReader(g *group.Group) (*Reader, error) {
	var b [8]byte
	seed := uint64(0x9E3779B97F4A7C15) // fixed non-zero fallback (D-L5-5)
	if _, err := rand.Read(b[:]); err == nil {
		if s := binary.LittleEndian.Uint64(b[:]); s != 0 {
			seed = s
		}
	}
	return NewReaderWithSeed(g, seed)
}

func NewReaderWithSeed(g *group.Group, seed uint64) (*Reader, error) {
	readers.mu.Lock()
	if _, ok := readers.m[g]; ok {
		readers.mu.Unlock()
		return nil, ErrReaderExists
	}
	readers.m[g] = struct{}{}
	readers.mu.Unlock()
	if seed == 0 {
		seed = 0x9E3779B97F4A7C15
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &Reader{
		g: g, pending: make(map[uint64]chan uint64),
		seed: seed, cancel: cancel, done: make(chan struct{}),
	}
	go r.pump(ctx)
	return r, nil
}

func (r *Reader) deregister() {
	readers.mu.Lock()
	delete(readers.m, r.g)
	readers.mu.Unlock()
}

// pump is the ONLY NextReady consumer and stays resident until Close or
// group death (§3.4 P3-4 note): a per-read pump would swallow Readys.
func (r *Reader) pump(ctx context.Context) {
	defer close(r.done)
	for {
		rr, err := r.g.NextReady(ctx)
		if err != nil {
			r.mu.Lock()
			if r.err == nil {
				r.err = err
			}
			for id, ch := range r.pending {
				close(ch) // wake all waiters; they re-check r.err
				delete(r.pending, id)
			}
			r.mu.Unlock()
			r.deregister() // P2-2: group death frees the registry entry
			return
		}
		r.mu.Lock()
		ch, ok := r.pending[rr.Ctx]
		if ok {
			delete(r.pending, rr.Ctx)
		}
		r.mu.Unlock()
		if ok {
			ch <- rr.Index // buffered 1: never blocks
		}
		// !ok: late/timed-out Ready — drop silently
	}
}

// nextID: splitmix64(seed+counter), skips 0; monotonic counter keeps ids
// unique within the process for this Reader (§3.4).
func (r *Reader) nextID() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	for {
		r.counter++
		z := r.seed + r.counter
		z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
		z = (z ^ (z >> 27)) * 0x94D049BB133111EB
		z ^= z >> 31
		if z != 0 {
			return z
		}
	}
}

// Test seams (docs/L4.md §7 precedent): allow counting/injection in
// white-box tests; production always uses the real group methods.
// Tests must restore via defer; t.Parallel is banned in this package.
var requestReadIndex = func(g *group.Group, id uint64) error { return g.RequestReadIndex(id) }
var cancelReadIndex = func(g *group.Group, id uint64) { g.CancelReadIndex(id) }

// SyncRead: ReadIndex confirm -> wait applied -> Lookup (§3.4). Timeout
// cancels the L3 read (S5); a late Ready is dropped by the pump.
func (r *Reader) SyncRead(ctx context.Context, cmd []byte) (any, error) {
	r.mu.Lock()
	if r.err != nil {
		err := r.err
		r.mu.Unlock()
		return nil, err
	}
	r.mu.Unlock()
	id := r.nextID()
	ch := make(chan uint64, 1)
	r.mu.Lock()
	if r.err != nil { // terminal error raced registration
		err := r.err
		r.mu.Unlock()
		return nil, err
	}
	r.pending[id] = ch
	r.mu.Unlock()
	// RequestReadIndex submits with context.Background upstream (it
	// blocks until the loop replies), so race it against the caller ctx
	// here: S5 requires the caller's deadline to win even while the
	// loop is busy (finding recorded in reviews/T-43-report.md).
	reqDone := make(chan error, 1)
	abort := make(chan struct{})
	go func() {
		err := requestReadIndex(r.g, id)
		// P2-1: if the caller already timed out, our cancel may have
		// reached the loop BEFORE this reqRead was processed (no-op on
		// a not-yet-registered read point). The request has now been
		// processed (registered or failed): re-cancel AFTER it, so a
		// late registration can never leak. CancelReadIndex is
		// idempotent — the double cancel is harmless.
		select {
		case <-abort:
			cancelReadIndex(r.g, id)
		default:
		}
		reqDone <- err
	}()
	select {
	case err := <-reqDone:
		if err != nil {
			r.mu.Lock()
			delete(r.pending, id)
			err2 := r.err
			r.mu.Unlock()
			if err2 != nil {
				return nil, err2
			}
			return nil, err
		}
	case <-ctx.Done():
		close(abort) // arm the compensating cancel (P2-1)
		cancelReadIndex(r.g, id)
		r.mu.Lock()
		delete(r.pending, id)
		r.mu.Unlock()
		return nil, ctx.Err()
	case <-r.done:
		close(abort) // reader/group died mid-submit: same compensation
		r.mu.Lock()
		delete(r.pending, id)
		err := r.err
		r.mu.Unlock()
		return nil, err
	}
	return r.waitReady(ctx, id, ch, cmd)
}

// waitReady waits for the confirmed read point, the caller deadline, or
// Reader/group death (§3.4 second select).
func (r *Reader) waitReady(ctx context.Context, id uint64, ch chan uint64, cmd []byte) (any, error) {
	// P3-3: a Ready already buffered must win over r.done — the read
	// point was confirmed before the pump exited; discarding it would
	// turn a successful read into a terminal error (§3.4 ch-first).
	select {
	case idx, ok := <-ch:
		if ok {
			return r.g.LookupAfter(ctx, idx, cmd)
		}
	default:
	}
	select {
	case idx, ok := <-ch:
		if !ok { // pump exited: terminal error
			r.mu.Lock()
			err := r.err
			r.mu.Unlock()
			return nil, err
		}
		return r.g.LookupAfter(ctx, idx, cmd)
	case <-ctx.Done():
		cancelReadIndex(r.g, id) // S5: cancel on timeout
		r.mu.Lock()
		delete(r.pending, id)
		r.mu.Unlock()
		return nil, ctx.Err()
	case <-r.done:
		r.mu.Lock()
		delete(r.pending, id)
		err := r.err
		r.mu.Unlock()
		return nil, err
	}
}

// StaleRead reads the locally applied state immediately; never touches
// L3 read machinery (S6, CR-3).
func (r *Reader) StaleRead(ctx context.Context, cmd []byte) (any, error) {
	r.mu.Lock()
	if r.err != nil {
		err := r.err
		r.mu.Unlock()
		return nil, err
	}
	r.mu.Unlock()
	return r.g.LookupAfter(ctx, 0, cmd)
}

// Close stops the pump; idempotent; sticky ErrReaderClosed takes priority
// over the pump's ctx.Canceled (§3.4 P2-2 unified).
func (r *Reader) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	r.err = ErrReaderClosed
	r.mu.Unlock()
	r.cancel()
	<-r.done
	r.deregister()
	return nil
}
