// Package transport moves wire message batches between nodes over TCP
// (docs/L2.md §4–§5). It contains no raft logic: Send never blocks, lost
// messages are retried by raft ticks.
package transport

import (
	"errors"
	"time"

	"github.com/tt67wq/skiff/internal/wire"
)

// Transport is the L2 delivery interface (docs/L2.md §4).
type Transport interface {
	// Start begins listening; onMsg is called from connection goroutines.
	Start(onMsg func(msgs []wire.Message)) error
	// Send enqueues msgs without blocking; an error means the batch was dropped.
	Send(clusterID, to uint64, msgs []wire.Message) error
	// Stop shuts everything down and waits for all goroutines. Idempotent.
	Stop()
}

// AddrFunc maps (clusterID, nodeID) to a "host:port" address.
type AddrFunc func(clusterID, nodeID uint64) (string, error)

// Options configures a TCP transport. The zero value selects all defaults.
type Options struct {
	DialTimeout   time.Duration                  // default 3s
	WriteTimeout  time.Duration                  // default 5s
	QueueSize     int                            // per-peer queue capacity in batches, default 64
	ReconnectMin  time.Duration                  // default 100ms
	ReconnectMax  time.Duration                  // default 5s
	OnUnreachable func(clusterID, nodeID uint64) // optional, nil is fine
}

var (
	// ErrQueueFull means the peer's queue is full; the batch was dropped.
	ErrQueueFull = errors.New("transport: queue is full")
	// ErrUnreachable means the peer is in reconnect backoff; nothing was queued.
	ErrUnreachable = errors.New("transport: unreachable")
	// ErrStopped means Send was called before Start or after Stop.
	ErrStopped = errors.New("transport: stopped")
)

var errNotImplemented = errors.New("transport: not implemented")

// TCP is the TCP implementation of Transport.
type TCP struct{}

var _ Transport = (*TCP)(nil)

// New creates a TCP transport. It does not listen; call Start.
func New(addr string, resolve AddrFunc, opts Options) (*TCP, error) {
	return nil, errNotImplemented
}

// Start implements Transport.
func (t *TCP) Start(onMsg func(msgs []wire.Message)) error { return errNotImplemented }

// Send implements Transport.
func (t *TCP) Send(clusterID, to uint64, msgs []wire.Message) error { return errNotImplemented }

// Stop implements Transport.
func (t *TCP) Stop() {}

// Addr returns the listener's actual address after Start, "" otherwise.
func (t *TCP) Addr() string { return "" }

// enqueue is the non-blocking queue insert used by Send (white-box tested).
func enqueue(q chan []wire.Message, msgs []wire.Message) error { return errNotImplemented }
