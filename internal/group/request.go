package group

import (
	"context"

	"github.com/tt67wq/skiff/internal/raft"
)

type reqKind uint8

const (
	reqPropose reqKind = iota
	reqProposeCC
	reqAwait
	reqRead
	reqCancelRead
	reqNextReady
	reqLookup
	reqStatus
	reqSwap // test-only: replace stores with recording wrappers on the loop
)

type request struct {
	kind  reqKind
	cmd   []byte
	cc    raft.ConfigChange
	index uint64
	ctx64 uint64
	ctx   context.Context
	reply chan reqResult
	swap  *swapReq
}

type reqResult struct {
	index uint64
	val   any
	rr    ReadReady
	st    Status
	err   error
}

// Propose appends cmd on the leader; replies after the round's effects ran.
func (g *Group) Propose(cmd []byte) (uint64, error) { return 0, errNotImplemented }

// ProposeAndWait = Propose + wait for the apply result.
func (g *Group) ProposeAndWait(ctx context.Context, cmd []byte) (any, error) {
	return nil, errNotImplemented
}

// ProposeConfigChange proposes a single-step membership change.
func (g *Group) ProposeConfigChange(cc raft.ConfigChange) (uint64, error) {
	return 0, errNotImplemented
}

// AwaitApplied waits until index is applied (nil immediately if already).
func (g *Group) AwaitApplied(ctx context.Context, index uint64) error { return errNotImplemented }

// RequestReadIndex passes ctx through to L3.
func (g *Group) RequestReadIndex(ctx uint64) error { return errNotImplemented }

// CancelReadIndex passes through to L3; idempotent.
func (g *Group) CancelReadIndex(ctx uint64) {}

// NextReady takes one confirmed read point (blocks until ready or ctx done).
func (g *Group) NextReady(ctx context.Context) (ReadReady, error) {
	return ReadReady{}, errNotImplemented
}

// LookupAfter runs SM.Lookup once applied >= index.
func (g *Group) LookupAfter(ctx context.Context, index uint64, cmd []byte) (any, error) {
	return nil, errNotImplemented
}

// swapReq carries recording-store wrappers (tests install them on the loop
// goroutine; production never sends reqSwap).
type swapReq struct {
	rl     any
	rm     any
	rs     any
	sender Sender
	done   chan struct{}
}
