package group

import (
	"context"

	"github.com/tt67wq/skiff/internal/raft"
)

type reqKind uint8

const (
	reqPropose reqKind = iota
	reqProposeCC
	reqProposeWait
	reqAwait
	reqRead
	reqCancelRead
	reqNextReady
	reqLookup
	reqStatus
	reqSwap // test-only: replace stores/sender with wrappers on the loop
)

type request struct {
	kind      reqKind
	cmd       []byte
	cc        raft.ConfigChange
	index     uint64
	ctx64     uint64
	ctx       context.Context
	reply     chan reqResult
	waitCh    chan error       // AwaitApplied
	waitRR    chan readyResult // NextReady
	waitApply chan applyResult // LookupAfter / ProposeAndWait
	swap      *swapReq
}

type reqResult struct {
	index uint64
	val   any
	rr    ReadReady
	st    Status
	err   error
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

// Propose appends cmd on the leader; replies after the round's effects ran.
func (g *Group) Propose(cmd []byte) (uint64, error) {
	res, err := g.submit(&request{kind: reqPropose, cmd: cmd}, context.Background())
	return res.index, err
}

// ProposeAndWait = Propose + wait for the apply result.
func (g *Group) ProposeAndWait(ctx context.Context, cmd []byte) (any, error) {
	if err := g.requestErr(); err != nil {
		return nil, err
	}
	req := &request{
		kind:      reqProposeWait,
		cmd:       cmd,
		ctx:       ctx,
		reply:     make(chan reqResult, 1),
		waitApply: make(chan applyResult, 1),
	}
	select {
	case g.reqCh <- req:
	case <-g.stopCh:
		return nil, g.requestErrOrStopped()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	var res reqResult
	select {
	case res = <-req.reply:
	case <-g.stopCh:
		select {
		case res = <-req.reply:
		default:
			return nil, g.requestErrOrStopped()
		}
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if res.err != nil {
		return nil, res.err
	}
	select {
	case ar := <-req.waitApply:
		return ar.val, ar.err
	case <-g.stopCh:
		select {
		case ar := <-req.waitApply:
			return ar.val, ar.err
		default:
		}
		return nil, g.requestErrOrStopped()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// ProposeConfigChange proposes a single-step membership change.
func (g *Group) ProposeConfigChange(cc raft.ConfigChange) (uint64, error) {
	res, err := g.submit(&request{kind: reqProposeCC, cc: cc}, context.Background())
	return res.index, err
}

// AwaitApplied waits until index is applied (nil immediately if already).
func (g *Group) AwaitApplied(ctx context.Context, index uint64) error {
	if err := g.requestErr(); err != nil {
		return err
	}
	req := &request{
		kind:   reqAwait,
		index:  index,
		ctx:    ctx,
		waitCh: make(chan error, 1),
	}
	select {
	case g.reqCh <- req:
	case <-g.stopCh:
		return g.requestErrOrStopped()
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-req.waitCh:
		return err
	case <-g.stopCh:
		select {
		case err := <-req.waitCh:
			return err
		default:
		}
		return g.requestErrOrStopped()
	case <-ctx.Done():
		return ctx.Err()
	}
}

// RequestReadIndex passes ctx through to L3.
func (g *Group) RequestReadIndex(ctx uint64) error {
	_, err := g.submit(&request{kind: reqRead, ctx64: ctx}, context.Background())
	return err
}

// CancelReadIndex passes through to L3; idempotent. Fire-and-forget: a
// cancelled read must not block on a busy loop.
func (g *Group) CancelReadIndex(ctx uint64) {
	if g.requestErr() != nil {
		return
	}
	select {
	case g.reqCh <- &request{kind: reqCancelRead, ctx64: ctx}:
	case <-g.stopCh:
	default:
		// queue full: enqueue blocking with stop escape (rare)
		select {
		case g.reqCh <- &request{kind: reqCancelRead, ctx64: ctx}:
		case <-g.stopCh:
		}
	}
}

// NextReady takes one confirmed read point (blocks until ready or ctx done).
func (g *Group) NextReady(ctx context.Context) (ReadReady, error) {
	if err := g.requestErr(); err != nil {
		return ReadReady{}, err
	}
	req := &request{
		kind:   reqNextReady,
		ctx:    ctx,
		waitRR: make(chan readyResult, 1),
	}
	select {
	case g.reqCh <- req:
	case <-g.stopCh:
		return ReadReady{}, g.requestErrOrStopped()
	case <-ctx.Done():
		return ReadReady{}, ctx.Err()
	}
	select {
	case rr := <-req.waitRR:
		return rr.rr, rr.err
	case <-g.stopCh:
		select {
		case rr := <-req.waitRR:
			return rr.rr, rr.err
		default:
		}
		return ReadReady{}, g.requestErrOrStopped()
	case <-ctx.Done():
		return ReadReady{}, ctx.Err()
	}
}

// LookupAfter runs SM.Lookup once applied >= index.
func (g *Group) LookupAfter(ctx context.Context, index uint64, cmd []byte) (any, error) {
	if err := g.requestErr(); err != nil {
		return nil, err
	}
	req := &request{
		kind:      reqLookup,
		index:     index,
		cmd:       cmd,
		ctx:       ctx,
		waitApply: make(chan applyResult, 1),
	}
	select {
	case g.reqCh <- req:
	case <-g.stopCh:
		return nil, g.requestErrOrStopped()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case ar := <-req.waitApply:
		return ar.val, ar.err
	case <-g.stopCh:
		select {
		case ar := <-req.waitApply:
			return ar.val, ar.err
		default:
		}
		return nil, g.requestErrOrStopped()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
