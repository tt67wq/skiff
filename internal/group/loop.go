package group

import (
	"github.com/tt67wq/skiff/internal/raft"
	"github.com/tt67wq/skiff/internal/wire"
)

// loop is the single goroutine driving L3 + IO (§3.2).
func (g *Group) loop() {
	defer func() {
		// v5 §3.10: converge an in-flight async writer BEFORE closing
		// the log / SM (WriteTo is reading the SM).
		if g.st != nil {
			g.cancelPending()
		}
		// resources close AFTER the current round finished (P3-5)
		if g.log != nil {
			g.log.Close()
		}
		g.cfg.SM.Close()
		g.releaseAllWaiters(g.requestErrOrStopped())
		g.mu.Lock()
		if !g.stopped {
			g.stopped = true
			close(g.stopCh)
		}
		g.mu.Unlock()
		close(g.done)
	}()
	for {
		// two-level select: pendingReq has strict priority (P3-2)
		if g.pendingReq != nil {
			req := g.pendingReq
			g.pendingReq = nil
			g.runReq(req)
			if g.isStopped() {
				return
			}
			continue
		}
		select {
		case <-g.stopCh:
			return
		default:
		}
		select {
		case <-g.stopCh:
			return
		case <-g.cfg.Ticks:
			g.now++
			g.runRound(g.st.Tick(g.now))
		case msgs := <-g.inbox:
			for _, m := range msgs {
				g.runRound(g.st.Step(m))
				if g.isStopped() {
					return
				}
			}
		case req := <-g.reqCh:
			g.runReq(req)
		case res := <-g.snapDoneCh:
			g.handleSnapDone(res) // v5: async completion (§3.11.2)
		}
		if g.isStopped() {
			return
		}
	}
}

func (g *Group) isStopped() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.stopped
}

// runRound executes one single-input round: effects in L3 order (§3.2).
func (g *Group) runRound(effs []raft.Effect) {
	g.execEffects(effs)
	g.afterRound()
}

// afterRound publishes status and handles remove-self shutdown (§3.7).
func (g *Group) afterRound() {
	// Apply catch-up: L3's followerCommit may bump appliedIndex within a
	// Step whose Persist entries were not yet in the LogView when L3 read
	// them (empty EffectApply). The entries ARE in the wal now (Persist
	// executed this round) — apply the gap so l4.applied == st.AppliedIndex
	// (G5).
	if g.failed == nil && g.st != nil && g.st.AppliedIndex() > g.applied {
		entries, err := g.log.Read(g.applied+1, g.st.AppliedIndex())
		if err != nil {
			g.fail(err)
		} else if uint64(len(entries)) == g.st.AppliedIndex()-g.applied {
			if err := g.doApply(raft.Effect{Entries: entries}); err != nil {
				g.fail(err)
			}
		} else {
			g.fail(errorString("group: apply catch-up short read"))
		}
	}
	if g.removed && g.failed == nil {
		g.fail(ErrRemoved)
	}
	if g.st != nil {
		g.publishStatus()
	}
}

func (g *Group) runReq(req *request) {
	if isProposal(req.kind) {
		g.runProposalRound(req)
		return
	}
	g.runNonProposal(req)
	g.afterRound()
}

// runNonProposal handles every non-Propose request kind on the loop.
func (g *Group) runNonProposal(req *request) {
	switch req.kind {
	case reqAwait:
		if g.applied >= req.index {
			req.waitCh <- nil
			return
		}
		g.awaiters[req.index] = append(g.awaiters[req.index], req.waitCh)
	case reqRead:
		effs := g.st.RequestReadIndex(req.ctx64)
		g.execEffects(effs)
		req.reply <- reqResult{}
	case reqCancelRead:
		g.st.CancelReadIndex(req.ctx64)
	case reqNextReady:
		if len(g.readyQ) > 0 {
			rr := g.readyQ[0]
			g.readyQ = g.readyQ[1:]
			req.waitRR <- readyResult{rr: rr}
			return
		}
		g.readyWait = append(g.readyWait, req.waitRR)
	case reqLookup:
		if g.applied >= req.index {
			val, err := g.cfg.SM.Lookup(req.cmd)
			req.waitApply <- applyResult{val, err}
			return
		}
		g.lookups = append(g.lookups, &lookupJob{index: req.index, cmd: req.cmd, ctx: req.ctx, reply: req.waitApply})
	case reqStatus:
		req.reply <- reqResult{st: g.Status()}
	case reqSwap:
		s := req.swap
		if s.rl != nil {
			g.log = s.rl.(logIO)
		}
		if s.rm != nil {
			g.meta = s.rm.(metaIO)
		}
		if s.rs != nil {
			g.snap = s.rs.(snapIO)
		}
		if s.sender != nil {
			g.sender = s.sender
		}
		close(s.done)
	default:
		g.fail(errBadKind)
	}
}

// runProposalRound batches Propose/ProposeConfigChange (§3.2): drain up to
// MaxBatch, stage appends in the overlay, merge Persists to the front.
func (g *Group) runProposalRound(first *request) {
	batch := []*request{first}
drain:
	for len(batch) < g.cfg.MaxBatch {
		select {
		case req := <-g.reqCh:
			if isProposal(req.kind) {
				batch = append(batch, req)
			} else {
				g.pendingReq = req // FIFO preserved (P3-2)
				break drain
			}
		default:
			break drain
		}
	}
	g.addStats(func(s *Stats) {
		s.ProposalRounds++
		s.MergedRequests += uint64(len(batch))
	})
	overlay := newOverlayLog(g.baseView, &g.overlayHits)
	g.vs.cur = overlay
	var persists, rest []raft.Effect
	type outcome struct {
		idx uint64
		err error
	}
	outs := make([]outcome, len(batch))
	for i, req := range batch {
		var idx uint64
		var effs []raft.Effect
		if req.kind == reqPropose || req.kind == reqProposeWait {
			idx, effs = g.st.Propose(req.cmd)
		} else {
			idx, effs = g.st.ProposeConfigChange(req.cc)
		}
		if idx == 0 {
			if g.st.Role() != raft.Leader {
				outs[i] = outcome{err: ErrNotLeader{LeaderID: g.st.LeaderID()}}
			} else {
				outs[i] = outcome{err: ErrRejected}
			}
			continue
		}
		outs[i] = outcome{idx: idx}
		for _, e := range effs {
			switch e.Kind {
			case raft.EffectPersist:
				persists = append(persists, e)
				overlay.Add(e.Entries)
			case raft.EffectTruncateAfter, raft.EffectReset:
				// P3-1: programming error on the proposal path
				g.vs.cur = g.baseView
				g.fail(errProposalKind)
				for j := i; j < len(batch); j++ {
					batch[j].reply <- reqResult{err: errProposalKind}
				}
				return
			default:
				rest = append(rest, e)
			}
		}
	}
	g.vs.cur = g.baseView
	if len(persists) > 0 {
		merged := mergePersists(persists)
		g.execEffects(append([]raft.Effect{merged}, rest...))
	} else {
		g.execEffects(rest)
	}
	g.mu.Lock()
	g.stats.OverlayHits += g.overlayHits
	g.overlayHits = 0
	g.mu.Unlock()
	for i, req := range batch {
		if outs[i].err != nil {
			req.reply <- reqResult{err: outs[i].err}
			continue
		}
		if req.kind == reqProposeWait {
			if g.applied >= outs[i].idx {
				// applied within this round (single voter): answer with
				// THIS index's own Update result (P1-1, docs v4 §2.1)
				val, ok := g.roundValues[outs[i].idx]
				if !ok {
					// non-Normal entry (noop/cc) has no SM value
					val = nil
				}
				req.reply <- reqResult{index: outs[i].idx}
				req.waitApply <- applyResult{val: val}
				continue
			}
			g.waiters[outs[i].idx] = append(g.waiters[outs[i].idx], req.waitApply)
		}
		req.reply <- reqResult{index: outs[i].idx}
	}
	g.afterRound()
}

var (
	errBadKind      = errorString("group: unknown request kind")
	errProposalKind = errorString("group: TruncateAfter/Reset on proposal path")
)

type errorString string

func (e errorString) Error() string { return string(e) }

// sendBatch flushes accumulated per-peer messages (§3.3.2).
func (g *Group) flushSends(out map[uint64][]wire.Message, order []uint64) {
	for _, to := range order {
		msgs := out[to]
		for len(msgs) > 0 {
			n := len(msgs)
			if n > wire.MaxBatchMsgs {
				n = wire.MaxBatchMsgs
			}
			if err := g.sender.Send(g.cfg.ClusterID, to, msgs[:n]); err != nil {
				g.addStats(func(s *Stats) { s.SendFails++ })
			}
			msgs = msgs[n:]
		}
	}
}

func isProposal(k reqKind) bool {
	return k == reqPropose || k == reqProposeCC || k == reqProposeWait
}
