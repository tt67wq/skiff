package raft

import (
	"github.com/tt67wq/skiff/internal/wire"
)

// RequestReadIndex starts a linearizable read (§3.5). Leader records it;
// followers forward to the known leader; no leader -> nil.
func (s *State) RequestReadIndex(ctx uint64) []Effect {
	if ctx == 0 {
		return nil
	}
	if s.role != Leader {
		if s.leaderID == 0 {
			return nil
		}
		return []Effect{s.send(s.leaderID, wire.Message{
			Type: wire.ReadIndex, Term: s.term, Hint: ctx,
		})}
	}
	return s.recordRead(ctx, s.id)
}

func (s *State) stepReadIndex(msg wire.Message) []Effect {
	if msg.Term < s.term {
		s.stats.Ignored++
		return nil
	}
	if s.role != Leader {
		if s.leaderID == 0 || s.leaderID == msg.From {
			s.stats.Ignored++
			return nil
		}
		fwd := msg
		return []Effect{s.send(s.leaderID, fwd)}
	}
	if msg.Hint == 0 {
		s.stats.Ignored++
		return nil
	}
	return s.recordRead(msg.Hint, msg.From)
}

// recordRead stores the read at the current commit point; broadcasts one
// ctx-tagged heartbeat round immediately when readOnlyCommitted (§3.5).
func (s *State) recordRead(ctx, from uint64) []Effect {
	if _, ok := s.reads[ctx]; ok {
		return nil // idempotent
	}
	if s.reads == nil {
		s.reads = make(map[uint64]*readStatus)
	}
	rs := &readStatus{ctx: ctx, index: s.commitIndex, from: from,
		acks: make(map[uint64]struct{})}
	// T-30 / ISSUE-47 (A-3): pre-seed the self-ack ONLY while self is a
	// current voter (Remove-self window: the dying leader must not pair
	// its own ack with one follower to fake a quorum).
	if s.voters[s.id] {
		rs.acks[s.id] = struct{}{}
	}
	s.reads[ctx] = rs
	s.readQueue = append(s.readQueue, ctx)
	if !s.readOnlyCommitted {
		return nil // queued until a current-term entry commits
	}
	rs.ready = true
	return s.broadcastReadRound(ctx)
}

func (s *State) broadcastReadRound(ctx uint64) []Effect {
	var effs []Effect
	for _, id := range sortedVoterIDs(s) {
		if id == s.id {
			continue
		}
		effs = append(effs, s.send(id, wire.Message{
			Type: wire.Heartbeat, Term: s.term, Commit: s.commitIndex, Hint: ctx,
		}))
	}
	if len(s.voters) == 1 {
		// single voter: self-ack is already a quorum
		return s.releaseRead(ctx)
	}
	return effs
}

// promoteReadyReads fires the queued reads once a current-term entry has
// committed (§3.5 step 3), in creation order.
func (s *State) promoteReadyReads() []Effect {
	if s.role != Leader || !s.readOnlyCommitted {
		return nil
	}
	var effs []Effect
	for _, ctx := range s.readQueue {
		rs := s.reads[ctx]
		if rs == nil || rs.ready {
			continue
		}
		rs.index = s.commitIndex
		rs.ready = true
		effs = append(effs, s.broadcastReadRound(ctx)...)
	}
	return effs
}

// ackRead counts a ctx-echoing HeartbeatResp and releases at quorum (§3.5
// step 4): local reads -> ReadyToRead, remote reads -> ReadIndexResp whose
// Hint is the REQUEST's own ctx.
func (s *State) ackRead(from, ctx uint64) []Effect {
	if ctx == 0 {
		return nil
	}
	rs, ok := s.reads[ctx]
	if !ok || !rs.ready {
		s.stats.Ignored++
		return nil
	}
	// T-28F P1-1: only CURRENT voters count toward the quorum. A
	// non-member or removed node must not be able to pair with the
	// pre-seeded self-ack to release a linearizable read.
	if !s.voters[from] {
		s.stats.Ignored++
		return nil
	}
	rs.acks[from] = struct{}{}
	if len(rs.acks) < s.quorum() {
		return nil
	}
	return s.releaseRead(ctx)
}

func (s *State) releaseRead(ctx uint64) []Effect {
	rs := s.reads[ctx]
	if rs == nil {
		return nil
	}
	s.dropRead(ctx)
	if rs.from == s.id {
		return []Effect{{Kind: EffectReadyToRead, Index: rs.index, Ctx: rs.ctx}}
	}
	return []Effect{s.send(rs.from, wire.Message{
		Type: wire.ReadIndexResp, Term: s.term, LogIndex: rs.index, Hint: rs.ctx,
	})}
}

func (s *State) dropRead(ctx uint64) {
	delete(s.reads, ctx)
	for i, c := range s.readQueue {
		if c == ctx {
			s.readQueue = append(s.readQueue[:i], s.readQueue[i+1:]...)
			break
		}
	}
}

// CancelReadIndex removes a pending read from both maps (idempotent,
// including queued ready==false reads; §3.5 step 5).
func (s *State) CancelReadIndex(ctx uint64) {
	if _, ok := s.reads[ctx]; !ok {
		return
	}
	s.dropRead(ctx)
}

// stepReadIndexResp: term rules already applied by Step; equal-or-newer
// terms yield ReadyToRead unconditionally (ctx dedup belongs to L5).
func (s *State) stepReadIndexResp(msg wire.Message) []Effect {
	if msg.Term < s.term {
		s.stats.Ignored++
		return nil
	}
	s.leaderID = msg.From
	return []Effect{{Kind: EffectReadyToRead, Index: msg.LogIndex, Ctx: msg.Hint}}
}
