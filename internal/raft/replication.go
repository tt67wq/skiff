package raft

import (
	"github.com/tt67wq/skiff/internal/storage"
	"github.com/tt67wq/skiff/internal/wire"
)

// Propose appends a command on the leader (Persist then broadcast, D10).
// Non-leaders get (0, nil).
func (s *State) Propose(cmd []byte) (uint64, []Effect) {
	if s.role != Leader || s.removed {
		return 0, nil
	}
	return s.appendEntries([]storage.Entry{{
		Index: s.log.LastIndex() + 1, Term: s.term, Type: storage.EntryNormal, Data: cmd,
	}})
}

// appendEntries persists new entries then broadcasts AppendEntries.
func (s *State) appendEntries(entries []storage.Entry) (uint64, []Effect) {
	idx := entries[len(entries)-1].Index
	effs := []Effect{s.persist(entries)}
	s.applyMembershipOnAppend(entries)
	effs = append(effs, s.broadcastAppendEntries()...)
	effs = append(effs, s.maybeCommitLeader()...)
	return idx, effs
}

// broadcastAppendEntries sends each lagging peer its next batch (stop-and-
// wait, §3.3). Snapshot fallback is checked BEFORE building AppendEntries.
func (s *State) broadcastAppendEntries() []Effect {
	ids := make([]uint64, 0, len(s.progress))
	for id := range s.progress {
		ids = append(ids, id)
	}
	sortIDs(ids) // deterministic effect order (I9)
	var effs []Effect
	for _, id := range ids {
		effs = append(effs, s.maybeSendEntries(id, s.progress[id])...)
	}
	return effs
}

func (s *State) maybeSendEntries(id uint64, p *Progress) []Effect {
	if p.state == progSnapshot {
		return nil // waiting for InstallSnapshotResp
	}
	// §3.3 fallback ①: next already at/below the snapshot point.
	if s.snapMeta.Index > 0 && p.next <= s.snapMeta.Index {
		return s.sendSnapshot(id, p)
	}
	last := s.log.LastIndex()
	if p.inflight {
		return nil // stop-and-wait: one outstanding batch per peer
	}
	if p.next > last {
		if p.match >= last {
			return nil // fully matched; heartbeat keeps the lease
		}
		// Fresh leader: next initialized to last+1 before the noop was
		// visible. Pull next back to the first unconfirmed entry so the
		// normal entries path ships the whole tail in one batch.
		p.next = p.match + 1
		if p.next > last {
			return nil
		}
	}
	prev := p.next - 1
	prevTerm := uint64(0)
	if prev > 0 {
		var err error
		prevTerm, err = s.log.Term(prev)
		if err != nil {
			return s.sendSnapshot(id, p)
		}
	}
	var size uint64
	var entries []storage.Entry
	all, err := s.log.Entries(p.next, last)
	if err != nil {
		return nil
	}
	for _, e := range all {
		// T-28F P3-4: soft upper bound — 5 full-width uvarints worst case
		// is 50 bytes of per-entry framing overhead on top of Data.
		es := uint64(len(e.Data)) + 50
		if len(entries) > 0 && size+es > s.cfg.MaxSizePerMsg {
			break
		}
		entries = append(entries, e)
		size += es
	}
	p.inflight = true
	return []Effect{s.send(id, wire.Message{
		Type: wire.AppendEntries, Term: s.term,
		LogTerm: prevTerm, LogIndex: prev, Commit: s.commitIndex, Entries: entries,
	})}
}

// sendSnapshot switches a peer to snapshot state and ships InstallSnapshot
// with Meta filled, Data nil (L4 fills it from SnapshotStore, §3.4).
func (s *State) sendSnapshot(id uint64, p *Progress) []Effect {
	p.state = progSnapshot
	p.snapIndex = s.snapMeta.Index
	p.inflight = true
	meta := s.snapMeta
	meta.Config = encodeVoters(s)
	return []Effect{s.send(id, wire.Message{
		Type:     wire.InstallSnapshot,
		Term:     s.term,
		Snapshot: &wire.Snapshot{Meta: meta},
	})}
}

// stepAppendEntries runs the follower consistency check (§3.3), truncates
// conflicts, appends, and answers AFTER Persist (D10).
func (s *State) stepAppendEntries(msg wire.Message) []Effect {
	// respTerm: rejections caused by an OLD-term sender echo the REQUEST's
	// term (etcd/raft convention), so the stale leader consumes the Hint
	// instead of stepping down on its own bounced term. The §3.1
	// "reply with our term" rule applies to term-mismatch rejections only.
	respTerm := s.term
	if msg.Term < s.term {
		s.stats.Rejected++
		// Echo the request's term (etcd/raft convention): a stale leader
		// consumes the Hint without stepping down on its own bounced term.
		return []Effect{s.send(msg.From, wire.Message{
			Type: wire.AppendEntriesResp, Term: msg.Term, Reject: true, Hint: s.log.LastIndex(),
		})}
	}
	if s.role == PreCandidate || s.role == Candidate {
		s.becomeFollower(s.term, msg.From)
	}
	s.leaderID = msg.From
	s.resetElectionDeadline(s.lastTick)
	last := s.log.LastIndex()
	if msg.LogIndex > last {
		s.stats.Rejected++
		return []Effect{s.send(msg.From, wire.Message{
			Type: wire.AppendEntriesResp, Term: respTerm, Reject: true, Hint: last,
		})}
	}
	prevTerm := uint64(0)
	if msg.LogIndex > 0 {
		var err error
		prevTerm, err = s.log.Term(msg.LogIndex)
		if err != nil {
			prevTerm = ^uint64(0) // force mismatch
		}
	}
	if prevTerm != msg.LogTerm {
		s.stats.Rejected++
		return []Effect{s.send(msg.From, wire.Message{
			Type: wire.AppendEntriesResp, Term: respTerm, Reject: true, Hint: s.conflictHint(msg.LogIndex),
		})}
	}
	// Classify each entry against the CURRENT log. Entries already present
	// with the same term are idempotent redelivery: skip them WITHOUT
	// truncating. Truncation happens only at the first genuine conflict;
	// naive "truncate at first new entry" would destroy the whole suffix
	// when a batch starts mid-log and delete entries never re-appended.
	var newEntries []storage.Entry
	truncIdx := uint64(0)
	haveTrunc := false
	for _, e := range msg.Entries {
		if e.Index <= last {
			if t, err := s.log.Term(e.Index); err == nil && t == e.Term {
				continue // idempotent redelivery
			}
			// T-30 / ISSUE-46 (A-1/A-2): the committed prefix is
			// immutable. A conflicting entry at/below commitIndex is an
			// invariant violation (election restriction guarantees new
			// leaders hold every committed entry) — reject the WHOLE
			// message with zero side effects. dragonboat panics here
			// (logentry.go:293-295/:307-309); skiff rejects per §2.1.
			if e.Index <= s.commitIndex {
				s.stats.Rejected++
				return []Effect{s.send(msg.From, wire.Message{
					Type: wire.AppendEntriesResp, Term: respTerm, Reject: true, Hint: s.commitIndex,
				})}
			}
			if !haveTrunc {
				truncIdx, haveTrunc = e.Index-1, true
			}
		}
		newEntries = append(newEntries, e)
	}
	// CR-4: Persist before Send; TruncateAfter before Persist (L1 requires
	// the suffix gone before appending overlapping indices).
	var effs []Effect
	match := msg.LogIndex
	if haveTrunc {
		effs = append(effs, Effect{Kind: EffectTruncateAfter, Index: truncIdx})
		s.rebuildMembershipAfterTruncate(truncIdx)
	}
	if len(newEntries) > 0 {
		effs = append(effs, s.persist(newEntries))
		s.applyMembershipOnAppend(newEntries)
		match = newEntries[len(newEntries)-1].Index
	} else if len(msg.Entries) > 0 {
		match = msg.Entries[len(msg.Entries)-1].Index
	}
	effs = append(effs, s.send(msg.From, wire.Message{
		Type: wire.AppendEntriesResp, Term: s.term, LogIndex: match,
	}))
	effs = append(effs, s.followerCommit(msg.Commit, match)...)
	return effs
}

// conflictHint scans down the conflicting term's segment for its first
// index (§3.3); compacted regions clamp to the snapshot point; unknown
// falls back to lastIndex.
func (s *State) conflictHint(index uint64) uint64 {
	t, err := s.log.Term(index)
	if err != nil {
		return s.log.LastIndex()
	}
	first := s.log.FirstIndex()
	i := index
	for i > first {
		pt, err := s.log.Term(i - 1)
		if err != nil || pt != t {
			break
		}
		i--
	}
	if i == first && first > 1 {
		if pt, err := s.log.Term(first - 1); err == nil && pt == t {
			return first - 1 // segment continues into compacted region
		}
	}
	return i
}

// stepAppendEntriesResp advances match/next or backs off via the Hint
// formula (§3.3, T-27 P2-1: snapshot check BEFORE clamping).
func (s *State) stepAppendEntriesResp(msg wire.Message) []Effect {
	if s.role != Leader || msg.Term != s.term {
		s.stats.Ignored++
		return nil
	}
	p, ok := s.progress[msg.From]
	if !ok {
		s.stats.Ignored++
		return nil
	}
	p.inflight = false
	if msg.Reject {
		s.stats.Rejected++
		want := msg.Hint + 1
		if p.match+1 > want {
			want = p.match + 1
		}
		if s.snapMeta.Index > 0 && want <= s.snapMeta.Index {
			return s.sendSnapshot(msg.From, p)
		}
		if want < s.snapMeta.Index+1 {
			want = s.snapMeta.Index + 1
		}
		if want < p.next {
			p.next = want
		}
		p.state = progProbe
		// Never re-probe synchronously from a rejection: the follower's
		// reject and our probe would bounce forever inside the mem
		// trampoline. The next heartbeat tick retries (bounded cadence).
		return nil
	}
	if msg.LogIndex > p.match {
		p.match = msg.LogIndex
		p.state = progReplicate
	}
	if p.next < p.match+1 {
		p.next = p.match + 1
	}
	effs := s.maybeCommitLeader()
	// Continue the pipeline only when there are NEW entries to ship; an
	// ack of an empty probe must not trigger another probe synchronously
	// (probe/ack would bounce forever inside the mem trampoline).
	if p.next <= s.log.LastIndex() {
		effs = append(effs, s.maybeSendEntries(msg.From, p)...)
	}
	return effs
}

func (s *State) stepInstallSnapshotResp(msg wire.Message) []Effect {
	if s.role != Leader || msg.Term != s.term {
		s.stats.Ignored++
		return nil
	}
	p, ok := s.progress[msg.From]
	if !ok {
		s.stats.Ignored++
		return nil
	}
	p.inflight = false
	if msg.Reject || msg.LogIndex == 0 {
		p.state = progProbe
		p.next = s.log.LastIndex() + 1
		return nil
	}
	if msg.LogIndex > p.match {
		p.match = msg.LogIndex
	}
	p.next = p.match + 1
	p.state = progReplicate
	effs := s.maybeCommitLeader()
	effs = append(effs, s.maybeSendEntries(msg.From, p)...)
	return effs
}
