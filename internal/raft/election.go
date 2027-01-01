package raft

import (
	"github.com/tt67wq/skiff/internal/storage"
	"github.com/tt67wq/skiff/internal/wire"
)

// startPreVote transitions Follower/PreCandidate/Candidate to PreCandidate
// and probes all voters at the CURRENT term (D14: no term bump, no vote).
func (s *State) startPreVote(now uint64) []Effect {
	s.role = PreCandidate
	s.leaderID = 0
	s.votes = map[uint64]bool{s.id: true}
	s.denies = make(map[uint64]bool)
	s.reads = nil
	s.readQueue = nil
	s.readOnlyCommitted = false
	// Campaign window: while PreCandidate, our election timer reads as
	// expired so peers' PreVote checks (§3.2 cond 2: now >= electionDeadline)
	// see 'leader lost' during the synchronous probe exchange. Re-armed
	// with a fresh random timeout on becoming Follower/Candidate.
	s.electionDeadline = now
	li, lt := s.lastIndexTerm()
	var effs []Effect
	for _, id := range sortedVoterIDs(s) {
		if id == s.id {
			continue
		}
		effs = append(effs, s.send(id, wire.Message{
			Type: wire.RequestPreVote, Term: s.term, LogTerm: lt, LogIndex: li,
		}))
	}
	if len(s.voters) == 1 && s.voters[s.id] {
		// quorum of one reached with the self vote
		return append(effs, s.becomeCandidate()...)
	}
	return effs
}

// stepPreVote answers a PreVote probe (§3.2, T-27 P2-2): agree only when
// ALL of msg.Term >= s.term, our election timer HAS expired, and the
// candidate's log is not stale. Never bumps term or records votedFor.
func (s *State) stepPreVote(msg wire.Message) []Effect {
	agree := msg.Term >= s.term &&
		s.lastTick >= s.electionDeadline &&
		s.logUpToDate(msg.LogTerm, msg.LogIndex)
	if !agree {
		s.stats.Rejected++
	}
	return []Effect{s.send(msg.From, wire.Message{
		Type: wire.RequestPreVoteResp, Term: s.term, Reject: !agree,
	})}
}

func (s *State) stepPreVoteResp(msg wire.Message) []Effect {
	if s.role != PreCandidate || msg.Term < s.term {
		s.stats.Ignored++
		return nil
	}
	// T-28F P2-2: only current voters' ballots count.
	if !s.voters[msg.From] {
		s.stats.Ignored++
		return nil
	}
	if msg.Reject {
		s.stats.Rejected++
		s.denies[msg.From] = true
		if len(s.denies) >= s.quorum() {
			s.becomeFollower(s.term, 0)
		}
		return nil
	}
	s.votes[msg.From] = true
	if len(s.votes) >= s.quorum() {
		return s.becomeCandidate()
	}
	return nil
}

// becomeCandidate raises the term, votes for self, persists BEFORE sending
// RequestVote (D10), and broadcasts.
func (s *State) becomeCandidate() []Effect {
	s.role = Candidate
	s.term++
	s.votedFor = s.id
	s.leaderID = 0
	s.votes = map[uint64]bool{s.id: true}
	s.denies = make(map[uint64]bool)
	s.resetElectionDeadline(s.lastTick)
	li, lt := s.lastIndexTerm()
	effs := []Effect{s.persist(nil)}
	if len(s.voters) == 1 && s.voters[s.id] {
		return append(effs, s.becomeLeader()...)
	}
	for _, id := range sortedVoterIDs(s) {
		if id == s.id {
			continue
		}
		effs = append(effs, s.send(id, wire.Message{
			Type: wire.RequestVote, Term: s.term, LogTerm: lt, LogIndex: li,
		}))
	}
	return effs
}

// stepVote answers a formal vote request (§3.2). Grant requires equal term,
// no conflicting vote, and an up-to-date candidate log; Persist precedes
// the grant Send (D10).
func (s *State) stepVote(msg wire.Message) []Effect {
	if msg.Term < s.term {
		s.stats.Rejected++
		return []Effect{s.send(msg.From, wire.Message{
			Type: wire.RequestVoteResp, Term: s.term, Reject: true,
		})}
	}
	// msg.Term == s.term here (higher handled by Step's term rules).
	grant := (s.votedFor == 0 || s.votedFor == msg.From) &&
		s.logUpToDate(msg.LogTerm, msg.LogIndex)
	if !grant {
		s.stats.Rejected++
		return []Effect{s.send(msg.From, wire.Message{
			Type: wire.RequestVoteResp, Term: s.term, Reject: true,
		})}
	}
	s.votedFor = msg.From
	s.resetElectionDeadline(s.lastTick)
	return []Effect{
		s.persist(nil),
		s.send(msg.From, wire.Message{Type: wire.RequestVoteResp, Term: s.term}),
	}
}

func (s *State) stepVoteResp(msg wire.Message) []Effect {
	if s.role != Candidate || msg.Term != s.term {
		s.stats.Ignored++
		return nil
	}
	// T-28F P2-2: only current voters' ballots count.
	if !s.voters[msg.From] {
		s.stats.Ignored++
		return nil
	}
	if msg.Reject {
		s.stats.Rejected++
		s.denies[msg.From] = true
		if len(s.denies) >= s.quorum() {
			s.becomeFollower(s.term, 0)
		}
		return nil
	}
	s.votes[msg.From] = true
	if len(s.votes) >= s.quorum() {
		return s.becomeLeader()
	}
	return nil
}

// becomeLeader initializes progress, appends the current-term noop and
// broadcasts (§3.2 step 5). Persist precedes the Sends (D10, CR-4).
func (s *State) becomeLeader() []Effect {
	s.role = Leader
	s.leaderID = s.id
	s.votes = nil
	s.progress = make(map[uint64]*Progress)
	last := s.log.LastIndex()
	for id := range s.voters {
		if id == s.id {
			continue
		}
		s.progress[id] = &Progress{match: 0, next: last + 1, state: progProbe}
	}
	s.readOnlyCommitted = false
	s.heartbeatDeadline = s.lastTick + s.cfg.HeartbeatTick
	noop := storage.Entry{Index: last + 1, Term: s.term, Type: storage.EntryNoop}
	// Contract note: Persist's entries reach LogView when L4 executes the
	// effect; within this same return the not-yet-executed noop is not
	// visible, so the single-voter commit is finalized on the next tick's
	// commit check (Tick calls maybeCommitLeader for leaders).
	effs := []Effect{s.persist([]storage.Entry{noop})}
	effs = append(effs, s.broadcastAppendEntries()...)
	effs = append(effs, s.maybeCommitLeader()...)
	return effs
}

// broadcastHeartbeats sends one Heartbeat per pending read ctx, or a single
// Hint=0 heartbeat when no reads are pending (§3.5 step 7). Followers with
// pending entries get AppendEntries instead (heartbeat carries no entries).
func (s *State) broadcastHeartbeats() []Effect {
	var effs []Effect
	if len(s.readQueue) == 0 {
		for _, id := range sortedVoterIDs(s) {
			if id == s.id {
				continue
			}
			effs = append(effs, s.send(id, wire.Message{
				Type: wire.Heartbeat, Term: s.term, Commit: s.commitIndex,
			}))
		}
		return effs
	}
	for _, ctx := range s.readQueue {
		for _, id := range sortedVoterIDs(s) {
			if id == s.id {
				continue
			}
			effs = append(effs, s.send(id, wire.Message{
				Type: wire.Heartbeat, Term: s.term, Commit: s.commitIndex, Hint: ctx,
			}))
		}
	}
	return effs
}

// stepHeartbeat handles a leader heartbeat: stale terms are rejected, equal
// terms reset the election timer, record the leader, advance commit, and
// echo Hint back (§3.5 C1).
func (s *State) stepHeartbeat(msg wire.Message) []Effect {
	if msg.Term < s.term {
		s.stats.Rejected++
		return []Effect{s.send(msg.From, wire.Message{
			Type: wire.HeartbeatResp, Term: s.term, LogIndex: s.log.LastIndex(), Hint: msg.Hint,
		})}
	}
	if s.role == PreCandidate || s.role == Candidate {
		s.becomeFollower(s.term, msg.From) // same-term leader exists (§4)
	}
	s.leaderID = msg.From
	s.resetElectionDeadline(s.lastTick)
	effs := []Effect{s.send(msg.From, wire.Message{
		Type: wire.HeartbeatResp, Term: s.term, LogIndex: s.log.LastIndex(), Hint: msg.Hint,
	})}
	effs = append(effs, s.followerCommit(msg.Commit, s.log.LastIndex())...)
	return effs
}

func (s *State) stepHeartbeatResp(msg wire.Message) []Effect {
	if s.role != Leader || msg.Term != s.term {
		s.stats.Ignored++
		return nil
	}
	return s.ackRead(msg.From, msg.Hint)
}

// resendPreVote re-probes while PreCandidate (no state change, no rng).
func (s *State) resendPreVote() []Effect {
	li, lt := s.lastIndexTerm()
	var effs []Effect
	for _, id := range sortedVoterIDs(s) {
		if id == s.id {
			continue
		}
		effs = append(effs, s.send(id, wire.Message{
			Type: wire.RequestPreVote, Term: s.term, LogTerm: lt, LogIndex: li,
		}))
	}
	return effs
}

// sortedVoterIDs gives deterministic broadcast order (I9).
func sortedVoterIDs(s *State) []uint64 {
	ids := make([]uint64, 0, len(s.voters))
	for id := range s.voters {
		ids = append(ids, id)
	}
	sortIDs(ids)
	return ids
}
