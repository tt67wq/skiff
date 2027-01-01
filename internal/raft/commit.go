package raft

import (
	"github.com/tt67wq/skiff/internal/storage"
)

// maybeCommitLeader advances commitIndex to the highest N > commitIndex
// with Term(N) == current term replicated on a quorum (D7: old-term
// entries commit only indirectly). Emits Commit + Apply + read-ready +
// snapshot triggers.
func (s *State) maybeCommitLeader() []Effect {
	if s.role != Leader {
		return nil
	}
	// Collect each peer's match once, sort descending, and take the
	// quorum-th largest (self counts as lastIndex): the classic matchIndex
	// median. O(P log P) instead of scanning every candidate index.
	last := s.log.LastIndex()
	matches := make([]uint64, 0, len(s.progress)+1)
	// T-30 / ISSUE-47 (A-3): in the Remove-self window (append-effective,
	// commit pending) the dying leader is NOT a voter; counting self would
	// relax the new-config quorum by one vote. Only count self when still
	// a voter — behavior is unchanged while voters[s.id] holds.
	if s.voters[s.id] {
		matches = append(matches, last) // self
	}
	for _, p := range s.progress {
		matches = append(matches, p.match)
	}
	q := s.quorum()
	if len(matches) < q {
		return nil // not enough voters to ever reach quorum
	}
	sortDesc(matches)
	n := matches[q-1]
	if n <= s.commitIndex || n > last {
		return nil
	}
	if t, err := s.log.Term(n); err != nil || t != s.term {
		return nil // D7: only current-term entries commit directly
	}
	return s.advanceCommit(n)
}

// followerCommit advances commit to min(leaderCommit, matchedIndex).
func (s *State) followerCommit(leaderCommit, matched uint64) []Effect {
	n := leaderCommit
	if matched < n {
		n = matched
	}
	if n <= s.commitIndex {
		return nil
	}
	return s.advanceCommit(n)
}

// advanceCommit emits Commit then Apply for (applied, n], updates
// pending-config and read-ready bookkeeping, then snapshot triggers.
func (s *State) advanceCommit(n uint64) []Effect {
	s.commitIndex = n
	if s.pendingConfigIndex != 0 && s.pendingConfigIndex <= n {
		s.pendingConfigIndex = 0
		if s.role == Leader && !s.voters[s.id] {
			s.removed = true // Remove-self committed: stop campaigning (§3.7)
		}
	}
	if !s.readOnlyCommitted {
		if t, err := s.log.Term(n); err == nil && t == s.term {
			s.readOnlyCommitted = true
		}
	}
	effs := []Effect{{Kind: EffectCommit, Index: n}}
	if n > s.appliedIndex {
		from := s.appliedIndex + 1
		if from < s.log.FirstIndex() {
			from = s.log.FirstIndex()
		}
		if entries, err := s.log.Entries(from, n); err == nil && len(entries) > 0 {
			effs = append(effs, Effect{Kind: EffectApply, Entries: entries})
			s.applyMembershipOnApply(entries)
		}
		s.appliedIndex = n
	}
	effs = append(effs, s.promoteReadyReads()...)
	effs = append(effs, s.maybeSnapshot()...)
	return effs
}

// applyMembershipOnApply handles dying-node bookkeeping on followers at
// apply time (voters already switched at append time, §3.7).
func (s *State) applyMembershipOnApply(entries []storage.Entry) {
	for _, e := range entries {
		if e.Type == storage.EntryConfigChange && !s.voters[s.id] {
			s.removed = true
		}
	}
}

func sortDesc(a []uint64) {
	for i := 1; i < len(a); i++ {
		for j := i; j > 0 && a[j] > a[j-1]; j-- {
			a[j], a[j-1] = a[j-1], a[j]
		}
	}
}
