package raft

import (
	"github.com/tt67wq/skiff/internal/storage"
	"github.com/tt67wq/skiff/internal/wire"
)

// maybeSnapshot emits TakeSnapshot(applied) when the applied tail reaches
// SnapshotCount (§3.4, v5 §10): NO optimistic snapMeta advance and NO
// same-batch CompactBefore — both happen only on SnapshotResult(idx, true).
// While a snapshot is in flight it returns nil (I-snap-2, G15).
func (s *State) maybeSnapshot() []Effect {
	if s.snapPendingIdx != 0 {
		return nil // in flight: suppress duplicate triggers
	}
	if s.appliedIndex-s.snapMeta.Index < s.cfg.SnapshotCount {
		return nil
	}
	idx := s.appliedIndex
	t, err := s.log.Term(idx)
	if err != nil {
		return nil
	}
	meta := storage.SnapshotMeta{Index: idx, Term: t, Config: encodeVoters(s)}
	s.snapPendingIdx = idx
	s.snapPendingMeta = meta
	return []Effect{{Kind: EffectTakeSnapshot, Meta: meta, Index: idx}}
}

// snapshotCompactIndex is the §3.4.2 boundary formula: keep CatchUpEntries
// tail entries below the NEW snapshot point, never below FirstIndex.
// DEVIATION from docs/L3.md §3.4 literal formula (j = snapIdx+1-CatchUp
// above the OLD point) recorded since T-28: matches etcd/raft semantics.
func (s *State) snapshotCompactIndex(idx, firstIndex uint64) uint64 {
	j := uint64(0)
	if idx+1 > s.cfg.SnapshotCatchUpEntries {
		j = idx + 1 - s.cfg.SnapshotCatchUpEntries
	}
	if j < firstIndex {
		j = firstIndex
	}
	return j
}

// stepInstallSnapshot installs a leader snapshot (§3.4): only when it is
// ahead of our commit; Effect order Reset -> Commit -> Send (P2-4). Reset
// carries the full Snapshot (Meta+Data) for L4's recover-then-reset order.
func (s *State) stepInstallSnapshot(msg wire.Message) []Effect {
	if msg.Term < s.term {
		s.stats.Rejected++
		return []Effect{s.send(msg.From, wire.Message{
			Type: wire.InstallSnapshotResp, Term: s.term, LogIndex: s.commitIndex, Reject: true,
		})}
	}
	s.leaderID = msg.From
	s.resetElectionDeadline(s.lastTick)
	if msg.Snapshot == nil || msg.Snapshot.Meta.Index <= s.commitIndex {
		s.stats.Ignored++
		return []Effect{s.send(msg.From, wire.Message{
			Type: wire.InstallSnapshotResp, Term: s.term, LogIndex: s.commitIndex,
		})}
	}
	meta := msg.Snapshot.Meta
	voters, addrs, removed := decodeVoters(meta.Config)
	if len(voters) > 0 {
		s.voters, s.addrs, s.everRemoved = voters, addrs, removed
	}
	s.snapMeta = meta
	// v5 §10 #1: a foreign snapshot replaces state; the local in-flight
	// snapshot (if any) is void.
	s.snapPendingIdx = 0
	s.snapPendingMeta = storage.SnapshotMeta{}
	s.pendingConfigIndex = 0
	if !s.voters[s.id] {
		s.removed = true
	}
	effs := []Effect{
		{Kind: EffectReset, Index: meta.Index, Term: meta.Term, Snapshot: msg.Snapshot},
	}
	s.commitIndex = meta.Index
	s.appliedIndex = meta.Index
	effs = append(effs, Effect{Kind: EffectCommit, Index: meta.Index})
	effs = append(effs, s.send(msg.From, wire.Message{
		Type: wire.InstallSnapshotResp, Term: s.term, LogIndex: meta.Index,
	}))
	return effs
}
