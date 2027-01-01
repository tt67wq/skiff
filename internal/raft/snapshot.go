package raft

import (
	"github.com/tt67wq/skiff/internal/storage"
	"github.com/tt67wq/skiff/internal/wire"
)

// maybeSnapshot emits TakeSnapshot(applied) + CompactBefore(j) when the
// applied tail reaches SnapshotCount (§3.4). j keeps CatchUpEntries tail
// entries for lagging followers and never regresses below FirstIndex.
func (s *State) maybeSnapshot() []Effect {
	if s.appliedIndex-s.snapMeta.Index < s.cfg.SnapshotCount {
		return nil
	}
	idx := s.appliedIndex
	t, err := s.log.Term(idx)
	if err != nil {
		return nil
	}
	meta := storage.SnapshotMeta{Index: idx, Term: t, Config: encodeVoters(s)}
	// DEVIATION from docs/L3.md §3.4 literal formula (j = snapIdx+1-CatchUp):
	// that keeps CatchUp entries ABOVE the OLD snapshot point, but the new
	// snapshot at appliedIndex makes firstIndex far below snapIdx-CatchUp
	// once applied >> snapIdx. Keep the tail below the NEW snapshot point:
	// j = idx+1-CatchUp, so [j, idx] holds ~CatchUp entries for lagging peers
	// (matches etcd/raft semantics; recorded in the impl report).
	j := uint64(0)
	if idx+1 > s.cfg.SnapshotCatchUpEntries {
		j = idx + 1 - s.cfg.SnapshotCatchUpEntries
	}
	if fi := s.log.FirstIndex(); j < fi {
		j = fi
	}
	s.snapMeta = meta // optimistic (fail-stop contract, §2.3)
	return []Effect{
		{Kind: EffectTakeSnapshot, Meta: meta, Index: idx},
		{Kind: EffectCompactBefore, Index: j},
	}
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
