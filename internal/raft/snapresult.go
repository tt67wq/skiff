package raft

import "github.com/tt67wq/skiff/internal/storage"

// SnapshotResult is the snapshot-completion feedback (docs/L4.md v5 §10\n// #3): every EffectTakeSnapshot is answered exactly once. ok=true adopts\n// snapPendingMeta into snapMeta and returns exactly one CompactBefore(j)\n// with j computed at COMPLETION time from the current FirstIndex (§3.4.2\n// clamp; CompactBefore is idempotent). ok=false only clears the in-flight\n// state (retry on the next threshold crossing). Stale / mismatched / no\n// pending idx returns nil.
func (s *State) SnapshotResult(idx uint64, ok bool) []Effect {
	if s.snapPendingIdx == 0 || idx != s.snapPendingIdx {
		return nil
	}
	s.snapPendingIdx = 0
	if !ok {
		s.snapPendingMeta = storage.SnapshotMeta{}
		return nil
	}
	s.snapMeta = s.snapPendingMeta
	s.snapPendingMeta = storage.SnapshotMeta{}
	return []Effect{{Kind: EffectCompactBefore, Index: s.snapshotCompactIndex(idx, s.log.FirstIndex())}}
}
