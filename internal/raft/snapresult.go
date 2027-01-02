package raft

import "github.com/tt67wq/skiff/internal/storage"

// SnapshotResult is the snapshot-completion feedback (docs/L4.md v5 §10):
// every EffectTakeSnapshot is answered exactly once — ok=true advances
// snapMeta and returns exactly one CompactBefore(j) computed at completion
// time; ok=false only clears the in-flight state. Stale / unknown / no
// pending idx returns nil.
//
// T-37 RED STUB: not implemented yet.
func (s *State) SnapshotResult(idx uint64, ok bool) []Effect {
	return nil
}

// snapshotCompactIndex is the §3.4.2 clamp formula (T-37 RED STUB).
func snapshotCompactIndex(idx, firstIndex uint64) uint64 {
	return 0
}

// v5 in-flight snapshot state (§10 #1) — declared, unused until green.
var _ = storage.SnapshotMeta{}
