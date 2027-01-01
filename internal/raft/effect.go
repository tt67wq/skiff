// Package raft is the L3 pure-function raft state machine (docs/L3.md):
// no side effects, no clock, no goroutines; inputs are Tick(now)/Step(msg)/
// local requests, outputs are []Effect executed in order by L4.
package raft

import (
	"github.com/tt67wq/skiff/internal/storage"
	"github.com/tt67wq/skiff/internal/wire"
)

// EffectKind enumerates the intents a State returns (docs/L3.md §1.3).
type EffectKind uint8

const (
	// EffectSend delivers Msg to To. L4 fills Msg.ClusterID before sending
	// (CR-5) and Msg.Snapshot.Data for InstallSnapshot (§3.4).
	EffectSend EffectKind = iota
	// EffectPersist persists HardState (if changed) then appends+syncs Entries.
	// At most one Persist per returned batch (CR-4); it precedes dependent
	// Send/Commit/Apply effects (D10).
	EffectPersist
	// EffectTruncateAfter drops entries with index > Index.
	EffectTruncateAfter
	// EffectReset installs a snapshot: Snapshot (Meta+Data) is mandatory
	// (C5/P2-4). L4 order: RecoverFromSnapshot(Data) -> LogStore.Reset(Index,
	// Term) -> persist commit -> only then Send.
	EffectReset
	// EffectCommit advances the commit index (L4 persists HardState.Commit).
	EffectCommit
	// EffectApply applies (appliedIndex, commitIndex] entries in order.
	EffectApply
	// EffectTakeSnapshot asks L4 to save a snapshot at Meta (synchronous).
	EffectTakeSnapshot
	// EffectCompactBefore compactes the log below Index.
	EffectCompactBefore
	// EffectReadyToRead hands a confirmed read point to L5 (Index, Ctx).
	EffectReadyToRead
)

// Effect is one intent returned by Tick/Step/Propose (docs/L3.md §1.3).
type Effect struct {
	Kind      EffectKind
	To        uint64
	Msg       wire.Message
	HardState storage.HardState
	Entries   []storage.Entry
	Index     uint64
	Term      uint64
	Meta      storage.SnapshotMeta
	Snapshot  *wire.Snapshot
	Ctx       uint64
}
