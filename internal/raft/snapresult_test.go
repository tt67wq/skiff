package raft

import (
	"testing"

	"github.com/tt67wq/skiff/internal/storage"
	"github.com/tt67wq/skiff/internal/storage/memstore"
	"github.com/tt67wq/skiff/internal/wire"
)

// snapState builds a single-voter Leader with n applied normal entries
// (term 1) via direct field setup — deterministic, no election needed.
func snapState(t *testing.T, n uint64, snapCount, catchUp uint64) (*State, *memstore.Log) {
	t.Helper()
	l := memstore.NewLog()
	var es []storage.Entry
	for i := uint64(1); i <= n; i++ {
		es = append(es, storage.Entry{Index: i, Term: 1, Type: storage.EntryNormal, Data: []byte{byte(i)}})
	}
	if err := l.Append(es); err != nil {
		t.Fatal(err)
	}
	cfg := baseCfg(1)
	cfg.SnapshotCount = snapCount
	cfg.SnapshotCatchUpEntries = catchUp
	s := NewState(cfg, map[uint64]string{1: "n1"}, MemLog{L: l},
		storage.HardState{Term: 1, Vote: 1, Commit: n}, storage.SnapshotMeta{})
	s.role = Leader
	s.term = 1
	s.leaderID = 1
	return s, l
}

// T-37 / docs/L4.md v5 §10: snapshot completion feedback.
func TestSnapshotResult(t *testing.T) {
	t.Run("triggerOnlyTakeSnapshot", func(t *testing.T) {
		s, l := snapState(t, 10, 5, 2)
		effs := s.maybeSnapshot()
		if len(effs) != 1 || effs[0].Kind != EffectTakeSnapshot {
			t.Fatalf("maybeSnapshot must emit ONLY TakeSnapshot (v5 §10 #2), got %+v", effs)
		}
		if effs[0].Index != 10 || effs[0].Meta.Index != 10 {
			t.Fatalf("TakeSnapshot idx/meta wrong: %+v", effs[0])
		}
		if s.snapMeta.Index != 0 {
			t.Fatalf("snapMeta advanced optimistically: %d (v5: only SnapshotResult(true) advances)", s.snapMeta.Index)
		}
		if l.FirstIndex() != 1 {
			t.Fatalf("log compacted at trigger time: first=%d", l.FirstIndex())
		}
	})
	t.Run("inFlightSuppress", func(t *testing.T) {
		s, _ := snapState(t, 10, 5, 2)
		if effs := s.maybeSnapshot(); len(effs) != 1 {
			t.Fatalf("first trigger: %+v", effs)
		}
		// advance applied far beyond the threshold while in flight
		s.appliedIndex = 30
		s.commitIndex = 30
		if effs := s.maybeSnapshot(); effs != nil {
			t.Fatalf("in-flight maybeSnapshot must be nil (G15/I-snap-2), got %+v", effs)
		}
	})
	t.Run("okTrueAdvancesAndCompacts", func(t *testing.T) {
		s, l := snapState(t, 10, 5, 2)
		effs := s.maybeSnapshot()
		meta := effs[0].Meta
		res := s.SnapshotResult(10, true)
		if len(res) != 1 || res[0].Kind != EffectCompactBefore {
			t.Fatalf("SnapshotResult(true) must return exactly one CompactBefore, got %+v", res)
		}
		// j = idx+1-CatchUp = 10+1-2 = 9, firstIndex=1 -> j=9
		if res[0].Index != 9 {
			t.Fatalf("j = %d, want 9 (§3.4.2 formula at completion time)", res[0].Index)
		}
		if s.snapMeta.Index != meta.Index || s.snapMeta.Term != meta.Term {
			t.Fatalf("snapMeta not advanced: %+v want %+v", s.snapMeta, meta)
		}
		if err := l.CompactBefore(res[0].Index); err != nil {
			t.Fatal(err)
		}
		if l.FirstIndex() != 9 {
			t.Fatalf("firstIndex=%d after compact, want 9", l.FirstIndex())
		}
	})
	t.Run("jUsesCompletionTimeFirstIndex", func(t *testing.T) {
		s, l := snapState(t, 10, 10, 8)
		s.maybeSnapshot()
		// log compacted by an EARLIER snapshot completion before this one
		// finishes: j = 10+1-8 = 3 < firstIndex 7 -> clamp to 7
		if err := l.CompactBefore(7); err != nil {
			t.Fatal(err)
		}
		res := s.SnapshotResult(10, true)
		if len(res) != 1 || res[0].Index != 7 {
			t.Fatalf("j must clamp to completion-time FirstIndex: %+v", res)
		}
	})
	t.Run("okFalseOnlyClears", func(t *testing.T) {
		s, l := snapState(t, 10, 5, 2)
		s.maybeSnapshot()
		if res := s.SnapshotResult(10, false); res != nil {
			t.Fatalf("SnapshotResult(false) must be nil, got %+v", res)
		}
		if s.snapMeta.Index != 0 {
			t.Fatalf("snapMeta advanced on ok=false: %d", s.snapMeta.Index)
		}
		if l.FirstIndex() != 1 {
			t.Fatalf("log touched on ok=false")
		}
		// retrigger allowed after failure (same threshold state)
		if effs := s.maybeSnapshot(); len(effs) != 1 || effs[0].Kind != EffectTakeSnapshot {
			t.Fatalf("retrigger after ok=false failed: %+v", effs)
		}
	})
	t.Run("staleAndNoPendingNil", func(t *testing.T) {
		s, _ := snapState(t, 10, 5, 2)
		if res := s.SnapshotResult(10, true); res != nil {
			t.Fatalf("no pending: want nil, got %+v", res)
		}
		s.maybeSnapshot()
		if res := s.SnapshotResult(9, true); res != nil {
			t.Fatalf("stale idx: want nil, got %+v", res)
		}
		if res := s.SnapshotResult(11, false); res != nil {
			t.Fatalf("mismatched idx: want nil, got %+v", res)
		}
		// the real one still works afterwards
		if res := s.SnapshotResult(10, true); len(res) != 1 {
			t.Fatalf("matching idx after stale calls: %+v", res)
		}
	})
	t.Run("repeatCallNil", func(t *testing.T) {
		s, _ := snapState(t, 10, 5, 2)
		s.maybeSnapshot()
		if res := s.SnapshotResult(10, true); len(res) != 1 {
			t.Fatalf("first result: %+v", res)
		}
		if res := s.SnapshotResult(10, true); res != nil {
			t.Fatalf("duplicate SnapshotResult must be nil, got %+v", res)
		}
	})
	t.Run("retriggerAfterAdopt", func(t *testing.T) {
		s, l := snapState(t, 10, 5, 2)
		s.maybeSnapshot()
		res := s.SnapshotResult(10, true)
		l.CompactBefore(res[0].Index)
		// applied advances past the new snapMeta by >= SnapshotCount
		var es []storage.Entry
		for i := uint64(11); i <= 16; i++ {
			es = append(es, storage.Entry{Index: i, Term: 1, Type: storage.EntryNormal, Data: []byte{byte(i)}})
		}
		if err := l.Append(es); err != nil {
			t.Fatal(err)
		}
		s.appliedIndex = 16
		s.commitIndex = 16
		effs := s.maybeSnapshot()
		if len(effs) != 1 || effs[0].Index != 16 {
			t.Fatalf("second trigger after adopt: %+v", effs)
		}
	})
	t.Run("installSnapshotClearsPending", func(t *testing.T) {
		s, _ := snapState(t, 10, 5, 2)
		s.maybeSnapshot() // pending idx 10
		meta := storage.SnapshotMeta{Index: 20, Term: 2, Config: encodeVoters(s)}
		effs := s.stepInstallSnapshot(wire.Message{
			Type: wire.InstallSnapshot, From: 2, To: 1, Term: 2,
			Snapshot: &wire.Snapshot{Meta: meta, Data: []byte("x")},
		})
		if len(effs) == 0 || effs[0].Kind != EffectReset {
			t.Fatalf("install did not Reset: %+v", effs)
		}
		if res := s.SnapshotResult(10, true); res != nil {
			t.Fatalf("install must clear in-flight local snapshot, got %+v", res)
		}
		if s.snapMeta.Index != 20 {
			t.Fatalf("snapMeta=%d, want installed 20", s.snapMeta.Index)
		}
	})
}
