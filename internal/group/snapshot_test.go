package group

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/tt67wq/skiff/internal/codec"
	"github.com/tt67wq/skiff/internal/meta"
	"github.com/tt67wq/skiff/internal/raft"
	"github.com/tt67wq/skiff/internal/snapshot"
	"github.com/tt67wq/skiff/internal/storage"
	"github.com/tt67wq/skiff/internal/transport/mem"
	"github.com/tt67wq/skiff/internal/wal"
)

func TestInstallSnapshotReset(t *testing.T) {
	net := mem.New()
	peers := map[uint64]string{1: "n1", 2: "n2", 3: "n3"}
	rc1 := smallSnapshotCfg(1)
	rc1.SnapshotCount = 4
	rc1.SnapshotCatchUpEntries = 1
	n1 := startMemNode(t, net, 1, peers, t.TempDir(), rc1, nil)
	n2 := startMemNode(t, net, 2, peers, t.TempDir(), raftCfg(2), nil)
	n3 := startMemNode(t, net, 3, peers, t.TempDir(), raftCfg(3), nil)
	defer n1.g.Stop()
	defer n2.g.Stop()
	defer n3.g.Stop()
	lead := waitLeader(t, []*testNode{n1, n2, n3}, 200)
	if lead.g.Status().NodeID != 1 {
		t.Fatalf("expected n1 lead, got %d", lead.g.Status().NodeID)
	}
	// cut n3 off; quorum 2/3 still reachable via n2
	net.Partition(1, 1, 3)
	net.Partition(1, 2, 3)
	for i := 0; i < 12; i++ {
		proposeWait(t, n1, []*testNode{n1, n2}, fmt.Sprintf("i%d=%d", i, i))
	}
	if n1.g.Status().Snap == 0 {
		t.Fatal("no snapshot on leader")
	}
	// heal: leader must ship InstallSnapshot to n3 (its next is below the
	// compacted region)
	net.Heal(1, 1, 3)
	net.Heal(1, 2, 3)
	ev := &[]string{}
	swapStores(t, n3.g, ev)
	deadline := time.Now().Add(5 * time.Second)
	for n3.g.Status().Applied < n1.g.Status().Applied && time.Now().Before(deadline) {
		tickAll([]*testNode{n1, n2, n3}, 1)
	}
	if n3.g.Status().Applied < n1.g.Status().Applied {
		t.Fatalf("n3 never caught up: %d vs %d", n3.g.Status().Applied, n1.g.Status().Applied)
	}
	if n3.sm.get("i11") != "11" {
		t.Fatalf("n3 SM missing tail: %q", n3.sm.get("i11"))
	}
	// Reset order recorded: snapsave BEFORE logreset (G7)
	saveAt, resetAt := -1, -1
	for i, e := range *ev {
		if e == "snapsave" && saveAt == -1 {
			saveAt = i
		}
		if e == "logreset" && resetAt == -1 {
			resetAt = i
		}
	}
	if saveAt == -1 || resetAt == -1 {
		t.Fatalf("reset events missing: %v", *ev)
	}
	if saveAt > resetAt {
		t.Fatalf("snapshot save AFTER log reset: %v", *ev)
	}
}

func TestResetCrashPoints(t *testing.T) {
	// simulate crashes between Reset steps by hand-building the on-disk
	// states, then verify Start recovers each.
	for _, stage := range []string{"afterSnapSave", "afterLogReset", "afterMetaSave"} {
		t.Run(stage, func(t *testing.T) {
			dir := t.TempDir()
			n := singleNode(t, dir, nil, smallSnapshotCfg(1))
			tickAll([]*testNode{n}, 40)
			for i := 0; i < 8; i++ {
				proposeWait(t, n, []*testNode{n}, kv(i))
			}
			snapIdx := n.g.Status().Snap
			n.g.Stop()
			// craft a NEW snapshot at a higher index (as if leader sent one)
			newIdx := snapIdx + 3
			ss := openSnap(t, dir)
			sm := newSM()
			for i := 0; i < 8; i++ {
				sm.Update([]byte(kv(i)))
			}
			metaNew := storage.SnapshotMeta{Index: newIdx, Term: n.g.Status().Term,
				Config: encodeSoloVoters(1)}
			if err := ss.Save(metaNew, sm.SaveSnapshot); err != nil {
				t.Fatal(err)
			}
			ms := openMeta(t, dir)
			hs, _, _ := ms.Load()
			lg := openWal(t, dir)
			switch stage {
			case "afterSnapSave":
				// old log intact, hs.Commit < newIdx: clamp path
			case "afterLogReset":
				if err := lg.Reset(newIdx, metaNew.Term); err != nil {
					t.Fatal(err)
				}
			case "afterMetaSave":
				if err := lg.Reset(newIdx, metaNew.Term); err != nil {
					t.Fatal(err)
				}
				hs.Commit = newIdx
				if err := ms.Save(hs); err != nil {
					t.Fatal(err)
				}
			}
			lg.Close()
			sm2 := newSM()
			n2 := singleNode(t, dir, sm2, smallSnapshotCfg(1))
			defer n2.g.Stop()
			if n2.g.Status().Commit < newIdx {
				t.Fatalf("%s: commit=%d < snap=%d", stage, n2.g.Status().Commit, newIdx)
			}
			if sm2.count() != 8 {
				t.Fatalf("%s: SM count=%d", stage, sm2.count())
			}
		})
	}
}

func TestRemoveSelfViaSnapshot(t *testing.T) {
	// leader removes n2, snapshots, then n2 (fresh, behind) receives an
	// InstallSnapshot whose Config lacks n2 -> group must stop ErrRemoved.
	net := mem.New()
	peers := map[uint64]string{1: "n1", 2: "n2"}
	rc1 := smallSnapshotCfg(1)
	rc1.SnapshotCount = 4
	rc1.SnapshotCatchUpEntries = 1
	n1 := startMemNode(t, net, 1, peers, t.TempDir(), rc1, nil)
	n2 := startMemNode(t, net, 2, peers, t.TempDir(), raftCfg(2), nil)
	defer n1.g.Stop()
	defer n2.g.Stop()
	lead := waitLeader(t, []*testNode{n1, n2}, 200)
	if lead.g.Status().NodeID != 1 {
		t.Fatalf("expected n1 lead, got %d", lead.g.Status().NodeID)
	}
	net.Partition(1, 1, 2)
	idx, err := lead.g.ProposeConfigChange(raft.ConfigChange{Kind: raft.CCRemoveNode, NodeID: 2})
	if err != nil {
		t.Fatalf("Remove 2: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := lead.g.AwaitApplied(ctx, idx); err != nil {
		t.Fatalf("Remove await: %v", err)
	}
	for i := 0; i < 10; i++ {
		proposeWait(t, n1, []*testNode{n1}, fmt.Sprintf("r%d=%d", i, i))
	}
	if n1.g.Status().Snap == 0 {
		t.Fatal("no snapshot")
	}
	// n2 is still running with the OLD config (partitioned before Remove).
	// Heal: leader's InstallSnapshot carries Config without n2.
	net.Heal(1, 1, 2)
	deadline := time.Now().Add(5 * time.Second)
	for {
		st := n2.g.Status()
		if st.Failed != nil {
			if !errors.Is(st.Failed, ErrRemoved) {
				t.Fatalf("n2 Failed=%v, want ErrRemoved", st.Failed)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("n2 never stopped via snapshot removal: %+v", st)
		}
		tickAll([]*testNode{n1}, 1)
		time.Sleep(2 * time.Millisecond)
	}
}

func openSnap(t *testing.T, dir string) *snapshot.Store {
	t.Helper()
	ss, err := snapshot.New(filepath.Join(dir, "snapshot"))
	if err != nil {
		t.Fatal(err)
	}
	return ss
}

func openMeta(t *testing.T, dir string) *meta.Store {
	t.Helper()
	ms, err := meta.New(dir)
	if err != nil {
		t.Fatal(err)
	}
	return ms
}

func openWal(t *testing.T, dir string) *wal.Log {
	t.Helper()
	lg, err := wal.Open(filepath.Join(dir, "wal"), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	return lg
}

// encodeSoloVoters encodes a single-voter membership Config (L3 §1.4 layout).
func encodeSoloVoters(id uint64) []byte {
	var e codec.Encoder
	e.U64(1)
	e.U64(id)
	e.PutBytes([]byte("n1"))
	e.U64(0)
	return append([]byte(nil), e.Bytes()...)
}
