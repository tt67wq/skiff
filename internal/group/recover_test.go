package group

import (
	"path/filepath"
	"testing"

	"github.com/tt67wq/skiff/internal/meta"
	"github.com/tt67wq/skiff/internal/raft"
	"github.com/tt67wq/skiff/internal/snapshot"
	"github.com/tt67wq/skiff/internal/storage"
	"github.com/tt67wq/skiff/internal/wal"
)

// smallSnapshotCfg makes snapshots trigger quickly.
func smallSnapshotCfg(id uint64) raft.Config {
	c := raftCfg(id)
	c.SnapshotCount = 5
	c.SnapshotCatchUpEntries = 2
	return c
}

func kv(i int) string {
	return string(rune('a'+i%26)) + "=" + string(rune('0'+i%10))
}

func TestRestartRecoveryWithSnapshot(t *testing.T) {
	dir := t.TempDir()
	n := singleNode(t, dir, nil, smallSnapshotCfg(1))
	tickAll([]*testNode{n}, 40)
	for i := 0; i < 12; i++ {
		proposeWait(t, n, []*testNode{n}, kv(i))
	}
	st := n.g.Status()
	if st.Snap == 0 {
		t.Fatalf("no snapshot taken: %+v", st)
	}
	proposeWait(t, n, []*testNode{n}, "tail=1")
	proposeWait(t, n, []*testNode{n}, "tail=2")
	before := n.g.Status()
	n.g.Stop()
	sm2 := newSM()
	n2 := singleNode(t, dir, sm2, smallSnapshotCfg(1))
	defer n2.g.Stop()
	if sm2.get("tail") != "2" {
		t.Fatalf("tail replay lost: %q", sm2.get("tail"))
	}
	if sm2.count() != 13 { // k a..l (12) + tail
		t.Fatalf("SM count after snapshot+tail recovery: %d", sm2.count())
	}
	if n2.g.Status().Commit != before.Commit {
		t.Fatalf("commit mismatch: %d vs %d", n2.g.Status().Commit, before.Commit)
	}
}

func TestRecoveryChecks(t *testing.T) {
	t.Run("clamp", func(t *testing.T) {
		dir := t.TempDir()
		n := singleNode(t, dir, nil, smallSnapshotCfg(1))
		tickAll([]*testNode{n}, 40)
		for i := 0; i < 8; i++ {
			proposeWait(t, n, []*testNode{n}, kv(i))
		}
		snapIdx := n.g.Status().Snap
		if snapIdx == 0 {
			t.Fatal("no snapshot")
		}
		n.g.Stop()
		ms, err := meta.New(dir)
		if err != nil {
			t.Fatal(err)
		}
		hs, ok, err := ms.Load()
		if err != nil || !ok {
			t.Fatalf("load: %v %v", ok, err)
		}
		hs.Commit = snapIdx - 1
		if err := ms.Save(hs); err != nil {
			t.Fatal(err)
		}
		sm2 := newSM()
		n2 := singleNode(t, dir, sm2, smallSnapshotCfg(1))
		defer n2.g.Stop()
		if n2.g.Status().Commit < snapIdx {
			t.Fatalf("clamp failed: commit=%d snap=%d", n2.g.Status().Commit, snapIdx)
		}
	})
	t.Run("shortReplay", func(t *testing.T) {
		dir := t.TempDir()
		n := singleNode(t, dir, nil, raftCfg(1))
		tickAll([]*testNode{n}, 40)
		for i := 0; i < 5; i++ {
			proposeWait(t, n, []*testNode{n}, kv(i))
		}
		last := n.g.Status().Commit
		n.g.Stop()
		lg, err := wal.Open(filepath.Join(dir, "wal"), wal.Options{})
		if err != nil {
			t.Fatal(err)
		}
		if err := lg.TruncateAfter(last - 2); err != nil {
			t.Fatal(err)
		}
		lg.Close()
		g2, err := New(Config{
			ClusterID: 1, NodeID: 1, Dir: dir, Peers: map[uint64]string{1: "n1"},
			Raft: raftCfg(1), SM: newSM(), Transport: &fakeSender{},
			Ticks: make(chan struct{}, 1),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := g2.Start(); err == nil {
			g2.Stop()
			t.Fatal("Start succeeded despite short replay")
		}
	})
	t.Run("emptyLogWithCommit", func(t *testing.T) {
		dir := t.TempDir()
		ms, _ := meta.New(dir)
		if err := ms.Save(storage.HardState{Term: 2, Commit: 5}); err != nil {
			t.Fatal(err)
		}
		g2, err := New(Config{
			ClusterID: 1, NodeID: 1, Dir: dir, Peers: map[uint64]string{1: "n1"},
			Raft: raftCfg(1), SM: newSM(), Transport: &fakeSender{},
			Ticks: make(chan struct{}, 1),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := g2.Start(); err == nil {
			g2.Stop()
			t.Fatal("Start succeeded with empty log + commit>0")
		}
	})
}

func TestSnapshotAndCompaction(t *testing.T) {
	dir := t.TempDir()
	n := singleNode(t, dir, nil, smallSnapshotCfg(1))
	defer n.g.Stop()
	tickAll([]*testNode{n}, 40)
	for i := 0; i < 12; i++ {
		proposeWait(t, n, []*testNode{n}, kv(i))
	}
	st := n.g.Status()
	if st.Snap == 0 {
		t.Fatalf("no snapshot: %+v", st)
	}
	ss, err := snapshot.New(filepath.Join(dir, "snapshot"))
	if err != nil {
		t.Fatal(err)
	}
	smMeta, rc, ok, err := ss.Open()
	if err != nil || !ok {
		t.Fatalf("snapshot open: %v %v", ok, err)
	}
	rc.Close()
	if smMeta.Index != st.Snap {
		t.Fatalf("snapshot meta index %d != status snap %d", smMeta.Index, st.Snap)
	}
	metas, _ := ss.List()
	if len(metas) != 1 {
		t.Fatalf("KeepOnly left %d snapshots", len(metas))
	}
	lg, err := wal.Open(filepath.Join(dir, "wal"), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	fi := lg.FirstIndex()
	lg.Close()
	if fi <= 1 {
		t.Fatalf("FirstIndex not advanced: %d", fi)
	}
}
