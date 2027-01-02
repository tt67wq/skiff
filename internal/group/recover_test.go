package group

import (
	"fmt"
	"path/filepath"
	"strings"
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
	return fmt.Sprintf("k%d=%d", i, i)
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
	}) // T-32P / m7: hs.Commit <= log.Last() but Read(snap+1, commit) returns
	// FEWER entries than the committed range — the len guard must reject.
	// The plain truncation shape (shortReplay above) trips the commit>last
	// precheck first and never reaches the len check; this stub creates the
	// reachable hole-in-range state via the openWal seam (approach A).
	t.Run("shortReadWithCommitWithinLast", func(t *testing.T) {
		dir := t.TempDir()
		n := singleNode(t, dir, nil, raftCfg(1)) // no snapshots
		tickAll([]*testNode{n}, 40)
		for i := 0; i < 5; i++ {
			proposeWait(t, n, []*testNode{n}, kv(i))
		}
		commit := n.g.Status().Commit
		n.g.Stop()
		// sanity: the on-disk log really covers the committed range
		lg := openWalReal(t, dir)
		last, _, ok := lg.Last()
		lg.Close()
		if !ok || last < commit || commit < 2 {
			t.Fatalf("setup: last=%d ok=%v commit=%d", last, ok, commit)
		}
		// install a short-read wrapper: Read drops ONE entry from any
		// range that spans >=2 entries; Last/Term/etc pass through, so
		// the commit>last precheck passes and only the len guard can fire
		realOpen := walOpener
		walOpener = func(dir string, opts wal.Options) (logIO, error) {
			l, err := realOpen(dir, opts)
			if err != nil {
				return nil, err
			}
			return shortReadLog{logIO: l}, nil
		}
		defer func() { walOpener = realOpen }()
		g2, err := New(Config{
			ClusterID: 1, NodeID: 1, Dir: dir, Peers: map[uint64]string{1: "n1"},
			Raft: raftCfg(1), SM: newSM(), Transport: &fakeSender{},
			Ticks: make(chan struct{}, 1),
		})
		if err != nil {
			t.Fatal(err)
		}
		err = g2.Start()
		if err == nil {
			g2.Stop()
			t.Fatal("Start succeeded despite short replay read")
		}
		if !strings.Contains(err.Error(), "short replay") {
			t.Fatalf("want short replay error, got: %v", err)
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
	// T-37 v5 async snapshot subtests (docs/L4.md §7)
	t.Run("asyncOffloadsLoop", asyncOffloadsLoop)
	t.Run("asyncSingleFlight", asyncSingleFlight)
	t.Run("asyncSpontaneousAbort", asyncSpontaneousAbort)
	t.Run("asyncDowngradedComplete", asyncDowngradedComplete)
}

// openWalReal opens the real wal (bypasses any test seam).
func openWalReal(t *testing.T, dir string) *wal.Log {
	t.Helper()
	lg, err := wal.Open(filepath.Join(dir, "wal"), wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	return lg
}

// shortReadLog wraps a real log and silently drops the LAST entry of any
// Read spanning >= 2 entries (hole-in-range short read). Everything else
// passes through, so recovery's commit>last precheck passes.
type shortReadLog struct{ logIO }

func (s shortReadLog) Read(from, to uint64) ([]storage.Entry, error) {
	es, err := s.logIO.Read(from, to)
	if err != nil {
		return nil, err
	}
	if len(es) >= 2 {
		return es[:len(es)-1], nil
	}
	return es, nil
}
