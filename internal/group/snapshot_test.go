package group

import (
	"errors"
	"fmt"
	"io"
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
	"github.com/tt67wq/skiff/internal/wire"
)

func TestInstallSnapshotReset(t *testing.T) {
	net := mem.New()
	peers := map[uint64]string{1: "n1", 2: "n2", 3: "n3"}
	nodes := startMemCluster(t, net, smallCfgs(3), peers)
	n1, n2, n3 := nodes[0], nodes[1], nodes[2]
	defer n1.g.Stop()
	defer n2.g.Stop()
	defer n3.g.Stop()
	lead := waitLeader(t, []*testNode{n1, n2, n3}, 200)
	var victim *testNode
	for _, n := range []*testNode{n1, n2, n3} {
		if n != lead && victim == nil {
			victim = n
		}
	}
	// pause the victim's delivery relay: messages BUFFER (no drop — L3
	// stop-and-wait has no snapshot-resend timer, a dropped InstallSnapshot
	// would wedge inflight forever). Quorum 2/3 stays via helper.
	victim.pause <- struct{}{}
	var active []*testNode
	for _, n := range []*testNode{n1, n2, n3} {
		if n != victim {
			active = append(active, n)
		}
	}
	var lastIdx uint64
	for i := 0; i < 12; i++ {
		lastIdx = proposeWait(t, lead, active, fmt.Sprintf("i%d=%d", i, i))
	}
	if lead.g.Status().Snap == 0 {
		t.Fatal("no snapshot on leader")
	}
	ev := &[]string{}
	swapStores(t, victim.g, ev)
	// resume: buffered InstallSnapshot (and appends) reach the victim
	victim.resume <- struct{}{}
	deadline := time.Now().Add(5 * time.Second)
	for victim.g.Status().Applied < lastIdx && time.Now().Before(deadline) {
		tickAll([]*testNode{n1, n2, n3}, 1)
	}
	if victim.g.Status().Applied < lastIdx {
		t.Fatalf("victim never caught up: %d vs %d", victim.g.Status().Applied, lastIdx)
	}
	if victim.sm.get("i11") != "11" {
		t.Fatalf("victim SM missing tail: %q", victim.sm.get("i11"))
	}
	if victim.g.Status().Snap == 0 {
		t.Fatal("victim installed no snapshot (Reset path not exercised)")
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
	t.Run("resetClearsVoteOnTermRaise", resetClearsVoteOnTermRaise)
	// T-37 v5: Reset aborts an in-flight async writer first (G17, §3.5 step 0)
	t.Run("asyncAbortOnReset", asyncAbortOnReset)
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
			oldCommit := n.g.Status().Commit
			n.g.Stop()
			// craft a NEW snapshot at or beyond the old commit (a leader
			// only ships its latest snapshot; going backward is not a real
			// Reset scenario)
			newIdx := snapIdx + 3
			if newIdx < oldCommit {
				newIdx = oldCommit + 2
			}
			ss := openSnap(t, dir)
			sm := newSM()
			for i := 0; i < int(newIdx); i++ {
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
			if sm2.count() != int(newIdx) {
				t.Fatalf("%s: SM count=%d want %d", stage, sm2.count(), newIdx)
			}
		})
	}
}

func TestRemoveSelfViaSnapshot(t *testing.T) {
	// P3-4: installing a snapshot whose Config lacks self must stop the
	// group with ErrRemoved (no EntryConfigChange apply event on this
	// path). The leader only ships snapshots to current voters, so the
	// real window is an InstallSnapshot already in flight when the Remove
	// commits (D17 shape). Model it white-box: a running leader+ follower
	// pair; the follower receives an InstallSnapshot built from the
	// leader's CURRENT snapshot after the follower was removed.
	net := mem.New()
	peers := map[uint64]string{1: "n1", 2: "n2"}
	nodes := startMemCluster(t, net, smallCfgs(2), peers)
	n1, n2 := nodes[0], nodes[1]
	defer n1.g.Stop()
	defer n2.g.Stop()
	lead := waitLeader(t, []*testNode{n1, n2}, 200)
	var follower *testNode
	if lead == n1 {
		follower = n2
	} else {
		follower = n1
	}
	fid := follower.g.Status().NodeID
	idx, err := lead.g.ProposeConfigChange(raft.ConfigChange{Kind: raft.CCRemoveNode, NodeID: fid})
	if err != nil {
		t.Fatalf("Remove follower: %v", err)
	}
	awaitDrive(t, lead, []*testNode{lead, follower}, idx)
	for i := 0; i < 10; i++ {
		proposeWait(t, lead, []*testNode{lead, follower}, fmt.Sprintf("r%d=%d", i, i))
	}
	if lead.g.Status().Snap == 0 {
		t.Fatal("no snapshot")
	}
	// read the leader's snapshot (Config now lacks the follower)
	ss := openSnap(t, lead.dir)
	meta, rc, ok, err := ss.Open()
	if err != nil || !ok {
		t.Fatalf("leader snapshot open: %v %v", ok, err)
	}
	data, err := io.ReadAll(rc)
	rc.Close()
	if err != nil {
		t.Fatal(err)
	}
	// deliver as an in-flight InstallSnapshot from the leader
	follower.g.Deliver([]wire.Message{{
		Type: wire.InstallSnapshot, From: lead.g.Status().NodeID, To: fid,
		Term:     lead.g.Status().Term,
		Snapshot: &wire.Snapshot{Meta: meta, Data: data},
	}})
	deadline := time.Now().Add(5 * time.Second)
	for {
		st := follower.g.Status()
		if st.Failed != nil {
			if !errors.Is(st.Failed, ErrRemoved) {
				t.Fatalf("follower Failed=%v, want ErrRemoved", st.Failed)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("follower never stopped via snapshot removal: %+v", st)
		}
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

// encodeSoloVoters encodes a single-voter membership Config (L3 §1.4).
func encodeSoloVoters(id uint64) []byte {
	var e codec.Encoder
	e.U64(1)
	e.U64(id)
	e.PutBytes([]byte("n1"))
	e.U64(0)
	return append([]byte(nil), e.Bytes()...)
}

// resetClearsVoteOnTermRaise: T-32Q / P2-3 — Reset raising hs.Term must
// void the old-term ballot (subtest of TestInstallSnapshotReset).
func resetClearsVoteOnTermRaise(t *testing.T) {
	dir := t.TempDir()
	n := singleNode(t, dir, nil, raftCfg(1))
	tickAll([]*testNode{n}, 40)
	proposeWait(t, n, []*testNode{n}, "rv=1")
	// white-box: park a stale ballot + lower term in the loop's hs via a
	// swap-style request? Simpler: drive doReset directly on the loop via
	// a crafted InstallSnapshot message whose Meta.Term > current term.
	curTerm := n.g.Status().Term
	// ensure a non-zero Vote exists: the single node voted for itself
	if n.g.hs.Vote == 0 {
		t.Fatalf("setup: expected self-vote, hs=%+v", n.g.hs)
	}
	ss := openSnap(t, dir)
	sm := newSM()
	sm.Update([]byte("rv=1"))
	sm.Update([]byte("pad=1"))
	// Meta.Index must exceed commitIndex or L3 ignores the install
	meta := storage.SnapshotMeta{Index: n.g.Status().Applied + 1, Term: curTerm + 3,
		Config: encodeSoloVoters(1)}
	if err := ss.Save(meta, sm.SaveSnapshot); err != nil {
		t.Fatal(err)
	}
	data := readSnapData(t, ss)
	n.g.Deliver([]wire.Message{{
		Type: wire.InstallSnapshot, From: 1, To: 1, Term: curTerm + 3,
		Snapshot: &wire.Snapshot{Meta: meta, Data: data},
	}})
	deadline := time.Now().Add(5 * time.Second)
	for n.g.Status().Term < curTerm+3 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if n.g.Status().Term < curTerm+3 {
		t.Fatalf("Reset never ran: %+v", n.g.Status())
	}
	// persisted hs must have Term raised AND Vote cleared
	hs, ok, err := n.g.meta.Load()
	if err != nil || !ok {
		t.Fatalf("meta load: %v %v", ok, err)
	}
	if hs.Term != curTerm+3 {
		t.Fatalf("hs.Term=%d, want %d", hs.Term, curTerm+3)
	}
	if hs.Vote != 0 {
		t.Fatalf("hs.Vote=%d after term-raising Reset, want 0 (old-term ballot must be voided)", hs.Vote)
	}
	n.g.Stop()
	// restart: NewState must not see a stale ballot at the new term
	sm2 := newSM()
	n2 := singleNode(t, dir, sm2, raftCfg(1))
	defer n2.g.Stop()
	if n2.g.hs.Vote != 0 || n2.g.hs.Term != curTerm+3 {
		t.Fatalf("restarted hs=%+v, want term=%d vote=0", n2.g.hs, curTerm+3)
	}
}

func readSnapData(t *testing.T, ss *snapshot.Store) []byte {
	t.Helper()
	_, rc, ok, err := ss.Open()
	if err != nil || !ok {
		t.Fatalf("snap open: %v %v", ok, err)
	}
	data, err := io.ReadAll(rc)
	rc.Close()
	if err != nil {
		t.Fatal(err)
	}
	return data
}
