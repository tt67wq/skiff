package group

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/tt67wq/skiff/internal/raft"
	"github.com/tt67wq/skiff/internal/storage"
	"github.com/tt67wq/skiff/internal/transport/mem"
	"github.com/tt67wq/skiff/internal/wire"
)

func singleNode(t *testing.T, dir string, sm *testSM, rc raft.Config) *testNode {
	t.Helper()
	net := mem.New()
	return startMemNode(t, net, 1, map[uint64]string{1: "n1"}, dir, rc, sm)
}

func TestSingleNodeProposeApply(t *testing.T) {
	dir := t.TempDir()
	n := singleNode(t, dir, nil, raftCfg(1))
	defer n.g.Stop()
	tickAll([]*testNode{n}, 40) // elect via ticks
	if n.g.Status().Role != raft.Leader {
		t.Fatalf("single node never led: %+v", n.g.Status())
	}
	idx := proposeWait(t, n, []*testNode{n}, "k1=v1")
	if idx == 0 {
		t.Fatal("index 0")
	}
	if n.sm.get("k1") != "v1" {
		t.Fatalf("SM not applied: %q", n.sm.get("k1"))
	}
	st := n.g.Status()
	if st.Applied < idx || st.Commit < idx {
		t.Fatalf("status: %+v idx=%d", st, idx)
	}
	// restart: SM state recovered
	n.g.Stop()
	sm2 := newSM()
	n2 := singleNode(t, dir, sm2, raftCfg(1))
	defer n2.g.Stop()
	if sm2.get("k1") != "v1" {
		t.Fatalf("restart lost state: %q", sm2.get("k1"))
	}
	if n2.g.Status().Commit < idx {
		t.Fatalf("restart lost commit: %+v", n2.g.Status())
	}
}

func TestRestartRecovery(t *testing.T) {
	dir := t.TempDir()
	n := singleNode(t, dir, nil, raftCfg(1))
	tickAll([]*testNode{n}, 40)
	proposeWait(t, n, []*testNode{n}, "a=1")
	proposeWait(t, n, []*testNode{n}, "b=2")
	before := n.g.Status()
	n.g.Stop()
	sm2 := newSM()
	n2 := singleNode(t, dir, sm2, raftCfg(1))
	defer n2.g.Stop()
	after := n2.g.Status()
	if sm2.get("a") != "1" || sm2.get("b") != "2" {
		t.Fatalf("SM state lost: a=%q b=%q", sm2.get("a"), sm2.get("b"))
	}
	if after.Term != before.Term || after.Commit != before.Commit {
		t.Fatalf("term/commit not preserved: before=%+v after=%+v", before, after)
	}
}

func TestEffectOrder(t *testing.T) {
	dir := t.TempDir()
	sm := newSM()
	var events []string
	var evMu sync.Mutex
	rec := func(name string) {
		evMu.Lock()
		events = append(events, name)
		evMu.Unlock()
	}
	sm.events = nil // SM updates recorded via wrapper below
	n := singleNode(t, dir, sm, raftCfg(1))
	defer n.g.Stop()
	tickAll([]*testNode{n}, 40)
	// wrap stores + sender on the loop
	ev := &[]string{}
	rl, rm, _ := swapStores(t, n.g, ev)
	_ = rl
	_ = rm
	fs := &fakeSender{events: ev}
	swapSender(t, n.g, fs)
	_ = rec
	idx, err := n.g.Propose([]byte("x=1"))
	if err != nil {
		t.Fatalf("Propose: %v", err)
	}
	awaitDrive(t, n, []*testNode{n}, idx)
	// find the sync and the first send AFTER it; sync must precede any
	// send/commit of this round (G2)
	evMu.Lock()
	defer evMu.Unlock()
	syncAt, sendAt, metaAt := -1, -1, -1
	for i, e := range *ev {
		switch e {
		case "sync":
			if syncAt == -1 {
				syncAt = i
			}
		case "send":
			if sendAt == -1 {
				sendAt = i
			}
		case "metasave":
			metaAt = i // last one
		}
	}
	if syncAt == -1 {
		t.Fatalf("no sync recorded: %v", *ev)
	}
	if sendAt != -1 && sendAt < syncAt {
		t.Fatalf("Send before Sync: %v", *ev)
	}
	_ = metaAt
	// T-33 / ISSUE-52 P3-b: direct unit pin for mergePersists HardState rules
	// (docs/L4.md §3.2 step 4): Commit from FIRST, Term/Vote from LAST,
	// Entries concatenated in order, other fields keep ps[0]. Hand-built
	// effects, no Raft timing involved — kills m1 (Commit-from-last) deterministically.
	t.Run("mergePersistsHardState", func(t *testing.T) {
		mk := func(term, vote, commit, idx uint64, data string) raft.Effect {
			return raft.Effect{
				Kind:      raft.EffectPersist,
				HardState: storage.HardState{Term: term, Vote: vote, Commit: commit},
				Entries: []storage.Entry{{
					Index: idx, Term: term, Type: storage.EntryNormal, Data: []byte(data),
				}},
			}
		}
		ps := []raft.Effect{
			mk(3, 1, 9, 10, "a=1"),
			mk(4, 2, 10, 11, "b=2"),
			mk(5, 7, 11, 12, "c=3"),
		}
		// non-HardState/Entries fields on ps[0] must survive the merge verbatim
		ps[0].To = 42
		ps[0].Index = 77
		ps[0].Term = 3
		ps[0].Ctx = 99
		ps[0].Meta = storage.SnapshotMeta{Index: 5, Term: 2}
		merged := mergePersists(ps)
		if merged.HardState.Commit != ps[0].HardState.Commit {
			t.Fatalf("merged.HardState.Commit = %d, want first %d (Commit-from-last outruns unsynced entries)",
				merged.HardState.Commit, ps[0].HardState.Commit)
		}
		last := ps[len(ps)-1]
		if merged.HardState.Term != last.HardState.Term {
			t.Fatalf("merged.HardState.Term = %d, want last %d", merged.HardState.Term, last.HardState.Term)
		}
		if merged.HardState.Vote != last.HardState.Vote {
			t.Fatalf("merged.HardState.Vote = %d, want last %d", merged.HardState.Vote, last.HardState.Vote)
		}
		var want []storage.Entry
		for _, p := range ps {
			want = append(want, p.Entries...)
		}
		if len(merged.Entries) != len(want) {
			t.Fatalf("merged.Entries len = %d, want %d", len(merged.Entries), len(want))
		}
		for i := range want {
			got := merged.Entries[i]
			if got.Index != want[i].Index || got.Term != want[i].Term ||
				got.Type != want[i].Type || !bytes.Equal(got.Data, want[i].Data) {
				t.Fatalf("merged.Entries[%d] = %+v, want %+v (order-preserving concat)", i, got, want[i])
			}
		}
		if merged.Kind != ps[0].Kind {
			t.Fatalf("merged.Kind = %v, want ps[0] %v", merged.Kind, ps[0].Kind)
		}
		if merged.To != ps[0].To || merged.Index != ps[0].Index || merged.Term != ps[0].Term ||
			merged.Ctx != ps[0].Ctx {
			t.Fatalf("merged non-HardState fields drifted from ps[0]: %+v vs %+v", merged, ps[0])
		}
		if !reflect.DeepEqual(merged.Meta, ps[0].Meta) || !reflect.DeepEqual(merged.Msg, ps[0].Msg) ||
			merged.Snapshot != ps[0].Snapshot {
			t.Fatalf("merged Meta/Msg/Snapshot drifted from ps[0]")
		}
	})
	// G4: ClusterID filled
	for _, b := range fs.all() {
		for _, m := range b {
			if m.ClusterID != 1 {
				t.Fatalf("ClusterID not filled: %+v", m)
			}
			if len(b) > wire.MaxBatchMsgs {
				t.Fatalf("batch too big: %d", len(b))
			}
		}
	}
}

func TestProposalRoundBatching(t *testing.T) {
	dir := t.TempDir()
	n := singleNode(t, dir, nil, raftCfg(1))
	defer n.g.Stop()
	tickAll([]*testNode{n}, 40)
	ev := &[]string{}
	rl, rm, _ := swapStores(t, n.g, ev)
	fs := &fakeSender{events: ev}
	swapSender(t, n.g, fs)
	// queue all 10 Proposes BEFORE the loop can run a round: park the loop
	// on a blocking lookup? No — submit raw requests white-box while the
	// loop is busy executing a slow round. Simplest deterministic shape:
	// pause the loop by filling reqCh from THIS goroutine (cap 256) while
	// it processes one long round triggered by a tick storm; then release.
	// White-box: enqueue directly, then read replies.
	reqs := make([]*request, 10)
	for i := 0; i < 10; i++ {
		reqs[i] = &request{
			kind:  reqPropose,
			cmd:   []byte(fmt.Sprintf("k%d=v%d", i, i)),
			reply: make(chan reqResult, 1),
			ctx:   context.Background(),
		}
		n.g.reqCh <- reqs[i]
	}
	type res struct {
		idx uint64
		err error
	}
	results := make([]res, 10)
	for i, req := range reqs {
		r := <-req.reply
		results[i] = res{r.index, r.err}
	}
	var last uint64
	seen := map[uint64]bool{}
	for i, r := range results {
		if r.err != nil {
			t.Fatalf("propose %d: %v", i, r.err)
		}
		if seen[r.idx] {
			t.Fatalf("duplicate index %d", r.idx)
		}
		seen[r.idx] = true
		if r.idx > last {
			last = r.idx
		}
	}
	// indices contiguous
	var lo uint64 = ^uint64(0)
	for idx := range seen {
		if idx < lo {
			lo = idx
		}
	}
	for i := uint64(0); i < 10; i++ {
		if !seen[lo+i] {
			t.Fatalf("indices not contiguous: %v", seen)
		}
	}
	// counters BEFORE any post-burst ticks: G3 bounds apply to the burst
	// rounds only (later tick rounds legitimately Save on each Commit)
	burstSyncs := rl.syncCount()
	burstSaves := rm.saveCount()
	burstStats := n.g.Stats()
	awaitDrive(t, n, []*testNode{n}, last)
	// wal LastIndex == highest returned index (G13)
	if got := n.g.Status().Applied; got < last {
		t.Fatalf("applied %d < last %d", got, last)
	}
	st := n.g.Stats()
	if st.ProposalRounds == 0 || st.MergedRequests < 10 {
		t.Fatalf("batching stats: %+v", st)
	}
	if burstStats.ProposalRounds == 0 || burstStats.MergedRequests < 10 {
		t.Fatalf("burst did not merge: %+v", burstStats)
	}
	// G3: N merged Propose => Sync exactly once per round, Save <= 2/round
	if burstSyncs > int(burstStats.ProposalRounds) {
		t.Fatalf("sync count %d > proposal rounds %d (no merging)", burstSyncs, burstStats.ProposalRounds)
	}
	if burstSaves > 2*int(burstStats.ProposalRounds) {
		t.Fatalf("meta saves %d > 2x rounds %d", burstSaves, burstStats.ProposalRounds)
	}
	for _, b := range fs.all() {
		if len(b) > wire.MaxBatchMsgs {
			t.Fatalf("send batch %d > 256", len(b))
		}
	}
	// merged Persist Commit must not outrun synced entries: meta Commit
	// after the burst equals applied (all synced by now)
	hs, ok, err := n.g.meta.Load()
	if err != nil || !ok {
		t.Fatalf("meta load: %v %v", ok, err)
	}
	if hs.Commit < last {
		t.Fatalf("meta commit %d < last %d", hs.Commit, last)
	}
}

func TestProposalRoundNoMixedInput(t *testing.T) {
	dir := t.TempDir()
	n := singleNode(t, dir, nil, raftCfg(1))
	defer n.g.Stop()
	tickAll([]*testNode{n}, 40)
	// interleave Propose and non-Propose (Status via AwaitApplied) calls;
	// all must succeed in FIFO order with correct results.
	var wg sync.WaitGroup
	idxs := make([]uint64, 5)
	errs := make([]error, 5)
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			idx, err := n.g.Propose([]byte(fmt.Sprintf("m%d=%d", i, i)))
			idxs[i], errs[i] = idx, err
			if err == nil {
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				errs[i] = n.g.AwaitApplied(ctx, idx)
			}
		}(i)
	}
	// drive ticks until all goroutines finish (commit finalizes on ticks)
	doneAll := make(chan struct{})
	go func() { wg.Wait(); close(doneAll) }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		select {
		case <-doneAll:
			goto finished
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("mixed-input goroutines stuck")
		}
		tickAll([]*testNode{n}, 1)
	}
finished:
	for i := range idxs {
		if errs[i] != nil {
			t.Fatalf("req %d: %v", i, errs[i])
		}
	}
	for i := 0; i < 5; i++ {
		if n.sm.get(fmt.Sprintf("m%d", i)) != fmt.Sprintf("%d", i) {
			t.Fatalf("m%d lost", i)
		}
	}
}

func TestOverlayLog(t *testing.T) {
	base := raft.NewMemLog()
	_ = base.L.Append([]storage.Entry{
		{Index: 1, Term: 1, Data: []byte("a")},
		{Index: 2, Term: 1, Data: []byte("b")},
	})
	var hits uint64
	o := newOverlayLog(base, &hits)
	// empty overlay: pass-through
	if o.LastIndex() != 2 || o.FirstIndex() != base.FirstIndex() {
		t.Fatalf("empty overlay: last=%d first=%d", o.LastIndex(), o.FirstIndex())
	}
	tm, err := o.Term(2)
	if err != nil || tm != 1 {
		t.Fatalf("empty overlay Term: %d %v", tm, err)
	}
	es, err := o.Entries(1, 2)
	if err != nil || len(es) != 2 {
		t.Fatalf("empty overlay Entries: %v %v", es, err)
	}
	if hits != 0 {
		t.Fatalf("hits on empty overlay: %d", hits)
	}
	// add contiguous
	o.Add([]storage.Entry{{Index: 3, Term: 2, Data: []byte("c")}})
	o.Add([]storage.Entry{{Index: 4, Term: 2, Data: []byte("d")}, {Index: 5, Term: 2, Data: []byte("e")}})
	if o.LastIndex() != 5 {
		t.Fatalf("overlay last=%d", o.LastIndex())
	}
	tm, err = o.Term(4)
	if err != nil || tm != 2 {
		t.Fatalf("overlay Term(4)=%d %v", tm, err)
	}
	es, err = o.Entries(2, 4)
	if err != nil || len(es) != 3 || es[0].Index != 2 || es[2].Index != 4 {
		t.Fatalf("overlay Entries(2,4): %v %v", es, err)
	}
	if hits == 0 {
		t.Fatal("overlay hits not counted")
	}
	// non-contiguous Add panics
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("non-contiguous Add did not panic")
			}
		}()
		o.Add([]storage.Entry{{Index: 7, Term: 2}})
	}()
}

func TestReadIndexHandoff(t *testing.T) {
	dir := t.TempDir()
	n := singleNode(t, dir, nil, raftCfg(1))
	defer n.g.Stop()
	tickAll([]*testNode{n}, 40)
	idx := proposeWait(t, n, []*testNode{n}, "rk=rv")
	if err := n.g.RequestReadIndex(777); err != nil {
		t.Fatalf("RequestReadIndex: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	rr, err := n.g.NextReady(ctx)
	if err != nil {
		t.Fatalf("NextReady: %v", err)
	}
	if rr.Ctx != 777 || rr.Index < idx {
		t.Fatalf("ready: %+v idx=%d", rr, idx)
	}
	val, err := n.g.LookupAfter(ctx, rr.Index, []byte("rk"))
	if err != nil || val != "rv" {
		t.Fatalf("LookupAfter: %v %v", val, err)
	}
	// cancelled read never delivered: needs a genuinely PENDING read, so
	// use a 3-node cluster with one follower cut (quorum 2 not reached by
	// self alone... self+1 ack = quorum; cut BOTH followers instead).
	net := mem.New()
	peers3 := map[uint64]string{1: "n1", 2: "n2", 3: "n3"}
	var nodes3 []*testNode
	for i := uint64(1); i <= 3; i++ {
		nodes3 = append(nodes3, startMemNode(t, net, i, peers3, t.TempDir(), raftCfg(i), nil))
	}
	defer func() {
		for _, n := range nodes3 {
			n.g.Stop()
		}
	}()
	lead3 := waitLeader(t, nodes3, 200)
	lid := lead3.g.Status().NodeID
	for _, n := range nodes3 {
		if n.g.Status().NodeID != lid {
			net.Partition(1, lid, n.g.Status().NodeID)
		}
	}
	if err := lead3.g.RequestReadIndex(888); err != nil {
		t.Fatalf("read 888: %v", err)
	}
	// read is queued (no follower acks possible); cancel it
	lead3.g.CancelReadIndex(888)
	lead3.g.CancelReadIndex(888) // idempotent
	// heal and drive: the cancelled read must never surface
	for _, n := range nodes3 {
		if n.g.Status().NodeID != lid {
			net.Heal(1, lid, n.g.Status().NodeID)
		}
	}
	tickAll(nodes3, 10)
	ctx2, cancel2 := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel2()
	rr2, err := lead3.g.NextReady(ctx2)
	if err == nil && rr2.Ctx == 888 {
		t.Fatal("cancelled read delivered")
	}
}

func TestConfigChangeAndRemoveSelf(t *testing.T) {
	net := mem.New()
	peers := map[uint64]string{1: "n1", 2: "n2", 3: "n3"}
	nodes := make([]*testNode, 3)
	for i := uint64(1); i <= 3; i++ {
		nodes[i-1] = startMemNode(t, net, i, peers, t.TempDir(), raftCfg(i), nil)
	}
	defer func() {
		for _, n := range nodes {
			n.g.Stop()
		}
	}()
	lead := waitLeader(t, nodes, 200)
	// Add 4 (no group behind it; membership only)
	idx, err := lead.g.ProposeConfigChange(raft.ConfigChange{Kind: raft.CCAddNode, NodeID: 4, Addr: "n4"})
	if err != nil {
		t.Fatalf("Add: %v", err)
	}
	awaitDrive(t, lead, nodes, idx)
	// Remove 4 again to restore quorum
	idx2, err := lead.g.ProposeConfigChange(raft.ConfigChange{Kind: raft.CCRemoveNode, NodeID: 4})
	if err != nil {
		t.Fatalf("Remove 4: %v", err)
	}
	awaitDrive(t, lead, nodes, idx2)
	// Remove the leader itself -> group stops with ErrRemoved
	lid := lead.g.Status().NodeID
	idx3, err := lead.g.ProposeConfigChange(raft.ConfigChange{Kind: raft.CCRemoveNode, NodeID: lid})
	if err != nil {
		t.Fatalf("Remove self: %v", err)
	}
	_ = idx3
	var alive []*testNode
	for _, n := range nodes {
		if n.g.Status().NodeID != lid {
			alive = append(alive, n)
		}
	}
	// the dying leader cannot commit its own Remove (not a voter anymore);
	// the remaining voters must elect a new leader — break their timer
	// symmetry the same way waitLeader does
	primeElection(alive)
	deadline := time.Now().Add(15 * time.Second)
	for {
		st := lead.g.Status()
		if st.Failed != nil {
			if !errors.Is(st.Failed, ErrRemoved) {
				t.Fatalf("Failed=%v, want ErrRemoved", st.Failed)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("leader never stopped after Remove-self: %+v", st)
		}
		// tick ALL nodes: the dying leader must RECEIVE the new leader's
		// AppendEntries to commit the Remove entry (it is a follower for
		// that entry; only its own campaigning is disabled)
		tickAll(nodes, 1)
	}
	if err := lead.g.Stop(); err != nil && !errors.Is(err, ErrRemoved) {
		t.Fatalf("Stop after removed: %v", err)
	}
	if _, err := lead.g.Propose([]byte("z=1")); !errors.Is(err, ErrFailed) && !errors.Is(err, ErrStopped) && !errors.Is(err, ErrRemoved) {
		t.Fatalf("Propose after removed: %v", err)
	}
}

func TestFailStop(t *testing.T) {
	cases := []string{"append", "sync", "metasave", "update"}
	for _, kind := range cases {
		t.Run(kind, func(t *testing.T) {
			dir := t.TempDir()
			sm := newSM()
			n := singleNode(t, dir, sm, raftCfg(1))
			defer n.g.Stop()
			tickAll([]*testNode{n}, 40)
			ev := &[]string{}
			rl, rm, _ := swapStores(t, n.g, ev)
			switch kind {
			case "append":
				rl.failAppend = true
			case "sync":
				rl.failSync = true
			case "metasave":
				rm.failSave = true
			case "update":
				sm.failUpd = true
			}
			_, err := n.g.Propose([]byte("f=1"))
			// the reply may be the error itself or index-then-fail; both ok
			if err == nil {
				deadline := time.Now().Add(3 * time.Second)
				for n.g.Status().Failed == nil && time.Now().Before(deadline) {
					tickAll([]*testNode{n}, 1)
				}
			}
			if n.g.Status().Failed == nil {
				t.Fatalf("group did not fail-stop on %s", kind)
			}
			// waiters get errors, no permanent block
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err := n.g.AwaitApplied(ctx, 999); err == nil {
				t.Fatal("AwaitApplied succeeded after fail")
			}
			if _, err := n.g.NextReady(ctx); err == nil {
				t.Fatal("NextReady succeeded after fail")
			}
			if err := n.g.Stop(); err == nil {
				t.Fatal("Stop after fail returned nil (D-L4-9 wants failed)")
			}
		})
	}
	// T-37 v5: async failure boundary (D-L4-17)
	t.Run("asyncWriteErrorFailStop", asyncWriteErrorFailStop)
	t.Run("asyncPrepareErrorFailStop", asyncPrepareErrorFailStop)
}

func TestSingleNodeTicksElect(t *testing.T) {
	dir := t.TempDir()
	n := singleNode(t, dir, nil, raftCfg(1))
	defer n.g.Stop()
	// feed 100 ticks fast (channel cap 1: drops must not block)
	for i := 0; i < 100; i++ {
		n.tick(1)
	}
	deadline := time.Now().Add(3 * time.Second)
	for n.g.Status().Role != raft.Leader && time.Now().Before(deadline) {
		tickAll([]*testNode{n}, 1)
	}
	if n.g.Status().Role != raft.Leader {
		t.Fatalf("never elected: %+v", n.g.Status())
	}
}

func TestDeliverBackpressure(t *testing.T) {
	dir := t.TempDir()
	n := singleNode(t, dir, nil, raftCfg(1))
	defer n.g.Stop()
	tickAll([]*testNode{n}, 40)
	// flood Deliver from another goroutine; loop must stay responsive
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 600; i++ {
			n.g.Deliver([]wire.Message{{Type: wire.Heartbeat, From: 9, To: 1, Term: 0}})
		}
	}()
	// while flood is in flight, Propose must still complete
	deadline := time.Now().Add(5 * time.Second)
	ok := false
	for time.Now().Before(deadline) && !ok {
		idx, err := n.g.Propose([]byte("bp=1"))
		if err != nil {
			n.tickSure()
			time.Sleep(2 * time.Millisecond)
			continue
		}
		ctx, cancel := context.WithCancel(context.Background())
		done2 := make(chan error, 1)
		go func() { done2 <- n.g.AwaitApplied(ctx, idx) }()
		adl := time.Now().Add(3 * time.Second)
	await:
		for {
			select {
			case aerr := <-done2:
				ok = aerr == nil
				break await
			default:
			}
			if time.Now().After(adl) {
				break await
			}
			n.tickSure()
			time.Sleep(2 * time.Millisecond)
		}
		cancel()
	}
	if !ok {
		t.Fatal("loop stalled under Deliver backpressure")
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Deliver flood deadlocked")
	}
}

func TestConcurrentAPIStop(t *testing.T) {
	dir := t.TempDir()
	n := singleNode(t, dir, nil, raftCfg(1))
	tickAll([]*testNode{n}, 40)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				n.g.Propose([]byte(fmt.Sprintf("c%d=%d", i, j)))
				ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
				n.g.NextReady(ctx)
				n.g.LookupAfter(ctx, 1, []byte("k"))
				n.g.AwaitApplied(ctx, 1)
				n.g.Status()
				n.g.Stats()
				n.g.Leader()
				n.g.RequestReadIndex(uint64(i*100 + j + 1))
				n.g.CancelReadIndex(uint64(i*100 + j + 1))
				cancel()
			}
		}(i)
	}
	time.Sleep(20 * time.Millisecond)
	// concurrent Stops: idempotent
	var stopWg sync.WaitGroup
	for i := 0; i < 4; i++ {
		stopWg.Add(1)
		go func() {
			defer stopWg.Done()
			n.g.Stop()
			n.g.Stop()
		}()
	}
	stopWg.Wait()
	wg.Wait()
	// after Stop everything returns ErrStopped
	if _, err := n.g.Propose([]byte("z=1")); !errors.Is(err, ErrStopped) {
		t.Fatalf("Propose after Stop: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := n.g.NextReady(ctx); !errors.Is(err, ErrStopped) {
		t.Fatalf("NextReady after Stop: %v", err)
	}
	if err := n.g.AwaitApplied(ctx, 1); !errors.Is(err, ErrStopped) {
		t.Fatalf("AwaitApplied after Stop: %v", err)
	}
	if _, err := n.g.LookupAfter(ctx, 1, []byte("k")); !errors.Is(err, ErrStopped) {
		t.Fatalf("LookupAfter after Stop: %v", err)
	}
	if err := n.g.Stop(); err != nil {
		t.Fatalf("idempotent Stop: %v", err)
	}
	// T-37 v5: Stop converges with an in-flight async writer (G17/G9)
	t.Run("asyncAbortOnStop", asyncAbortOnStop)
	t.Run("asyncStopIgnoringSM", asyncStopIgnoringSM)
}

func TestNotLeaderError(t *testing.T) {
	net := mem.New()
	peers := map[uint64]string{1: "n1", 2: "n2", 3: "n3"}
	nodes := make([]*testNode, 3)
	for i := uint64(1); i <= 3; i++ {
		nodes[i-1] = startMemNode(t, net, i, peers, t.TempDir(), raftCfg(i), nil)
	}
	defer func() {
		for _, n := range nodes {
			n.g.Stop()
		}
	}()
	lead := waitLeader(t, nodes, 200)
	var follower *testNode
	for _, n := range nodes {
		if n != lead {
			follower = n
			break
		}
	}
	// let the follower learn the leader
	tickAll(nodes, 5)
	_, err := follower.g.Propose([]byte("x=1"))
	var nl ErrNotLeader
	if !errors.As(err, &nl) {
		t.Fatalf("want ErrNotLeader, got %v", err)
	}
	if nl.LeaderID != lead.g.Status().NodeID {
		t.Fatalf("ErrNotLeader.LeaderID=%d, want %d", nl.LeaderID, lead.g.Status().NodeID)
	}
}

// swapSender installs a fake sender on the loop goroutine.
func swapSender(t *testing.T, g *Group, s Sender) {
	t.Helper()
	done := make(chan struct{})
	g.reqCh <- &request{kind: reqSwap, swap: &swapReq{sender: s, done: done}}
	<-done
}

var _ = bytes.Equal
var _ = filepath.Join

// T-32Q / P1-1: same-round merged ProposeAndWait batch — each waiter must
// get the SM.Update value of ITS OWN index, never the round's last value.
func TestProposalRoundWaitValues(t *testing.T) {
	dir := t.TempDir()
	// gatedSM installed BEFORE Start (loop-only SM access, no race): it
	// blocks only the lead-in cmd "lead=0"; everything else passes through.
	gate := make(chan struct{})
	entered := make(chan struct{})
	sm := &gatedSM{testSM: newSM(), gate: gate, entered: entered, parkCmd: "lead=0"}
	net := mem.New()
	n := startMemNode(t, net, 1, map[uint64]string{1: "n1"}, dir, raftCfg(1), sm)
	defer n.g.Stop()
	tickAll([]*testNode{n}, 40)
	if n.g.Status().Role != raft.Leader {
		t.Fatalf("single node never led: %+v", n.g.Status())
	}
	// park the loop INSIDE SM.Update of a lead-in Propose: the three
	// ProposeAndWait requests queue in reqCh while the loop is parked;
	// after the gate opens they are drained into ONE shared proposal
	// round — deterministic same-round merge.
	leadDone := make(chan struct{})
	go func() {
		defer close(leadDone)
		n.g.Propose([]byte("lead=0"))
	}()
	<-leadDone // index assigned; apply (and the gate) happens on a tick
	// drive ticks until the loop parks inside SM.Update of the lead-in
	parkDeadline := time.Now().Add(5 * time.Second)
	for {
		select {
		case <-entered:
			goto parked
		default:
		}
		if time.Now().After(parkDeadline) {
			t.Fatal("lead-in Update never reached the gate")
		}
		n.tickSure()
		time.Sleep(2 * time.Millisecond)
	}
parked:
	type res struct {
		val any
		err error
	}
	results := make([]res, 3)
	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			v, err := n.g.ProposeAndWait(ctx, []byte(fmt.Sprintf("w%d=%d", i, i+1)))
			results[i] = res{v, err}
		}(i)
	}
	// let all three queue behind the parked round, then release
	time.Sleep(50 * time.Millisecond)
	close(gate)
	// drive ticks until all waiters finish: single-voter commit finalizes
	// on later ticks (L3 semantics), so the merged round alone is not enough
	allDone := make(chan struct{})
	go func() { wg.Wait(); close(allDone) }()
	ddl := time.Now().Add(10 * time.Second)
	for {
		select {
		case <-allDone:
			goto finished
		default:
		}
		if time.Now().After(ddl) {
			t.Fatal("waiters stuck")
		}
		n.tickSure()
		time.Sleep(2 * time.Millisecond)
	}
finished:
	for i, r := range results {
		if r.err != nil {
			t.Fatalf("wait %d: %v", i, r.err)
		}
		want := fmt.Sprintf("%d", i+1)
		if r.val != want {
			t.Fatalf("wait %d got value %v, want its own %q (same-round batch must not answer with the last value)", i, r.val, want)
		}
	}
	// the merge really happened in one round (else the test is vacuous)
	st := n.g.Stats()
	if st.MergedRequests < 3 {
		t.Fatalf("requests did not merge: %+v", st)
	}
	// the three waits must have shared ONE round (2 rounds total: lead-in
	// parked round + merged waits round)
	if st.ProposalRounds != 2 {
		t.Fatalf("waits did not share one round: %+v", st)
	}
}

// gatedSM blocks Update of parkCmd until the gate opens (park-the-loop);
// all other commands pass straight through.
type gatedSM struct {
	*testSM
	gate    chan struct{}
	entered chan struct{}
	parkCmd string
	once    sync.Once
}

func (s *gatedSM) Update(cmd []byte) (any, error) {
	if string(cmd) == s.parkCmd {
		s.once.Do(func() {
			close(s.entered)
			<-s.gate
		})
	}
	return s.testSM.Update(cmd)
}
