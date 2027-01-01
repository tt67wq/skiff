package raft

import (
	"reflect"
	"testing"

	"github.com/tt67wq/skiff/internal/codec"
	"github.com/tt67wq/skiff/internal/storage"
	"github.com/tt67wq/skiff/internal/wire"
)

func TestMembershipChange(t *testing.T) {
	c := newCluster(cfgs3(), addrs3())
	l := c.runUntilLeader(200)
	if l == 0 {
		t.Fatal("no leader")
	}
	// Add node 4 (single step)
	idx, effs := c.proposeCC(l, ConfigChange{Kind: CCAddNode, NodeID: 4, Addr: "n4"})
	if idx == 0 || len(effs) == 0 {
		t.Fatalf("Add rejected: idx=%d", idx)
	}
	if !c.peers[l].s.Voters()[4] {
		t.Fatalf("Add not effective on append")
	}
	// pending: second change rejected until commit (I6)
	idx2, _ := c.peers[l].s.ProposeConfigChange(ConfigChange{Kind: CCRemoveNode, NodeID: 3})
	if idx2 != 0 {
		t.Fatalf("second change accepted while pending")
	}
	for i := 0; i < 20; i++ {
		c.tick()
	}
	if c.peers[l].s.CommitIndex() < idx {
		t.Fatalf("config entry not committed with node4 absent (quorum should still be 3/4 reachable? commit=%d idx=%d)", c.peers[l].s.CommitIndex(), idx)
	}
	// now Remove node 3
	idx3, _ := c.proposeCC(l, ConfigChange{Kind: CCRemoveNode, NodeID: 3})
	if idx3 == 0 {
		t.Fatalf("Remove rejected after pending cleared")
	}
	for i := 0; i < 20; i++ {
		c.tick()
	}
	if c.peers[l].s.Voters()[3] {
		t.Fatalf("Remove not effective")
	}
	// Remove leader itself: accepted, leader marked removed after commit
	idx4, _ := c.proposeCC(l, ConfigChange{Kind: CCRemoveNode, NodeID: l})
	if idx4 == 0 {
		t.Fatalf("Remove-self rejected")
	}
	for i := 0; i < 30; i++ {
		c.tick()
	}
	// invalid changes rejected
	if i, _ := c.peers[l].s.ProposeConfigChange(ConfigChange{Kind: CCRemoveNode, NodeID: 99}); i != 0 {
		t.Fatalf("Remove of non-voter accepted")
	}
	// T-28F P1-2: truncate rollback with NO snapshot must replay from the
	// INITIAL peer set, not the current (mutated) membership.
	// (a) Add 4 appended but UNCOMMITTED (followers isolated), then a
	//     higher-term leader truncates the Add away -> Voters() must NOT
	//     contain 4. T-30/ISSUE-46 made COMMITTED-prefix truncation a
	//     reject, so the rollback scenario must use an uncommitted entry
	//     (the guard's coverage lives in TestCommittedConfigNotRolledBack).
	ca := newCluster(cfgs3(), addrs3())
	la := ca.runUntilLeader(200)
	if la == 0 {
		t.Fatal("no leader (add-rollback)")
	}
	for _, id := range ca.ids {
		if id != la {
			ca.peers[id].tr.Stop() // Add appends on leader only, never commits
		}
	}
	idxA, _ := ca.proposeCC(la, ConfigChange{Kind: CCAddNode, NodeID: 4, Addr: "n4"})
	if idxA == 0 {
		t.Fatal("Add 4 rejected")
	}
	pa := ca.peers[la]
	if !pa.s.Voters()[4] || pa.s.CommitIndex() >= idxA {
		t.Fatalf("setup: Add not append-effective/uncommitted: voters=%v commit=%d idx=%d", pa.s.Voters(), pa.s.CommitIndex(), idxA)
	}
	// higher-term fake leader overwrites from idxA with a plain entry
	newTerm := pa.s.Term() + 5
	over := wire.Message{Type: wire.AppendEntries, From: 9, To: la, Term: newTerm,
		LogTerm: pa.s.Term(), LogIndex: idxA - 1, Commit: 0,
		Entries: []storage.Entry{{Index: idxA, Term: newTerm, Data: []byte("overwrite")}}}
	ca.step(la, over)
	if pa.s.Voters()[4] {
		t.Fatalf("truncated Add not rolled back: voters=%v", pa.s.Voters())
	}
	if len(pa.s.Voters()) != 3 {
		t.Fatalf("voter count after Add rollback = %d, want 3", len(pa.s.Voters()))
	}
	// (b) Remove 2 appended but UNCOMMITTED, then truncate the Remove away
	//     -> voter 2 back (same T-30 constraint as (a)).
	cb := newCluster(cfgs3(), addrs3())
	lb := cb.runUntilLeader(200)
	if lb == 0 {
		t.Fatal("no leader (remove-rollback)")
	}
	for _, id := range cb.ids {
		if id != lb {
			cb.peers[id].tr.Stop()
		}
	}
	idxR, _ := cb.proposeCC(lb, ConfigChange{Kind: CCRemoveNode, NodeID: 2})
	if idxR == 0 {
		t.Fatal("Remove 2 rejected")
	}
	pb := cb.peers[lb]
	if pb.s.Voters()[2] || pb.s.CommitIndex() >= idxR {
		t.Fatalf("setup: Remove not append-effective/uncommitted: voters=%v commit=%d", pb.s.Voters(), pb.s.CommitIndex())
	}
	newTermB := pb.s.Term() + 5
	overB := wire.Message{Type: wire.AppendEntries, From: 9, To: lb, Term: newTermB,
		LogTerm: pb.s.Term(), LogIndex: idxR - 1, Commit: 0,
		Entries: []storage.Entry{{Index: idxR, Term: newTermB, Data: []byte("overwrite")}}}
	cb.step(lb, overB)
	if !pb.s.Voters()[2] {
		t.Fatalf("truncated Remove not rolled back: voters=%v", pb.s.Voters())
	}
	if len(pb.s.Voters()) != 3 {
		t.Fatalf("voter count after Remove rollback = %d, want 3", len(pb.s.Voters()))
	}
	// (c) snapshot-base path: rebuild from snap.Config (voters {1,2},
	// everRemoved {3}), append Add 4 then truncate it -> 4 gone, 3 still
	// ever-removed (base comes from the snapshot, not initVoters).
	lg := NewMemLog()
	snapCfg := encodeVotersOf(map[uint64]bool{1: true, 2: true},
		map[uint64]string{1: "n1", 2: "n2"}, map[uint64]bool{3: true})
	sm := storage.SnapshotMeta{Index: 10, Term: 2, Config: snapCfg}
	_ = lg.L.Reset(10, 2)
	sc := NewState(baseCfg(1), nil, lg, storage.HardState{Term: 2, Commit: 10}, sm)
	// append Add 4 as a config entry at index 11 (leader not needed for the
	// append-side membership effect; use AppendEntries from a fake leader).
	var ccEnc codec.Encoder
	ccEnc.U64(uint64(CCAddNode))
	ccEnc.U64(4)
	ccEnc.PutBytes([]byte("n4"))
	ccData := append([]byte(nil), ccEnc.Bytes()...)
	addMsg := wire.Message{Type: wire.AppendEntries, From: 2, To: 1, Term: 2,
		LogTerm: 2, LogIndex: 10, Commit: 10,
		Entries: []storage.Entry{{Index: 11, Term: 2, Type: storage.EntryConfigChange, Data: ccData}}}
	cexec(sc, sc.Step(addMsg))
	if !sc.Voters()[4] {
		t.Fatalf("snapshot-base Add not effective on append")
	}
	truncMsg := wire.Message{Type: wire.AppendEntries, From: 2, To: 1, Term: 3,
		LogTerm: 2, LogIndex: 10, Commit: 10,
		Entries: []storage.Entry{{Index: 11, Term: 3, Data: []byte("plain")}}}
	cexec(sc, sc.Step(truncMsg))
	if sc.Voters()[4] {
		t.Fatalf("snapshot-base truncated Add not rolled back: %v", sc.Voters())
	}
	if sc.Voters()[3] || !sc.Voters()[1] || !sc.Voters()[2] {
		t.Fatalf("snapshot-base rollback lost base voters: %v", sc.Voters())
	}
}

// cexec executes a bare State's effects against its own MemLog (no cluster).
func cexec(s *State, effs []Effect) {
	lg := s.log.(MemLog)
	for _, e := range effs {
		switch e.Kind {
		case EffectPersist:
			if len(e.Entries) > 0 {
				if err := lg.L.Append(e.Entries); err != nil {
					panic(err)
				}
				_ = lg.L.Sync()
			}
		case EffectTruncateAfter:
			if err := lg.L.TruncateAfter(e.Index); err != nil {
				panic(err)
			}
		}
	}
}

func TestMembershipNoRejoin(t *testing.T) {
	c := newCluster(cfgs3(), addrs3())
	l := c.runUntilLeader(200)
	if l == 0 {
		t.Fatal("no leader")
	}
	idx, _ := c.proposeCC(l, ConfigChange{Kind: CCRemoveNode, NodeID: 3})
	if idx == 0 {
		t.Fatal("Remove rejected")
	}
	for i := 0; i < 20; i++ {
		c.tick()
	}
	// re-Add of removed node must be rejected (C2 everRemoved)
	if i, _ := c.peers[l].s.ProposeConfigChange(ConfigChange{Kind: CCAddNode, NodeID: 3, Addr: "n3"}); i != 0 {
		t.Fatalf("re-Add of ever-removed node accepted")
	}
	// snapshot Config round-trip: encode current membership, rebuild a
	// State from it, re-Add must still be rejected.
	cfgBytes := encodeVoters(c.peers[l].s)
	if len(cfgBytes) == 0 {
		t.Fatalf("empty membership encoding")
	}
	snap := storage.SnapshotMeta{Index: c.peers[l].s.CommitIndex(), Term: c.peers[l].s.Term(), Config: cfgBytes}
	l2 := NewMemLog()
	// Restore node l with a SOLO voter set (the documented restart-after-
	// remove-peers path): snapshot Config keeps everRemoved={3} but voters
	// is just {l}, so the rebuilt state can elect itself and we can probe
	// ProposeConfigChange's everRemoved guard.
	solo := map[uint64]bool{l: true}
	soloBytes := encodeVotersOf(solo, map[uint64]string{l: "n1"}, map[uint64]bool{3: true})
	snap.Config = soloBytes
	s2 := NewState(baseCfg(l), nil, l2, storage.HardState{Term: snap.Term, Commit: snap.Index}, snap)
	var effs2 []Effect
	for i := uint64(1); i <= 60 && s2.Role() != Leader; i++ {
		effs2 = s2.Tick(i * 100)
		for _, e := range effs2 {
			if e.Kind == EffectPersist && len(e.Entries) > 0 {
				_ = l2.L.Append(e.Entries)
				_ = l2.L.Sync()
			}
		}
	}
	if s2.Role() != Leader {
		t.Fatalf("rebuilt state never led: role=%v voters=%v", s2.Role(), s2.Voters())
	}
	if i, _ := s2.ProposeConfigChange(ConfigChange{Kind: CCAddNode, NodeID: 3, Addr: "n3"}); i != 0 {
		t.Fatalf("re-Add accepted after snapshot Config round-trip")
	}
}

func TestReadIndex(t *testing.T) {
	c := newCluster(cfgs3(), addrs3())
	l := c.runUntilLeader(200)
	if l == 0 {
		t.Fatal("no leader")
	}
	for i := 0; i < 5; i++ {
		c.tick()
	}
	lp := c.peers[l]
	// local read on leader: confirmed by majority heartbeat resp echoes.
	// With the two-phase harness the request's broadcast round is delivered
	// during c.readIndex itself, so a healthy majority confirms immediately
	// (PendingReads back to 0); the pending==1 window is only observable
	// under partition, asserted below.
	effs := c.readIndex(l, 777)
	_ = effs
	for i := 0; i < 10 && len(lp.ready) == 0; i++ {
		c.tick()
	}
	if len(lp.ready) == 0 {
		t.Fatalf("read never confirmed with healthy majority")
	}
	rr := lp.ready[len(lp.ready)-1]
	if rr.Ctx != 777 || rr.Index > lp.s.CommitIndex() {
		t.Fatalf("I7: ready=%+v commit=%d", rr, lp.s.CommitIndex())
	}
	if lp.s.PendingReads() != 0 {
		t.Fatalf("confirmed read not removed")
	}
	// stale/wrong ctx resp must not count. Stop BOTH followers' transports
	// so the 888 round stays pending (quorum 2 needs one follower ack).
	var fs0 []uint64
	for _, id := range c.ids {
		if id != l {
			fs0 = append(fs0, id)
		}
	}
	for _, f := range fs0 {
		c.peers[f].tr.Stop()
	}
	c.readIndex(l, 888)
	if lp.s.PendingReads() != 1 {
		t.Fatalf("read not recorded: pending=%d", lp.s.PendingReads())
	}
	bogus := wire.Message{Type: wire.HeartbeatResp, From: 2, To: l, Term: lp.s.Term(), Hint: 999}
	c.exec(lp, lp.s.Step(bogus))
	bogus.Hint = 0
	c.exec(lp, lp.s.Step(bogus))
	if lp.s.PendingReads() != 1 {
		t.Fatalf("bogus ctx acks released the read")
	}
	c.peers[l].s.CancelReadIndex(888)
	// minority partition: read must not confirm (followers already stopped).
	fs := fs0
	before := len(lp.ready)
	c.readIndex(l, 999)
	for i := 0; i < 15; i++ {
		c.tick()
	}
	if len(lp.ready) != before {
		t.Fatalf("read confirmed without majority")
	}
	if lp.s.PendingReads() != 1 {
		t.Fatalf("partitioned read not pending")
	}
	// T-28F P1-1(a): a NON-VOTER's HeartbeatResp must not count toward the
	// quorum (self-ack + stranger would otherwise release the read).
	stranger := wire.Message{Type: wire.HeartbeatResp, From: 99, To: l, Term: lp.s.Term(), Hint: 999}
	c.exec(lp, lp.s.Step(stranger))
	if lp.s.PendingReads() != 1 || len(lp.ready) != before {
		t.Fatalf("non-voter ack released the read: pending=%d ready=%d", lp.s.PendingReads(), len(lp.ready))
	}
	lp.s.CancelReadIndex(999)
	// follower forwards ReadIndex to leader; ReadIndexResp.Hint == requester
	// ctx. Heal the links first: 15 partitioned ticks expired the follower's
	// election timer (leaderID reset to 0), and a leaderless follower drops
	// reads by design — re-establish leadership knowledge via a heartbeat.
	f := fs[0]
	fp := c.peers[f]
	// The stopped followers' election timers expired during the partition
	// ticks (they may even have self-elected). Re-teach leadership with one
	// legal higher-term heartbeat from l — mirrors what happens after a
	// real heal + re-election, without running a full election here.
	hbTerm := fp.s.Term()
	if lp.s.Term() > hbTerm {
		hbTerm = lp.s.Term()
	}
	hb := wire.Message{Type: wire.Heartbeat, From: l, To: f, Term: hbTerm, Commit: lp.s.CommitIndex()}
	c.exec(fp, fp.s.Step(hb))
	if fp.s.LeaderID() != l {
		t.Fatalf("follower did not relearn leader: %d", fp.s.LeaderID())
	}
	fwd := fp.s.Step(wire.Message{Type: wire.ReadIndex, From: f, To: f, Term: hbTerm, Hint: 555})
	foundFwd := false
	for _, e := range fwd {
		if e.Kind == EffectSend && e.Msg.Type == wire.ReadIndex && e.To == l && e.Msg.Hint == 555 {
			foundFwd = true
		}
	}
	if !foundFwd {
		t.Fatalf("follower did not forward ReadIndex: %v", fwd)
	}
	// leader receives forwarded read; simulate one majority ack manually
	c.exec(lp, lp.s.Step(wire.Message{Type: wire.ReadIndex, From: f, To: l, Term: hbTerm, Hint: 555}))
	ack := wire.Message{Type: wire.HeartbeatResp, From: fs[1], To: l, Term: hbTerm, Hint: 555}
	respEffs := lp.s.Step(ack)
	c.exec(lp, respEffs)
	var rresp *Effect
	for i := range respEffs {
		if respEffs[i].Kind == EffectSend && respEffs[i].Msg.Type == wire.ReadIndexResp {
			rresp = &respEffs[i]
		}
	}
	if rresp == nil {
		t.Fatalf("remote read not answered after majority: %v", respEffs)
	}
	if rresp.Msg.Hint != 555 || rresp.To != f {
		t.Fatalf("ReadIndexResp ctx/target wrong: %+v", rresp.Msg)
	}
	// follower receiving resp emits ReadyToRead
	fEffs := fp.s.Step(rresp.Msg)
	c.exec(fp, fEffs)
	foundReady := false
	for _, e := range fEffs {
		if e.Kind == EffectReadyToRead && e.Ctx == 555 && e.Index == rresp.Msg.LogIndex {
			foundReady = true
		}
	}
	if !foundReady {
		t.Fatalf("follower resp did not yield ReadyToRead: %v", fEffs)
	}
	// T-28F P1-1(b): a REMOVED node's ack must not count either. Fresh
	// cluster: Remove node 3 (committed), then a read on the leader with a
	// HeartbeatResp from the removed node 3 must leave it pending.
	c3 := newCluster(cfgs3(), addrs3())
	l3 := c3.runUntilLeader(200)
	if l3 == 0 {
		t.Fatal("no leader in remove-cluster")
	}
	if _, effs := c3.proposeCC(l3, ConfigChange{Kind: CCRemoveNode, NodeID: 3}); len(effs) == 0 {
		t.Fatal("Remove 3 rejected")
	}
	for i := 0; i < 20; i++ {
		c3.tick()
	}
	lp3 := c3.peers[l3]
	if lp3.s.Voters()[3] {
		t.Fatalf("node 3 still voter after Remove commit")
	}
	// stop the remaining follower so only self-ack + removed-node ack exist
	for _, id := range c3.ids {
		if id != l3 && id != 3 {
			c3.peers[id].tr.Stop()
		}
	}
	c3.readIndex(l3, 444)
	if lp3.s.PendingReads() != 1 {
		t.Fatalf("read not pending: %d", lp3.s.PendingReads())
	}
	removedAck := wire.Message{Type: wire.HeartbeatResp, From: 3, To: l3, Term: lp3.s.Term(), Hint: 444}
	c3.exec(lp3, lp3.s.Step(removedAck))
	if lp3.s.PendingReads() != 1 {
		t.Fatalf("removed-node ack released the read")
	}
	lp3.s.CancelReadIndex(444)
}

func TestReadIndexCancel(t *testing.T) {
	c := newCluster(cfgs3(), addrs3())
	l := c.runUntilLeader(200)
	if l == 0 {
		t.Fatal("no leader")
	}
	for i := 0; i < 5; i++ {
		c.tick()
	}
	lp := c.peers[l]
	// partition leader so reads stay pending
	var fs []uint64
	for _, id := range c.ids {
		if id != l {
			fs = append(fs, id)
			c.peers[id].tr.Stop()
		}
	}
	c.readIndex(l, 111)
	c.readIndex(l, 222)
	if lp.s.PendingReads() != 2 {
		t.Fatalf("pending=%d, want 2", lp.s.PendingReads())
	}
	// T-28P gap 3 (mutant h): white-box — readQueue must shrink with reads.
	// Both 111/222 are queued (partitioned, ready==false or ready-but-unacked);
	// a cancel that only deletes reads leaves a queue residue.
	if len(lp.s.readQueue) != len(lp.s.reads) {
		t.Fatalf("queue/map out of sync before cancel: q=%d m=%d", len(lp.s.readQueue), len(lp.s.reads))
	}
	lp.s.CancelReadIndex(111)
	if len(lp.s.readQueue) != len(lp.s.reads) || len(lp.s.readQueue) != 1 {
		t.Fatalf("cancel left queue residue: q=%d m=%d", len(lp.s.readQueue), len(lp.s.reads))
	}
	lp.s.CancelReadIndex(111) // idempotent
	if len(lp.s.readQueue) != len(lp.s.reads) {
		t.Fatalf("double cancel corrupted queue: q=%d m=%d", len(lp.s.readQueue), len(lp.s.reads))
	}
	if lp.s.PendingReads() != 1 {
		t.Fatalf("cancel did not remove: pending=%d", lp.s.PendingReads())
	}
	// late resp for cancelled ctx must be ignored
	readyBefore := len(lp.ready)
	late := wire.Message{Type: wire.HeartbeatResp, From: fs[0], To: l, Term: lp.s.Term(), Hint: 111}
	c.exec(lp, lp.s.Step(late))
	late.From = fs[1]
	c.exec(lp, lp.s.Step(late))
	if len(lp.ready) != readyBefore {
		t.Fatalf("cancelled read released by late resp")
	}
	// queued (ready==false) read cancellable: force readOnlyCommitted=false
	// via higher-term stepdown then re-election is heavy; instead cancel the
	// remaining pending read and verify queue drained.
	lp.s.CancelReadIndex(222)
	if lp.s.PendingReads() != 0 {
		t.Fatalf("pending after full cancel=%d", lp.s.PendingReads())
	}
	if len(lp.s.readQueue) != 0 || len(lp.s.reads) != 0 {
		t.Fatalf("full cancel left residue: q=%d m=%d", len(lp.s.readQueue), len(lp.s.reads))
	}
	lp.s.CancelReadIndex(999) // absent ctx: no-op
	if len(lp.s.readQueue) != len(lp.s.reads) {
		t.Fatalf("absent-ctx cancel corrupted queue: q=%d m=%d", len(lp.s.readQueue), len(lp.s.reads))
	}
	// after cancel, a NEW read must queue and release cleanly with no
	// residue revived from the cancelled entries (white-box ack: the
	// followers' transports are stopped, so simulate one quorum resp).
	c.readIndex(l, 333)
	if len(lp.s.readQueue) != 1 || len(lp.s.reads) != 1 {
		t.Fatalf("new read not queued alone: q=%d m=%d", len(lp.s.readQueue), len(lp.s.reads))
	}
	ack := wire.Message{Type: wire.HeartbeatResp, From: fs[0], To: l, Term: lp.s.Term(), Hint: 333}
	c.exec(lp, lp.s.Step(ack))
	if lp.s.PendingReads() != 0 || len(lp.s.readQueue) != 0 {
		t.Fatalf("released read left residue: q=%d m=%d", len(lp.s.readQueue), len(lp.s.reads))
	}
	found := false
	for _, e := range lp.ready {
		if e.Ctx == 333 {
			found = true
		}
	}
	if !found {
		t.Fatalf("read 333 never released")
	}
}

func TestDeterministicReplay(t *testing.T) {
	run := func() [][]Effect {
		c := newCluster(cfgs3(), addrs3())
		var out [][]Effect
		l := c.runUntilLeader(200)
		if l == 0 {
			t.Fatal("no leader")
		}
		for i := 0; i < 5; i++ {
			_, effs := c.peers[l].s.Propose([]byte{byte(i)})
			out = append(out, effs)
			c.exec(c.peers[l], effs)
			c.tick()
		}
		out = append(out, c.readIndex(l, 42))
		for i := 0; i < 5; i++ {
			c.tick()
		}
		return out
	}
	a, b := run(), run()
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("I9: replay diverged")
	}
}

func TestInvalidMessages(t *testing.T) {
	c := newCluster(cfgs3(), addrs3())
	l := c.runUntilLeader(200)
	if l == 0 {
		t.Fatal("no leader")
	}
	lp := c.peers[l]
	termBefore, commitBefore := lp.s.Term(), lp.s.CommitIndex()
	statsBefore := lp.s.Stats()
	bad := []wire.Message{
		{Type: wire.MessageType(99), From: 2, To: l, Term: termBefore},
		{Type: wire.Heartbeat, From: 2, To: l, Term: termBefore - 1}, // stale: rejected/ignored, no state change
		{Type: wire.AppendEntriesResp, From: 2, To: l, Term: termBefore - 1, Reject: true, Hint: 0},
		{Type: wire.RequestVote, From: 2, To: l, Term: termBefore - 1},
	}
	for _, m := range bad {
		effs := lp.s.Step(m)
		c.exec(lp, effs)
		if lp.s.Term() != termBefore || lp.s.CommitIndex() != commitBefore || lp.s.Role() != Leader {
			t.Fatalf("invalid message dirtied state: %+v", m)
		}
	}
	st := lp.s.Stats()
	if st.Ignored+st.Rejected <= statsBefore.Ignored+statsBefore.Rejected {
		t.Fatalf("Stats not counting invalid messages: %+v -> %+v", statsBefore, st)
	}
}
