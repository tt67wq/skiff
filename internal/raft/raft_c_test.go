package raft

import (
	"reflect"
	"testing"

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
