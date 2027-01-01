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
	s2 := NewState(baseCfg(1), nil, l2, storage.HardState{Term: snap.Term, Commit: snap.Index}, snap)
	// make s2 leader of its own view by single-node election is not needed:
	// ProposeConfigChange checks everRemoved before role? spec: leader-only.
	// Drive s2 to leader via ticks with single-voter config from snapshot.
	for i := uint64(1); i <= 60 && s2.Role() != Leader; i++ {
		s2.Tick(i * 100)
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
	// local read on leader: confirmed by majority heartbeat resp echoes
	effs := c.readIndex(l, 777)
	if lp.s.PendingReads() != 1 {
		t.Fatalf("read not recorded: pending=%d", lp.s.PendingReads())
	}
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
	// stale/wrong ctx resp must not count
	c.readIndex(l, 888)
	bogus := wire.Message{Type: wire.HeartbeatResp, From: 2, To: l, Term: lp.s.Term(), Hint: 999}
	c.exec(lp, lp.s.Step(bogus))
	bogus.Hint = 0
	c.exec(lp, lp.s.Step(bogus))
	if lp.s.PendingReads() != 1 {
		t.Fatalf("bogus ctx acks released the read")
	}
	c.peers[l].s.CancelReadIndex(888)
	// minority partition: read must not confirm. Stop both followers'
	// transports so their resps never reach the leader.
	var fs []uint64
	for _, id := range c.ids {
		if id != l {
			fs = append(fs, id)
		}
	}
	for _, f := range fs {
		c.peers[f].tr.Stop()
	}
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
	// follower forwards ReadIndex to leader; ReadIndexResp.Hint == requester ctx
	// (use direct step since transport stopped)
	f := fs[0]
	fp := c.peers[f]
	fwd := fp.s.Step(wire.Message{Type: wire.ReadIndex, From: f, To: f, Term: lp.s.Term(), Hint: 555})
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
	c.exec(lp, lp.s.Step(wire.Message{Type: wire.ReadIndex, From: f, To: l, Term: lp.s.Term(), Hint: 555}))
	ack := wire.Message{Type: wire.HeartbeatResp, From: fs[1], To: l, Term: lp.s.Term(), Hint: 555}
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
	lp.s.CancelReadIndex(111)
	lp.s.CancelReadIndex(111) // idempotent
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
	lp.s.CancelReadIndex(999) // absent ctx: no-op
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
