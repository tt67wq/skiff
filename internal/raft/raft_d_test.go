package raft

import (
	"testing"

	"github.com/tt67wq/skiff/internal/storage"
	"github.com/tt67wq/skiff/internal/wire"
)

// T-30 / ISSUE-46 (A-1): a forged higher-term AppendEntries must never
// truncate or overwrite the committed prefix. dragonboat panics here
// (logentry.go:293-295, :307-309); skiff rejects (§2.1 no-panic contract).
func TestCommittedPrefixNotTruncated(t *testing.T) {
	c := newCluster(cfgs3(), addrs3())
	l := c.runUntilLeader(200)
	if l == 0 {
		t.Fatal("no leader")
	}
	c.propose(l, []byte("a"))
	c.propose(l, []byte("b"))
	for i := 0; i < 20; i++ {
		c.tick()
	}
	var f uint64
	for _, id := range c.ids {
		if id != l {
			f = id
			break
		}
	}
	fp := c.peers[f]
	if fp.s.CommitIndex() < 3 { // noop + a + b
		t.Fatalf("setup: follower commit=%d, want >=3", fp.s.CommitIndex())
	}
	committed := fp.s.CommitIndex()
	lastBefore := fp.view.LastIndex()
	victim := uint64(2) // a committed plain entry
	termBefore, err := fp.view.Term(victim)
	if err != nil {
		t.Fatalf("setup: Term(%d): %v", victim, err)
	}
	// prev matches (index 1 = noop at the leader's term) so the first two
	// consistency checks pass and the entry classification loop is reached.
	prevTerm, _ := fp.view.Term(1)
	fake := wire.Message{Type: wire.AppendEntries, From: 9, To: f,
		Term: fp.s.Term() + 5, LogTerm: prevTerm, LogIndex: 1, Commit: 0,
		Entries: []storage.Entry{{Index: victim, Term: fp.s.Term() + 5, Data: []byte("EVIL")}}}
	effs := fp.s.Step(fake)
	var resp *wire.Message
	for _, e := range effs {
		switch e.Kind {
		case EffectTruncateAfter, EffectPersist, EffectCommit, EffectApply, EffectReset:
			t.Fatalf("committed-prefix attack produced side effect: kind=%d", e.Kind)
		case EffectSend:
			if e.Msg.Type == wire.AppendEntriesResp {
				m := e.Msg
				resp = &m
			}
		}
	}
	if resp == nil || !resp.Reject {
		t.Fatalf("committed-prefix overwrite not rejected: %+v", resp)
	}
	if resp.Term != fake.Term {
		t.Fatalf("reject Term=%d, want echo of msg.Term=%d", resp.Term, fake.Term)
	}
	if resp.Hint != committed {
		t.Fatalf("reject Hint=%d, want commitIndex=%d", resp.Hint, committed)
	}
	if tm, _ := fp.view.Term(victim); tm != termBefore {
		t.Fatalf("committed entry term changed: %d -> %d", termBefore, tm)
	}
	if fp.s.CommitIndex() != committed {
		t.Fatalf("commitIndex moved: %d -> %d", committed, fp.s.CommitIndex())
	}
	if fp.view.LastIndex() != lastBefore {
		t.Fatalf("log length changed: %d -> %d", lastBefore, fp.view.LastIndex())
	}
	// normal replication still works afterwards (the follower stepped its
	// term up on the forged message; a re-election at a higher term heals).
	c.exec(fp, effs)
	var l2 uint64
	for i := 0; i < 400 && l2 == 0; i++ {
		c.tick()
		l2 = c.leader()
	}
	if l2 == 0 {
		t.Fatal("cluster never re-elected after forged message")
	}
	c.tick()
	idx, _ := c.propose(l2, []byte("after"))
	for i := 0; i < 30; i++ {
		c.tick()
	}
	if idx == 0 || c.peers[f].s.AppliedIndex() < idx {
		t.Fatalf("normal replication broken after reject: idx=%d applied=%d", idx, c.peers[f].s.AppliedIndex())
	}
}

// T-30 / ISSUE-46 (A-2): a committed ConfigChange must not be rolled back
// by a forged conflict — the A-1 guard must block it automatically. Uses
// Remove 3 (the C2 rejoin-bypass shape): a truncated committed Remove would
// resurrect node 3 and shrink everRemoved.
func TestCommittedConfigNotRolledBack(t *testing.T) {
	c := newCluster(cfgs3(), addrs3())
	l := c.runUntilLeader(200)
	if l == 0 {
		t.Fatal("no leader")
	}
	ccIdx, _ := c.proposeCC(l, ConfigChange{Kind: CCRemoveNode, NodeID: 3})
	if ccIdx == 0 {
		t.Fatal("Remove 3 rejected")
	}
	for i := 0; i < 20; i++ {
		c.tick()
	}
	var f uint64
	for _, id := range c.ids {
		if id != l && id != 3 {
			f = id
			break
		}
	}
	fp := c.peers[f]
	if fp.s.CommitIndex() < ccIdx || fp.s.Voters()[3] {
		t.Fatalf("setup: Remove not committed on follower: commit=%d idx=%d voters=%v",
			fp.s.CommitIndex(), ccIdx, fp.s.Voters())
	}
	if !fp.s.everRemoved[3] {
		t.Fatalf("setup: everRemoved missing 3")
	}
	prevTerm, _ := fp.view.Term(ccIdx - 1)
	fake := wire.Message{Type: wire.AppendEntries, From: 9, To: f,
		Term: fp.s.Term() + 5, LogTerm: prevTerm, LogIndex: ccIdx - 1, Commit: 0,
		Entries: []storage.Entry{{Index: ccIdx, Term: fp.s.Term() + 5, Data: []byte("EVIL")}}}
	effs := fp.s.Step(fake)
	var resp *wire.Message
	for _, e := range effs {
		switch e.Kind {
		case EffectTruncateAfter, EffectPersist, EffectCommit, EffectApply, EffectReset:
			t.Fatalf("committed-config attack produced side effect: kind=%d", e.Kind)
		case EffectSend:
			if e.Msg.Type == wire.AppendEntriesResp {
				m := e.Msg
				resp = &m
			}
		}
	}
	if resp == nil || !resp.Reject {
		t.Fatalf("committed-config overwrite not rejected: %+v", resp)
	}
	if fp.s.Voters()[3] {
		t.Fatalf("committed Remove rolled back (node 3 resurrected): voters=%v", fp.s.Voters())
	}
	if !fp.s.everRemoved[3] {
		t.Fatalf("everRemoved lost 3: %v", fp.s.everRemoved)
	}
	if tm, _ := fp.view.Term(ccIdx); tm != fp.s.Term()-5 {
		// term of the cc entry must be the ORIGINAL leader term, not the forged one
		t.Fatalf("cc entry term changed: %d (forged %d)", tm, fp.s.Term())
	}
	c.exec(fp, effs)
	var l2 uint64
	for i := 0; i < 400 && l2 == 0; i++ {
		c.tick()
		l2 = c.leader()
	}
	if l2 == 0 {
		t.Fatal("cluster never re-elected after forged config message")
	}
	c.tick()
	idx, _ := c.propose(l2, []byte("after"))
	for i := 0; i < 30; i++ {
		c.tick()
	}
	if idx == 0 || c.peers[f].s.AppliedIndex() < idx {
		t.Fatalf("normal replication broken after config reject: idx=%d applied=%d", idx, c.peers[f].s.AppliedIndex())
	}
}

// T-30 / ISSUE-47 (A-3): in the Remove-self window (append-effective,
// commit pending) the dying leader is NOT a voter; its self vote must not
// count toward commit quorum or ReadIndex acks.
func TestRemoveSelfSelfVoteExcluded(t *testing.T) {
	c := newCluster(cfgs3(), addrs3())
	l := c.runUntilLeader(200)
	if l == 0 {
		t.Fatal("no leader")
	}
	c.propose(l, []byte("x"))
	for i := 0; i < 10; i++ {
		c.tick()
	}
	lp := c.peers[l]
	var alive, isolated uint64
	for _, id := range c.ids {
		if id == l {
			continue
		}
		if alive == 0 {
			alive = id
		} else {
			isolated = id
		}
	}
	// isolate BEFORE proposing so the cc entry never reaches the isolated
	// node (synchronous harness delivery would otherwise commit it).
	c.peers[isolated].tr.Stop()
	ccIdx, _ := c.proposeCC(l, ConfigChange{Kind: CCRemoveNode, NodeID: l})
	if ccIdx == 0 {
		t.Fatal("Remove-self rejected")
	}
	if lp.s.Voters()[l] {
		t.Fatalf("setup: leader still voter after append")
	}
	if lp.s.Role() != Leader {
		t.Fatalf("setup: leader role=%v, want Leader (removed only on commit)", lp.s.Role())
	}
	for i := 0; i < 30; i++ {
		c.tick()
	}
	// (a) new-config quorum=2 requires BOTH remaining voters; the isolated
	// one never acks, so the cc entry must NOT commit on the dying leader.
	if lp.s.CommitIndex() >= ccIdx {
		t.Fatalf("A-3 confirmed (commit): cc %d committed with self vote + 1 ack (commit=%d)",
			ccIdx, lp.s.CommitIndex())
	}
	// (b) ReadIndex in the window: self is not a voter, self-ack must not
	// pair with the single alive follower's ack to reach quorum 2.
	readyBefore := len(lp.ready)
	c.readIndex(l, 7001)
	for i := 0; i < 20; i++ {
		c.tick()
	}
	for _, e := range lp.ready[readyBefore:] {
		if e.Ctx == 7001 {
			t.Fatalf("A-3 confirmed (read): read 7001 released with non-voter self-ack")
		}
	}
	// also the queued (readOnlyCommitted==false) shape: force the flag off
	// white-box, issue another read; it must stay queued and unreleased.
	lp.s.readOnlyCommitted = false
	c.readIndex(l, 7002)
	for i := 0; i < 20; i++ {
		c.tick()
	}
	for _, e := range lp.ready[readyBefore:] {
		if e.Ctx == 7002 {
			t.Fatalf("A-3 confirmed (queued read): read 7002 released in dying window")
		}
	}
	if lp.s.PendingReads() != 2 {
		t.Fatalf("window reads not pending: %d", lp.s.PendingReads())
	}
	lp.s.CancelReadIndex(7001)
	lp.s.CancelReadIndex(7002)
}
