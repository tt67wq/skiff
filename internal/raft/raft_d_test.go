package raft

import (
	"testing"

	"github.com/tt67wq/skiff/internal/codec"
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
	// T-30P (mutant m2): the guard's Hint must be commitIndex, NOT
	// LastIndex — distinguishable only when the victim holds an
	// UNCOMMITTED TAIL. 4 voters (quorum 3): stop two followers, propose
	// on the leader -> the remaining follower receives entries that can
	// never reach quorum, so its LastIndex > commitIndex.
	cfgs4 := make(map[uint64]Config)
	addrs4 := make(map[uint64]string)
	for id := uint64(1); id <= 4; id++ {
		cfgs4[id] = baseCfg(id)
		addrs4[id] = "n" + string(rune('0'+id))
	}
	c2 := newCluster(cfgs4, addrs4)
	l4 := c2.runUntilLeader(200)
	if l4 == 0 {
		t.Fatal("no leader (4-node)")
	}
	var target uint64
	for _, id := range c2.ids {
		if id == l4 {
			continue
		}
		if target == 0 {
			target = id // keeps receiving
		} else {
			c2.peers[id].tr.Stop() // cut: quorum 3 unreachable
		}
	}
	c2.propose(l4, []byte("u1"))
	c2.propose(l4, []byte("u2"))
	for i := 0; i < 10; i++ {
		c2.tick()
	}
	tp := c2.peers[target]
	tc, tl := tp.s.CommitIndex(), tp.view.LastIndex()
	if tc == 0 || tl <= tc {
		t.Fatalf("setup: no uncommitted tail: commit=%d last=%d", tc, tl)
	}
	// attack exactly at the committed boundary: prev = tc-1 matches, the
	// conflicting entry sits at e.Index == tc (<= commitIndex).
	pt, _ := tp.view.Term(tc - 1)
	attack := wire.Message{Type: wire.AppendEntries, From: 9, To: target,
		Term: tp.s.Term() + 5, LogTerm: pt, LogIndex: tc - 1, Commit: 0,
		Entries: []storage.Entry{{Index: tc, Term: tp.s.Term() + 5, Data: []byte("EVIL")}}}
	bTerm, _ := tp.view.Term(tc)
	effs2 := tp.s.Step(attack)
	var resp2 *wire.Message
	for _, e := range effs2 {
		switch e.Kind {
		case EffectTruncateAfter, EffectPersist, EffectCommit, EffectApply, EffectReset:
			t.Fatalf("boundary attack produced side effect: kind=%d", e.Kind)
		case EffectSend:
			if e.Msg.Type == wire.AppendEntriesResp {
				m := e.Msg
				resp2 = &m
			}
		}
	}
	if resp2 == nil || !resp2.Reject {
		t.Fatalf("boundary attack not rejected: %+v", resp2)
	}
	if resp2.Term != attack.Term {
		t.Fatalf("boundary reject Term=%d, want echo %d", resp2.Term, attack.Term)
	}
	// THE m2-killing assertion: Hint pins commitIndex while the log is longer.
	if resp2.Hint != tc {
		t.Fatalf("guard Hint=%d, want commitIndex=%d (LastIndex=%d)", resp2.Hint, tc, tl)
	}
	if tm, _ := tp.view.Term(tc); tm != bTerm {
		t.Fatalf("boundary entry term changed: %d -> %d", bTerm, tm)
	}
	if tp.s.CommitIndex() != tc || tp.view.LastIndex() != tl {
		t.Fatalf("boundary attack mutated state: commit=%d last=%d", tp.s.CommitIndex(), tp.view.LastIndex())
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

// T-30P2 / P3-3: a node removed from voters at APPEND time (config entry
// uncommitted, so removed==false) must never campaign — self-vote would
// pad the new-config quorum (same shape as A-3). dragonboat guards this
// with !selfRemoved() in nonLeaderTick (raft.go:594).
func TestNonVoterFollowerDoesNotCampaign(t *testing.T) {
	c := newCluster(cfgs3(), addrs3())
	l := c.runUntilLeader(200)
	if l == 0 {
		t.Fatal("no leader")
	}
	// settle the noop so leader commit is stable, then isolate node 3
	// BEFORE the config proposal so the cc can never commit.
	for i := 0; i < 5; i++ {
		c.tick()
	}
	c.peers[3].tr.Stop()
	ccIdx, _ := c.proposeCC(l, ConfigChange{Kind: CCRemoveNode, NodeID: 2})
	if ccIdx == 0 {
		t.Fatal("Remove 2 rejected")
	}
	// Remove deletes progress[2] at append, so the leader no longer ships
	// to node 2 — deliver the cc as an IN-FLIGHT message (already on the
	// wire when the Remove took effect), which is exactly the window.
	lp := c.peers[l]
	p2 := c.peers[2]
	var ccEnc codec.Encoder
	ccEnc.U64(uint64(CCRemoveNode))
	ccEnc.U64(2)
	ccEnc.PutBytes(nil)
	prevT, _ := lp.view.Term(ccIdx - 1)
	ccMsg := wire.Message{Type: wire.AppendEntries, From: l, To: 2,
		Term: lp.s.Term(), LogTerm: prevT, LogIndex: ccIdx - 1, Commit: lp.s.CommitIndex(),
		Entries: []storage.Entry{{Index: ccIdx, Term: lp.s.Term(),
			Type: storage.EntryConfigChange, Data: append([]byte(nil), ccEnc.Bytes()...)}}}
	c.exec(p2, p2.s.Step(ccMsg))
	// setup: node 2 received the Remove (append-effective) but it cannot
	// commit (quorum 2 over {1,3}, node 3 isolated).
	if p2.s.Voters()[2] || p2.s.removed || p2.s.Role() != Follower {
		t.Fatalf("setup: voters[2]=%v removed=%v role=%v", p2.s.Voters()[2], p2.s.removed, p2.s.Role())
	}
	if p2.s.CommitIndex() >= ccIdx || lp.s.CommitIndex() >= ccIdx {
		t.Fatalf("setup: cc committed despite isolation: n2commit=%d lcommit=%d idx=%d", p2.s.CommitIndex(), lp.s.CommitIndex(), ccIdx)
	}
	// isolate node 2 too (no leader heartbeats reset its timer), then tick
	// it 40 times directly: it must NOT emit any campaign message.
	p2.tr.Stop()
	termBefore := p2.s.Term()
	for i := 0; i < 40; i++ {
		effs := p2.s.Tick(c.now + uint64(i) + 1)
		for _, e := range effs {
			if e.Kind == EffectSend &&
				(e.Msg.Type == wire.RequestPreVote || e.Msg.Type == wire.RequestVote) {
				t.Fatalf("non-voter follower campaigned: type=%d at tick %d", e.Msg.Type, i)
			}
		}
	}
	if p2.s.Role() != Follower {
		t.Fatalf("non-voter role changed: %v", p2.s.Role())
	}
	if p2.s.Term() != termBefore {
		t.Fatalf("non-voter term changed: %d -> %d", termBefore, p2.s.Term())
	}
}

// T-30P2 / P3-1 regression: a SINGLE AppendEntries mixing an uncommitted
// conflict FIRST and a committed conflict SECOND must still be rejected
// whole — the guard must not be short-circuited by haveTrunc.
func TestMixedOrderConflictRejected(t *testing.T) {
	c := newCluster(cfgs3(), addrs3())
	l := c.runUntilLeader(200)
	if l == 0 {
		t.Fatal("no leader")
	}
	c.propose(l, []byte("a"))
	for i := 0; i < 10; i++ {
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
	// grow an uncommitted tail on f: direct AppendEntries with Commit=0.
	last := fp.view.LastIndex()
	prevT, _ := fp.view.Term(last)
	tail := wire.Message{Type: wire.AppendEntries, From: l, To: f,
		Term: fp.s.Term(), LogTerm: prevT, LogIndex: last, Commit: 0,
		Entries: []storage.Entry{{Index: last + 1, Term: fp.s.Term(), Data: []byte("tail")}}}
	c.exec(fp, fp.s.Step(tail))
	tc, tl := fp.s.CommitIndex(), fp.view.LastIndex()
	if tc == 0 || tl <= tc {
		t.Fatalf("setup: no uncommitted tail: commit=%d last=%d", tc, tl)
	}
	rejBefore := fp.s.stats.Rejected
	// mixed-order attack: entry 1 conflicts in the UNCOMMITTED tail (sets
	// truncIdx), entry 2 conflicts at the committed boundary (guard).
	pt, _ := fp.view.Term(tc - 1)
	mixed := wire.Message{Type: wire.AppendEntries, From: 9, To: f,
		Term: fp.s.Term() + 5, LogTerm: pt, LogIndex: tc - 1, Commit: 0,
		Entries: []storage.Entry{
			{Index: tl, Term: fp.s.Term() + 5, Data: []byte("EVIL-TAIL")},
			{Index: tc, Term: fp.s.Term() + 5, Data: []byte("EVIL-COMMITTED")},
		}}
	bTerm, _ := fp.view.Term(tc)
	effs := fp.s.Step(mixed)
	sends := 0
	var resp *wire.Message
	for _, e := range effs {
		switch e.Kind {
		case EffectTruncateAfter, EffectPersist, EffectCommit, EffectApply, EffectReset:
			t.Fatalf("mixed-order attack produced side effect: kind=%d", e.Kind)
		case EffectSend:
			sends++
			if e.Msg.Type == wire.AppendEntriesResp {
				m := e.Msg
				resp = &m
			}
		default:
			t.Fatalf("unexpected effect kind=%d", e.Kind)
		}
	}
	if sends != 1 || resp == nil || !resp.Reject {
		t.Fatalf("mixed-order attack not rejected whole: sends=%d resp=%+v", sends, resp)
	}
	if resp.Term != mixed.Term {
		t.Fatalf("reject Term=%d, want echo %d", resp.Term, mixed.Term)
	}
	if resp.Hint != tc {
		t.Fatalf("reject Hint=%d, want commitIndex=%d", resp.Hint, tc)
	}
	if tm, _ := fp.view.Term(tc); tm != bTerm {
		t.Fatalf("committed entry term changed: %d -> %d", bTerm, tm)
	}
	if fp.s.CommitIndex() != tc || fp.view.LastIndex() != tl {
		t.Fatalf("state mutated: commit=%d last=%d (want %d/%d)", fp.s.CommitIndex(), fp.view.LastIndex(), tc, tl)
	}
	if fp.s.stats.Rejected != rejBefore+1 {
		t.Fatalf("Rejected counter: %d -> %d, want +1", rejBefore, fp.s.stats.Rejected)
	}
}
