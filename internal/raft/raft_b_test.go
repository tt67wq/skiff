package raft

import (
	"bytes"
	"testing"

	"github.com/tt67wq/skiff/internal/storage"
	"github.com/tt67wq/skiff/internal/wire"
)

func TestThreeNodeReplication(t *testing.T) {
	c := newCluster(cfgs3(), addrs3())
	l := c.runUntilLeader(200)
	if l == 0 {
		t.Fatal("no leader")
	}
	for i := 0; i < 10; i++ {
		idx, _ := c.propose(l, []byte{byte('a' + i)})
		if idx == 0 {
			t.Fatalf("propose %d rejected", i)
		}
	}
	for i := 0; i < 20; i++ {
		c.tick()
	}
	want := c.peers[l].applied
	if len(want) < 11 {
		t.Fatalf("leader applied %d entries, want >= 11", len(want))
	}
	for _, id := range c.ids {
		p := c.peers[id]
		if p.s.CommitIndex() != c.peers[l].s.CommitIndex() {
			t.Fatalf("node %d commit=%d, leader=%d", id, p.s.CommitIndex(), c.peers[l].s.CommitIndex())
		}
		if len(p.applied) != len(want) {
			t.Fatalf("node %d applied %d, want %d", id, len(p.applied), len(want))
		}
		for j := range want {
			a, b := p.applied[j], want[j]
			if a.Index != b.Index || a.Term != b.Term || !bytes.Equal(a.Data, b.Data) {
				t.Fatalf("I2/I3 violated at %d on node %d", j, id)
			}
		}
		// I4: applied <= commit, monotonic
		if p.s.AppliedIndex() > p.s.CommitIndex() {
			t.Fatalf("I4 violated on %d", id)
		}
	}
	// I5: leader progress invariants
	for _, id := range c.ids {
		if id == l {
			continue
		}
		pv, ok := c.peers[l].s.ProgressOf(id)
		if !ok {
			t.Fatalf("no progress for %d", id)
		}
		if pv.Next < pv.Match+1 {
			t.Fatalf("I5: next=%d < match+1=%d", pv.Next, pv.Match+1)
		}
	}
}

func TestHintBackoff(t *testing.T) {
	c := newCluster(cfgs3(), addrs3())
	l := c.runUntilLeader(200)
	if l == 0 {
		t.Fatal("no leader")
	}
	var f uint64
	for _, id := range c.ids {
		if id != l {
			f = id
			break
		}
	}
	lp := c.peers[l]
	fp := c.peers[f]
	// build a divergent tail on the follower: inject AppendEntries from a
	// fake old leader with entries at higher term but different content.
	c.propose(l, []byte("x1"))
	c.propose(l, []byte("x2"))
	for i := 0; i < 10; i++ {
		c.tick()
	}
	last := lp.view.LastIndex()
	term := lp.s.Term()
	fake := wire.Message{Type: wire.AppendEntries, From: 9, To: f, Term: term + 5,
		LogTerm: term, LogIndex: last, Commit: 0,
		Entries: []storage.Entry{{Index: last + 1, Term: term + 5, Data: []byte("diverge")}}}
	c.step(f, fake) // follower steps up to term+5 and appends divergent entry
	if fp.view.LastIndex() != last+1 {
		t.Fatalf("divergent entry not appended: last=%d want %d", fp.view.LastIndex(), last+1)
	}
	// old leader (term) sends AppendEntries: follower rejects with Hint
	ae := wire.Message{Type: wire.AppendEntries, From: l, To: f, Term: term,
		LogTerm: term, LogIndex: last, Commit: lp.s.CommitIndex(),
		Entries: []storage.Entry{{Index: last + 1, Term: term, Data: []byte("real")}}}
	effs := fp.s.Step(ae)
	c.exec(fp, effs)
	var rej *wire.Message
	for _, e := range effs {
		if e.Kind == EffectSend && e.Msg.Type == wire.AppendEntriesResp {
			m := e.Msg
			rej = &m
		}
	}
	if rej == nil || !rej.Reject {
		t.Fatalf("divergent follower did not reject: %+v", rej)
	}
	// leader processes the rejection (same term as leader): next must back
	// off but never below match+1 (I5)
	pvBefore, _ := lp.s.ProgressOf(f)
	rej.To = l
	rej.From = f
	c.exec(lp, lp.s.Step(*rej))
	pvAfter, _ := lp.s.ProgressOf(f)
	if pvAfter.Next < pvAfter.Match+1 {
		t.Fatalf("I5: next=%d < match+1", pvAfter.Next)
	}
	if pvAfter.Match < pvBefore.Match {
		t.Fatalf("I5: match went backwards")
	}
	// stale rejection (lower term) must not move next at all
	staleRej := wire.Message{Type: wire.AppendEntriesResp, From: f, To: l, Term: term - 1, Reject: true, Hint: 0}
	c.exec(lp, lp.s.Step(staleRej))
	pvStale, _ := lp.s.ProgressOf(f)
	if pvStale.Next != pvAfter.Next || pvStale.Match != pvAfter.Match {
		t.Fatalf("stale rejection moved progress: %+v -> %+v", pvAfter, pvStale)
	}
	// T-28P gap 1 (mutant b): SAME-term rejection with Hint < match must
	// clamp want to match+1 — the `if p.match+1 > want` branch. Re-converge
	// the follower first so match=m is genuinely confirmed, then feed a
	// stale rejection carrying Hint=m-2.
	// Build the confirmed match directly: the leader keeps its progress for
	// f (the divergence above never touched match), so propose+settle on a
	// FRESH cluster is unnecessary — instead re-use a clean cluster where
	// match=m is genuinely confirmed by real replication.
	c2 := newCluster(cfgs3(), addrs3())
	l = c2.runUntilLeader(200)
	if l == 0 {
		t.Fatal("no leader in fresh cluster")
	}
	for _, id := range c2.ids {
		if id != l {
			f = id
			break
		}
	}
	lp = c2.peers[l]
	c2.propose(l, []byte("m1"))
	c2.propose(l, []byte("m2"))
	for i := 0; i < 20; i++ {
		c2.tick()
	}
	pvM, ok := lp.s.ProgressOf(f)
	if !ok || pvM.Match < 2 {
		t.Fatalf("follower never converged: %+v ok=%v", pvM, ok)
	}
	m := pvM.Match
	expired := wire.Message{Type: wire.AppendEntriesResp, From: f, To: l,
		Term: lp.s.Term(), Reject: true, Hint: m - 2}
	c2.exec(lp, lp.s.Step(expired))
	pvC, _ := lp.s.ProgressOf(f)
	if pvC.Match != m {
		t.Fatalf("Hint<match rejection moved match: %d -> %d", m, pvC.Match)
	}
	if pvC.Next != m+1 {
		t.Fatalf("Hint<match not clamped to match+1: next=%d want=%d (hint=%d match=%d)", pvC.Next, m+1, m-2, m)
	}
}

func TestCommitOnlyCurrentTerm(t *testing.T) {
	// paper §5.4.2: an old-term entry replicated to a majority must not be
	// counted committed until a current-term entry commits.
	c := newCluster(cfgs3(), addrs3())
	l := c.runUntilLeader(200)
	if l == 0 {
		t.Fatal("no leader")
	}
	lp := c.peers[l]
	term := lp.s.Term()
	// inject an old-term entry into the leader's log via fake AppendEntries
	// at the current term but carrying an entry with an OLD term.
	last := lp.view.LastIndex()
	old := wire.Message{Type: wire.AppendEntries, From: 9, To: l, Term: term,
		LogTerm: term, LogIndex: last,
		Entries: []storage.Entry{{Index: last + 1, Term: term - 1, Data: []byte("old")}}}
	// leader ignores AppendEntries (it is leader) — inject into log directly
	// through a follower-style path on a NEW state is complex; instead build
	// the situation with the harness log: append via Persist effect execution.
	_ = old
	if err := lp.log.Append([]storage.Entry{{Index: last + 1, Term: term - 1, Data: []byte("old")}}); err != nil {
		t.Fatal(err)
	}
	// replicate it: leader sends AppendEntries on heartbeat; majorities match
	for i := 0; i < 20; i++ {
		c.tick()
	}
	oldIdx := last + 1
	matched := 0
	for _, id := range c.ids {
		if id == l {
			continue
		}
		if pv, ok := lp.s.ProgressOf(id); ok && pv.Match >= oldIdx {
			matched++
		}
	}
	// 3-node quorum=2: leader self + 1 follower match is a majority.
	if matched < 1 {
		t.Fatalf("old-term entry not replicated to majority in budget (matched=%d)", matched)
	}
	if lp.s.CommitIndex() >= oldIdx {
		t.Fatalf("D7 violated: old-term entry %d committed directly (commit=%d)", oldIdx, lp.s.CommitIndex())
	}
	// now a current-term entry commits everything up to it
	idx, _ := c.propose(l, []byte("new"))
	for i := 0; i < 20; i++ {
		c.tick()
	}
	if lp.s.CommitIndex() < idx {
		t.Fatalf("current-term entry not committed: commit=%d idx=%d", lp.s.CommitIndex(), idx)
	}
}

func TestEffectOrderPersistBeforeSend(t *testing.T) {
	c := newCluster(cfgs3(), addrs3())
	l := c.runUntilLeader(200)
	if l == 0 {
		t.Fatal("no leader")
	}
	var f uint64
	for _, id := range c.ids {
		if id != l {
			f = id
			break
		}
	}
	lp, fp := c.peers[l], c.peers[f]
	// 1. leader Propose: Persist before any Send
	_, effs := lp.s.Propose([]byte("order"))
	c.exec(lp, effs)
	pi, firstSend := -1, -1
	for i, e := range effs {
		if e.Kind == EffectPersist {
			if pi != -1 {
				t.Fatal("CR-4: two Persists")
			}
			pi = i
		}
		if e.Kind == EffectSend && firstSend == -1 {
			firstSend = i
		}
	}
	if pi == -1 || (firstSend != -1 && pi > firstSend) {
		t.Fatalf("Propose order: pi=%d firstSend=%d", pi, firstSend)
	}
	// settle replication so the follower holds the leader's full log; the
	// direct Step below then appends a genuinely NEW entry (Persist path).
	for i := 0; i < 5; i++ {
		c.tick()
	}
	// 2. follower AppendEntries: Persist -> Send(resp) -> Commit/Apply
	last := lp.view.LastIndex()
	prevTerm, _ := lp.view.Term(last)
	ae := wire.Message{Type: wire.AppendEntries, From: l, To: f, Term: lp.s.Term(),
		LogTerm: prevTerm, LogIndex: last, Commit: 0,
		Entries: []storage.Entry{{Index: last + 1, Term: lp.s.Term(), Data: []byte("fwd")}}}
	effs = fp.s.Step(ae)
	c.exec(fp, effs)
	pi, si := -1, -1
	for i, e := range effs {
		if e.Kind == EffectPersist {
			pi = i
		}
		if e.Kind == EffectSend && e.Msg.Type == wire.AppendEntriesResp && si == -1 {
			si = i
		}
	}
	if pi == -1 || si == -1 || pi > si {
		t.Fatalf("AppendEntries order: pi=%d si=%d", pi, si)
	}
	// 3. InstallSnapshot: Reset -> Commit -> Send(resp); Reset carries Snapshot
	sm := storage.SnapshotMeta{Index: fp.view.LastIndex() + 50, Term: lp.s.Term(), Config: []byte("cfg")}
	is := wire.Message{Type: wire.InstallSnapshot, From: l, To: f, Term: lp.s.Term(),
		Snapshot: &wire.Snapshot{Meta: sm, Data: []byte("data")}}
	effs = fp.s.Step(is)
	c.exec(fp, effs)
	ri, ci, ssi := -1, -1, -1
	for i, e := range effs {
		switch {
		case e.Kind == EffectReset:
			ri = i
			if e.Snapshot == nil || e.Snapshot.Data == nil {
				t.Fatalf("P2-4: Reset without full Snapshot")
			}
		case e.Kind == EffectCommit:
			ci = i
		case e.Kind == EffectSend && e.Msg.Type == wire.InstallSnapshotResp:
			ssi = i
		}
	}
	if ri == -1 || ci == -1 || ssi == -1 || !(ri < ci && ci < ssi) {
		t.Fatalf("InstallSnapshot order: reset=%d commit=%d send=%d", ri, ci, ssi)
	}
}

func TestSnapshotTriggerAndCompact(t *testing.T) {
	cfgs := cfgs3()
	for id, cfg := range cfgs {
		cfg.SnapshotCount = 10
		cfg.SnapshotCatchUpEntries = 4
		cfgs[id] = cfg
	}
	c := newCluster(cfgs, addrs3())
	l := c.runUntilLeader(200)
	if l == 0 {
		t.Fatal("no leader")
	}
	for i := 0; i < 25; i++ {
		c.propose(l, []byte{byte(i)})
	}
	for i := 0; i < 30; i++ {
		c.tick()
	}
	lp := c.peers[l]
	if lp.snap.Index == 0 {
		t.Fatalf("snapshot never taken: applied=%d", lp.s.AppliedIndex())
	}
	if lp.view.FirstIndex() == 0 || lp.view.FirstIndex() > lp.snap.Index+1 {
		t.Fatalf("compact boundary wrong: first=%d snap=%d", lp.view.FirstIndex(), lp.snap.Index)
	}
	// catch-up tail kept: firstIndex <= snap.Index+1 - CatchUp +1 tolerance
	if lp.snap.Index+1-lp.view.FirstIndex() > 4 {
		t.Fatalf("CatchUpEntries not respected: first=%d snap=%d", lp.view.FirstIndex(), lp.snap.Index)
	}
	// all nodes applied identical prefixes (I3)
	for _, id := range c.ids {
		p := c.peers[id]
		if p.s.AppliedIndex() != lp.s.AppliedIndex() {
			t.Fatalf("node %d applied=%d leader=%d", id, p.s.AppliedIndex(), lp.s.AppliedIndex())
		}
	}
}

func TestSnapshotFallbackNoDeadlock(t *testing.T) {
	// T-27 P2-1 regression: follower far behind the leader's snapshot point
	// must land in snapshot state, not loop Reject forever.
	cfgs := cfgs3()
	for id, cfg := range cfgs {
		cfg.SnapshotCount = 5
		cfg.SnapshotCatchUpEntries = 1
		cfgs[id] = cfg
	}
	c := newCluster(cfgs, addrs3())
	l := c.runUntilLeader(200)
	if l == 0 {
		t.Fatal("no leader")
	}
	var f uint64
	for _, id := range c.ids {
		if id != l {
			f = id
			break
		}
	}
	// partition f: deliver leader messages to it manually only after the
	// leader has snapshotted past f's log.
	fp := c.peers[f]
	savedStep := fp.s
	_ = savedStep
	// starve f by resetting its transport to drop (simulate via direct log
	// state): simpler — advance leader with f stopped, then restart f fresh.
	fp.tr.Stop()
	for i := 0; i < 20; i++ {
		c.propose(l, []byte{byte(i)})
		for j := 0; j < 3; j++ {
			c.tick()
		}
	}
	lp := c.peers[l]
	if lp.snap.Index == 0 {
		t.Fatal("leader never snapshotted")
	}
	if fp.view.LastIndex() >= lp.snap.Index {
		t.Fatalf("setup: follower not behind snapshot point")
	}
	// heal: re-register f on a new network node is not possible; instead
	// drive replication manually: leader heartbeat -> f rejects with
	// Hint=lastIndex -> leader must enter snapshot state.
	hb := wire.Message{Type: wire.Heartbeat, From: l, To: f, Term: lp.s.Term(), Commit: lp.s.CommitIndex()}
	effs := fp.s.Step(hb)
	c.exec(fp, effs)
	// follower's heartbeat resp goes nowhere (stopped transport); feed the
	// leader an AppendEntries probe manually and then the rejection.
	pv, _ := lp.s.ProgressOf(f)
	ae := wire.Message{Type: wire.AppendEntries, From: l, To: f, Term: lp.s.Term(),
		LogTerm: 0, LogIndex: pv.Next - 1, Commit: lp.s.CommitIndex()}
	// follower cannot match prev (compacted on leader, ahead of f): reject
	effs = fp.s.Step(ae)
	var rej *wire.Message
	for _, e := range effs {
		if e.Kind == EffectSend && e.Msg.Type == wire.AppendEntriesResp && e.Msg.Reject {
			m := e.Msg
			rej = &m
		}
	}
	if rej == nil {
		t.Fatalf("follower did not reject probe: effs=%v lastIndex=%d next=%d", effs, fp.view.LastIndex(), pv.Next)
	}
	rej.From, rej.To = f, l
	c.exec(lp, lp.s.Step(*rej))
	pv2, _ := lp.s.ProgressOf(f)
	if pv2.State != "snapshot" {
		t.Fatalf("P2-1 regression: progress state=%q, want snapshot (next=%d snapIndex=%d)", pv2.State, pv2.Next, lp.snap.Index)
	}
}
