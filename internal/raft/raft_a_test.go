package raft

import (
	"testing"

	"github.com/tt67wq/skiff/internal/storage"
	"github.com/tt67wq/skiff/internal/wire"
)

func baseCfg(id uint64) Config {
	return Config{
		ID: id, ElectionTick: 10, HeartbeatTick: 1,
		MaxSizePerMsg: 1 << 20, SnapshotCount: 10000, SnapshotCatchUpEntries: 5000,
		Seed: 100 + id, // CR-1: per-node distinct
	}
}

func cfgs3() map[uint64]Config {
	return map[uint64]Config{1: baseCfg(1), 2: baseCfg(2), 3: baseCfg(3)}
}

func addrs3() map[uint64]string {
	return map[uint64]string{1: "n1", 2: "n2", 3: "n3"}
}

func mustPanic(t *testing.T, name string, f func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatalf("%s: NewState did not panic", name)
		}
	}()
	f()
}

func TestConfigValidationPanics(t *testing.T) {
	cases := []struct {
		name string
		mut  func(*Config)
	}{
		{"id-zero", func(c *Config) { c.ID = 0 }},
		{"heartbeat-zero", func(c *Config) { c.HeartbeatTick = 0 }},
		{"election-le-heartbeat", func(c *Config) { c.ElectionTick = c.HeartbeatTick }},
		{"snapshot-count-zero", func(c *Config) { c.SnapshotCount = 0 }},
		{"catchup-ge-count", func(c *Config) { c.SnapshotCatchUpEntries = c.SnapshotCount }},
	}
	for _, tc := range cases {
		cfg := baseCfg(1)
		tc.mut(&cfg)
		mustPanic(t, tc.name, func() {
			NewState(cfg, addrs3(), NewMemLog(), storage.HardState{}, storage.SnapshotMeta{})
		})
	}
	// valid config must not panic
	s := NewState(baseCfg(1), addrs3(), NewMemLog(), storage.HardState{}, storage.SnapshotMeta{})
	if s == nil || s.Role() != Follower {
		t.Fatalf("valid NewState = %v, want Follower", s)
	}
}

func TestSingleNodeElectAndCommit(t *testing.T) {
	c := newCluster(map[uint64]Config{1: baseCfg(1)}, map[uint64]string{1: "n1"})
	l := c.runUntilLeader(60)
	if l != 1 {
		t.Fatalf("single node never became leader (role=%v)", c.peers[1].s.Role())
	}
	p := c.peers[1]
	if p.s.CommitIndex() == 0 {
		t.Fatalf("noop not committed: commit=%d", p.s.CommitIndex())
	}
	// noop applied
	foundNoop := false
	for _, e := range p.applied {
		if e.Type == storage.EntryNoop {
			foundNoop = true
		}
	}
	if !foundNoop {
		t.Fatalf("noop not applied: %v", p.applied)
	}
	idx, _ := c.propose(1, []byte("cmd"))
	c.tick() // commit finalizes on the next leader tick
	if idx == 0 || p.s.CommitIndex() < idx || p.s.AppliedIndex() < idx {
		t.Fatalf("propose idx=%d commit=%d applied=%d", idx, p.s.CommitIndex(), p.s.AppliedIndex())
	}
}

func TestThreeNodeElectsOneLeader(t *testing.T) {
	c := newCluster(cfgs3(), addrs3())
	l := c.runUntilLeader(200)
	if l == 0 {
		t.Fatalf("no leader after 200 ticks")
	}
	leaders := 0
	seen := map[uint64]uint64{} // term -> leaderID (I1)
	for _, id := range c.ids {
		s := c.peers[id].s
		if s.Role() == Leader {
			leaders++
			if prev, ok := seen[s.Term()]; ok && prev != s.ID() {
				t.Fatalf("I1 violated: two leaders in term %d", s.Term())
			}
			seen[s.Term()] = s.ID()
		} else if s.Role() != Follower {
			t.Fatalf("node %d role=%v, want Follower", id, s.Role())
		}
	}
	if leaders != 1 {
		t.Fatalf("leaders=%d, want 1", leaders)
	}
}

func TestPreVoteRejectsStaleNode(t *testing.T) {
	c := newCluster(cfgs3(), addrs3())
	l := c.runUntilLeader(200)
	if l == 0 {
		t.Fatal("no leader")
	}
	leaderTerm := c.peers[l].s.Term()
	// scenario a: stale-term node probes with its old term
	stale := wire.Message{Type: wire.RequestPreVote, From: 9, To: l, Term: leaderTerm - 1, LogTerm: 0, LogIndex: 0}
	effs := c.step(l, stale)
	var resp *wire.Message
	for _, e := range effs {
		if e.Kind == EffectSend && e.Msg.Type == wire.RequestPreVoteResp {
			m := e.Msg
			resp = &m
		}
	}
	if resp == nil || !resp.Reject {
		t.Fatalf("stale-term PreVote not rejected: %+v", resp)
	}
	if c.peers[l].s.Term() != leaderTerm || c.peers[l].s.Role() != Leader {
		t.Fatalf("leader disturbed by stale PreVote: term=%d role=%v", c.peers[l].s.Term(), c.peers[l].s.Role())
	}
	// scenario b: same term but stale log
	c.propose(l, []byte("x"))
	lastIdx := c.peers[l].view.LastIndex()
	b := wire.Message{Type: wire.RequestPreVote, From: 9, To: l, Term: leaderTerm, LogTerm: 1, LogIndex: 1}
	effs = c.step(l, b)
	resp = nil
	for _, e := range effs {
		if e.Kind == EffectSend && e.Msg.Type == wire.RequestPreVoteResp {
			m := e.Msg
			resp = &m
		}
	}
	if resp == nil || !resp.Reject {
		t.Fatalf("stale-log PreVote not rejected (lastIdx=%d): %+v", lastIdx, resp)
	}
	// scenario c: leader alive (timer not expired) — even an up-to-date probe is rejected
	c.tick() // fresh heartbeat activity keeps deadline ahead
	up := wire.Message{Type: wire.RequestPreVote, From: 9, To: l, Term: leaderTerm, LogTerm: c.peers[l].s.Term(), LogIndex: lastIdx}
	effs = c.step(l, up)
	resp = nil
	for _, e := range effs {
		if e.Kind == EffectSend && e.Msg.Type == wire.RequestPreVoteResp {
			m := e.Msg
			resp = &m
		}
	}
	if resp == nil || !resp.Reject {
		t.Fatalf("PreVote with live leader not rejected: %+v", resp)
	}
	if c.peers[l].s.Term() != leaderTerm {
		t.Fatalf("I8 violated: term changed by PreVote probes")
	}
	// T-28P gap 2 (mutant e): receiver with EXPIRED election timer — the
	// liveness short-circuit is off, so logUpToDate alone decides. Isolate a
	// follower (heartbeat source stopped), tick past its deadline, then probe
	// with a stale log (must Reject) and an up-to-date log (must NOT Reject).
	var f uint64
	for _, id := range c.ids {
		if id != l {
			f = id
			break
		}
	}
	fp := c.peers[f]
	fp.tr.Stop()                      // no more heartbeats reach f
	c.exec(fp, fp.s.Tick(c.now+1000)) // timer expires; probes drop (isolated)
	if fp.s.Role() != PreCandidate {
		t.Fatalf("isolated follower did not start PreVote: role=%v", fp.s.Role())
	}
	fTerm := fp.s.Term()
	fLast := fp.view.LastIndex()
	fLastTerm, err := fp.view.Term(fLast)
	if err != nil {
		t.Fatalf("follower log term: %v", err)
	}
	probe := func(logTerm, logIndex uint64) *wire.Message {
		effs := fp.s.Step(wire.Message{Type: wire.RequestPreVote, From: 9, To: f,
			Term: fTerm, LogTerm: logTerm, LogIndex: logIndex})
		for _, e := range effs {
			if e.Kind == EffectSend && e.Msg.Type == wire.RequestPreVoteResp {
				m := e.Msg
				return &m
			}
		}
		return nil
	}
	// stale log: same LogTerm, lower LogIndex
	staleResp := probe(fLastTerm, fLast-1)
	if staleResp == nil || !staleResp.Reject {
		t.Fatalf("expired-timer receiver granted stale-log PreVote: %+v (fLast=%d)", staleResp, fLast)
	}
	// stale log: strictly lower LogTerm
	if fLastTerm > 0 {
		lowerResp := probe(fLastTerm-1, fLast+100)
		if lowerResp == nil || !lowerResp.Reject {
			t.Fatalf("expired-timer receiver granted lower-term PreVote: %+v", lowerResp)
		}
	}
	// control: up-to-date log must be granted (proves the agree path is live)
	okResp := probe(fLastTerm, fLast)
	if okResp == nil || okResp.Reject {
		t.Fatalf("expired-timer receiver rejected up-to-date PreVote: %+v", okResp)
	}
	if fp.s.Term() != fTerm {
		t.Fatalf("PreVote probes changed receiver term: %d -> %d", fTerm, fp.s.Term())
	}
}

func TestPreVoteStepsDownOnHeartbeat(t *testing.T) {
	c := newCluster(cfgs3(), addrs3())
	l := c.runUntilLeader(200)
	if l == 0 {
		t.Fatal("no leader")
	}
	// drive a follower into PreCandidate by starving it: step it directly
	// with a far-future tick without letting heartbeats reach it.
	var f uint64
	for _, id := range c.ids {
		if id != l {
			f = id
			break
		}
	}
	p := c.peers[f]
	// isolate f: its probes go nowhere (dropped), so no synchronous deny
	// can bounce it back to Follower before we inspect the role.
	p.tr.Stop()
	effs := p.s.Tick(c.now + 1000) // election deadline expires -> PreCandidate
	if p.s.Role() != PreCandidate {
		t.Fatalf("role=%v, want PreCandidate", p.s.Role())
	}
	c.exec(p, effs)
	hb := wire.Message{Type: wire.Heartbeat, From: l, To: f, Term: c.peers[l].s.Term(), Commit: c.peers[l].s.CommitIndex()}
	effs = c.step(f, hb)
	if p.s.Role() != Follower {
		t.Fatalf("PreCandidate did not step down on same-term heartbeat: role=%v", p.s.Role())
	}
	for _, e := range effs {
		if e.Kind == EffectSend && e.Msg.Type == wire.RequestVote {
			t.Fatalf("RequestVote sent after stepping down")
		}
	}
}

func TestSimultaneousCandidates(t *testing.T) {
	// same tick jump expires both followers' deadlines at once
	c := newCluster(cfgs3(), addrs3())
	l := c.runUntilLeader(200)
	if l == 0 {
		t.Fatal("no leader")
	}
	// depose leader by higher-term probe from both others simultaneously:
	// force both followers to PreCandidate at the same tick, then let the
	// protocol run its course.
	var fs []uint64
	for _, id := range c.ids {
		if id != l {
			fs = append(fs, id)
		}
	}
	for _, f := range fs {
		p := c.peers[f]
		p.tr.Stop() // isolate: probes dropped, roles observable
		c.exec(p, p.s.Tick(c.now+1000))
	}
	pre := 0
	for _, f := range fs {
		if c.peers[f].s.Role() == PreCandidate {
			pre++
		}
	}
	if pre < 1 {
		t.Fatalf("no PreCandidate after simultaneous expiry")
	}
	// With both rivals isolated their PreVotes are dropped: neither can
	// collect a quorum, so at most the old leader remains (I1) and no
	// isolated node reaches Leader on PreVote alone.
	for i := 0; i < 50; i++ {
		c.tick()
		leaders := 0
		for _, id := range c.ids {
			if c.peers[id].s.Role() == Leader {
				leaders++
			}
		}
		if leaders > 1 {
			t.Fatalf("two leaders at tick %d", c.now)
		}
	}
	for _, f := range fs {
		if c.peers[f].s.Role() == Leader {
			t.Fatalf("isolated candidate became leader without quorum")
		}
	}
	// heal: fresh transports on a NEW network for all three, re-run election
	c2 := newCluster(cfgs3(), addrs3())
	if l2 := c2.runUntilLeader(200); l2 == 0 {
		t.Fatalf("fresh cluster never re-elected")
	}
}

func TestVotePersistBeforeSend(t *testing.T) {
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
	p := c.peers[f]
	term := c.peers[l].s.Term() + 1
	rv := wire.Message{Type: wire.RequestVote, From: 9, To: f, Term: term,
		LogTerm: term, LogIndex: c.peers[f].view.LastIndex() + 1}
	effs := c.step(f, rv)
	pi, si := -1, -1
	for i, e := range effs {
		if e.Kind == EffectPersist {
			if pi != -1 {
				t.Fatalf("more than one Persist (CR-4)")
			}
			pi = i
		}
		if e.Kind == EffectSend && e.Msg.Type == wire.RequestVoteResp && !e.Msg.Reject {
			si = i
		}
	}
	if si == -1 {
		t.Fatalf("vote not granted: %v", effs)
	}
	if pi == -1 || pi > si {
		t.Fatalf("Persist must precede grant Send: pi=%d si=%d", pi, si)
	}
	if p.hs.Vote != 9 || p.hs.Term != term {
		t.Fatalf("persisted hs=%+v, want vote=9 term=%d", p.hs, term)
	}
	// simulate crash after responding: rebuild from persisted state; the
	// same candidate asking again in the same term may re-grant (idempotent),
	// but a DIFFERENT candidate must be rejected.
	s2 := NewState(p.s.cfg, addrs3(), p.view, p.hs, p.snap)
	rv2 := wire.Message{Type: wire.RequestVote, From: 8, To: f, Term: term, LogTerm: term, LogIndex: rv.LogIndex}
	effs2 := s2.Step(rv2)
	for _, e := range effs2 {
		if e.Kind == EffectSend && e.Msg.Type == wire.RequestVoteResp && !e.Msg.Reject {
			t.Fatalf("double vote after restart: granted to second candidate")
		}
	}
}
