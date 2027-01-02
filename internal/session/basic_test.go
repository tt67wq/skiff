package session

import (
	"bytes"
	"context"
	"errors"
	"testing"
)

func TestEnvelopeRoundTrip(t *testing.T) {
	t.Run("fourKinds", func(t *testing.T) {
		cases := []struct {
			cmd  []byte
			kind byte
			cid  uint64
			sid  uint64
			pl   []byte
		}{
			{EncodePlain([]byte("k=v")), kindPlain, 0, 0, []byte("k=v")},
			{EncodeSession(7, 3, []byte("a=1")), kindSession, 7, 3, []byte("a=1")},
			{EncodeRegister(9), kindRegister, 9, 0, nil},
			{EncodeUnregister(9), kindUnregister, 9, 0, nil},
		}
		for i, c := range cases {
			k, cid, sid, pl, err := decodeEnvelope(c.cmd)
			if err != nil || k != c.kind || cid != c.cid || sid != c.sid || !bytes.Equal(pl, c.pl) {
				t.Fatalf("case %d: kind=%d cid=%d sid=%d pl=%q err=%v", i, k, cid, sid, pl, err)
			}
		}
	})
	t.Run("badEnvelopes", func(t *testing.T) {
		bad := [][]byte{
			nil,                       // empty Data
			{},                        // empty Data
			{9},                       // illegal kind
			{kindSession, 0xff},       // uvarint truncated (cid)
			{kindSession, 1},          // uvarint truncated (sid)
			{kindRegister, 1, 0xAA},   // trailing extra on kind 2
			{kindUnregister, 1, 0xAA}, // trailing extra on kind 3
		}
		for i, b := range bad {
			if _, _, _, _, err := decodeEnvelope(b); err == nil {
				t.Fatalf("bad case %d accepted: %v", i, b)
			}
		}
		// empty payload session is LEGAL (§2.1)
		k, cid, sid, pl, err := decodeEnvelope(EncodeSession(5, 1, nil))
		if err != nil || k != kindSession || cid != 5 || sid != 1 || len(pl) != 0 {
			t.Fatalf("empty payload session rejected: %v", err)
		}
		// kind 0/1 payload passthrough: bytes that LOOK like extra fields stay payload
		pl2 := []byte{1, 2, 3, 0xff, 0xff}
		_, _, _, got, err := decodeEnvelope(EncodePlain(pl2))
		if err != nil || !bytes.Equal(got, pl2) {
			t.Fatalf("plain payload not verbatim: %q err=%v", got, err)
		}
	})
}

func TestSessionHandle(t *testing.T) {
	s, err := NewSession(1, 42)
	if err != nil || s.SeriesID != 1 {
		t.Fatalf("NewSession: %+v err=%v", s, err)
	}
	if _, err := NewSession(1, 0); err == nil {
		t.Fatal("clientID 0 accepted")
	}
	t.Run("nextReentrant", func(t *testing.T) {
		c1, s1 := s.Next()
		c2, s2 := s.Next() // no Confirm between: same number
		if c1 != 42 || s1 != 1 || c2 != 42 || s2 != 1 {
			t.Fatalf("Next reentry: (%d,%d) then (%d,%d), want same (42,1)", c1, s1, c2, s2)
		}
		if s.SeriesID != 1 {
			t.Fatalf("Next advanced SeriesID: %d", s.SeriesID)
		}
	})
	t.Run("confirmAdvances", func(t *testing.T) {
		s.Confirm(1)
		if s.SeriesID != 2 {
			t.Fatalf("Confirm(1): SeriesID=%d want 2", s.SeriesID)
		}
		_, sid := s.Next()
		if sid != 2 {
			t.Fatalf("Next after Confirm: %d want 2", sid)
		}
	})
	t.Run("confirmNegatives", func(t *testing.T) {
		// inflight = 2 now
		s.Confirm(3) // sid+1: no-op
		s.Confirm(0) // zero: no-op
		if s.SeriesID != 2 {
			t.Fatalf("bad Confirm mutated SeriesID: %d", s.SeriesID)
		}
		if _, sid := s.Next(); sid != 2 {
			t.Fatalf("bad Confirm cleared inflight: Next=%d want 2", sid)
		}
		s.Confirm(2) // the real one
		s.Confirm(2) // duplicate: no-op
		if s.SeriesID != 3 {
			t.Fatalf("duplicate Confirm mutated: %d", s.SeriesID)
		}
	})
}

func TestMachineDedup(t *testing.T) {
	sm := newSM()
	m := Wrap(sm)
	m.Update(EncodeRegister(7))
	t.Run("sameTwice", func(t *testing.T) {
		v1, err := m.Update(EncodeSession(7, 1, []byte("a=1")))
		if err != nil || v1 != "1" {
			t.Fatalf("first: v=%v err=%v", v1, err)
		}
		v2, err := m.Update(EncodeSession(7, 1, []byte("a=1")))
		if err != nil || v2 != nil {
			t.Fatalf("dup: v=%v err=%v want (nil,nil)", v2, err)
		}
		if sm.callCount() != 1 {
			t.Fatalf("inner.Update calls=%d want 1 (S1)", sm.callCount())
		}
	})
	t.Run("nonContiguous", func(t *testing.T) {
		if _, err := m.Update(EncodeSession(7, 5, []byte("b=2"))); err != nil {
			t.Fatal(err)
		}
		if sm.get("b") != "2" {
			t.Fatal("skip-ahead sid not applied (S3)")
		}
		// low number now permanently duplicate
		v, _ := m.Update(EncodeSession(7, 3, []byte("c=3")))
		if v != nil || sm.get("c") != "" {
			t.Fatalf("low sid after skip applied: v=%v c=%q", v, sm.get("c"))
		}
	})
	t.Run("differentClients", func(t *testing.T) {
		m.Update(EncodeRegister(8))
		if _, err := m.Update(EncodeSession(8, 1, []byte("d=4"))); err != nil {
			t.Fatal(err)
		}
		if sm.get("d") != "4" {
			t.Fatal("same sid different cid not applied")
		}
	})
	t.Run("unregistered", func(t *testing.T) {
		before := sm.callCount()
		v, err := m.Update(EncodeSession(99, 1, []byte("e=5")))
		if err != nil || v != nil || sm.callCount() != before {
			t.Fatalf("unregistered write applied: v=%v err=%v (S2)", v, err)
		}
		m.Update(EncodeUnregister(7))
		before = sm.callCount()
		v, err = m.Update(EncodeSession(7, 9, []byte("f=6")))
		if err != nil || v != nil || sm.callCount() != before {
			t.Fatalf("post-unregister write applied (S2)")
		}
	})
	t.Run("plainAndIdempotentRegister", func(t *testing.T) {
		if _, err := m.Update(EncodePlain([]byte("p=1"))); err != nil {
			t.Fatal(err)
		}
		if sm.get("p") != "1" {
			t.Fatal("plain not applied")
		}
		m.Update(EncodeRegister(8)) // idempotent: keeps respondedTo
		v, _ := m.Update(EncodeSession(8, 1, []byte("g=7")))
		if v != nil {
			t.Fatal("re-register reset respondedTo")
		}
	})
	t.Run("badEnvelopeFails", func(t *testing.T) {
		if _, err := m.Update([]byte{9}); err == nil {
			t.Fatal("bad envelope accepted by Update")
		}
		if _, err := m.Update(EncodeSession(0, 1, nil)); err == nil {
			t.Fatal("cid 0 accepted")
		}
		if _, err := m.Update(EncodeSession(7, 0, nil)); err == nil {
			t.Fatal("sid 0 accepted")
		}
	})
}

func TestMachineSnapshot(t *testing.T) {
	sm := newSM()
	m := Wrap(sm)
	m.Update(EncodeRegister(7))
	m.Update(EncodeSession(7, 1, []byte("a=1")))
	m.Update(EncodeSession(7, 2, []byte("b=2")))
	var buf bytes.Buffer
	if err := m.SaveSnapshot(&buf); err != nil {
		t.Fatal(err)
	}
	t.Run("roundTrip", func(t *testing.T) {
		sm2 := newSM()
		m2 := Wrap(sm2)
		if err := m2.RecoverFromSnapshot(bytes.NewReader(buf.Bytes())); err != nil {
			t.Fatalf("Recover: %v", err)
		}
		if sm2.get("a") != "1" || sm2.get("b") != "2" {
			t.Fatal("inner state lost")
		}
		v, err := m2.Update(EncodeSession(7, 2, []byte("b=2")))
		if err != nil || v != nil || sm2.callCount() != 0 {
			t.Fatalf("dedup table not restored: v=%v calls=%d (S1/S7)", v, sm2.callCount())
		}
		if _, err := m2.Update(EncodeSession(7, 3, []byte("c=3"))); err != nil {
			t.Fatal(err)
		}
		if sm2.get("c") != "3" {
			t.Fatal("post-restore new sid not applied")
		}
	})
	t.Run("versionConflict", func(t *testing.T) {
		// craft blob with version=2
		blob := []byte{2, 0}
		var bad bytes.Buffer
		bad.Write(uvarintOf(uint64(len(blob))))
		bad.Write(blob)
		sm3 := newSM()
		if err := Wrap(sm3).RecoverFromSnapshot(bytes.NewReader(bad.Bytes())); err == nil {
			t.Fatal("version 2 accepted (S7)")
		}
	})
	t.Run("trailingExtra", func(t *testing.T) {
		// NOTE: an inner that ReadAll-swallows the tail is NOT observable
		// from Machine; that path is guaranteed by the inner contract
		// (must consume exactly its own bytes). Below: fixedSM (tail
		// survives inner) and shortSM (tail left by inner) both reject.
		// strict SM with a FIXED-size blob: trailing byte survives inner
		// recover and must be rejected (docs/L5.md §3.3)
		fsm := &fixedSM{newSM()}
		fsm.vals["a"] = "1"
		var fbuf bytes.Buffer
		if err := Wrap(fsm).SaveSnapshot(&fbuf); err != nil {
			t.Fatal(err)
		}
		fextra := append(append([]byte(nil), fbuf.Bytes()...), 0xAB)
		if err := Wrap(&fixedSM{newSM()}).RecoverFromSnapshot(bytes.NewReader(fextra)); err == nil {
			t.Fatal("trailing byte after inner accepted (EOF check)")
		}
		// Machine-side probe: inner that stops early leaves bytes for
		// the Machine's 1-byte EOF check -> must error too
		if err := Wrap(&shortSM{newSM()}).RecoverFromSnapshot(bytes.NewReader(buf.Bytes())); err == nil {
			t.Fatal("bytes left after inner accepted (Machine EOF probe)")
		}
	})
}

func TestSessionRetryEndToEnd(t *testing.T) {
	sm := newSM()
	n := single(t, sm)
	defer n.g.Stop()
	ns := []*testNode{n}
	tickAll(ns, 40)
	driveUntil(t, ns, "leader", func() bool { return n.g.Status().Applied >= 1 })
	s, _ := NewSession(1, 7)
	if _, err := waitProposeAndWait(t, n, ns, EncodeRegister(7)); err != nil {
		t.Fatalf("register: %v", err)
	}
	// first attempt with an already-cancelled ctx AFTER the entry lands:
	// emulate timeout by proposing raw then retrying via the handle.
	cid, sid := s.Next()
	idx, err := n.g.Propose(EncodeSession(cid, sid, []byte("x=1")))
	if err != nil {
		t.Fatal(err)
	}
	driveUntil(t, ns, "apply", func() bool { return n.g.Status().Applied >= idx })
	// retry: same handle, same sid (C1), waits for apply -> (nil,nil)
	cid2, sid2 := s.Next()
	if cid2 != cid || sid2 != sid {
		t.Fatalf("retry changed number: (%d,%d) vs (%d,%d)", cid2, sid2, cid, sid)
	}
	v, err := waitProposeAndWait(t, n, ns, EncodeSession(cid2, sid2, []byte("x=1")))
	if err != nil || v != nil {
		t.Fatalf("retry: v=%v err=%v want (nil,nil)", v, err)
	}
	if sm.callCount() != 1 {
		t.Fatalf("inner.Update calls=%d want 1 (S1 end-to-end)", sm.callCount())
	}
	s.Confirm(sid2)
	if _, sid3 := s.Next(); sid3 != sid+1 {
		t.Fatalf("Confirm after retry: next=%d want %d", sid3, sid+1)
	}
	_ = context.Canceled
	_ = errors.Is
}
