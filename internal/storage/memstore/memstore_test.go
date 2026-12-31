package memstore

import (
	"errors"
	"io"
	"testing"

	"github.com/tt67wq/skiff/internal/storage"
)

func TestLogBasics(t *testing.T) {
	l := NewLog()
	if _, _, ok := l.Last(); ok {
		t.Fatal("fresh log has a position")
	}
	if err := l.Append([]storage.Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := l.Append([]storage.Entry{{Index: 4, Term: 1}}); err == nil {
		t.Fatal("gap append succeeded")
	}
	es, err := l.Read(1, 2)
	if err != nil || len(es) != 2 {
		t.Fatalf("Read = %v, %v", es, err)
	}
	if err := l.TruncateAfter(1); err != nil {
		t.Fatal(err)
	}
	if last, _, _ := l.Last(); last != 1 {
		t.Fatalf("Last = %d", last)
	}
	if err := l.Reset(10, 5); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Read(1, 2); !errors.Is(err, storage.ErrCompacted) {
		t.Fatalf("Read err = %v", err)
	}
	if term, err := l.Term(10); err != nil || term != 5 {
		t.Fatalf("Term = %d, %v", term, err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestLogFaultHook(t *testing.T) {
	l := NewLog()
	l.FailAppendN = 2
	if err := l.Append([]storage.Entry{{Index: 1, Term: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := l.Append([]storage.Entry{{Index: 2, Term: 1}}); !errors.Is(err, ErrInjected) {
		t.Fatalf("err = %v, want ErrInjected", err)
	}
	l.FailSyncN = 1
	if err := l.Sync(); !errors.Is(err, ErrInjected) {
		t.Fatalf("err = %v, want ErrInjected", err)
	}
}

func TestSnapshotAndMeta(t *testing.T) {
	s := NewSnapshot()
	if _, _, ok, err := s.Open(); err != nil || ok {
		t.Fatalf("Open = %v, %v", ok, err)
	}
	err := s.Save(storage.SnapshotMeta{Index: 5, Term: 2}, func(w io.Writer) error {
		_, err := w.Write([]byte("data"))
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	meta, r, ok, err := s.Open()
	if err != nil || !ok || meta.Index != 5 {
		t.Fatalf("Open = %+v, %v, %v", meta, ok, err)
	}
	b, _ := io.ReadAll(r)
	r.Close()
	if string(b) != "data" {
		t.Fatalf("data = %q", b)
	}
	metas, _ := s.List()
	if len(metas) != 1 {
		t.Fatalf("List = %v", metas)
	}
	if err := s.KeepOnly(5); err != nil {
		t.Fatal(err)
	}

	m := NewMeta()
	if _, ok, _ := m.Load(); ok {
		t.Fatal("fresh meta has a value")
	}
	if err := m.Save(storage.HardState{Term: 3}); err != nil {
		t.Fatal(err)
	}
	hs, ok, err := m.Load()
	if err != nil || !ok || hs.Term != 3 {
		t.Fatalf("Load = %+v, %v, %v", hs, ok, err)
	}
}
