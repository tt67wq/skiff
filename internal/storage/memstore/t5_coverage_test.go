package memstore

import (
	"errors"
	"io"
	"testing"

	"github.com/tt67wq/skiff/internal/storage"
)

// TestMemLogCompactAndFirstIndex covers CompactBefore and FirstIndex
// (ISSUE-15: both had 0% coverage), aligned with wal semantics.
func TestMemLogCompactAndFirstIndex(t *testing.T) {
	ent := func(i, tm uint64) storage.Entry {
		return storage.Entry{Index: i, Term: tm, Data: []byte{byte(i)}}
	}

	t.Run("fresh", func(t *testing.T) {
		l := NewLog()
		if l.FirstIndex() != 1 {
			t.Fatalf("fresh FirstIndex = %d, want 1", l.FirstIndex())
		}
		if err := l.CompactBefore(10); err != nil {
			t.Fatalf("CompactBefore on fresh log: %v", err)
		}
		if l.FirstIndex() != 1 {
			t.Fatalf("FirstIndex after no-op compact = %d, want 1", l.FirstIndex())
		}
	})

	t.Run("compact-moves-first", func(t *testing.T) {
		l := NewLog()
		var es []storage.Entry
		for i := uint64(1); i <= 10; i++ {
			es = append(es, ent(i, 1))
		}
		if err := l.Append(es); err != nil {
			t.Fatal(err)
		}
		if l.FirstIndex() != 1 {
			t.Fatalf("FirstIndex = %d, want 1", l.FirstIndex())
		}
		if err := l.CompactBefore(5); err != nil {
			t.Fatal(err)
		}
		if l.FirstIndex() != 5 {
			t.Fatalf("FirstIndex = %d, want 5", l.FirstIndex())
		}
		if _, err := l.Read(4, 6); !errors.Is(err, storage.ErrCompacted) {
			t.Fatalf("Read below boundary err = %v, want ErrCompacted", err)
		}
		got, err := l.Read(5, 10)
		if err != nil || len(got) != 6 || got[0].Index != 5 {
			t.Fatalf("Read(5,10) = %d entries, %v", len(got), err)
		}
		if tm, err := l.Term(4); !errors.Is(err, storage.ErrCompacted) {
			t.Fatalf("Term(4) err = %v, want ErrCompacted", tm)
		}
		if tm, err := l.Term(5); err != nil || tm != 1 {
			t.Fatalf("Term(5) = %d, %v", tm, err)
		}
	})

	t.Run("compact-noop-and-clamp", func(t *testing.T) {
		l := NewLog()
		if err := l.Append([]storage.Entry{ent(1, 1), ent(2, 1), ent(3, 1)}); err != nil {
			t.Fatal(err)
		}
		if err := l.CompactBefore(1); err != nil {
			t.Fatal(err)
		}
		if l.FirstIndex() != 1 {
			t.Fatalf("boundary == first: FirstIndex = %d, want 1", l.FirstIndex())
		}
		if err := l.CompactBefore(100); err != nil {
			t.Fatal(err)
		}
		if l.FirstIndex() != 3 {
			t.Fatalf("clamped FirstIndex = %d, want 3 (lastIndex)", l.FirstIndex())
		}
		got, err := l.Read(3, 3)
		if err != nil || len(got) != 1 {
			t.Fatalf("Read(3,3) = %d, %v", len(got), err)
		}
	})
}

// TestMemLogFailTruncHook covers the FailTruncN hook (ISSUE-15).
func TestMemLogFailTruncHook(t *testing.T) {
	l := NewLog()
	if err := l.Append([]storage.Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1}}); err != nil {
		t.Fatal(err)
	}
	l.FailTruncN = 2
	if err := l.TruncateAfter(1); err != nil {
		t.Fatalf("first TruncateAfter: %v", err)
	}
	if err := l.Append([]storage.Entry{{Index: 2, Term: 1}}); err != nil {
		t.Fatal(err)
	}
	if err := l.TruncateAfter(1); !errors.Is(err, ErrInjected) {
		t.Fatalf("second TruncateAfter err = %v, want ErrInjected", err)
	}
	if last, _, _ := l.Last(); last != 2 {
		t.Fatalf("injected failure changed state: Last = %d, want 2", last)
	}
	if err := l.TruncateAfter(1); err != nil {
		t.Fatalf("third TruncateAfter: %v", err)
	}
	if last, _, _ := l.Last(); last != 1 {
		t.Fatalf("Last = %d, want 1", last)
	}
}

// TestMemSnapshotFailSaveHook covers Snapshot.FailSaveN (ISSUE-15).
func TestMemSnapshotFailSaveHook(t *testing.T) {
	s := NewSnapshot()
	write := func(w io.Writer) error { _, err := w.Write([]byte("ok")); return err }
	if err := s.Save(storage.SnapshotMeta{Index: 1, Term: 1}, write); err != nil {
		t.Fatal(err)
	}
	s.FailSaveN = 2
	if err := s.Save(storage.SnapshotMeta{Index: 2, Term: 1}, write); !errors.Is(err, ErrInjected) {
		t.Fatalf("second Save err = %v, want ErrInjected", err)
	}
	metas, err := s.List()
	if err != nil || len(metas) != 1 || metas[0].Index != 1 {
		t.Fatalf("injected Save changed state: List = %v, %v", metas, err)
	}
	if err := s.Save(storage.SnapshotMeta{Index: 2, Term: 1}, write); err != nil {
		t.Fatalf("third Save: %v", err)
	}
	meta, r, ok, err := s.Open()
	if err != nil || !ok || meta.Index != 2 {
		t.Fatalf("Open = %+v, %v, %v", meta, ok, err)
	}
	r.Close()
}

// TestMemMetaFailSaveHook covers Meta.FailSaveN (ISSUE-15).
func TestMemMetaFailSaveHook(t *testing.T) {
	m := NewMeta()
	if err := m.Save(storage.HardState{Term: 1}); err != nil {
		t.Fatal(err)
	}
	m.FailSaveN = 2
	if err := m.Save(storage.HardState{Term: 2}); !errors.Is(err, ErrInjected) {
		t.Fatalf("second Save err = %v, want ErrInjected", err)
	}
	hs, ok, err := m.Load()
	if err != nil || !ok || hs.Term != 1 {
		t.Fatalf("injected Save changed state: Load = %+v, %v, %v", hs, ok, err)
	}
	if err := m.Save(storage.HardState{Term: 2}); err != nil {
		t.Fatalf("third Save: %v", err)
	}
	hs, _, _ = m.Load()
	if hs.Term != 2 {
		t.Fatalf("Term = %d, want 2", hs.Term)
	}
}

// TestMemLogReadSkipsAbsentIndex pins the wal Read behavior for an index
// with no entry: after Reset(0,0)+CompactBefore(b) the position is (0,0)
// with firstIndex 0; Read(0, n) returns empty, not ErrNotFound (wal Read
// never reports ErrNotFound — it filters whole records by index).
func TestMemLogReadSkipsAbsentIndex(t *testing.T) {
	l := NewLog()
	if err := l.Reset(0, 0); err != nil {
		t.Fatal(err)
	}
	if err := l.CompactBefore(13); err != nil {
		t.Fatal(err)
	}
	es, err := l.Read(0, 8)
	if err != nil || len(es) != 0 {
		t.Fatalf("Read(0,8) = %d entries, %v; want empty, nil", len(es), err)
	}
	if err := l.Append([]storage.Entry{{Index: 1, Term: 1}}); err != nil {
		t.Fatal(err)
	}
	es, err = l.Read(1, 1)
	if err != nil || len(es) != 1 {
		t.Fatalf("Read(1,1) = %d, %v", len(es), err)
	}
}
