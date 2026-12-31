package memstore

import (
	"errors"
	"io"
	"testing"

	"github.com/tt67wq/skiff/internal/storage"
)

// TestMemLogResetPositionSemantics pins memstore.Log to the CURRENT wal
// behavior (internal/wal/wal.go @ 6f76032) for the Reset position marker
// (ISSUE-1). Every expectation below was produced by running the same
// sequence against a real wal.Open log; the table is the contract.
func TestMemLogResetPositionSemantics(t *testing.T) {
	type termWant struct {
		label string
		index uint64
		term  uint64
		err   error // nil means success
	}
	checkTerms := func(t *testing.T, l *Log, wants []termWant) {
		t.Helper()
		for _, w := range wants {
			tm, err := l.Term(w.index)
			if !errors.Is(err, w.err) || (w.err == nil && tm != w.term) {
				t.Fatalf("%s: Term(%d) = (%d,%v); want (%d,%v)", w.label, w.index, tm, err, w.term, w.err)
			}
		}
	}
	checkPos := func(t *testing.T, l *Log, label string, last, term uint64, ok bool, first uint64) {
		t.Helper()
		gi, gt, gok := l.Last()
		if gi != last || gt != term || gok != ok || l.FirstIndex() != first {
			t.Fatalf("%s: Last=(%d,%d,%v) FirstIndex=%d; want (%d,%d,%v) FirstIndex=%d",
				label, gi, gt, gok, l.FirstIndex(), last, term, ok, first)
		}
	}
	ent := func(i, tm uint64) storage.Entry {
		return storage.Entry{Index: i, Term: tm, Data: []byte{byte(i)}}
	}

	t.Run("marker-survives-append", func(t *testing.T) {
		l := NewLog()
		if err := l.Reset(5, 2); err != nil {
			t.Fatal(err)
		}
		checkTerms(t, l, []termWant{{"reset", 5, 2, nil}})
		if err := l.Append([]storage.Entry{ent(6, 2), ent(7, 3)}); err != nil {
			t.Fatal(err)
		}
		checkTerms(t, l, []termWant{
			{"pos after append", 5, 2, nil},
			{"entry", 6, 2, nil},
			{"beyond last", 8, 0, storage.ErrNotFound},
			{"below first", 4, 0, storage.ErrCompacted},
		})
	})

	t.Run("truncate-to-pos", func(t *testing.T) {
		l := NewLog()
		if err := l.Reset(5, 2); err != nil {
			t.Fatal(err)
		}
		if err := l.Append([]storage.Entry{ent(6, 2), ent(7, 3)}); err != nil {
			t.Fatal(err)
		}
		if err := l.TruncateAfter(5); err != nil {
			t.Fatalf("TruncateAfter(posIndex): %v; wal succeeds", err)
		}
		checkPos(t, l, "after trunc-to-pos", 5, 2, true, 6)
		checkTerms(t, l, []termWant{{"pos after trunc", 5, 2, nil}})
		if err := l.Append([]storage.Entry{ent(6, 4)}); err != nil {
			t.Fatal(err)
		}
		checkTerms(t, l, []termWant{{"pos after re-append", 5, 2, nil}})
	})

	t.Run("reset-zero", func(t *testing.T) {
		l := NewLog()
		if err := l.Reset(0, 0); err != nil {
			t.Fatal(err)
		}
		// wal: index==lastIndex branch answers (0,nil); no snapshot marker.
		checkTerms(t, l, []termWant{{"reset(0,0)", 0, 0, nil}})
		checkPos(t, l, "reset(0,0)", 0, 0, true, 1)
		if err := l.Append([]storage.Entry{ent(1, 1)}); err != nil {
			t.Fatal(err)
		}
		checkTerms(t, l, []termWant{{"0 after append", 0, 0, storage.ErrCompacted}})
	})

	t.Run("truncate-to-zero-clears-marker", func(t *testing.T) {
		l := NewLog()
		if err := l.Reset(5, 2); err != nil {
			t.Fatal(err)
		}
		if err := l.Append([]storage.Entry{ent(6, 2)}); err != nil {
			t.Fatal(err)
		}
		if err := l.TruncateAfter(0); err != nil {
			t.Fatal(err)
		}
		checkPos(t, l, "trunc-to-0", 0, 0, true, 1)
		checkTerms(t, l, []termWant{
			{"0", 0, 0, nil},
			{"old pos gone", 5, 0, storage.ErrNotFound},
		})
	})

	t.Run("compact-clamp-and-marker", func(t *testing.T) {
		l := NewLog()
		if err := l.Reset(5, 2); err != nil {
			t.Fatal(err)
		}
		if err := l.Append([]storage.Entry{ent(6, 2), ent(7, 2), ent(8, 2)}); err != nil {
			t.Fatal(err)
		}
		if err := l.CompactBefore(100); err != nil {
			t.Fatal(err)
		}
		if l.FirstIndex() != 8 {
			t.Fatalf("CompactBefore(100) clamp: FirstIndex=%d, want 8", l.FirstIndex())
		}
		checkTerms(t, l, []termWant{{"pos survives compact", 5, 2, nil}})
		// boundary <= firstIndex is a no-op (wal).
		if err := l.CompactBefore(7); err != nil {
			t.Fatal(err)
		}
		if l.FirstIndex() != 8 {
			t.Fatalf("CompactBefore(7) no-op: FirstIndex=%d, want 8", l.FirstIndex())
		}
		checkTerms(t, l, []termWant{
			{"pos", 5, 2, nil},
			{"compacted entry", 6, 0, storage.ErrCompacted},
		})
		if err := l.TruncateAfter(5); err != nil {
			t.Fatalf("TruncateAfter(pos) after compact: %v", err)
		}
		checkPos(t, l, "trunc-to-pos after compact", 5, 2, true, 6)
	})

	t.Run("truncate-below-first-not-pos", func(t *testing.T) {
		l := NewLog()
		if err := l.Reset(5, 2); err != nil {
			t.Fatal(err)
		}
		if err := l.Append([]storage.Entry{ent(6, 2), ent(7, 2), ent(8, 2)}); err != nil {
			t.Fatal(err)
		}
		if err := l.CompactBefore(7); err != nil {
			t.Fatal(err)
		}
		if err := l.TruncateAfter(6); !errors.Is(err, storage.ErrCompacted) {
			t.Fatalf("TruncateAfter(6) below first: %v, want ErrCompacted", err)
		}
	})

	t.Run("fresh-log", func(t *testing.T) {
		l := NewLog()
		checkTerms(t, l, []termWant{
			{"fresh 0", 0, 0, storage.ErrNotFound},
			{"fresh 1", 1, 0, storage.ErrNotFound},
		})
	})
}

// TestMemStoreNoSharedBacking pins ISSUE-6: mutating what Read/Open/List
// returned must not change what the store hands out next.
func TestMemStoreNoSharedBacking(t *testing.T) {
	t.Run("log-read-data", func(t *testing.T) {
		l := NewLog()
		if err := l.Append([]storage.Entry{{Index: 1, Term: 1, Data: []byte{9}}}); err != nil {
			t.Fatal(err)
		}
		es, err := l.Read(1, 1)
		if err != nil || len(es) != 1 {
			t.Fatalf("Read = %v, %v", es, err)
		}
		es[0].Data[0] = 42
		es2, err := l.Read(1, 1)
		if err != nil || len(es2) != 1 {
			t.Fatalf("Read2 = %v, %v", es2, err)
		}
		if es2[0].Data[0] != 9 {
			t.Fatalf("stored Data mutated via Read result: got %d, want 9", es2[0].Data[0])
		}
	})

	t.Run("snapshot-config", func(t *testing.T) {
		s := NewSnapshot()
		if err := s.Save(storage.SnapshotMeta{Index: 5, Term: 1, Config: []byte{7}}, nil); err != nil {
			t.Fatal(err)
		}
		meta, r, ok, err := s.Open()
		if err != nil || !ok {
			t.Fatalf("Open = %v, %v", ok, err)
		}
		r.Close()
		meta.Config[0] = 99
		metas, err := s.List()
		if err != nil || len(metas) != 1 {
			t.Fatalf("List = %v, %v", metas, err)
		}
		if metas[0].Config[0] != 7 {
			t.Fatalf("stored Config mutated via Open result: got %d, want 7", metas[0].Config[0])
		}
		metas[0].Config[0] = 55
		meta2, r2, ok, err := s.Open()
		if err != nil || !ok {
			t.Fatalf("Open2 = %v, %v", ok, err)
		}
		r2.Close()
		if meta2.Config[0] != 7 {
			t.Fatalf("stored Config mutated via List result: got %d, want 7", meta2.Config[0])
		}
	})

	t.Run("snapshot-open-data", func(t *testing.T) {
		s := NewSnapshot()
		if err := s.Save(storage.SnapshotMeta{Index: 5, Term: 1}, func(w io.Writer) error {
			_, err := w.Write([]byte("data"))
			return err
		}); err != nil {
			t.Fatal(err)
		}
		_, r, ok, err := s.Open()
		if err != nil || !ok {
			t.Fatalf("Open = %v, %v", ok, err)
		}
		b, _ := io.ReadAll(r)
		r.Close()
		b[0] = 'X'
		_, r2, _, _ := s.Open()
		b2, _ := io.ReadAll(r2)
		r2.Close()
		if string(b2) != "data" {
			t.Fatalf("stored snapshot data mutated via Open reader buffer: %q", b2)
		}
	})
}
