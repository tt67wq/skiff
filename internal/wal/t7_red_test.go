package wal

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/tt67wq/skiff/internal/codec"
	"github.com/tt67wq/skiff/internal/storage"
)

// storageEntry aliases storage.Entry for the fabrication helper below.
type storageEntry = storage.Entry

// writeEntriesFrame appends one entries record to f (test fabrication helper).
func writeEntriesFrame(f *os.File, es []storageEntry) error {
	return codec.WriteFrame(f, encodeEntries(es))
}

// TestClosedLogRejectsAllOps pins ISSUE-19: after Close every operation must
// fail (or report the untrustworthy zero position); above all, Append must
// not silently recreate 000001.seg with O_TRUNC and destroy synced data.
func TestClosedLogRejectsAllOps(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, 0)
	mustAppend(t, l, mkEntries(1, 5, 1))
	if err := l.Sync(); err != nil {
		t.Fatal(err)
	}
	segPath := filepath.Join(dir, "000001.seg")
	before, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	// Close is idempotent.
	if err := l.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	if err := l.Append(mkEntries(6, 2, 2)); err == nil {
		t.Fatal("Append after Close succeeded")
	}
	after, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(after) != len(before) {
		t.Fatalf("segment file changed after Close+Append: %d -> %d bytes (O_TRUNC destruction)", len(before), len(after))
	}
	if err := l.Sync(); err == nil {
		t.Fatal("Sync after Close succeeded")
	}
	if _, err := l.Read(1, 5); err == nil {
		t.Fatal("Read after Close succeeded")
	}
	if _, err := l.Term(3); err == nil {
		t.Fatal("Term after Close succeeded")
	}
	if err := l.TruncateAfter(3); err == nil {
		t.Fatal("TruncateAfter after Close succeeded")
	}
	if err := l.CompactBefore(3); err == nil {
		t.Fatal("CompactBefore after Close succeeded")
	}
	if err := l.Reset(10, 2); err == nil {
		t.Fatal("Reset after Close succeeded")
	}
	// Signatures without an error return must report the zero position.
	if fi := l.FirstIndex(); fi != 0 {
		t.Fatalf("FirstIndex after Close = %d, want 0", fi)
	}
	if last, term, ok := l.Last(); last != 0 || term != 0 || ok {
		t.Fatalf("Last after Close = %d,%d,%v, want 0,0,false", last, term, ok)
	}

	// The on-disk log must still reopen intact.
	l2 := open(t, dir, 0)
	defer l2.Close()
	es, err := l2.Read(1, 5)
	if err != nil || len(es) != 5 {
		t.Fatalf("reopen Read = %d entries, %v; want the original 5", len(es), err)
	}
}

// TestRebuildRejectsNonContiguousIndexes pins ISSUE-24: frames can each be
// crc-valid while the sequence is not a legal log. Fabricate segment 1 with
// entries 1..3 and segment 2 with entries 10..12 (a hole at 4..9): Open must
// surface the corruption instead of building a pathological index.
func TestRebuildRejectsNonContiguousIndexes(t *testing.T) {
	fabricate := func(dir string) {
		f1, err := os.OpenFile(filepath.Join(dir, "000001.seg"), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f1.Write(headerBytes()); err != nil {
			t.Fatal(err)
		}
		if err := writeEntriesFrame(f1, mkEntries(1, 3, 1)); err != nil {
			t.Fatal(err)
		}
		f1.Close()
		f2, err := os.OpenFile(filepath.Join(dir, "000002.seg"), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f2.Write(headerBytes()); err != nil {
			t.Fatal(err)
		}
		if err := writeEntriesFrame(f2, mkEntries(10, 3, 2)); err != nil {
			t.Fatal(err)
		}
		f2.Close()
	}

	t.Run("hole-between-segments", func(t *testing.T) {
		dir := t.TempDir()
		fabricate(dir)
		if _, err := Open(dir, Options{}); err == nil {
			t.Fatal("Open accepted a log with an index hole between segments")
		}
	})

	t.Run("overlap-between-segments", func(t *testing.T) {
		dir := t.TempDir()
		f1, err := os.OpenFile(filepath.Join(dir, "000001.seg"), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f1.Write(headerBytes()); err != nil {
			t.Fatal(err)
		}
		if err := writeEntriesFrame(f1, mkEntries(1, 10, 1)); err != nil {
			t.Fatal(err)
		}
		f1.Close()
		f2, err := os.OpenFile(filepath.Join(dir, "000002.seg"), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f2.Write(headerBytes()); err != nil {
			t.Fatal(err)
		}
		// Segment 2 starts BELOW segment 1's end: the pathological shape
		// ISSUE-19's use-after-close produced (firstIndex > lastIndex).
		if err := writeEntriesFrame(f2, mkEntries(5, 3, 2)); err != nil {
			t.Fatal(err)
		}
		f2.Close()
		if _, err := Open(dir, Options{}); err == nil {
			t.Fatal("Open accepted overlapping index ranges across segments")
		}
	})

	// Control: a legal multi-segment log still opens (the check must not
	// false-positive on contiguous layouts).
	t.Run("contiguous-still-opens", func(t *testing.T) {
		dir := t.TempDir()
		l := open(t, dir, 200)
		mustAppend(t, l, mkEntries(1, 100, 1))
		if err := l.Sync(); err != nil {
			t.Fatal(err)
		}
		if len(l.segments) < 2 {
			t.Fatalf("want several segments, got %d", len(l.segments))
		}
		l.Close()
		l = open(t, dir, 200)
		defer l.Close()
		es, err := l.Read(1, 100)
		if err != nil || len(es) != 100 {
			t.Fatalf("Read = %d, %v", len(es), err)
		}
	})

}

// TestChunkBudgetCountsUvarint pins ISSUE-22: with count >= 128 the record
// header's count uvarint takes 2+ bytes; the chunk budget must account for it
// so a segment never overshoots SegmentSize (except the single-oversized-entry
// exemption).
func TestChunkBudgetCountsUvarint(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, 1000)
	mustAppend(t, l, mkEntries(1, 400, 1))
	if err := l.Sync(); err != nil {
		t.Fatal(err)
	}
	for _, seg := range l.segments {
		fi, err := os.Stat(seg.path)
		if err != nil {
			t.Fatal(err)
		}
		if fi.Size() > 1000 {
			t.Fatalf("segment %s size %d exceeds SegmentSize 1000", seg.path, fi.Size())
		}
	}
}
