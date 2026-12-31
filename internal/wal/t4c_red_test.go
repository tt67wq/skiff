package wal

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/tt67wq/skiff/internal/storage"
)

// TestResetToMidStateOverlapResolvedAcrossSegments is the ISSUE-27 (P1) red test.
//
// resetTo writes the new marker segment first and deletes the old segments
// afterwards. A crash with the marker durable and NO old segment deleted is
// a legal mid-state. Reopening must resolve the cross-segment overlap: the
// marker supersedes every earlier record with lastIndex >= posIndex, so
// continuing to append after the reopen writes entries that stay readable
// (Term answers the NEW term, a second reopen reads the NEW data — the stale
// term-5 entries in the old segments must not shadow them).
func TestResetToMidStateOverlapResolvedAcrossSegments(t *testing.T) {
	const segSize = 150

	// buildMidState learns the new marker segment of invoke's resetTo and
	// returns a crash image: all pre-op files plus the durable new marker,
	// no deletions applied.
	buildMidState := func(setup func(*Log), invoke func(*Log) error) (map[string][]byte, uint64, uint64) {
		t.Helper()
		dir := t.TempDir()
		l := open(t, dir, segSize)
		setup(l)
		if err := l.Sync(); err != nil {
			t.Fatal(err)
		}
		before := snapDir(t, dir, l)
		if err := invoke(l); err != nil {
			t.Fatalf("operation: %v", err)
		}
		after := snapDir(t, dir, l)
		l.Close()
		files := cloneFiles(before.files)
		n := 0
		for name, b := range after.files {
			if _, existed := before.files[name]; !existed {
				files[name] = b
				n++
			}
		}
		if n != 1 {
			t.Fatalf("expected exactly one new marker segment, got %d", n)
		}
		return files, before.last, before.term
	}

	newEntries := func(from uint64, n int, term uint64) []storage.Entry {
		es := mkEntries(from, n, term)
		for i := range es {
			es[i].Data = []byte(fmt.Sprintf("new-%d", es[i].Index))
		}
		return es
	}

	// Variant A (probe G2): fall back to the snapshot point with entries
	// above it in the old segments.
	t.Run("trunc-to-pos", func(t *testing.T) {
		files, preLast, preTerm := buildMidState(func(l *Log) {
			if err := l.Reset(100, 5); err != nil {
				t.Fatal(err)
			}
			mustAppend(t, l, mkEntries(101, 30, 5))
		}, func(l *Log) error { return l.TruncateAfter(100) })

		dir := materialize(t, files)
		l := open(t, dir, segSize)
		last, term, ok := l.Last()
		if !ok || !((last == preLast && term == preTerm) || (last == 100 && term == 5)) {
			t.Fatalf("Last at reopen = %d,%d,%v; want pre-op (%d,%d) or (100,5)", last, term, ok, preLast, preTerm)
		}
		if last != 100 {
			t.Fatalf("marker is the last segment; Last must resolve to (100,5), got %d,%d", last, term)
		}
		// Continue writing on the crash image.
		mustAppend(t, l, newEntries(101, 3, 6))
		if err := l.Sync(); err != nil {
			t.Fatal(err)
		}
		for i := uint64(101); i <= 103; i++ {
			if tm, err := l.Term(i); err != nil || tm != 6 {
				t.Fatalf("Term(%d) = %d, %v; want 6, nil (stale term-5 record shadows the new write)", i, tm, err)
			}
		}
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}

		l = open(t, dir, segSize)
		defer l.Close()
		es, err := l.Read(101, 103)
		if err != nil || len(es) != 3 {
			t.Fatalf("Read(101,103) after second reopen = %d entries, %v; want 3", len(es), err)
		}
		for i, e := range es {
			if e.Index != uint64(101+i) || e.Term != 6 || string(e.Data) != fmt.Sprintf("new-%d", e.Index) {
				t.Fatalf("entry %d = %+v (data %q); stale old-segment entries must not shadow the new ones", i, e, e.Data)
			}
		}
		if tm, err := l.Term(100); err != nil || tm != 5 {
			t.Fatalf("Term(100) = %d, %v; want 5, nil", tm, err)
		}
		if es, err := l.Read(1, 100); !errors.Is(err, storage.ErrCompacted) && !(err == nil && len(es) == 0) {
			t.Fatalf("Read(1,100) = %d entries, %v; want ErrCompacted or empty", len(es), err)
		}
	})

	// Variant B (probe2 F): Reset to a LOWER index over existing entries.
	t.Run("reset-low-index", func(t *testing.T) {
		files, preLast, preTerm := buildMidState(func(l *Log) {
			mustAppend(t, l, mkEntries(1, 30, 1))
		}, func(l *Log) error { return l.Reset(10, 2) })

		dir := materialize(t, files)
		l := open(t, dir, segSize)
		last, term, ok := l.Last()
		if !ok || !((last == preLast && term == preTerm) || (last == 10 && term == 2)) {
			t.Fatalf("Last at reopen = %d,%d,%v; want pre-op (%d,%d) or (10,2)", last, term, ok, preLast, preTerm)
		}
		if last != 10 {
			t.Fatalf("marker is the last segment; Last must resolve to (10,2), got %d,%d", last, term)
		}
		mustAppend(t, l, newEntries(11, 3, 6))
		if err := l.Sync(); err != nil {
			t.Fatal(err)
		}
		for i := uint64(11); i <= 13; i++ {
			if tm, err := l.Term(i); err != nil || tm != 6 {
				t.Fatalf("Term(%d) = %d, %v; want 6, nil", i, tm, err)
			}
		}
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}

		l = open(t, dir, segSize)
		defer l.Close()
		es, err := l.Read(11, 13)
		if err != nil || len(es) != 3 {
			t.Fatalf("Read(11,13) after second reopen = %d entries, %v; want 3 (old-segment overlap must be resolved)", len(es), err)
		}
		for i, e := range es {
			if e.Index != uint64(11+i) || e.Term != 6 || string(e.Data) != fmt.Sprintf("new-%d", e.Index) {
				t.Fatalf("entry %d = %+v (data %q); want the new term-6 entries", i, e, e.Data)
			}
		}
		if tm, err := l.Term(10); err != nil || tm != 2 {
			t.Fatalf("Term(10) = %d, %v; want 2, nil", tm, err)
		}
	})
}

// TestResetToDeleteFailureIsConsistentAfterReopen is the ISSUE-28 (P2) red test.
//
// The resetTo deletion loop must ignore "not exist" (idempotent retry) and,
// on any other deletion error, mark the Log broken: every public operation
// fails, Close stays usable, and after Close+reopen the log is exactly the
// new marker segment (leftover old segments are superseded by the marker).
func TestResetToDeleteFailureIsConsistentAfterReopen(t *testing.T) {
	const segSize = 150
	setup := func(dir string) *Log {
		l := open(t, dir, segSize)
		mustAppend(t, l, mkEntries(1, 30, 1))
		if err := l.Sync(); err != nil {
			t.Fatal(err)
		}
		return l
	}

	// Part 1: a segment already gone from disk must not fail the Reset.
	t.Run("missing-segment-idempotent", func(t *testing.T) {
		dir := t.TempDir()
		l := setup(dir)
		// Delete the first segment behind the Log's back.
		if err := os.Remove(filepath.Join(dir, "000001.seg")); err != nil {
			t.Fatal(err)
		}
		if err := l.Reset(100, 5); err != nil {
			t.Fatalf("Reset with an already-deleted segment: %v; want idempotent success", err)
		}
		if last, term, ok := l.Last(); !ok || last != 100 || term != 5 {
			t.Fatalf("Last = %d,%d,%v; want 100,5,true", last, term, ok)
		}
		l.Close()
		l = open(t, dir, segSize)
		defer l.Close()
		if last, term, ok := l.Last(); !ok || last != 100 || term != 5 {
			t.Fatalf("Last after reopen = %d,%d,%v; want 100,5,true", last, term, ok)
		}
	})

	// Part 2: a non-ENOENT deletion failure mid-loop poisons the Log; after
	// Close+reopen the state is the new marker, consistently.
	t.Run("delete-error-broken-then-reopen", func(t *testing.T) {
		dir := t.TempDir()
		l := setup(dir)
		nums := segNums(snapDir(t, dir, l).files)
		if len(nums) < 2 {
			t.Fatalf("setup produced %d segments, want >= 2", len(nums))
		}
		// Turn the SECOND segment into a non-empty directory: removing the
		// first succeeds, removing the second fails with ENOTEMPTY.
		blocker := filepath.Join(dir, fmt.Sprintf("%06d.seg", nums[1]))
		if err := os.Remove(blocker); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(blocker, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(blocker, "junk"), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		err := l.Reset(100, 5)
		if err == nil {
			t.Fatal("Reset succeeded despite the undeletable segment")
		}
		// Every public operation must now fail (broken), Close stays usable.
		if err := l.Append(mkEntries(101, 1, 5)); err == nil {
			t.Fatal("Append succeeded on a broken Log")
		}
		if err := l.Sync(); err == nil {
			t.Fatal("Sync succeeded on a broken Log")
		}
		if _, err := l.Read(1, 30); err == nil {
			t.Fatal("Read succeeded on a broken Log")
		}
		if _, err := l.Term(5); err == nil {
			t.Fatal("Term succeeded on a broken Log")
		}
		if err := l.TruncateAfter(10); err == nil {
			t.Fatal("TruncateAfter succeeded on a broken Log")
		}
		if err := l.CompactBefore(10); err == nil {
			t.Fatal("CompactBefore succeeded on a broken Log")
		}
		if err := l.Reset(1, 1); err == nil {
			t.Fatal("Reset succeeded on a broken Log")
		}
		if err := l.Close(); err != nil {
			t.Fatalf("Close on a broken Log: %v", err)
		}
		// Clear the fault and reopen: the log must be exactly the new marker.
		if err := os.RemoveAll(blocker); err != nil {
			t.Fatal(err)
		}
		l = open(t, dir, segSize)
		defer l.Close()
		if last, term, ok := l.Last(); !ok || last != 100 || term != 5 {
			t.Fatalf("Last after reopen = %d,%d,%v; want 100,5,true (new marker segment)", last, term, ok)
		}
		if l.FirstIndex() != 101 {
			t.Fatalf("FirstIndex after reopen = %d, want 101", l.FirstIndex())
		}
		if tm, err := l.Term(100); err != nil || tm != 5 {
			t.Fatalf("Term(100) after reopen = %d, %v; want 5, nil", tm, err)
		}
		// And it stays usable.
		mustAppend(t, l, mkEntries(101, 3, 6))
		if err := l.Sync(); err != nil {
			t.Fatal(err)
		}
		if tm, err := l.Term(102); err != nil || tm != 6 {
			t.Fatalf("Term(102) = %d, %v; want 6, nil", tm, err)
		}
	})
}
