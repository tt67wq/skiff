package wal

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// dirSnapshot captures every *.seg file of a wal directory plus the in-memory
// position, so crash images can be built from the operation's file-level
// effects.
type dirSnapshot struct {
	files  map[string][]byte
	last   uint64
	term   uint64
	hasPos bool
}

func snapDir(t *testing.T, dir string, l *Log) dirSnapshot {
	t.Helper()
	s := dirSnapshot{files: map[string][]byte{}}
	des, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, de := range des {
		if de.IsDir() || !strings.HasSuffix(de.Name(), ".seg") {
			continue
		}
		b, err := os.ReadFile(filepath.Join(dir, de.Name()))
		if err != nil {
			t.Fatal(err)
		}
		s.files[de.Name()] = b
	}
	s.last, s.term, s.hasPos = l.Last()
	return s
}

// materialize writes the given file set into a fresh directory.
func materialize(t *testing.T, files map[string][]byte) string {
	t.Helper()
	dir := t.TempDir()
	for name, b := range files {
		if err := os.WriteFile(filepath.Join(dir, name), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func cloneFiles(files map[string][]byte) map[string][]byte {
	out := make(map[string][]byte, len(files))
	for k, v := range files {
		out[k] = v
	}
	return out
}

// segNums returns the sorted segment numbers present in a file set.
func segNums(files map[string][]byte) []uint64 {
	var nums []uint64
	for name := range files {
		n, err := strconv.ParseUint(strings.TrimSuffix(name, ".seg"), 10, 64)
		if err == nil {
			nums = append(nums, n)
		}
	}
	sort.Slice(nums, func(i, j int) bool { return nums[i] < nums[j] })
	return nums
}

// checkContiguous asserts Read(1, last) returns exactly entries 1..last with
// strictly consecutive indexes (no duplicates, no holes, no stale misreads).
func checkContiguous(t *testing.T, l *Log, name string, wantLast uint64) {
	t.Helper()
	es, err := l.Read(1, wantLast)
	if err != nil {
		t.Fatalf("%s: Read(1,%d): %v", name, wantLast, err)
	}
	if uint64(len(es)) != wantLast {
		t.Fatalf("%s: Read(1,%d) returned %d entries, want %d", name, wantLast, len(es), wantLast)
	}
	for i, e := range es {
		if e.Index != uint64(i+1) {
			t.Fatalf("%s: entry %d has index %d (hole/duplicate/stale misread)", name, i, e.Index)
		}
	}
}

// TestCompactBeforeMarkerMigrationCrashKeepsMarker is the ISSUE-25 (P1) red test.
//
// CompactBefore must persist the migrated marker into the new head segment
// (tmp + fsync + rename + SyncDir) BEFORE deleting the old segments.
//
// Part 1 (ordering probe): make the migration write fail by planting a
// directory at the migration tmp path. The operation must then fail WITHOUT
// having durably deleted anything: after a reopen Term(posIndex) must still
// answer posTerm and TruncateAfter(posIndex) must stay legal. A delete-first
// implementation loses the marker here (the ISSUE-25 window).
//
// Part 2 (crash sweep): every crash state admissible under the required
// write-first ordering — untouched, tmp-not-renamed, migrated head durable
// with each prefix of the deletions — must keep the marker answerable.
func TestCompactBeforeMarkerMigrationCrashKeepsMarker(t *testing.T) {
	const segSize = 150
	setup := func(dir string) *Log {
		l := open(t, dir, segSize)
		if err := l.Reset(100, 5); err != nil {
			t.Fatal(err)
		}
		mustAppend(t, l, mkEntries(101, 60, 5))
		if err := l.Sync(); err != nil {
			t.Fatal(err)
		}
		return l
	}

	checkMarker := func(name string, l2 *Log) {
		t.Helper()
		if tm, err := l2.Term(100); err != nil || tm != 5 {
			t.Fatalf("%s: Term(100) = %d, %v; want 5, nil (marker must survive)", name, tm, err)
		}
		if err := l2.TruncateAfter(100); err != nil {
			t.Fatalf("%s: TruncateAfter(100): %v; falling back to the snapshot point must stay legal", name, err)
		}
		if last, term, ok := l2.Last(); !ok || last != 100 || term != 5 {
			t.Fatalf("%s: Last after fallback = %d,%d,%v; want 100,5,true", name, last, term, ok)
		}
	}

	// Learn the operation's final file layout.
	refDir := t.TempDir()
	l := setup(refDir)
	before := snapDir(t, refDir, l)
	if len(before.files) < 3 {
		t.Fatalf("setup produced %d segments, want >= 3", len(before.files))
	}
	if err := l.CompactBefore(150); err != nil {
		t.Fatalf("CompactBefore(150): %v", err)
	}
	after := snapDir(t, refDir, l)
	l.Close()
	beforeNums := segNums(before.files)
	afterNums := segNums(after.files)
	if len(afterNums) >= len(beforeNums) {
		t.Fatalf("CompactBefore deleted nothing: %v -> %v", beforeNums, afterNums)
	}
	newHeadName := fmt.Sprintf("%06d.seg", afterNums[0])
	newHead, ok := after.files[newHeadName]
	if !ok {
		t.Fatalf("new head %s missing after compaction", newHeadName)
	}
	deleted := beforeNums[:len(beforeNums)-len(afterNums)]

	// Part 1: block the migration write; nothing may be durably deleted.
	{
		dir := t.TempDir()
		l := setup(dir)
		blocker := filepath.Join(dir, newHeadName+".tmp")
		if err := os.Mkdir(blocker, 0o755); err != nil {
			t.Fatal(err)
		}
		err := l.CompactBefore(150)
		if err == nil {
			t.Fatal("CompactBefore succeeded despite the blocked migration write")
		}
		l.Close()
		os.Remove(blocker)
		l2 := open(t, dir, segSize)
		checkMarker("blocked-migration", l2)
		l2.Close()
	}

	// Part 2: crash images admissible under write-first ordering.
	check := func(name string, files map[string][]byte) {
		t.Helper()
		dir := materialize(t, files)
		l2, err := Open(dir, Options{SegmentSize: segSize})
		if err != nil {
			t.Fatalf("%s: Open: %v", name, err)
		}
		checkMarker(name, l2)
		l2.Close()
	}
	check("untouched", cloneFiles(before.files))
	files := cloneFiles(before.files)
	files[newHeadName+".tmp"] = newHead
	check("tmp-not-renamed", files)
	for k := 0; k <= len(deleted); k++ {
		files = cloneFiles(before.files)
		files[newHeadName] = newHead
		for _, num := range deleted[:k] {
			delete(files, fmt.Sprintf("%06d.seg", num))
		}
		check(fmt.Sprintf("migrated-deleted-%d-of-%d", k, len(deleted)), files)
	}
}

// TestResetToCrashKeepsMarker is the ISSUE-20 (P2) red test.
//
// resetTo (shared by Reset and TruncateAfter(posIndex)) must write and fsync
// the new marker segment BEFORE deleting the old segments.
//
// Part 1 (ordering probe): block the new segment's path with a directory so
// the marker write fails. The operation must fail with every old segment
// still on disk, and a reopen must yield the pre-operation Last() — a
// delete-first implementation leaves a partial or fresh-empty log instead.
//
// Part 2 (crash sweep): every crash state admissible under write-first
// ordering — untouched, new marker segment durable with each prefix of the
// deletions — must yield Last() equal to the pre-op value or the target,
// never fresh-empty.
func TestResetToCrashKeepsMarker(t *testing.T) {
	const segSize = 150

	exercise := func(name string, setup func(*Log), targetIdx, targetTerm uint64, invoke func(*Log) error) {
		t.Helper()
		refDir := t.TempDir()
		l := open(t, refDir, segSize)
		setup(l)
		if err := l.Sync(); err != nil {
			t.Fatal(err)
		}
		before := snapDir(t, refDir, l)
		if err := invoke(l); err != nil {
			t.Fatalf("%s: operation: %v", name, err)
		}
		after := snapDir(t, refDir, l)
		l.Close()

		checkLast := func(cname string, l2 *Log) {
			t.Helper()
			last, term, ok := l2.Last()
			preOK := ok && last == before.last && term == before.term
			postOK := ok && last == targetIdx && term == targetTerm
			if !preOK && !postOK {
				t.Fatalf("%s/%s: Last = %d,%d,%v; want pre-op (%d,%d,%v) or target (%d,%d,true), never fresh-empty",
					name, cname, last, term, ok, before.last, before.term, before.hasPos, targetIdx, targetTerm)
			}
		}

		// Part 1: block the new marker segment's path; the operation must
		// fail without durably deleting any old segment.
		{
			dir := t.TempDir()
			lb := open(t, dir, segSize)
			setup(lb)
			if err := lb.Sync(); err != nil {
				t.Fatal(err)
			}
			oldFiles := snapDir(t, dir, lb).files
			nums := segNums(oldFiles)
			blocker := filepath.Join(dir, fmt.Sprintf("%06d.seg", nums[len(nums)-1]+1))
			if err := os.Mkdir(blocker, 0o755); err != nil {
				t.Fatal(err)
			}
			err := invoke(lb)
			if err == nil {
				t.Fatalf("%s: operation succeeded despite the blocked marker segment", name)
			}
			lb.Close()
			os.Remove(blocker)
			for n := range oldFiles {
				if _, err := os.Stat(filepath.Join(dir, n)); err != nil {
					t.Fatalf("%s: old segment %s deleted although the new marker was never persisted: %v", name, n, err)
				}
			}
			l2 := open(t, dir, segSize)
			checkLast("blocked-marker", l2)
			l2.Close()
		}

		// Part 2: crash images admissible under write-first ordering.
		var newFiles []string
		for n := range after.files {
			if _, existed := before.files[n]; !existed {
				newFiles = append(newFiles, n)
			}
		}
		var oldNames []string
		for n := range before.files {
			oldNames = append(oldNames, n)
		}
		sort.Strings(oldNames)
		check := func(cname string, files map[string][]byte) {
			t.Helper()
			dir := materialize(t, files)
			l2, err := Open(dir, Options{SegmentSize: segSize})
			if err != nil {
				t.Fatalf("%s/%s: Open: %v", name, cname, err)
			}
			checkLast(cname, l2)
			l2.Close()
		}
		check("untouched", cloneFiles(before.files))
		for k := 0; k <= len(oldNames); k++ {
			files := cloneFiles(before.files)
			for _, n := range newFiles {
				files[n] = after.files[n]
			}
			for _, n := range oldNames[:k] {
				delete(files, n)
			}
			check(fmt.Sprintf("marker-durable-deleted-%d-of-%d", k, len(oldNames)), files)
		}
	}

	// Scenario A: Reset over existing entries.
	exercise("reset", func(l *Log) {
		mustAppend(t, l, mkEntries(1, 30, 1))
	}, 100, 5, func(l *Log) error { return l.Reset(100, 5) })

	// Scenario B: the follower fallback path TruncateAfter(posIndex).
	exercise("trunc-to-pos", func(l *Log) {
		if err := l.Reset(100, 5); err != nil {
			t.Fatal(err)
		}
		mustAppend(t, l, mkEntries(101, 30, 5))
	}, 100, 5, func(l *Log) error { return l.TruncateAfter(100) })
}

// TestTruncateAfterPartialDeleteCrashKeepsConsistentState is the ISSUE-26
// (F3) behavior-pinning test. The delete-later-segments / cut-this-segment
// window is documented, not made atomic: after a crash between the two
// phases the reopened log must still be self-consistent — contiguous
// entries, no stale misreads — with Last somewhere in [last, origLast].
func TestTruncateAfterPartialDeleteCrashKeepsConsistentState(t *testing.T) {
	const segSize = 150
	setup := func(dir string) *Log {
		l := open(t, dir, segSize)
		mustAppend(t, l, mkEntries(1, 60, 1))
		if err := l.Sync(); err != nil {
			t.Fatal(err)
		}
		return l
	}
	refDir := t.TempDir()
	l := setup(refDir)
	before := snapDir(t, refDir, l)
	origLast := before.last
	si, _, ok := l.findRecord(12)
	if !ok {
		t.Fatal("findRecord(12) failed in setup")
	}
	if err := l.TruncateAfter(12); err != nil {
		t.Fatalf("TruncateAfter(12): %v", err)
	}
	l.Close()
	nums := segNums(before.files)
	if len(nums) < 3 || si >= len(nums)-1 {
		t.Fatalf("setup produced %d segments with si=%d; need later segments to delete", len(nums), si)
	}

	check := func(name string, files map[string][]byte) {
		t.Helper()
		dir := materialize(t, files)
		l2, err := Open(dir, Options{SegmentSize: segSize})
		if err != nil {
			t.Fatalf("%s: Open: %v", name, err)
		}
		defer l2.Close()
		last, _, ok := l2.Last()
		if !ok || last < 12 || last > origLast {
			t.Fatalf("%s: Last = %d,%v; want within [12, %d]", name, last, ok, origLast)
		}
		checkContiguous(t, l2, name, last)
	}

	// Crash after deleting each suffix of the segments AFTER the one holding
	// index 12, before that segment is cut.
	for k := len(nums) - 1; k >= si+1; k-- {
		files := cloneFiles(before.files)
		for _, num := range nums[k:] {
			delete(files, fmt.Sprintf("%06d.seg", num))
		}
		check(fmt.Sprintf("tail-deleted-from-%d", nums[k]), files)
	}
}
