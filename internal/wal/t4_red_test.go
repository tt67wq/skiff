package wal

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/tt67wq/skiff/internal/codec"
	"github.com/tt67wq/skiff/internal/storage"
)

// TestTruncateRewriteTornPayloadKeepsPrefix is the ISSUE-17 (P0) red test.
//
// TruncateAfter that cuts inside a record must be crash consistent: after any
// single torn write (including "only the new payload region reached the disk
// while the old frame header survived"), reopening must yield either the
// complete old record or the complete new record. The already-synced prefix
// <= last must never disappear.
//
// The crash states are simulated the same way the existing torn-tail tests do
// it: capture the pre-truncate disk image, run the operation to learn the
// bytes it writes, then re-create the image with only part of the new write
// applied and reopen. The final file size is unknown a priori (the fix may
// append the shortened record instead of rewriting in place), so both the
// old and the new file length are exercised for every torn cut.
func TestTruncateRewriteTornPayloadKeepsPrefix(t *testing.T) {
	setup := func(dir string) *Log {
		l := open(t, dir, 0)
		es := mkEntries(1, 10, 1)
		for i := range es {
			es[i].Data = bytes.Repeat([]byte{byte('a' + i)}, 40)
		}
		mustAppend(t, l, es)
		if err := l.Sync(); err != nil {
			t.Fatal(err)
		}
		return l
	}

	// Learn the byte-level delta TruncateAfter(5) produces on segment 1.
	refDir := t.TempDir()
	l := setup(refDir)
	segPath := filepath.Join(refDir, "000001.seg")
	before, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.TruncateAfter(5); err != nil {
		t.Fatalf("TruncateAfter(5): %v", err)
	}
	l.Close()
	after, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatal(err)
	}
	lo, hi := -1, -1
	n := len(before)
	if len(after) < n {
		n = len(after)
	}
	for i := 0; i < n; i++ {
		if after[i] != before[i] {
			if lo < 0 {
				lo = i
			}
			hi = i
		}
	}
	if len(after) > len(before) {
		// The fix may append the shortened record past the old end.
		if lo < 0 {
			lo = len(before)
		}
		hi = len(after) - 1
	}
	if lo < segmentHeaderSize {
		t.Fatalf("no record rewrite detected (lo=%d hi=%d)", lo, hi)
	}
	t.Logf("rewrite delta: changed bytes [%d,%d], size %d -> %d", lo, hi, len(before), len(after))

	// check reopens a crash image and asserts the synced prefix survived and
	// the log is exactly the old record (1..10) or the new record (1..5).
	check := func(name string, img []byte) {
		t.Helper()
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "000001.seg"), img, 0o644); err != nil {
			t.Fatal(err)
		}
		l2, err := Open(dir, Options{})
		if err != nil {
			t.Fatalf("%s: Open after torn rewrite: %v", name, err)
		}
		defer l2.Close()
		last, _, ok := l2.Last()
		if !ok || last < 5 {
			t.Fatalf("%s: Last=(%d,_,%v); the synced prefix 1..5 was lost", name, last, ok)
		}
		wantN := 10
		if last == 5 {
			wantN = 5
		} else if last != 10 {
			t.Fatalf("%s: Last=%d; want 5 (new record) or 10 (old record)", name, last)
		}
		es, err := l2.Read(1, 10)
		if err != nil || len(es) != wantN {
			t.Fatalf("%s: Read(1,10) = %d entries, %v; want %d (old or new record intact)", name, len(es), err, wantN)
		}
		for i, e := range es {
			if e.Index != uint64(i+1) || e.Term != 1 {
				t.Fatalf("%s: entry %d = %+v", name, i, e)
			}
		}
	}

	// Torn cut sweep at the old file length: bytes [lo, cut) of the new
	// write persisted, everything else in its pre-truncate state, the file
	// never resized (the Truncate step never ran).
	oldHi := hi
	if oldHi >= len(before) {
		oldHi = len(before) - 1
	}
	for cut := lo; cut <= oldHi+1; cut++ {
		torn := make([]byte, len(before))
		copy(torn, before)
		copy(torn[lo:cut], after[lo:cut])
		check(fmt.Sprintf("cut=%d/oldlen", cut), torn)
	}
	// Torn cuts of an appended record: the file grew to its final length
	// but only bytes [lo, cut) of the appended region reached the disk;
	// the rest is zero fill (fresh blocks).
	if len(after) > len(before) {
		for cut := lo; cut <= hi+1; cut++ {
			torn := make([]byte, len(after))
			copy(torn, before)
			copy(torn[lo:cut], after[lo:cut])
			check(fmt.Sprintf("cut=%d/applen", cut), torn)
		}
	}
	// Same sweep at the final file length (the resize happened, the data
	// write tore). Only meaningful when the file actually shrank.
	if len(after) < len(before) {
		for cut := lo; cut <= hi+1; cut++ {
			torn := make([]byte, len(after))
			copy(torn, after)
			copy(torn[cut:], before[cut:len(after)])
			check(fmt.Sprintf("cut=%d/newlen", cut), torn)
		}
	}
	// The T-1 probe shape: only the payload region of the rewritten frame
	// reached the disk, the old frame header survived. With the in-place
	// rewrite the changed span starts inside the old frame header, so the
	// bytes from oldHeaderEnd on are exactly the destructive payload-only
	// case; with an append-only fix this state is a prefix of the torn
	// sweep above and stays harmless.
	hdrEnd := segmentHeaderSize + codec.FrameHeaderSize
	if hi+1 > hdrEnd && lo < hdrEnd {
		torn := make([]byte, len(before))
		copy(torn, before)
		copy(torn[hdrEnd:hi+1], after[hdrEnd:hi+1])
		check("payload-only", torn)
	}
}

// TestCompactBeforeKeepsPosMarkerAcrossRestart is the ISSUE-18 (P1) red test.
//
// CompactBefore may delete whole segments whose lastIndex < boundary,
// including the segment holding the Reset position marker. After a restart
// Term(posIndex) must still return posTerm and Last() must keep its
// hasPosition semantics (docs/L1.md §10 adjustment 1).
func TestCompactBeforeKeepsPosMarkerAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	const segSize = 150
	l := open(t, dir, segSize)
	if err := l.Reset(100, 5); err != nil {
		t.Fatal(err)
	}
	mustAppend(t, l, mkEntries(101, 20, 5))
	if err := l.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := l.CompactBefore(118); err != nil {
		t.Fatalf("CompactBefore(118): %v", err)
	}
	if tm, err := l.Term(100); err != nil || tm != 5 {
		t.Fatalf("Term(100) before restart = %d, %v; want 5, nil", tm, err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	l = open(t, dir, segSize)
	defer l.Close()
	if tm, err := l.Term(100); err != nil || tm != 5 {
		t.Fatalf("Term(100) after restart = %d, %v; want 5, nil", tm, err)
	}
	last, _, ok := l.Last()
	if !ok || last != 120 {
		t.Fatalf("Last after restart = %d, %v; want 120, true", last, ok)
	}
}

// TestTruncateAfterPosMarkerCompacted is the ISSUE-2 (P1) red test.
//
// Reset(x,t) -> Append -> Sync -> CompactBefore(b) -> TruncateAfter(x) is a
// legal follower-conflict sequence and must succeed without panicking:
// Last()=(x,t,true), FirstIndex()=x+1, Term(x)=t. The marker may have been
// compacted away from disk; the log must still be able to fall back to the
// snapshot point, in memory and across a restart.
func TestTruncateAfterPosMarkerCompacted(t *testing.T) {
	dir := t.TempDir()
	const segSize = 1 << 12
	l := open(t, dir, segSize)
	if err := l.Reset(5, 2); err != nil {
		t.Fatal(err)
	}
	for i := uint64(6); i <= 20; i++ {
		mustAppend(t, l, []storage.Entry{{Index: i, Term: 2}})
	}
	if err := l.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := l.CompactBefore(18); err != nil {
		t.Fatalf("CompactBefore(18): %v", err)
	}
	if err := l.TruncateAfter(5); err != nil {
		t.Fatalf("TruncateAfter(5): %v", err)
	}
	last, term, ok := l.Last()
	if !ok || last != 5 || term != 2 {
		t.Fatalf("Last = %d, %d, %v; want 5, 2, true", last, term, ok)
	}
	if l.FirstIndex() != 6 {
		t.Fatalf("FirstIndex = %d, want 6", l.FirstIndex())
	}
	if tm, err := l.Term(5); err != nil || tm != 2 {
		t.Fatalf("Term(5) = %d, %v; want 2, nil", tm, err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}

	l = open(t, dir, segSize)
	defer l.Close()
	last, term, ok = l.Last()
	if !ok || last != 5 || term != 2 {
		t.Fatalf("Last after restart = %d, %d, %v; want 5, 2, true", last, term, ok)
	}
	if l.FirstIndex() != 6 {
		t.Fatalf("FirstIndex after restart = %d, want 6", l.FirstIndex())
	}
	if tm, err := l.Term(5); err != nil || tm != 2 {
		t.Fatalf("Term(5) after restart = %d, %v; want 2, nil", tm, err)
	}
	// The log stays usable after falling back to the snapshot point.
	mustAppend(t, l, mkEntries(6, 3, 3))
	if _, err := l.Term(5); err != nil {
		t.Fatalf("Term(5) after new appends: %v", err)
	}
	if es, err := l.Read(6, 8); err != nil || len(es) != 3 {
		t.Fatalf("Read(6,8) = %d, %v", len(es), err)
	}
	// And a read below the snapshot point is still compacted away.
	if _, err := l.Read(1, 4); !errors.Is(err, storage.ErrCompacted) {
		t.Fatalf("Read(1,4) err = %v, want ErrCompacted", err)
	}
}
