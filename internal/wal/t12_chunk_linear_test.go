package wal

import (
	"math/rand"
	"testing"

	"github.com/tt67wq/skiff/internal/codec"
	"github.com/tt67wq/skiff/internal/storage"
)

// chunkSizeReference is the pre-ISSUE-39 O(n^2) algorithm, kept ONLY as the
// equivalence oracle: for every candidate cut i it re-sums entries[0..i].
// The production implementation must return identical values for any input.
func chunkSizeReference(segmentSize int64, entries []storage.Entry) int {
	budget := segmentSize - segmentHeaderSize - codec.FrameHeaderSize
	if budget <= 0 {
		budget = 1 << 20
	}
	for i := range entries {
		used := int64(1 + uvarintLen(uint64(i+1)))
		for j := 0; j <= i; j++ {
			e := entries[j]
			used += int64(uvarintLen(e.Index) + uvarintLen(e.Term) +
				uvarintLen(uint64(e.Type)) + uvarintLen(uint64(len(e.Data))) + len(e.Data))
		}
		if i > 0 && used > budget {
			return i
		}
	}
	return len(entries)
}

// TestChunkBudgetEquivalence property-tests the O(n) chunkSize against the
// O(n^2) reference on an empty log (no segments -> budget derived purely from
// segmentSize), with deterministic seeds. Coverage includes the count
// uvarint boundaries 127/128 and 16383/16384 and single-oversized entries.
func TestChunkBudgetEquivalence(t *testing.T) {
	rng := rand.New(rand.NewSource(39))
	cases := 0
	check := func(segSize int64, es []storage.Entry) {
		t.Helper()
		l := &Log{segmentSize: segSize}
		got := l.chunkSize(es)
		want := chunkSizeReference(segSize, es)
		cases++
		if got != want {
			t.Fatalf("case %d: segSize=%d n=%d chunkSize=%d, reference=%d", cases, segSize, len(es), got, want)
		}
		if got < 1 {
			t.Fatalf("case %d: chunkSize=%d < 1", cases, got)
		}
	}

	// Randomized property sweep (T-20 P3-1: 400 rounds x n<=150 keeps the
	// oracle's O(n^2) cost bounded; shapes unchanged).
	for iter := 0; iter < 400; iter++ {
		n := 1 + rng.Intn(150)
		// Mix data sizes: tiny, medium, occasionally huge (single > budget).
		es := make([]storage.Entry, n)
		idx := uint64(rng.Intn(1 << 20))
		for i := range es {
			idx++
			var data []byte
			switch rng.Intn(4) {
			case 0:
				data = nil
			case 1:
				data = make([]byte, rng.Intn(8))
			case 2:
				data = make([]byte, rng.Intn(200))
			case 3:
				data = make([]byte, 500+rng.Intn(5000))
			}
			es[i] = storage.Entry{Index: idx, Term: uint64(rng.Intn(1 << 20)), Type: storage.EntryType(rng.Intn(3)), Data: data}
		}
		segSize := int64(24 + rng.Intn(20000))
		check(segSize, es)
	}

	// Count-uvarint boundary sweeps: batches straddling 127/128 and
	// 16383/16384 entries with budgets that cut near the boundary.
	// T-20 P3-1: all n x cut x exact±1 combinations are kept, but each is
	// compared against an INCREMENTAL reference (same recurrence as the
	// old oracle, O(n) per case). The literal O(n^2) oracle above still
	// cross-checks the randomized sweep, so any drift between the two
	// reference forms is caught there.
	refIncremental := func(segSize int64, es []storage.Entry) int {
		budget := segSize - segmentHeaderSize - codec.FrameHeaderSize
		if budget <= 0 {
			budget = 1 << 20
		}
		var entrySum int64
		for i, e := range es {
			entrySum += int64(uvarintLen(e.Index) + uvarintLen(e.Term) +
				uvarintLen(uint64(e.Type)) + uvarintLen(uint64(len(e.Data))) + len(e.Data))
			used := int64(1+uvarintLen(uint64(i+1))) + entrySum
			if i > 0 && used > budget {
				return i
			}
		}
		return len(es)
	}
	checkFast := func(segSize int64, es []storage.Entry) {
		t.Helper()
		l := &Log{segmentSize: segSize}
		got := l.chunkSize(es)
		want := refIncremental(segSize, es)
		cases++
		if got != want {
			t.Fatalf("case %d: segSize=%d n=%d chunkSize=%d, reference=%d", cases, segSize, len(es), got, want)
		}
		if got < 1 {
			t.Fatalf("case %d: chunkSize=%d < 1", cases, got)
		}
	}
	for _, n := range []int{126, 127, 128, 129, 130, 16382, 16383, 16384, 16385, 16386} {
		es := make([]storage.Entry, n)
		for i := range es {
			es[i] = storage.Entry{Index: uint64(i + 1), Term: 1, Data: []byte{0}}
		}
		// per-entry encoded size = 4 uvarints + 1 data byte; compute exactly.
		per := int64(uvarintLen(1) + uvarintLen(1) + uvarintLen(0) + uvarintLen(1) + 1)
		for _, cut := range []int{125, 126, 127, 128, 129, 16381, 16382, 16383, 16384} {
			if cut > n {
				continue
			}
			// Budget that fits exactly `cut` entries (with the right count width).
			payload := int64(1+uvarintLen(uint64(cut))) + per*int64(cut)
			segSize := payload + segmentHeaderSize + codec.FrameHeaderSize
			checkFast(segSize, es)
			checkFast(segSize-1, es) // one byte less: must cut earlier
			checkFast(segSize+1, es)
		}
		// Whole batch fits with a generous budget.
		checkFast(DefaultSegmentSize, es)
	}

	// i==0 always returns >= 1 regardless of budget (single oversized entry).
	huge := []storage.Entry{{Index: 1, Term: 1, Data: make([]byte, 1<<16)}}
	for _, segSize := range []int64{24, 25, 100, 1000} {
		l := &Log{segmentSize: segSize}
		if got := l.chunkSize(huge); got != 1 {
			t.Fatalf("segSize=%d: chunkSize(single huge) = %d, want 1", segSize, got)
		}
		check(segSize, huge)
	}

	t.Logf("equivalence cases checked: %d", cases)
	if cases < 500 {
		t.Fatalf("only %d cases, want >= 500", cases)
	}
}

// TestChunkBudgetCountsUvarintExactCut is the deterministic sensitivity pin
// for ISSUE-22 (T-20 P3-2): at exactly 128 entries the count uvarint grows
// from 1 to 2 bytes. With budget = used(128) - 1 the real implementation must
// cut at 127; an implementation that charges a constant 2-byte header (the
// original ISSUE-22 bug, mutant A) computes used == budget at i=127, does not
// cut, and returns 128 — failing this test directly on the return value.
func TestChunkBudgetCountsUvarintExactCut(t *testing.T) {
	const n = 128
	es := make([]storage.Entry, n)
	var sum int64
	for i := range es {
		// Index 1..128: index 128 itself takes a 2-byte uvarint; sum exactly.
		es[i] = storage.Entry{Index: uint64(i + 1), Term: 1, Type: 0, Data: nil}
		e := es[i]
		sum += int64(uvarintLen(e.Index) + uvarintLen(e.Term) +
			uvarintLen(uint64(e.Type)) + uvarintLen(uint64(len(e.Data))) + len(e.Data))
	}
	// used(128) = 1 (record type) + 2 (count uvarint for 128) + sum.
	used128 := int64(1+uvarintLen(n)) + sum
	budget := used128 - 1
	segSize := budget + segmentHeaderSize + codec.FrameHeaderSize
	l := &Log{segmentSize: segSize}
	if got := l.chunkSize(es); got != n-1 {
		t.Fatalf("chunkSize = %d, want %d (budget %d = used(128)-1; header must charge uvarintLen(128)=2, not a constant)", got, n-1, budget)
	}
	// One byte more budget: all 128 fit.
	l2 := &Log{segmentSize: segSize + 1}
	if got := l2.chunkSize(es); got != n {
		t.Fatalf("chunkSize with +1 budget = %d, want %d", got, n)
	}
	// Cross-check both against the reference oracle.
	if want := chunkSizeReference(segSize, es); want != n-1 {
		t.Fatalf("reference at exact budget = %d, want %d", want, n-1)
	}
}
