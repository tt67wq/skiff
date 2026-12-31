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

	// Randomized property sweep: >=2000 combinations of batch shape x budget.
	for iter := 0; iter < 2200; iter++ {
		n := 1 + rng.Intn(300)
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
			check(segSize, es)
			check(segSize-1, es) // one byte less: must cut earlier
			check(segSize+1, es)
		}
		// Whole batch fits with a generous budget.
		check(DefaultSegmentSize, es)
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
	if cases < 2000 {
		t.Fatalf("only %d cases, want >= 2000", cases)
	}
}
