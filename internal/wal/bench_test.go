package wal

import (
	"fmt"
	"testing"

	"github.com/tt67wq/skiff/internal/storage"
)

// benchPayloads pre-generates n entries so payload construction (fmt.Sprintf)
// stays out of the timed loop (ISSUE-16). The index range advances across
// iterations via offset.
func benchPayloads(n int) [][]byte {
	out := make([][]byte, n)
	for i := range out {
		out[i] = []byte(fmt.Sprintf("bench-payload-%010d", i))
	}
	return out
}

func BenchmarkAppendSyncSingle(b *testing.B) {
	dir := b.TempDir()
	l, err := Open(dir, Options{})
	if err != nil {
		b.Fatal(err)
	}
	defer l.Close()
	payload := []byte("bench-payload-0000000000")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		e := storage.Entry{Index: uint64(i + 1), Term: 1, Data: payload}
		if err := l.Append([]storage.Entry{e}); err != nil {
			b.Fatal(err)
		}
		if err := l.Sync(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAppendSyncBatch100(b *testing.B) {
	dir := b.TempDir()
	l, err := Open(dir, Options{})
	if err != nil {
		b.Fatal(err)
	}
	defer l.Close()
	payloads := benchPayloads(100)
	batch := make([]storage.Entry, 100)
	idx := uint64(0)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := range batch {
			idx++
			batch[j] = storage.Entry{Index: idx, Term: 1, Data: payloads[j]}
		}
		if err := l.Append(batch); err != nil {
			b.Fatal(err)
		}
		if err := l.Sync(); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkAppendNoSyncSingle is the no-fsync control (ISSUE-16): it isolates
// encode+write cost so "fsync dominates" is measured, not inferred.
func BenchmarkAppendNoSyncSingle(b *testing.B) {
	dir := b.TempDir()
	l, err := Open(dir, Options{})
	if err != nil {
		b.Fatal(err)
	}
	defer l.Close()
	payload := []byte("bench-payload-0000000000")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		e := storage.Entry{Index: uint64(i + 1), Term: 1, Data: payload}
		if err := l.Append([]storage.Entry{e}); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	if err := l.Sync(); err != nil {
		b.Fatal(err)
	}
}

// BenchmarkAppendNoSyncBatch100 is the batched no-fsync control.
func BenchmarkAppendNoSyncBatch100(b *testing.B) {
	dir := b.TempDir()
	l, err := Open(dir, Options{})
	if err != nil {
		b.Fatal(err)
	}
	defer l.Close()
	payloads := benchPayloads(100)
	batch := make([]storage.Entry, 100)
	idx := uint64(0)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := range batch {
			idx++
			batch[j] = storage.Entry{Index: idx, Term: 1, Data: payloads[j]}
		}
		if err := l.Append(batch); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	if err := l.Sync(); err != nil {
		b.Fatal(err)
	}
}

// BenchmarkChunkSize20000 measures chunkSize on a 20000-entry batch with an
// empty default-size segment (ISSUE-39: O(n^2) budget recomputation).
func BenchmarkChunkSize20000(b *testing.B) {
	l := &Log{segmentSize: DefaultSegmentSize}
	entries := make([]storage.Entry, 20000)
	for i := range entries {
		entries[i] = storage.Entry{Index: uint64(i + 1), Term: 1, Data: []byte("bench-payload-0000000000")}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if n := l.chunkSize(entries); n != len(entries) {
			b.Fatalf("chunkSize = %d, want %d", n, len(entries))
		}
	}
}
