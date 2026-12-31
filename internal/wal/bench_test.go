package wal

import (
	"fmt"
	"testing"

	"github.com/tt67wq/skiff/internal/storage"
)

func BenchmarkAppendSyncSingle(b *testing.B) {
	dir := b.TempDir()
	l, err := Open(dir, Options{})
	if err != nil {
		b.Fatal(err)
	}
	defer l.Close()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		e := storage.Entry{Index: uint64(i + 1), Term: 1, Data: []byte("bench-payload-0000000000")}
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
	batch := make([]storage.Entry, 100)
	idx := uint64(0)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := range batch {
			idx++
			batch[j] = storage.Entry{Index: idx, Term: 1, Data: []byte(fmt.Sprintf("bench-payload-%010d", idx))}
		}
		if err := l.Append(batch); err != nil {
			b.Fatal(err)
		}
		if err := l.Sync(); err != nil {
			b.Fatal(err)
		}
	}
}
