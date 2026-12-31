package memstore

import (
	"testing"

	"github.com/tt67wq/skiff/internal/storage"
)

// TestMemLogRejectsOpsAfterClose pins ISSUE-40: the in-memory LogStore must
// share the closed contract of the real wal (ISSUE-19 / L1 §15 T-7): Close is
// idempotent, every operation afterwards fails, and the signatures without an
// error return report the zero position instead of stale state.
func TestMemLogRejectsOpsAfterClose(t *testing.T) {
	l := NewLog()
	var entries []storage.Entry
	for i := uint64(1); i <= 5; i++ {
		entries = append(entries, storage.Entry{Index: i, Term: 1, Data: []byte{byte(i)}})
	}
	if err := l.Append(entries); err != nil {
		t.Fatal(err)
	}
	if err := l.Sync(); err != nil {
		t.Fatal(err)
	}
	// Control: before Close the position must be trustworthy, so a failure
	// below cannot be blamed on a broken setup.
	if last, term, ok := l.Last(); last != 5 || term != 1 || !ok {
		t.Fatalf("Last before Close = %d,%d,%v, want 5,1,true", last, term, ok)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	// Close is idempotent.
	if err := l.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	if err := l.Append([]storage.Entry{{Index: 6, Term: 2}}); err == nil {
		t.Fatal("Append after Close succeeded")
	}
	if err := l.Sync(); err == nil {
		t.Fatal("Sync after Close succeeded")
	}
	if _, err := l.Read(1, 2); err == nil {
		t.Fatal("Read after Close succeeded")
	}
	if _, err := l.Term(1); err == nil {
		t.Fatal("Term after Close succeeded")
	}
	if err := l.TruncateAfter(3); err == nil {
		t.Fatal("TruncateAfter after Close succeeded")
	}
	if err := l.CompactBefore(3); err == nil {
		t.Fatal("CompactBefore after Close succeeded")
	}
	if err := l.Reset(1, 1); err == nil {
		t.Fatal("Reset after Close succeeded")
	}
	// Signatures without an error return must report the zero position.
	if fi := l.FirstIndex(); fi != 0 {
		t.Fatalf("FirstIndex after Close = %d, want 0", fi)
	}
	if last, term, ok := l.Last(); last != 0 || term != 0 || ok {
		t.Fatalf("Last after Close = %d,%d,%v, want 0,0,false", last, term, ok)
	}
}
