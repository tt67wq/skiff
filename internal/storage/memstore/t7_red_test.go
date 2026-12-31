package memstore

import (
	"testing"

	"github.com/tt67wq/skiff/internal/storage"
)

// TestMemSnapshotSaveRejectsZeroIndex pins ISSUE-7: memstore must enforce the
// same Index > 0 precondition as the on-disk snapshot store.
func TestMemSnapshotSaveRejectsZeroIndex(t *testing.T) {
	s := NewSnapshot()
	if err := s.Save(storage.SnapshotMeta{Index: 0, Term: 1}, nil); err == nil {
		t.Fatal("Save with index 0 succeeded")
	}
	if _, _, ok, err := s.Open(); err != nil || ok {
		t.Fatalf("Open after rejected Save = %v, %v; want ok=false", ok, err)
	}
	// A valid save still works afterwards.
	if err := s.Save(storage.SnapshotMeta{Index: 5, Term: 1}, nil); err != nil {
		t.Fatalf("valid Save: %v", err)
	}
}
