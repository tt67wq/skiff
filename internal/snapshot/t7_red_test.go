package snapshot

import (
	"os"
	"path/filepath"
	"testing"
)

// TestSnapshotListRejectsNameMismatch pins ISSUE-23: a file whose name index
// disagrees with the embedded meta.Index must be treated as a bad file
// (skipped by List, consistent with the corrupt-frame policy), so Open cannot
// be steered to a nonexistent path and KeepOnly cannot delete the survivor.
func TestSnapshotListRejectsNameMismatch(t *testing.T) {
	dir := t.TempDir()
	s, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	save(t, s, 10, 1, "good")
	save(t, s, 20, 2, "renamed")
	// Simulate a misnamed file: name says 300, embedded meta says 20.
	if err := os.Rename(filepath.Join(dir, "0000000000000020.snap"),
		filepath.Join(dir, "0000000000000300.snap")); err != nil {
		t.Fatal(err)
	}

	metas, err := s.List()
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(metas) != 1 || metas[0].Index != 10 {
		t.Fatalf("List = %+v; want only the consistent snapshot 10", metas)
	}
	meta, r, ok, err := s.Open()
	if err != nil || !ok || meta.Index != 10 {
		t.Fatalf("Open = %+v, %v, %v; want snapshot 10", meta, ok, err)
	}
	r.Close()
	// KeepOnly(10) must keep the good file; the mismatched one is deletable.
	if err := s.KeepOnly(10); err != nil {
		t.Fatalf("KeepOnly: %v", err)
	}
	metas, err = s.List()
	if err != nil || len(metas) != 1 || metas[0].Index != 10 {
		t.Fatalf("List after KeepOnly = %+v, %v", metas, err)
	}
}
