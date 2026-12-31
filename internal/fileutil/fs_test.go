package fileutil

import (
	"os"
	"path/filepath"
	"testing"
)

func TestExists(t *testing.T) {
	dir := t.TempDir()
	ok, err := Exists(dir)
	if err != nil || !ok {
		t.Fatalf("Exists(dir) = %v, %v; want true, nil", ok, err)
	}
	ok, err = Exists(filepath.Join(dir, "missing"))
	if err != nil || ok {
		t.Fatalf("Exists(missing) = %v, %v; want false, nil", ok, err)
	}
}

func TestMkdirAll(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "a", "b", "c")
	if err := MkdirAll(dir); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	fi, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !fi.IsDir() {
		t.Fatalf("%s is not a dir", dir)
	}
	// A second call on an existing tree must be a no-op.
	if err := MkdirAll(dir); err != nil {
		t.Fatalf("MkdirAll second call: %v", err)
	}
}

func TestTruncate(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "f")
	if err := os.WriteFile(path, []byte("0123456789"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := Truncate(path, 5); err != nil {
		t.Fatalf("Truncate: %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "01234" {
		t.Fatalf("content = %q, want 01234", got)
	}
	// Truncating to the current size is a no-op.
	if err := Truncate(path, 5); err != nil {
		t.Fatalf("Truncate same size: %v", err)
	}
	// Extending is refused.
	if err := Truncate(path, 6); err == nil {
		t.Fatal("Truncate to a larger size succeeded, want error")
	}
	// Negative size is refused.
	if err := Truncate(path, -1); err == nil {
		t.Fatal("Truncate to a negative size succeeded, want error")
	}
}

func TestSyncDir(t *testing.T) {
	if err := SyncDir(t.TempDir()); err != nil {
		t.Fatalf("SyncDir: %v", err)
	}
}

func TestTempFile(t *testing.T) {
	dir := t.TempDir()
	f, name, err := TempFile(dir, "x-*")
	if err != nil {
		t.Fatalf("TempFile: %v", err)
	}
	defer f.Close()
	if _, err := os.Stat(name); err != nil {
		t.Fatalf("stat temp file: %v", err)
	}
	if filepath.Dir(name) != dir {
		t.Fatalf("temp file dir = %s, want %s", filepath.Dir(name), dir)
	}
}
