package fileutil

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestAtomicReplacePreservesMode pins ISSUE-32: replacing a 0644 file must not
// silently drop it to CreateTemp's 0600.
func TestAtomicReplacePreservesMode(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state")
	if err := os.WriteFile(path, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, 0o644); err != nil { // defeat umask
		t.Fatal(err)
	}
	if err := AtomicWrite(path, []byte("new")); err != nil {
		t.Fatalf("AtomicWrite: %v", err)
	}
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode().Perm() != 0o644 {
		t.Fatalf("mode after replace = %o, want 0644", fi.Mode().Perm())
	}
	// A brand-new file gets 0644 too (uniform policy).
	p2 := filepath.Join(dir, "fresh")
	if err := AtomicWrite(p2, []byte("x")); err != nil {
		t.Fatal(err)
	}
	fi2, err := os.Stat(p2)
	if err != nil {
		t.Fatal(err)
	}
	if fi2.Mode().Perm() != 0o644 {
		t.Fatalf("new file mode = %o, want 0644", fi2.Mode().Perm())
	}
}

// TestAtomicWriteStreamPanicCleansTemp pins ISSUE-34-1: a panicking fn must
// not leave a .tmp- file behind (the defer cleanup is unconditional).
func TestAtomicWriteStreamPanicCleansTemp(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state")
	func() {
		defer func() {
			if r := recover(); r == nil {
				t.Error("fn did not panic")
			}
		}()
		_ = AtomicWriteStream(path, func(w io.Writer) error {
			_, _ = w.Write([]byte("partial"))
			panic("boom")
		})
	}()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if strings.Contains(e.Name(), ".tmp-") {
			t.Fatalf("tmp residue after panic: %v", entryNames(entries))
		}
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("target exists after panicking write: %v", err)
	}
}

// TestMkdirAllRejectsRegularFile pins ISSUE-34-2: MkdirAll on a path that is
// a regular file must error (Exists itself keeps pure existence semantics).
func TestMkdirAllRejectsRegularFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "plain")
	if err := os.WriteFile(path, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := MkdirAll(path); err == nil {
		t.Fatal("MkdirAll on a regular file succeeded")
	}
	// A child under the regular file must also fail.
	if err := MkdirAll(filepath.Join(path, "child")); err == nil {
		t.Fatal("MkdirAll under a regular file succeeded")
	}
}
