package fileutil

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
)

// requireNonRoot skips permission-based tests when running as root (chmod
// cannot restrict root) — the assertions would silently pass for the wrong
// reason.
func requireNonRoot(t *testing.T) {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("permission tests are meaningless as root")
	}
}

// TestAtomicWriteStreamRealCrashPoint replaces the tautological crash-point
// test (ISSUE-33a): it CALLS AtomicWriteStream and fails inside fn, which is
// the observable state of a crash before rename — target absent, no tmp left.
func TestAtomicWriteStreamRealCrashPoint(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state")
	boom := errors.New("crash before rename")
	err := AtomicWriteStream(path, func(w io.Writer) error {
		if _, err := w.Write([]byte("half-written")); err != nil {
			return err
		}
		return boom // simulate dying with the tmp file present, pre-rename
	})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want boom", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("target exists after pre-rename failure: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("tmp residue: %v", entryNames(entries))
	}
}

// TestAtomicWriteStreamRenameFailure pins the Rename failure path (ISSUE-33b):
// a non-empty directory at the target makes os.Rename fail; the old content
// (the directory) must survive and no tmp may remain.
func TestAtomicWriteStreamRenameFailure(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "target")
	if err := os.Mkdir(path, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(path, "occupant"), []byte("keep"), 0o644); err != nil {
		t.Fatal(err)
	}
	err := AtomicWrite(path, []byte("new"))
	if err == nil {
		t.Fatal("AtomicWrite over a non-empty directory succeeded")
	}
	// The directory and its content are untouched.
	got, rerr := os.ReadFile(filepath.Join(path, "occupant"))
	if rerr != nil || string(got) != "keep" {
		t.Fatalf("occupant = %q, %v; want keep", got, rerr)
	}
	entries, rerr := os.ReadDir(dir)
	if rerr != nil {
		t.Fatal(rerr)
	}
	if len(entries) != 1 || entries[0].Name() != "target" {
		t.Fatalf("unexpected files: %v", entryNames(entries))
	}
}

// TestAtomicWriteStreamSyncDirFailure pins the post-rename SyncDir failure
// path (ISSUE-33c, ISSUE-31 semantics): chmod the dir to 0o333 inside fn —
// rename still succeeds (needs w+x) but SyncDir's read-only Open fails.
// The call MUST return an error, and the target ALREADY holds the new
// content (documented stage semantics, not "old content preserved").
// This also kills the "remove SyncDir" mutation: without the SyncDir call
// the function would return nil.
func TestAtomicWriteStreamSyncDirFailure(t *testing.T) {
	requireNonRoot(t)
	base := t.TempDir()
	dir := filepath.Join(base, "d")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })
	path := filepath.Join(dir, "state")
	if err := os.WriteFile(path, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	err := AtomicWriteStream(path, func(w io.Writer) error {
		if _, err := w.Write([]byte("new")); err != nil {
			return err
		}
		// w+x kept: CreateTemp/Rename still work; r dropped: SyncDir fails.
		return os.Chmod(dir, 0o333)
	})
	if err == nil {
		t.Fatal("AtomicWriteStream succeeded despite SyncDir failure (SyncDir call missing?)")
	}
	if !errors.Is(err, os.ErrPermission) {
		t.Fatalf("err = %v, want permission error from SyncDir", err)
	}
	if cerr := os.Chmod(dir, 0o755); cerr != nil {
		t.Fatal(cerr)
	}
	got, rerr := os.ReadFile(path)
	if rerr != nil || string(got) != "new" {
		t.Fatalf("target = %q, %v; want new (rename already happened, ISSUE-31)", got, rerr)
	}
	entries, rerr := os.ReadDir(dir)
	if rerr != nil {
		t.Fatal(rerr)
	}
	if len(entries) != 1 || entries[0].Name() != "state" {
		t.Fatalf("unexpected files: %v", entryNames(entries))
	}
}

// TestSyncDirOpenFailure covers SyncDir's open-error branch (ISSUE-33).
func TestSyncDirOpenFailure(t *testing.T) {
	requireNonRoot(t)
	base := t.TempDir()
	dir := filepath.Join(base, "locked")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })
	if err := os.Chmod(dir, 0o000); err != nil {
		t.Fatal(err)
	}
	if err := SyncDir(dir); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("SyncDir err = %v, want permission error", err)
	}
}

// TestExistsPermissionError covers Exists' non-ErrNotExist branch (ISSUE-36).
func TestExistsPermissionError(t *testing.T) {
	requireNonRoot(t)
	base := t.TempDir()
	dir := filepath.Join(base, "locked")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })
	if err := os.Chmod(dir, 0o000); err != nil {
		t.Fatal(err)
	}
	ok, err := Exists(filepath.Join(dir, "child"))
	if err == nil {
		t.Skip("filesystem allows stat through a 000 dir (unexpected on this platform)")
	}
	if ok {
		t.Fatal("Exists reported true on a permission error")
	}
	if !errors.Is(err, os.ErrPermission) {
		t.Fatalf("Exists err = %v, want permission error", err)
	}
}
