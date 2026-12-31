package wal

import (
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/tt67wq/skiff/internal/storage"
)

// TestWalVersionErrorIsStorageErrVersion pins T-26: the WAL version error
// wraps storage.ErrVersion (errors.Is) while keeping the historical
// "unsupported format version" substring (t6_boundaries_test.go).
func TestWalVersionErrorIsStorageErrVersion(t *testing.T) {
	dir := t.TempDir()
	l := open(t, dir, 0)
	mustAppend(t, l, mkEntries(1, 3, 1))
	if err := l.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	seg := filepath.Join(dir, "000001.seg")
	data, err := os.ReadFile(seg)
	if err != nil {
		t.Fatal(err)
	}
	binary.BigEndian.PutUint32(data[8:12], 2)
	if err := os.WriteFile(seg, data, 0o644); err != nil {
		t.Fatal(err)
	}
	_, err = Open(dir, Options{})
	if !errors.Is(err, storage.ErrVersion) {
		t.Fatalf("Open err = %v, want errors.Is(err, storage.ErrVersion)", err)
	}
	if !strings.Contains(err.Error(), "unsupported format version") {
		t.Fatalf("err text %q lost the historical substring", err.Error())
	}
}
