package snapshot

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/tt67wq/skiff/internal/codec"
	"github.com/tt67wq/skiff/internal/storage"
)

// TestSnapshotVersionHeader pins T-26: the meta frame payload starts with
// uvarint FormatVersion.
func TestSnapshotVersionHeader(t *testing.T) {
	dir := t.TempDir()
	s, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	save(t, s, 10, 3, "state-at-10")
	buf, err := os.ReadFile(filepath.Join(dir, "0000000000000010.snap"))
	if err != nil {
		t.Fatal(err)
	}
	n, serr := codec.ScanFrame(buf)
	if serr != nil {
		t.Fatalf("ScanFrame: %v", serr)
	}
	v, vn := binary.Uvarint(buf[codec.FrameHeaderSize:n])
	if vn <= 0 {
		t.Fatal("meta payload does not start with a uvarint version")
	}
	if v != FormatVersion {
		t.Fatalf("meta version = %d, want FormatVersion=%d", v, FormatVersion)
	}
}

// TestSnapshotVersionMismatch pins T-26: a version-2 snapshot is NOT a bad
// file — List must surface storage.ErrVersion instead of skipping it (which
// would silently fall back to the older snapshot); Open inherits the error.
func TestSnapshotVersionMismatch(t *testing.T) {
	dir := t.TempDir()
	s, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	save(t, s, 10, 3, "good-old")

	// Hand-craft a structurally valid version-2 snapshot at index 20.
	var e codec.Encoder
	e.U64(2) // future version
	e.U64(20)
	e.U64(4)
	e.PutBytes([]byte("cfg"))
	var buf bytes.Buffer
	if err := codec.WriteFrame(&buf, e.Bytes()); err != nil {
		t.Fatal(err)
	}
	buf.WriteString("future-state")
	if err := os.WriteFile(filepath.Join(dir, "0000000000000020.snap"), buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}

	if _, err := s.List(); !errors.Is(err, storage.ErrVersion) {
		t.Fatalf("List err = %v, want storage.ErrVersion (must not skip)", err)
	}
	_, _, ok, err := s.Open()
	if ok {
		t.Fatal("Open ok=true despite version mismatch")
	}
	if !errors.Is(err, storage.ErrVersion) {
		t.Fatalf("Open err = %v, want storage.ErrVersion", err)
	}

	// Control: other bad files are still skipped (ISSUE-23 unchanged) —
	// removing the version-2 file restores the good snapshot.
	if err := os.Remove(filepath.Join(dir, "0000000000000020.snap")); err != nil {
		t.Fatal(err)
	}
	meta, r, ok, err := s.Open()
	if err != nil || !ok || meta.Index != 10 {
		t.Fatalf("Open after removal = %+v, %v, %v", meta, ok, err)
	}
	data, _ := io.ReadAll(r)
	r.Close()
	if string(data) != "good-old" {
		t.Fatalf("data = %q", data)
	}
}
