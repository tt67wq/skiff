package meta

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/tt67wq/skiff/internal/codec"
	"github.com/tt67wq/skiff/internal/storage"
)

// TestMetaVersionHeader pins T-26: the state payload starts with
// uvarint FormatVersion, and the versioned layout round-trips.
func TestMetaVersionHeader(t *testing.T) {
	dir := t.TempDir()
	s, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	hs := storage.HardState{Term: 9, Vote: 2, Commit: 77}
	if err := s.Save(hs); err != nil {
		t.Fatal(err)
	}
	buf, err := os.ReadFile(filepath.Join(dir, "state"))
	if err != nil {
		t.Fatal(err)
	}
	n, serr := codec.ScanFrame(buf)
	if serr != nil || n != len(buf) {
		t.Fatalf("ScanFrame = %d, %v", n, serr)
	}
	v, vn := binary.Uvarint(buf[codec.FrameHeaderSize:n])
	if vn <= 0 {
		t.Fatal("payload does not start with a uvarint version")
	}
	if v != FormatVersion {
		t.Fatalf("payload version = %d, want FormatVersion=%d", v, FormatVersion)
	}
	got, ok, err := s.Load()
	if err != nil || !ok || got != hs {
		t.Fatalf("Load = %+v, %v, %v; want %+v", got, ok, err, hs)
	}
}

// TestMetaVersionMismatch pins T-26: a well-formed frame whose version
// uvarint is 2 must fail Load with storage.ErrVersion (errors.Is), ok=false.
func TestMetaVersionMismatch(t *testing.T) {
	dir := t.TempDir()
	s, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	var e codec.Encoder
	e.U64(2)  // future version
	e.U64(9)  // Term
	e.U64(2)  // Vote
	e.U64(77) // Commit
	var buf bytes.Buffer
	if err := codec.WriteFrame(&buf, e.Bytes()); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "state"), buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	_, ok, err := s.Load()
	if ok {
		t.Fatal("Load ok=true on version mismatch")
	}
	if !errors.Is(err, storage.ErrVersion) {
		t.Fatalf("Load err = %v, want storage.ErrVersion", err)
	}
}
