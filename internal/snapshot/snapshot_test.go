package snapshot

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/tt67wq/skiff/internal/storage"
)

func save(t *testing.T, s *Store, index, term uint64, data string) {
	t.Helper()
	meta := storage.SnapshotMeta{Index: index, Term: term, Config: []byte("cfg")}
	err := s.Save(meta, func(w io.Writer) error {
		_, werr := io.WriteString(w, data)
		return werr
	})
	if err != nil {
		t.Fatalf("Save(%d): %v", index, err)
	}
}

func TestOpenEmpty(t *testing.T) {
	s, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	_, _, ok, err := s.Open()
	if err != nil || ok {
		t.Fatalf("Open = %v, %v; want ok=false", ok, err)
	}
	metas, err := s.List()
	if err != nil || len(metas) != 0 {
		t.Fatalf("List = %v, %v", metas, err)
	}
}

func TestSaveOpen(t *testing.T) {
	dir := t.TempDir()
	s, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	save(t, s, 10, 3, "state-at-10")

	meta, r, ok, err := s.Open()
	if err != nil || !ok {
		t.Fatalf("Open = %v, %v", ok, err)
	}
	defer r.Close()
	if meta.Index != 10 || meta.Term != 3 || string(meta.Config) != "cfg" {
		t.Fatalf("meta = %+v", meta)
	}
	data, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "state-at-10" {
		t.Fatalf("data = %q", data)
	}
	// A fresh store over the same dir sees the same snapshot.
	s2, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	meta2, r2, ok, err := s2.Open()
	if err != nil || !ok || meta2.Index != 10 {
		t.Fatalf("reopen Open = %+v, %v, %v", meta2, ok, err)
	}
	r2.Close()
}

func TestOpenReturnsNewest(t *testing.T) {
	s, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	save(t, s, 10, 1, "ten")
	save(t, s, 30, 2, "thirty")
	save(t, s, 20, 1, "twenty")

	metas, err := s.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(metas) != 3 || metas[0].Index != 10 || metas[1].Index != 20 || metas[2].Index != 30 {
		t.Fatalf("List = %+v", metas)
	}
	meta, r, ok, err := s.Open()
	if err != nil || !ok || meta.Index != 30 {
		t.Fatalf("Open = %+v, %v, %v", meta, ok, err)
	}
	defer r.Close()
	data, _ := io.ReadAll(r)
	if string(data) != "thirty" {
		t.Fatalf("data = %q", data)
	}
}

func TestKeepOnly(t *testing.T) {
	s, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	save(t, s, 10, 1, "a")
	save(t, s, 20, 1, "b")
	if err := s.KeepOnly(20); err != nil {
		t.Fatalf("KeepOnly: %v", err)
	}
	metas, err := s.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(metas) != 1 || metas[0].Index != 20 {
		t.Fatalf("List after KeepOnly = %+v", metas)
	}
}

func TestSaveErrorKeepsPrevious(t *testing.T) {
	dir := t.TempDir()
	s, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	save(t, s, 10, 1, "good")
	boom := errors.New("boom")
	err = s.Save(storage.SnapshotMeta{Index: 20, Term: 2}, func(w io.Writer) error {
		_, _ = io.WriteString(w, "partial")
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("Save err = %v, want boom", err)
	}
	meta, r, ok, err := s.Open()
	if err != nil || !ok || meta.Index != 10 {
		t.Fatalf("Open after failed save = %+v, %v, %v", meta, ok, err)
	}
	r.Close()
	des, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(des) != 1 || des[0].Name() != "0000000000000010.snap" {
		t.Fatalf("unexpected files: %v", des)
	}
}

func TestCorruptSnapshotIsSkipped(t *testing.T) {
	dir := t.TempDir()
	s, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	save(t, s, 10, 1, "good")
	save(t, s, 20, 2, "bad")
	// Break the newest file.
	path := filepath.Join(dir, "0000000000000020.snap")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 0xff
	data[codecHeaderLen(data)] ^= 0xff // also break the meta frame
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	metas, err := s.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(metas) != 1 || metas[0].Index != 10 {
		t.Fatalf("List = %+v", metas)
	}
	meta, r, ok, err := s.Open()
	if err != nil || !ok || meta.Index != 10 {
		t.Fatalf("Open = %+v, %v, %v", meta, ok, err)
	}
	r.Close()
}

func TestSaveZeroIndexRejected(t *testing.T) {
	s, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Save(storage.SnapshotMeta{Index: 0}, nil); err == nil {
		t.Fatal("Save with index 0 succeeded")
	}
}

func TestSaveNilFn(t *testing.T) {
	s, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Save(storage.SnapshotMeta{Index: 5, Term: 1}, nil); err != nil {
		t.Fatalf("Save: %v", err)
	}
	meta, r, ok, err := s.Open()
	if err != nil || !ok || meta.Index != 5 {
		t.Fatalf("Open = %+v, %v, %v", meta, ok, err)
	}
	data, _ := io.ReadAll(r)
	r.Close()
	if len(data) != 0 {
		t.Fatalf("data = %q, want empty", data)
	}
}

func codecHeaderLen(data []byte) int {
	// The meta frame starts at offset 0: 4 byte length, 4 byte crc, then
	// payload. Flip a payload byte.
	n := int(data[0])<<24 | int(data[1])<<16 | int(data[2])<<8 | int(data[3])
	if 8+n <= len(data) {
		return 8 + n - 1
	}
	return 0
}
