package meta

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/tt67wq/skiff/internal/codec"
	"github.com/tt67wq/skiff/internal/storage"
)

func TestLoadMissing(t *testing.T) {
	s, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	_, ok, err := s.Load()
	if err != nil || ok {
		t.Fatalf("Load = %v, %v; want ok=false", ok, err)
	}
}

func TestSaveLoad(t *testing.T) {
	dir := t.TempDir()
	s, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	hs := storage.HardState{Term: 7, Vote: 3, Commit: 42}
	if err := s.Save(hs); err != nil {
		t.Fatalf("Save: %v", err)
	}
	got, ok, err := s.Load()
	if err != nil || !ok {
		t.Fatalf("Load = %v, %v", ok, err)
	}
	if got != hs {
		t.Fatalf("Load = %+v, want %+v", got, hs)
	}
	// Survives a new Store over the same directory.
	s2, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	got, ok, err = s2.Load()
	if err != nil || !ok || got != hs {
		t.Fatalf("reopen Load = %+v, %v, %v", got, ok, err)
	}
}

func TestSaveOverwrites(t *testing.T) {
	dir := t.TempDir()
	s, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Save(storage.HardState{Term: 1, Vote: 1, Commit: 1}); err != nil {
		t.Fatal(err)
	}
	if err := s.Save(storage.HardState{Term: 2, Vote: 2, Commit: 2}); err != nil {
		t.Fatal(err)
	}
	got, _, err := s.Load()
	if err != nil {
		t.Fatal(err)
	}
	if got.Term != 2 || got.Vote != 2 || got.Commit != 2 {
		t.Fatalf("Load = %+v", got)
	}
	des, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(des) != 1 || des[0].Name() != fileName {
		t.Fatalf("unexpected files: %v", des)
	}
}

func TestLoadCorrupt(t *testing.T) {
	dir := t.TempDir()
	s, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Save(storage.HardState{Term: 1}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, fileName)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)-1] ^= 0xff
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Load(); err == nil {
		t.Fatal("Load succeeded on a corrupt file")
	} else if !errors.Is(err, codec.ErrCorrupt) && !errors.Is(err, storage.ErrCorrupt) {
		t.Fatalf("Load err = %v, want a corrupt-data error", err)
	}
}

// TestMetaLoadTrailingGarbage pins the n != len(buf) branch of Load (ISSUE-14):
// a valid frame followed by extra bytes must be rejected as storage.ErrCorrupt.
func TestMetaLoadTrailingGarbage(t *testing.T) {
	dir := t.TempDir()
	s, err := New(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Save(storage.HardState{Term: 1, Vote: 1, Commit: 1}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, fileName)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, append(data, 0xAB, 0xCD), 0o644); err != nil {
		t.Fatal(err)
	}
	_, ok, err := s.Load()
	if ok {
		t.Fatal("Load reported ok on a file with trailing garbage")
	}
	if !errors.Is(err, storage.ErrCorrupt) {
		t.Fatalf("Load err = %v, want storage.ErrCorrupt", err)
	}
}
