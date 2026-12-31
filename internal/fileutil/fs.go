// Package fileutil provides atomic file primitives used by the WAL,
// snapshot and metadata layers.
package fileutil

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
)

// SyncDir fsyncs a directory so that its entries are durable.
func SyncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = f.Sync()
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

// Exists reports whether path exists. A permission error is reported as an
// error, not as "does not exist".
func Exists(path string) (bool, error) {
	_, err := os.Stat(path)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return false, err
}

// MkdirAll creates dir and any missing parents. The parent of every directory
// it creates is fsynced so the new entry is durable. A path that exists but
// is not a directory is an error (ISSUE-34-2); Exists itself keeps pure
// existence semantics. Note: an already-existing directory is accepted
// without re-fsyncing its parent (see docs/L0.md §2.3).
func MkdirAll(dir string) error {
	fi, err := os.Stat(dir)
	if err == nil {
		if !fi.IsDir() {
			return fmt.Errorf("fileutil: %s exists and is not a directory", dir)
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	parent := filepath.Dir(dir)
	if parent == dir {
		return nil
	}
	if err := MkdirAll(parent); err != nil {
		return err
	}
	if err := os.Mkdir(dir, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	return SyncDir(parent)
}

// Truncate shrinks path to size bytes. Extending a file is refused.
func Truncate(path string, size int64) error {
	fi, err := os.Stat(path)
	if err != nil {
		return err
	}
	if size < 0 {
		return fmt.Errorf("fileutil: invalid size %d", size)
	}
	if size > fi.Size() {
		return fmt.Errorf("fileutil: refusing to extend %s from %d to %d",
			path, fi.Size(), size)
	}
	if size == fi.Size() {
		return nil
	}
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	err = f.Truncate(size)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

// TempFile creates a unique temporary file in dir.
func TempFile(dir, pattern string) (*os.File, string, error) {
	f, err := os.CreateTemp(dir, pattern)
	if err != nil {
		return nil, "", err
	}
	return f, f.Name(), nil
}
