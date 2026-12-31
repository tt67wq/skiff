package fileutil

import (
	"io"
	"os"
	"path/filepath"
)

// AtomicWrite writes data to path atomically. See AtomicWriteStream.
func AtomicWrite(path string, data []byte) error {
	return AtomicWriteStream(path, func(w io.Writer) error {
		n, err := w.Write(data)
		if err == nil && n != len(data) {
			return io.ErrShortWrite
		}
		return err
	})
}

// AtomicWriteStream writes to path through fn. The steps, in order:
// create a temp file in the same directory, call fn, fsync, close, rename
// over the target, fsync the directory. If anything fails the temp file is
// removed and the target keeps its old content.
func AtomicWriteStream(path string, fn func(w io.Writer) error) (err error) {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	closed := false
	defer func() {
		if err != nil {
			if !closed {
				_ = tmp.Close()
			}
			_ = os.Remove(tmpName)
		}
	}()
	if err = fn(tmp); err != nil {
		return err
	}
	if err = tmp.Sync(); err != nil {
		return err
	}
	closed = true
	if err = tmp.Close(); err != nil {
		return err
	}
	if err = os.Rename(tmpName, path); err != nil {
		return err
	}
	if err = SyncDir(dir); err != nil {
		return err
	}
	return nil
}
