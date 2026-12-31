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
// over the target, fsync the directory.
//
// Failure semantics by stage (ISSUE-31):
//   - Any failure BEFORE the rename (fn error or panic, Sync, Close, Rename
//     itself): the target keeps its old content (or stays absent).
//   - A SyncDir failure AFTER a successful rename: the error is returned but
//     the target ALREADY holds the new content; a power loss before the
//     directory fsync lands may additionally roll the rename back to the old
//     content. Callers must not assume "error == old content" on this path.
//
// The temp file is removed unconditionally on any exit path, including a
// panic in fn (ISSUE-34-1); after a successful rename the Remove is a harmless
// no-op. The temp file is chmodded to 0644 before the rename so replaced and
// newly created targets alike end up 0644, not CreateTemp's 0600 (ISSUE-32).
//
// Errors are returned unwrapped: OS errors arrive as *os.PathError (path
// included, errors.Is works), fn's error is passed through verbatim.
func AtomicWriteStream(path string, fn func(w io.Writer) error) (err error) {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	closed := false
	defer func() {
		if !closed {
			_ = tmp.Close()
		}
		_ = os.Remove(tmpName)
	}()
	if err = fn(tmp); err != nil {
		return err
	}
	if err = tmp.Sync(); err != nil {
		return err
	}
	if err = tmp.Chmod(0o644); err != nil {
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
