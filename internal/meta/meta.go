// Package meta implements storage.MetaStore as a single atomically
// replaced file holding the HardState.
package meta

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"

	"github.com/tt67wq/skiff/internal/codec"
	"github.com/tt67wq/skiff/internal/fileutil"
	"github.com/tt67wq/skiff/internal/storage"
)

// FormatVersion is the on-disk layout version of the state file.
// Any incompatible layout change MUST bump it.
const FormatVersion = 1

const fileName = "state"

// Store implements storage.MetaStore.
type Store struct {
	path string
}

var _ storage.MetaStore = (*Store)(nil)

// New opens or creates a meta store in dir.
func New(dir string) (*Store, error) {
	if err := fileutil.MkdirAll(dir); err != nil {
		return nil, err
	}
	return &Store{path: filepath.Join(dir, fileName)}, nil
}

// Save implements storage.MetaStore. It is atomic and fsynced.
func (s *Store) Save(hs storage.HardState) error {
	var e codec.Encoder
	e.U64(FormatVersion)
	e.U64(hs.Term)
	e.U64(hs.Vote)
	e.U64(hs.Commit)
	var buf bytes.Buffer
	if err := codec.WriteFrame(&buf, e.Bytes()); err != nil {
		return err
	}
	return fileutil.AtomicWrite(s.path, buf.Bytes())
}

// Load implements storage.MetaStore.
func (s *Store) Load() (storage.HardState, bool, error) {
	buf, err := os.ReadFile(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return storage.HardState{}, false, nil
	}
	if err != nil {
		return storage.HardState{}, false, err
	}
	n, serr := codec.ScanFrame(buf)
	if serr != nil {
		return storage.HardState{}, false, serr
	}
	if n != len(buf) {
		return storage.HardState{}, false, storage.ErrCorrupt
	}
	d := codec.NewDecoder(buf[codec.FrameHeaderSize:n])
	version, err := d.U64()
	if err != nil {
		return storage.HardState{}, false, err
	}
	if version != FormatVersion {
		return storage.HardState{}, false, storage.ErrVersion
	}
	term, err := d.U64()
	if err != nil {
		return storage.HardState{}, false, err
	}
	vote, err := d.U64()
	if err != nil {
		return storage.HardState{}, false, err
	}
	commit, err := d.U64()
	if err != nil {
		return storage.HardState{}, false, err
	}
	if err := d.Done(); err != nil {
		return storage.HardState{}, false, err
	}
	return storage.HardState{Term: term, Vote: vote, Commit: commit}, true, nil
}
