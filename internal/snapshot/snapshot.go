// Package snapshot implements storage.SnapshotStore on the local filesystem.
//
// Layout: <dir>/<index>.snap. Each file starts with a codec frame holding the
// SnapshotMeta, followed by the raw state machine data written by the caller.
// The meta frame and the data are written in one atomic replace, so a snapshot
// file is either complete or absent.
package snapshot

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/tt67wq/skiff/internal/codec"
	"github.com/tt67wq/skiff/internal/fileutil"
	"github.com/tt67wq/skiff/internal/storage"
)

// FormatVersion is the on-disk layout version of the snapshot meta frame.
// Any incompatible layout change MUST bump it.
const FormatVersion = 1

// Store implements storage.SnapshotStore.
type Store struct {
	dir string
}

var _ storage.SnapshotStore = (*Store)(nil)

// New opens or creates a snapshot store in dir.
func New(dir string) (*Store, error) {
	if err := fileutil.MkdirAll(dir); err != nil {
		return nil, err
	}
	return &Store{dir: dir}, nil
}

func (s *Store) path(index uint64) string {
	return filepath.Join(s.dir, fmt.Sprintf("%016d.snap", index))
}

// Save implements storage.SnapshotStore.
func (s *Store) Save(meta storage.SnapshotMeta, fn func(w io.Writer) error) error {
	if meta.Index == 0 {
		return fmt.Errorf("snapshot: invalid index 0")
	}
	payload := encodeMeta(meta)
	return fileutil.AtomicWriteStream(s.path(meta.Index), func(w io.Writer) error {
		if err := codec.WriteFrame(w, payload); err != nil {
			return err
		}
		if fn != nil {
			return fn(w)
		}
		return nil
	})
}

// Open implements storage.SnapshotStore.
func (s *Store) Open() (storage.SnapshotMeta, io.ReadCloser, bool, error) {
	metas, err := s.List()
	if err != nil {
		return storage.SnapshotMeta{}, nil, false, err
	}
	if len(metas) == 0 {
		return storage.SnapshotMeta{}, nil, false, nil
	}
	meta := metas[len(metas)-1]
	f, err := os.Open(s.path(meta.Index))
	if err != nil {
		return storage.SnapshotMeta{}, nil, false, err
	}
	_, metaLen, err := readMeta(f)
	if err != nil {
		f.Close()
		return storage.SnapshotMeta{}, nil, false, err
	}
	if _, err := f.Seek(metaLen, io.SeekStart); err != nil {
		f.Close()
		return storage.SnapshotMeta{}, nil, false, err
	}
	return meta, f, true, nil
}

// List implements storage.SnapshotStore. Files that are unreadable, have a
// corrupt meta frame, or whose file-name index disagrees with the embedded
// meta.Index are skipped (ISSUE-23: a mismatch would steer Open to a
// nonexistent path and make KeepOnly delete the wrong file). A meta frame
// with an unsupported FormatVersion is NOT skipped: storage.ErrVersion is
// returned (T-26), so Open never silently falls back past an incompatible
// snapshot.
func (s *Store) List() ([]storage.SnapshotMeta, error) {
	des, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, err
	}
	var metas []storage.SnapshotMeta
	for _, de := range des {
		name := de.Name()
		if de.IsDir() || !strings.HasSuffix(name, ".snap") {
			continue
		}
		f, err := os.Open(filepath.Join(s.dir, name))
		if err != nil {
			continue
		}
		meta, _, merr := readMeta(f)
		f.Close()
		if errors.Is(merr, storage.ErrVersion) {
			// A version mismatch is not corruption: the file was written
			// by an incompatible build. Skipping it would silently fall
			// back to an older snapshot (T-26).
			return nil, merr
		}
		if merr != nil {
			continue
		}
		if n, perr := strconv.ParseUint(strings.TrimSuffix(name, ".snap"), 10, 64); perr != nil || n != meta.Index {
			continue // name/meta mismatch: treat as a bad file (ISSUE-23)
		}
		metas = append(metas, meta)
	}
	sort.Slice(metas, func(i, j int) bool { return metas[i].Index < metas[j].Index })
	return metas, nil
}

// KeepOnly implements storage.SnapshotStore.
func (s *Store) KeepOnly(index uint64) error {
	des, err := os.ReadDir(s.dir)
	if err != nil {
		return err
	}
	for _, de := range des {
		name := de.Name()
		if de.IsDir() || !strings.HasSuffix(name, ".snap") {
			continue
		}
		n, perr := strconv.ParseUint(strings.TrimSuffix(name, ".snap"), 10, 64)
		if perr != nil || n == index {
			continue
		}
		if err := os.Remove(filepath.Join(s.dir, name)); err != nil {
			return err
		}
	}
	return fileutil.SyncDir(s.dir)
}

func readMeta(f *os.File) (storage.SnapshotMeta, int64, error) {
	var hdr [codec.FrameHeaderSize]byte
	if _, err := io.ReadFull(f, hdr[:]); err != nil {
		return storage.SnapshotMeta{}, 0, err
	}
	n := binary.BigEndian.Uint32(hdr[0:4])
	if n > codec.MaxFrameSize {
		return storage.SnapshotMeta{}, 0, codec.ErrTooLarge
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(f, payload); err != nil {
		return storage.SnapshotMeta{}, 0, err
	}
	if codec.Checksum(payload) != binary.BigEndian.Uint32(hdr[4:8]) {
		return storage.SnapshotMeta{}, 0, codec.ErrCorrupt
	}
	meta, err := decodeMeta(payload)
	if err != nil {
		return storage.SnapshotMeta{}, 0, err
	}
	return meta, int64(codec.FrameHeaderSize) + int64(n), nil
}

func encodeMeta(meta storage.SnapshotMeta) []byte {
	var e codec.Encoder
	e.U64(FormatVersion)
	e.U64(meta.Index)
	e.U64(meta.Term)
	e.PutBytes(meta.Config)
	return e.Bytes()
}

func decodeMeta(payload []byte) (storage.SnapshotMeta, error) {
	d := codec.NewDecoder(payload)
	version, err := d.U64()
	if err != nil {
		return storage.SnapshotMeta{}, err
	}
	if version != FormatVersion {
		return storage.SnapshotMeta{}, storage.ErrVersion
	}
	index, err := d.U64()
	if err != nil {
		return storage.SnapshotMeta{}, err
	}
	term, err := d.U64()
	if err != nil {
		return storage.SnapshotMeta{}, err
	}
	config, err := d.Bytes()
	if err != nil {
		return storage.SnapshotMeta{}, err
	}
	if err := d.Done(); err != nil {
		return storage.SnapshotMeta{}, err
	}
	return storage.SnapshotMeta{
		Index:  index,
		Term:   term,
		Config: append([]byte(nil), config...),
	}, nil
}
