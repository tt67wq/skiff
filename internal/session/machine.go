package session

import (
	"bytes"
	"encoding/binary"
	"io"

	"github.com/tt67wq/skiff/internal/group"
)

// Machine wraps a group.StateMachine: envelope dispatch + dedup + snapshot
// prefix merge (§3.3) + async-snapshot passthrough (§3.6, D-L5-9).
// All methods run on the L4 loop goroutine only.
type Machine struct {
	inner group.StateMachine
	mgr   *Manager
}

var _ group.StateMachine = (*Machine)(nil)
var _ group.AsyncSnapshotter = (*Machine)(nil)

func Wrap(inner group.StateMachine) *Machine { return WrapWith(inner, NewManager()) }
func WrapWith(inner group.StateMachine, m *Manager) *Machine {
	return &Machine{inner: inner, mgr: m}
}

// Update dispatches by envelope kind (§3.1). Decode/validation errors
// return error -> group fail-stop (§2.3), by contract.
func (m *Machine) Update(cmd []byte) (any, error) {
	kind, cid, sid, payload, err := decodeEnvelope(cmd)
	if err != nil {
		return nil, err
	}
	switch kind {
	case kindPlain:
		return m.inner.Update(payload)
	case kindSession:
		if cid == 0 || sid == 0 {
			return nil, errBadEnvelope
		}
		return m.mgr.update(cid, sid, func() (any, error) { return m.inner.Update(payload) })
	case kindRegister:
		if cid == 0 {
			return nil, errBadEnvelope
		}
		m.mgr.register(cid)
		return nil, nil
	default: // kindUnregister
		if cid == 0 {
			return nil, errBadEnvelope
		}
		m.mgr.unregister(cid)
		return nil, nil
	}
}

// Lookup always goes to inner (read commands bypass dedup, §2.3).
func (m *Machine) Lookup(cmd []byte) (any, error) { return m.inner.Lookup(cmd) }

// sessionPrefix freezes the manager table and returns [uvarint len][blob].
func (m *Machine) sessionPrefix() ([]byte, error) {
	var blob bytes.Buffer
	if err := m.mgr.Save(&blob); err != nil {
		return nil, err
	}
	out := binary.AppendUvarint(nil, uint64(blob.Len()))
	return append(out, blob.Bytes()...), nil
}

// SaveSnapshot writes [uvarint len][sessionBlob][inner] (§3.3); kept for
// interface compliance/tests — production L4 drives Prepare/WriteTo.
func (m *Machine) SaveSnapshot(w io.Writer) error {
	p, err := m.sessionPrefix()
	if err != nil {
		return err
	}
	if _, err := w.Write(p); err != nil {
		return err
	}
	return m.inner.SaveSnapshot(w)
}

// RecoverFromSnapshot restores the manager, then feeds inner EXACTLY its
// bytes: a 1-byte probe after inner must see io.EOF (§3.3).
func (m *Machine) RecoverFromSnapshot(r io.Reader) error {
	br := asByteReader(r)
	n, err := binary.ReadUvarint(br)
	if err != nil {
		return err
	}
	blob := make([]byte, n)
	if _, err := io.ReadFull(br, blob); err != nil {
		return err
	}
	if err := m.mgr.Load(bytes.NewReader(blob)); err != nil {
		return err
	}
	if err := m.inner.RecoverFromSnapshot(br); err != nil {
		return err
	}
	var probe [1]byte
	if _, err := br.Read(probe[:]); err != io.EOF {
		if err == nil {
			return errTrailingSnapshot
		}
		return err
	}
	return nil
}

func (m *Machine) Close() error { return m.inner.Close() }

// PrepareSnapshot freezes both layers on the loop goroutine (§3.6).
func (m *Machine) PrepareSnapshot(idx uint64) (group.SnapshotView, error) {
	p, err := m.sessionPrefix()
	if err != nil {
		return nil, err
	}
	if inner, ok := m.inner.(group.AsyncSnapshotter); ok {
		iv, err := inner.PrepareSnapshot(idx)
		if err != nil {
			return nil, err // verbatim: L4 fail-stop chain
		}
		return &machineView{prefix: p, innerView: iv}, nil
	}
	// downgraded tier: serialize inner into memory ON the loop; disk
	// writes still happen on the snapshot goroutine.
	var buf bytes.Buffer
	if err := m.inner.SaveSnapshot(&buf); err != nil {
		return nil, err
	}
	return &machineView{prefix: p, buf: buf.Bytes()}, nil
}

// machineView is one frozen snapshot: prefix + (innerView | buf).
// WriteTo never touches live tables/SM (S9 hard constraint).
type machineView struct {
	prefix    []byte
	innerView group.SnapshotView // true-async tier
	buf       []byte             // downgraded tier
}

func (v *machineView) WriteTo(w io.Writer, stop <-chan struct{}) error {
	if _, err := w.Write(v.prefix); err != nil {
		return err
	}
	if v.innerView != nil {
		return v.innerView.WriteTo(w, stop) // errors verbatim (%w chain intact)
	}
	const chunk = 64 << 10
	for off := 0; off < len(v.buf); off += chunk {
		select {
		case <-stop:
			return group.ErrSnapshotAborted
		default:
		}
		end := off + chunk
		if end > len(v.buf) {
			end = len(v.buf)
		}
		if _, err := w.Write(v.buf[off:end]); err != nil {
			return err
		}
	}
	return nil
}

// Release: exactly once (L4 guarantees); true-async forwards, downgraded
// drops the buffer reference.
func (v *machineView) Release() {
	if v.innerView != nil {
		v.innerView.Release()
		v.innerView = nil
		return
	}
	v.buf = nil
}

func asByteReader(r io.Reader) *byteReader {
	if br, ok := r.(*byteReader); ok {
		return br
	}
	return &byteReader{r: r}
}

type byteReader struct{ r io.Reader }

func (b *byteReader) ReadByte() (byte, error) {
	var p [1]byte
	_, err := io.ReadFull(b.r, p[:])
	return p[0], err
}
func (b *byteReader) Read(p []byte) (int, error) { return b.r.Read(p) }
