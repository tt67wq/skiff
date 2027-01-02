package session

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"sort"
)

// Manager is the server-side dedup table: clientID -> respondedTo (the
// highest APPLIED seriesID; no result caching, D-L5-1). Loop-goroutine
// only (§2.3) — no locks.
type Manager struct {
	m map[uint64]uint64
}

func NewManager() *Manager { return &Manager{m: make(map[uint64]uint64)} }

func (m *Manager) register(cid uint64) {
	if _, ok := m.m[cid]; !ok { // idempotent: keep respondedTo
		m.m[cid] = 0
	}
}

func (m *Manager) unregister(cid uint64) { delete(m.m, cid) }

// update applies fn only for a registered client with sid > respondedTo;
// duplicates and unregistered writes return (nil,nil) WITHOUT touching
// inner (S1/S2). Skip-ahead sids are accepted (S3) and raise the bar.
func (m *Manager) update(cid, sid uint64, fn func() (any, error)) (any, error) {
	last, ok := m.m[cid]
	if !ok || sid <= last {
		return nil, nil
	}
	v, err := fn()
	if err != nil {
		return nil, err // group fails; table unchanged
	}
	m.m[cid] = sid
	return v, nil
}

// Save writes the session blob: [uvarint version=1][uvarint count]
// {[uvarint cid][uvarint respondedTo]} in ascending cid order (§3.3).
// In-memory only; errors only from w.
func (m *Manager) Save(w io.Writer) error {
	buf := []byte{1} // version
	buf = binary.AppendUvarint(buf, uint64(len(m.m)))
	keys := make([]uint64, 0, len(m.m))
	for k := range m.m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	for _, k := range keys {
		buf = binary.AppendUvarint(buf, k)
		buf = binary.AppendUvarint(buf, m.m[k])
	}
	_, err := w.Write(buf)
	return err
}

// Load replaces the table (§3.3); version != 1 or a truncated/malformed
// blob is an error (startup fails closed).
func (m *Manager) Load(r io.Reader) error {
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if len(data) == 0 || data[0] != 1 {
		return fmt.Errorf("session: unsupported manager version")
	}
	rd := bytes.NewReader(data[1:])
	n, err := binary.ReadUvarint(rd)
	if err != nil {
		return err
	}
	if n > uint64(rd.Len())/2 { // each entry costs >= 2 bytes
		return fmt.Errorf("session: corrupt manager blob")
	}
	nm := make(map[uint64]uint64, n)
	for i := uint64(0); i < n; i++ {
		cid, err := binary.ReadUvarint(rd)
		if err != nil {
			return err
		}
		rt, err := binary.ReadUvarint(rd)
		if err != nil {
			return err
		}
		nm[cid] = rt
	}
	if rd.Len() != 0 {
		return fmt.Errorf("session: trailing bytes in manager blob")
	}
	m.m = nm
	return nil
}
