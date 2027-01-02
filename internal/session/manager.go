package session

import (
	"errors"
	"io"
)

// Manager is the server-side dedup table: clientID -> respondedTo (the
// highest APPLIED seriesID; no result caching, D-L5-1). Loop-goroutine
// only (§2.3) — no locks.
type Manager struct {
	m map[uint64]uint64
}

func NewManager() *Manager { return &Manager{m: make(map[uint64]uint64)} }

var errNotImpl = errors.New("session: not implemented")

func (m *Manager) register(cid uint64)   {}
func (m *Manager) unregister(cid uint64) {}

func (m *Manager) update(cid, sid uint64, fn func() (any, error)) (any, error) {
	return nil, errNotImpl
}

// Save writes the session blob: [uvarint version=1][uvarint count]
// {[uvarint cid][uvarint respondedTo]} in ascending cid order (§3.3).
func (m *Manager) Save(w io.Writer) error { return errNotImpl }
func (m *Manager) Load(r io.Reader) error { return errNotImpl }
