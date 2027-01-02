package session

import (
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

func (m *Machine) Update(cmd []byte) (any, error)        { return nil, errNotImpl }
func (m *Machine) Lookup(cmd []byte) (any, error)        { return nil, errNotImpl }
func (m *Machine) SaveSnapshot(w io.Writer) error        { return errNotImpl }
func (m *Machine) RecoverFromSnapshot(r io.Reader) error { return errNotImpl }
func (m *Machine) Close() error                          { return errNotImpl }

func (m *Machine) PrepareSnapshot(idx uint64) (group.SnapshotView, error) {
	return nil, errNotImpl
}
