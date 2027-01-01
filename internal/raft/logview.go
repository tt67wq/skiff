package raft

import (
	"github.com/tt67wq/skiff/internal/storage"
	"github.com/tt67wq/skiff/internal/storage/memstore"
)

// LogView is the read-only log boundary between L3 and L4 (docs/L3.md §2.2).
// All log mutation happens through executing Effects, never via LogView.
type LogView interface {
	FirstIndex() uint64
	LastIndex() uint64
	Term(index uint64) (uint64, error)
	Entries(from, to uint64) ([]storage.Entry, error)
}

// MemLog adapts memstore.Log to LogView (test stand-in for the L4 wal adapter).
type MemLog struct{ L *memstore.Log }

var _ LogView = MemLog{}

// NewMemLog returns an empty in-memory log.
func NewMemLog() MemLog { return MemLog{} }

// FirstIndex implements LogView.
func (m MemLog) FirstIndex() uint64 { return 0 }

// LastIndex implements LogView.
func (m MemLog) LastIndex() uint64 { return 0 }

// Term implements LogView.
func (m MemLog) Term(index uint64) (uint64, error) { return 0, storage.ErrNotFound }

// Entries implements LogView.
func (m MemLog) Entries(from, to uint64) ([]storage.Entry, error) { return nil, nil }
