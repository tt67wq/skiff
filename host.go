package skiff

import (
	"context"
	"errors"
	"sync"

	"github.com/tt67wq/skiff/internal/transport"
	"github.com/tt67wq/skiff/internal/wire"
)

var (
	ErrHostClosed     = errors.New("skiff: host closed")
	ErrClusterExists  = errors.New("skiff: cluster already started")
	ErrUnknownCluster = errors.New("skiff: unknown cluster")
	ErrNodeMismatch   = errors.New("skiff: node mismatch")
)

type Host struct {
	mu       sync.Mutex
	cfg      HostConfig
	clusters map[uint64]*cluster
	tr       transport.Transport
	closed   bool
}

var errStub = errors.New("skiff: not implemented")

func NewHost(cfg HostConfig) (*Host, error) { return nil, errStub }
func (h *Host) Addr() string                { return "" }
func (h *Host) Close() error                { return errStub }

func (h *Host) onMsg(msgs []wire.Message) {}

func (h *Host) Propose(ctx context.Context, clusterID uint64, cmd []byte) (Result, error) {
	return nil, errStub
}
func (h *Host) ProposeSession(ctx context.Context, clusterID uint64, s *Session, cmd []byte) error {
	return errStub
}
func (h *Host) SyncRead(ctx context.Context, clusterID uint64, cmd []byte) (Result, error) {
	return nil, errStub
}
func (h *Host) StaleRead(clusterID uint64, cmd []byte) (Result, error) { return nil, errStub }
func (h *Host) GetSession(ctx context.Context, clusterID uint64) (*Session, error) {
	return nil, errStub
}
func (h *Host) AddNode(ctx context.Context, clusterID, nodeID uint64, addr string) error {
	return errStub
}
func (h *Host) RemoveNode(ctx context.Context, clusterID, nodeID uint64) error { return errStub }
func (h *Host) Leader(clusterID uint64) (uint64, bool)                         { return 0, false }
