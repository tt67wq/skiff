package skiff

import (
	"github.com/tt67wq/skiff/internal/group"
	"github.com/tt67wq/skiff/internal/session"
	"github.com/tt67wq/skiff/internal/wire"
)

type cluster struct {
	g           *group.Group
	r           *session.Reader
	ticks       chan struct{}
	deliverCh   chan []wire.Message
	deliverDone chan struct{}
	nodes       map[uint64]string
	cfg         ClusterConfig
}

func (h *Host) StartCluster(cfg ClusterConfig) error       { return errStub }
func (h *Host) StopCluster(clusterID, nodeID uint64) error { return errStub }
