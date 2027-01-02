package skiff

import (
	"time"

	"github.com/tt67wq/skiff/internal/group"
	"github.com/tt67wq/skiff/internal/session"
	"github.com/tt67wq/skiff/internal/transport"
)

type Result = any
type Session = session.Session
type StateMachine = group.StateMachine

type HostConfig struct {
	Dir           string
	ListenAddr    string
	TickInterval  time.Duration
	Ticks         <-chan time.Time
	Transport     transport.Transport
	Salt          uint64
	OnUnreachable func(clusterID, nodeID uint64)
}

type ClusterConfig struct {
	ClusterID      uint64
	NodeID         uint64
	Nodes          map[uint64]string
	Members        []uint64
	SM             StateMachine
	Raft           RaftConfig
	MaxBatch       int
	WalSegmentSize int64
}

type RaftConfig struct {
	ElectionTick, HeartbeatTick           uint64
	SnapshotCount, SnapshotCatchUpEntries uint64
	MaxSizePerMsg                         uint64
}
