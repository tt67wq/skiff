package skiff

import (
	"errors"
	"time"

	"github.com/tt67wq/skiff/internal/group"
	"github.com/tt67wq/skiff/internal/raft"
	"github.com/tt67wq/skiff/internal/session"
	"github.com/tt67wq/skiff/internal/transport"
)

// Result is the SM.Update return value, passed through verbatim.
type Result = any

// Session is re-exported as an alias: Next/Confirm two-step contract is
// owned by docs/L5.md §1/§2.2 — no wrapper, single source of truth.
type Session = session.Session

// StateMachine is the user state machine interface (group.StateMachine).
type StateMachine = group.StateMachine

type HostConfig struct {
	Dir           string                         // data root; empty -> NewHost error
	ListenAddr    string                         // shared TCP listen addr; required when Transport==nil, must be empty when injected
	TickInterval  time.Duration                  // no default; required >0 when Ticks==nil
	Ticks         <-chan time.Time               // injected tick source (tests); nil -> time.NewTicker(TickInterval)
	Transport     transport.Transport            // injected substitute; nil -> self-built *transport.TCP
	Salt          uint64                         // passed to group.Config.Salt (raft.Seed derivation)
	OnUnreachable func(clusterID, nodeID uint64) // passed to transport.Options; nil fine
}

type ClusterConfig struct {
	ClusterID      uint64            // non-zero
	NodeID         uint64            // non-zero; one clusterID = one node per Host (§3.1)
	Nodes          map[uint64]string // address table; must cover all Members
	Members        []uint64          // initial voters (bootstrap); restart: disk Config wins. MUST match the first start on restart (godoc contract, §3.3 P2-2); Join: target membership incl. self (D-L6-11)
	SM             StateMachine      // instance, not factory; a restart needs a NEW instance (L4 Stop closes it)
	Raft           RaftConfig        // zero fields take defaults
	MaxBatch       int               // <=0 -> L4 default 64
	WalSegmentSize int64             // 0 = L1 default; small values for tests only
}

type RaftConfig struct {
	ElectionTick, HeartbeatTick           uint64 // defaults 10 / 1
	SnapshotCount, SnapshotCatchUpEntries uint64 // defaults 10000 / 5000
	MaxSizePerMsg                         uint64 // default 1 MiB
}

var errConfig = errors.New("skiff: invalid config")

// validate checks HostConfig per docs/L6.md §1 (v2, steps 1-4).
func (cfg HostConfig) validate() error {
	if cfg.Dir == "" {
		return errConfig
	}
	if cfg.Ticks == nil && cfg.TickInterval <= 0 {
		return errConfig
	}
	if cfg.Transport != nil {
		if cfg.ListenAddr != "" || cfg.OnUnreachable != nil {
			return errConfig // U-3: injected transport + TCP-only fields
		}
	} else if cfg.ListenAddr == "" {
		return errConfig
	}
	return nil
}

// validate checks ClusterConfig per §3.3 step 1.
func (cfg ClusterConfig) validate() error {
	if cfg.ClusterID == 0 || cfg.NodeID == 0 || cfg.SM == nil || len(cfg.Members) == 0 {
		return errConfig
	}
	self := false
	for _, m := range cfg.Members {
		if m == 0 {
			return errConfig
		}
		if m == cfg.NodeID {
			self = true
		}
		if _, ok := cfg.Nodes[m]; !ok {
			return errConfig
		}
	}
	if !self {
		return errConfig
	}
	return nil
}

// raftConfig projects RaftConfig with defaults (§0 budget table).
func (cfg ClusterConfig) raftConfig() raft.Config {
	r := cfg.Raft
	if r.ElectionTick == 0 {
		r.ElectionTick = 10
	}
	if r.HeartbeatTick == 0 {
		r.HeartbeatTick = 1
	}
	if r.SnapshotCount == 0 {
		r.SnapshotCount = 10000
	}
	if r.SnapshotCatchUpEntries == 0 {
		r.SnapshotCatchUpEntries = 5000
	}
	if r.MaxSizePerMsg == 0 {
		r.MaxSizePerMsg = 1 << 20
	}
	return raft.Config{
		ID:                     cfg.NodeID,
		ElectionTick:           r.ElectionTick,
		HeartbeatTick:          r.HeartbeatTick,
		MaxSizePerMsg:          r.MaxSizePerMsg,
		SnapshotCount:          r.SnapshotCount,
		SnapshotCatchUpEntries: r.SnapshotCatchUpEntries,
	}
}

// peers projects Members through the Nodes address table.
func (cfg ClusterConfig) peers() map[uint64]string {
	p := make(map[uint64]string, len(cfg.Members))
	for _, m := range cfg.Members {
		p[m] = cfg.Nodes[m]
	}
	return p
}
