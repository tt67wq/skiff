package raft

import (
	"github.com/tt67wq/skiff/internal/storage"
	"github.com/tt67wq/skiff/internal/wire"
)

// Role is the raft role of a node (docs/L3.md §1.1).
type Role uint8

const (
	// Follower replicates from a leader.
	Follower Role = iota
	// PreCandidate probes with PreVote without raising the term (D14).
	PreCandidate
	// Candidate campaigns with term+1.
	Candidate
	// Leader replicates entries and serves reads.
	Leader
)

// Config configures a State (docs/L3.md §1.2). Zero values select defaults
// except ID/ElectionTick/HeartbeatTick/SnapshotCount which NewState validates.
type Config struct {
	ID                     uint64
	ElectionTick           uint64 // election timeout base; actual in [E, 2E)
	HeartbeatTick          uint64 // heartbeat interval; E >= 10*H required
	MaxSizePerMsg          uint64 // entries byte cap per AppendEntries, default 1 MiB
	SnapshotCount          uint64 // appliedIndex-snapMeta.Index >= this triggers a snapshot
	SnapshotCatchUpEntries uint64 // tail entries kept on compaction for lagging followers
	Seed                   uint64 // per-node deterministic seed (CR-1: never cluster-wide equal)
}

// Progress tracks one follower's replication state (leader side).
type Progress struct {
	match, next uint64
	inflight    bool
	state       progState
	snapIndex   uint64
}

type progState uint8

const (
	progProbe progState = iota
	progReplicate
	progSnapshot
)

// ProgressView is a read-only snapshot of one peer's progress (I5 assertions).
type ProgressView struct {
	Match, Next uint64
	State       string // "probe" / "replicate" / "snapshot"
	Inflight    bool
}

type readStatus struct {
	ctx   uint64
	index uint64
	from  uint64
	acks  map[uint64]struct{}
	ready bool
}

// Stats is a read-only counter snapshot (docs/L3.md §2.1).
type Stats struct {
	Ignored  uint64
	Rejected uint64
}

// State is the pure-function raft state machine (docs/L3.md §1.1).
// All methods must be called serially from one goroutine (D4).
type State struct {
	id       uint64
	cfg      Config
	role     Role
	term     uint64
	votedFor uint64
	leaderID uint64

	log          LogView
	commitIndex  uint64
	appliedIndex uint64

	progress map[uint64]*Progress

	reads             map[uint64]*readStatus
	readQueue         []uint64
	readOnlyCommitted bool

	voters             map[uint64]bool
	addrs              map[uint64]string
	pendingConfigIndex uint64
	removed            bool
	everRemoved        map[uint64]bool

	snapMeta storage.SnapshotMeta

	electionDeadline  uint64
	heartbeatDeadline uint64
	lastTick          uint64
	rng               uint64

	votes map[uint64]bool

	stats Stats
}

// NewState builds a Follower from recovered persisted state (docs/L3.md §2.1).
// Invalid Config panics (programming error).
func NewState(cfg Config, peers map[uint64]string, log LogView, hs storage.HardState, snap storage.SnapshotMeta) *State {
	return nil
}

// Tick advances timers at tick count now. Backwards now is ignored (CR-2).
func (s *State) Tick(now uint64) []Effect { return nil }

// Step handles one inbound message; invalid/stale input is ignored or
// rejected per protocol, never an error (docs/L3.md §2.1).
func (s *State) Step(msg wire.Message) []Effect { return nil }

// Propose appends a command on the leader; non-leaders get (0, nil).
func (s *State) Propose(cmd []byte) (uint64, []Effect) { return 0, nil }

// RequestReadIndex starts a linearizable read (docs/L3.md §3.5).
func (s *State) RequestReadIndex(ctx uint64) []Effect { return nil }

// CancelReadIndex removes a pending read (idempotent, dual delete).
func (s *State) CancelReadIndex(ctx uint64) {}

// ID reports the node's own id.
func (s *State) ID() uint64 { return 0 }

// Role reports the current role.
func (s *State) Role() Role { return Follower }

// Term reports the current term.
func (s *State) Term() uint64 { return 0 }

// LeaderID reports the known leader (0 = unknown).
func (s *State) LeaderID() uint64 { return 0 }

// CommitIndex reports the commit index.
func (s *State) CommitIndex() uint64 { return 0 }

// AppliedIndex reports the optimistically advanced apply index.
func (s *State) AppliedIndex() uint64 { return 0 }

// Stats returns a read-only counter snapshot.
func (s *State) Stats() Stats { return Stats{} }

// ProgressOf returns a read-only progress view for one peer (I5).
func (s *State) ProgressOf(id uint64) (ProgressView, bool) { return ProgressView{}, false }

// PendingReads returns the number of pending ReadIndex requests (I7).
func (s *State) PendingReads() int { return 0 }

// Voters returns a copy of the active voter set.
func (s *State) Voters() map[uint64]bool { return nil }
