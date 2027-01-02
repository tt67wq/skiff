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

// Config configures a State (docs/L3.md §1.2).
type Config struct {
	ID                     uint64
	ElectionTick           uint64 // election timeout base; actual in [E, 2E)
	HeartbeatTick          uint64 // heartbeat interval
	MaxSizePerMsg          uint64 // entries byte cap per AppendEntries, default 1 MiB
	SnapshotCount          uint64 // appliedIndex-snapMeta.Index >= this triggers a snapshot
	SnapshotCatchUpEntries uint64 // tail entries kept on compaction
	Seed                   uint64 // per-node deterministic seed (CR-1)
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

// ProgressView is a read-only snapshot of one peer's progress (I5).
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

// State is the pure-function raft state machine (docs/L3.md §1.1). All
// methods must be called serially from one goroutine (D4). No clock, no
// goroutines, no side effects; the only external dependency is the read-only
// LogView (D5/C4).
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
	initVoters         map[uint64]bool   // NewState peers snapshot (T-28F P1-2)
	initAddrs          map[uint64]string // replay base for no-snapshot truncate
	pendingConfigIndex uint64
	removed            bool
	everRemoved        map[uint64]bool

	snapMeta storage.SnapshotMeta
	// v5 (§10): in-flight local snapshot; snapMeta advances only on
	// SnapshotResult(idx, true). 0 = none in flight.
	snapPendingIdx  uint64
	snapPendingMeta storage.SnapshotMeta

	electionDeadline  uint64
	heartbeatDeadline uint64
	lastTick          uint64
	rng               uint64

	votes  map[uint64]bool
	denies map[uint64]bool

	stats Stats
}

// NewState builds a Follower from recovered persisted state (docs/L3.md
// §2.1). Invalid Config panics. peers may be nil when snap.Config carries
// the membership (recovery from snapshot).
func NewState(cfg Config, peers map[uint64]string, log LogView, hs storage.HardState, snap storage.SnapshotMeta) *State {
	if cfg.ID == 0 || cfg.HeartbeatTick == 0 || cfg.ElectionTick <= cfg.HeartbeatTick ||
		cfg.SnapshotCount == 0 || cfg.SnapshotCatchUpEntries >= cfg.SnapshotCount {
		panic("raft: invalid Config")
	}
	if cfg.MaxSizePerMsg == 0 {
		cfg.MaxSizePerMsg = 1 << 20
	}
	s := &State{
		id:           cfg.ID,
		cfg:          cfg,
		role:         Follower,
		term:         hs.Term,
		votedFor:     hs.Vote,
		log:          log,
		commitIndex:  hs.Commit,
		appliedIndex: hs.Commit,
		snapMeta:     snap,
		voters:       make(map[uint64]bool),
		addrs:        make(map[uint64]string),
		everRemoved:  make(map[uint64]bool),
		rng:          cfg.Seed ^ cfg.ID,
	}
	if snap.Index > s.appliedIndex {
		s.appliedIndex = snap.Index
	}
	s.initVoters = make(map[uint64]bool, len(peers))
	s.initAddrs = make(map[uint64]string, len(peers))
	for id, addr := range peers {
		s.initVoters[id] = true
		s.initAddrs[id] = addr
	}
	if len(snap.Config) > 0 {
		voters, addrs, removed := decodeVoters(snap.Config)
		s.voters, s.addrs, s.everRemoved = voters, addrs, removed
	} else {
		for id, addr := range peers {
			s.voters[id] = true
			s.addrs[id] = addr
		}
	}
	if hs.Commit > 0 {
		if t, err := log.Term(hs.Commit); err == nil && t == hs.Term {
			s.readOnlyCommitted = true
		}
	}
	s.resetElectionDeadline(0)
	return s
}

// splitmix64: deterministic per-node randomness (no math/rand, no clock).
func (s *State) rand64() uint64 {
	s.rng += 0x9e3779b97f4a7c15
	z := s.rng
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func (s *State) resetElectionDeadline(now uint64) {
	s.electionDeadline = now + s.cfg.ElectionTick + s.rand64()%s.cfg.ElectionTick
}

func (s *State) quorum() int { return len(s.voters)/2 + 1 }

// Tick advances timers at tick count now (CR-2: backwards ignored, jumps
// fire once, deadlines rebased on now).
func (s *State) Tick(now uint64) []Effect {
	if now < s.lastTick {
		return nil
	}
	s.lastTick = now
	if s.removed {
		return nil // removed nodes never campaign again (§3.7)
	}
	switch s.role {
	case Leader:
		effs := s.maybeCommitLeader()
		if now >= s.heartbeatDeadline {
			s.heartbeatDeadline = now + s.cfg.HeartbeatTick
			effs = append(effs, s.broadcastHeartbeats()...)
			effs = append(effs, s.broadcastAppendEntries()...)
		}
		return effs
	default:
		// T-30P2 / P3-3: a node no longer in voters (Remove appended but
		// uncommitted, so removed==false) must not campaign or re-probe —
		// its self vote would pad the new-config quorum (A-3 shape).
		// dragonboat: !selfRemoved() in nonLeaderTick (raft.go:594).
		if !s.voters[s.id] {
			return nil
		}
		if now >= s.electionDeadline {
			if s.role == PreCandidate {
				return s.resendPreVote()
			}
			return s.startPreVote(now)
		}
		return nil
	}
}

// Step handles one inbound message; invalid/stale input is ignored or
// rejected per protocol, never an error (docs/L3.md §2.1).
func (s *State) Step(msg wire.Message) []Effect {
	// T-28F P3-3: this bound relies on the MessageType enum being
	// contiguous with ReadIndexResp as the LAST value; adding a new wire
	// type requires updating this check in lockstep.
	if msg.Type < wire.RequestPreVote || msg.Type > wire.ReadIndexResp {
		s.stats.Ignored++
		return nil
	}
	if msg.From == 0 {
		s.stats.Ignored++
		return nil
	}
	if msg.To != 0 && msg.To != s.id {
		s.stats.Ignored++ // misdirected
		return nil
	}
	// §3.1 term rules. PreVote requests never raise our term (D14).
	if msg.Term > s.term && msg.Type != wire.RequestPreVote && msg.Type != wire.RequestPreVoteResp {
		s.becomeFollower(msg.Term, 0)
		if msg.Type == wire.Heartbeat || msg.Type == wire.AppendEntries || msg.Type == wire.InstallSnapshot {
			s.leaderID = msg.From
		}
	}
	switch msg.Type {
	case wire.RequestPreVote:
		return s.stepPreVote(msg)
	case wire.RequestVote:
		return s.stepVote(msg)
	case wire.RequestPreVoteResp:
		return s.stepPreVoteResp(msg)
	case wire.RequestVoteResp:
		return s.stepVoteResp(msg)
	case wire.AppendEntries:
		return s.stepAppendEntries(msg)
	case wire.AppendEntriesResp:
		return s.stepAppendEntriesResp(msg)
	case wire.Heartbeat:
		return s.stepHeartbeat(msg)
	case wire.HeartbeatResp:
		return s.stepHeartbeatResp(msg)
	case wire.InstallSnapshot:
		return s.stepInstallSnapshot(msg)
	case wire.InstallSnapshotResp:
		return s.stepInstallSnapshotResp(msg)
	case wire.ReadIndex:
		return s.stepReadIndex(msg)
	case wire.ReadIndexResp:
		return s.stepReadIndexResp(msg)
	}
	s.stats.Ignored++
	return nil
}

// becomeFollower drops leader/candidate state and rebases the election
// timer (§4). leaderID 0 = unknown.
func (s *State) becomeFollower(term uint64, leaderID uint64) {
	s.role = Follower
	s.term = term
	s.votedFor = 0
	s.leaderID = leaderID
	s.progress = nil
	s.votes = nil
	s.denies = nil
	s.reads = nil
	s.readQueue = nil
	s.readOnlyCommitted = false
	s.resetElectionDeadline(s.lastTick)
}

func (s *State) lastIndexTerm() (uint64, uint64) {
	li := s.log.LastIndex()
	if li == 0 {
		return 0, 0
	}
	t, err := s.log.Term(li)
	if err != nil {
		return li, s.snapMeta.Term
	}
	return li, t
}

// logUpToDate compares (lastLogTerm, lastLogIndex) lexicographically (§3.2).
func (s *State) logUpToDate(term, index uint64) bool {
	li, lt := s.lastIndexTerm()
	return term > lt || (term == lt && index >= li)
}

func (s *State) send(to uint64, m wire.Message) Effect {
	m.From = s.id
	m.To = to
	// ClusterID stays 0: L4 fills it before sending (CR-5).
	return Effect{Kind: EffectSend, To: to, Msg: m}
}

func (s *State) persist(entries []storage.Entry) Effect {
	return Effect{
		Kind:      EffectPersist,
		HardState: storage.HardState{Term: s.term, Vote: s.votedFor, Commit: s.commitIndex},
		Entries:   entries,
	}
}

// ID reports the node's own id.
func (s *State) ID() uint64 { return s.id }

// Role reports the current role.
func (s *State) Role() Role { return s.role }

// Term reports the current term.
func (s *State) Term() uint64 { return s.term }

// LeaderID reports the known leader (0 = unknown).
func (s *State) LeaderID() uint64 { return s.leaderID }

// CommitIndex reports the commit index.
func (s *State) CommitIndex() uint64 { return s.commitIndex }

// AppliedIndex reports the optimistically advanced apply index.
func (s *State) AppliedIndex() uint64 { return s.appliedIndex }

// Stats returns a read-only counter snapshot.
func (s *State) Stats() Stats { return s.stats }

// ProgressOf returns a read-only progress view for one peer (I5).
func (s *State) ProgressOf(id uint64) (ProgressView, bool) {
	p, ok := s.progress[id]
	if !ok {
		return ProgressView{}, false
	}
	names := [...]string{"probe", "replicate", "snapshot"}
	return ProgressView{Match: p.match, Next: p.next, State: names[p.state], Inflight: p.inflight}, true
}

// PendingReads returns the number of pending ReadIndex requests (I7).
func (s *State) PendingReads() int { return len(s.reads) }

// Voters returns a copy of the active voter set.
func (s *State) Voters() map[uint64]bool {
	out := make(map[uint64]bool, len(s.voters))
	for id := range s.voters {
		out[id] = true
	}
	return out
}
