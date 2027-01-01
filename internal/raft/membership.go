package raft

// CCKind is the kind of a single-step membership change (docs/L3.md §1.4).
type CCKind uint64

const (
	// CCAddNode adds a voter.
	CCAddNode CCKind = 1
	// CCRemoveNode removes a voter.
	CCRemoveNode CCKind = 2
)

// ConfigChange is one single-step membership change proposal.
type ConfigChange struct {
	Kind   CCKind
	NodeID uint64
	Addr   string
}

// ProposeConfigChange proposes a single-step change; rejected while another
// change is pending, on re-add of an ever-removed node, etc. (§3.7).
func (s *State) ProposeConfigChange(cc ConfigChange) (uint64, []Effect) { return 0, nil }

// encodeVoters encodes the active membership + everRemoved set for
// SnapshotMeta.Config (docs/L3.md §1.4).
func encodeVoters(s *State) []byte { return nil }
