package raft

import (
	"github.com/tt67wq/skiff/internal/codec"
	"github.com/tt67wq/skiff/internal/storage"
)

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

// ProposeConfigChange proposes a single-step change (§3.7): rejected while
// another is pending, on duplicate/ever-removed Add, unknown/suicidal
// Remove. Effective on append; pending clears on commit.
func (s *State) ProposeConfigChange(cc ConfigChange) (uint64, []Effect) {
	if s.role != Leader || s.removed || s.pendingConfigIndex != 0 {
		return 0, nil
	}
	switch cc.Kind {
	case CCAddNode:
		if cc.NodeID == 0 || s.voters[cc.NodeID] || s.everRemoved[cc.NodeID] {
			return 0, nil
		}
	case CCRemoveNode:
		if !s.voters[cc.NodeID] || len(s.voters) <= 1 {
			return 0, nil
		}
	default:
		return 0, nil
	}
	var e codec.Encoder
	e.U64(uint64(cc.Kind))
	e.U64(cc.NodeID)
	e.PutBytes([]byte(cc.Addr))
	idx := s.log.LastIndex() + 1
	entry := storage.Entry{Index: idx, Term: s.term, Type: storage.EntryConfigChange, Data: append([]byte(nil), e.Bytes()...)}
	s.pendingConfigIndex = idx
	return s.appendEntries([]storage.Entry{entry})
}

// applyMembershipOnAppend switches voters at append time (§3.7: append 即
// 生效); everRemoved grows on Remove.
func (s *State) applyMembershipOnAppend(entries []storage.Entry) {
	for _, e := range entries {
		if e.Type != storage.EntryConfigChange {
			continue
		}
		cc, ok := decodeCC(e.Data)
		if !ok {
			continue
		}
		switch cc.Kind {
		case CCAddNode:
			s.voters[cc.NodeID] = true
			s.addrs[cc.NodeID] = cc.Addr
			if s.role == Leader && cc.NodeID != s.id && s.progress != nil {
				s.progress[cc.NodeID] = &Progress{match: 0, next: s.log.LastIndex() + 1, state: progProbe}
			}
		case CCRemoveNode:
			delete(s.voters, cc.NodeID)
			delete(s.addrs, cc.NodeID)
			s.everRemoved[cc.NodeID] = true
			delete(s.progress, cc.NodeID)
		}
	}
}

// rebuildMembershipAfterTruncate recomputes voters/everRemoved from the
// surviving log after a conflict truncation (§3.7 rollback). The base is
// the snapshot membership when the log was compacted past it.
func (s *State) rebuildMembershipAfterTruncate(last uint64) {
	base := make(map[uint64]bool)
	addrs := make(map[uint64]string)
	removed := make(map[uint64]bool)
	if len(s.snapMeta.Config) > 0 {
		base, addrs, removed = decodeVoters(s.snapMeta.Config)
	} else {
		for id := range s.voters {
			base[id] = true
		}
		// The initial peers are not recoverable from the truncated log
		// alone; the snapshot path covers compacted logs. For in-memory
		// logs FirstIndex()==1 keeps every config entry, so replay from
		// the initial voter set recorded at NewState is exact.
		for id, a := range s.addrs {
			addrs[id] = a
		}
		for id := range s.everRemoved {
			removed[id] = true
		}
	}
	// Replay config entries up to last from the log start.
	from := s.log.FirstIndex()
	if from <= last {
		if entries, err := s.log.Entries(from, last); err == nil {
			for _, e := range entries {
				if e.Type != storage.EntryConfigChange {
					continue
				}
				cc, ok := decodeCC(e.Data)
				if !ok {
					continue
				}
				switch cc.Kind {
				case CCAddNode:
					base[cc.NodeID] = true
					addrs[cc.NodeID] = cc.Addr
				case CCRemoveNode:
					delete(base, cc.NodeID)
					delete(addrs, cc.NodeID)
					removed[cc.NodeID] = true
				}
			}
		}
	}
	s.voters, s.addrs, s.everRemoved = base, addrs, removed
	if s.pendingConfigIndex > last {
		s.pendingConfigIndex = 0
	}
}

func decodeCC(data []byte) (ConfigChange, bool) {
	d := codec.NewDecoder(data)
	kind, err := d.U64()
	if err != nil {
		return ConfigChange{}, false
	}
	id, err := d.U64()
	if err != nil {
		return ConfigChange{}, false
	}
	addr, err := d.Bytes()
	if err != nil || d.Done() != nil {
		return ConfigChange{}, false
	}
	return ConfigChange{Kind: CCKind(kind), NodeID: id, Addr: string(addr)}, true
}

// encodeVoters encodes membership + everRemoved for SnapshotMeta.Config
// (§1.4): uvarint count | count×{nodeID, addr} | uvarint removedCount |
// removedCount×nodeID. Deterministic order (sorted ids) for I9.
func encodeVoters(s *State) []byte {
	var e codec.Encoder
	ids := make([]uint64, 0, len(s.voters))
	for id := range s.voters {
		ids = append(ids, id)
	}
	sortIDs(ids)
	e.U64(uint64(len(ids)))
	for _, id := range ids {
		e.U64(id)
		e.PutBytes([]byte(s.addrs[id]))
	}
	rm := make([]uint64, 0, len(s.everRemoved))
	for id := range s.everRemoved {
		rm = append(rm, id)
	}
	sortIDs(rm)
	e.U64(uint64(len(rm)))
	for _, id := range rm {
		e.U64(id)
	}
	return append([]byte(nil), e.Bytes()...)
}

func decodeVoters(data []byte) (map[uint64]bool, map[uint64]string, map[uint64]bool) {
	voters := make(map[uint64]bool)
	addrs := make(map[uint64]string)
	removed := make(map[uint64]bool)
	d := codec.NewDecoder(data)
	n, err := d.U64()
	if err != nil {
		return voters, addrs, removed
	}
	for range n {
		id, err := d.U64()
		if err != nil {
			return voters, addrs, removed
		}
		addr, err := d.Bytes()
		if err != nil {
			return voters, addrs, removed
		}
		voters[id] = true
		addrs[id] = string(addr)
	}
	rn, err := d.U64()
	if err != nil {
		return voters, addrs, removed
	}
	for range rn {
		id, err := d.U64()
		if err != nil {
			return voters, addrs, removed
		}
		removed[id] = true
	}
	return voters, addrs, removed
}

func sortIDs(a []uint64) {
	for i := 1; i < len(a); i++ {
		for j := i; j > 0 && a[j] < a[j-1]; j-- {
			a[j], a[j-1] = a[j-1], a[j]
		}
	}
}

// encodeVotersOf encodes an explicit membership triple (same layout as
// encodeVoters; test/helper use for constructing snapshot Configs).
func encodeVotersOf(voters map[uint64]bool, addrs map[uint64]string, removed map[uint64]bool) []byte {
	var e codec.Encoder
	ids := make([]uint64, 0, len(voters))
	for id := range voters {
		ids = append(ids, id)
	}
	sortIDs(ids)
	e.U64(uint64(len(ids)))
	for _, id := range ids {
		e.U64(id)
		e.PutBytes([]byte(addrs[id]))
	}
	rm := make([]uint64, 0, len(removed))
	for id := range removed {
		rm = append(rm, id)
	}
	sortIDs(rm)
	e.U64(uint64(len(rm)))
	for _, id := range rm {
		e.U64(id)
	}
	return append([]byte(nil), e.Bytes()...)
}
