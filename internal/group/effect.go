package group

import (
	"bytes"
	"io"

	"github.com/tt67wq/skiff/internal/raft"
	"github.com/tt67wq/skiff/internal/storage"
	"github.com/tt67wq/skiff/internal/wire"
)

// execEffects dispatches effects in L3 order (§3.3). Send effects are
// accumulated per peer within this round and flushed at the end, keeping
// per-peer effect order; all local IO happens before any Send leaves.
func (g *Group) execEffects(effs []raft.Effect) error {
	out := make(map[uint64][]wire.Message)
	var order []uint64
	g.snapDataCache = nil
	// fresh per-round apply-value table (P1-1)
	g.roundValues = make(map[uint64]any)
	// Commit coalescing within one round: hs.Commit is monotone and every
	// committed index is already synced (merged Persist ran first), so
	// only the highest Commit needs a MetaStore.Save (G3: <= 2 per round).
	var pendingCommit uint64
	for _, e := range effs {
		if g.failed != nil {
			return g.failed
		}
		var err error
		switch e.Kind {
		case raft.EffectPersist:
			err = g.doPersist(e)
		case raft.EffectCommit:
			if e.Index > pendingCommit {
				pendingCommit = e.Index
			}
			continue
		case raft.EffectTruncateAfter:
			err = g.doTruncate(e)
		case raft.EffectApply:
			err = g.doApply(e)
		case raft.EffectTakeSnapshot:
			err = g.doTakeSnapshot(e)
		case raft.EffectCompactBefore:
			err = g.doCompact(e)
		case raft.EffectReset:
			err = g.doReset(e)
		case raft.EffectSend:
			m := e.Msg
			m.ClusterID = g.cfg.ClusterID
			if m.Type == wire.InstallSnapshot {
				m, err = g.fillSnapshot(m)
				if err != nil {
					g.fail(err)
					return err
				}
			}
			if _, seen := out[e.To]; !seen {
				order = append(order, e.To)
			}
			out[e.To] = append(out[e.To], m)
			continue
		case raft.EffectReadyToRead:
			rr := ReadReady{Index: e.Index, Ctx: e.Ctx}
			if len(g.readyWait) > 0 {
				ch := g.readyWait[0]
				g.readyWait = g.readyWait[1:]
				ch <- readyResult{rr: rr}
			} else {
				g.readyQ = append(g.readyQ, rr)
			}
			continue
		default:
			err = errBadKind
		}
		if err != nil {
			g.fail(err)
			return err
		}
	}
	if pendingCommit > g.hs.Commit {
		if err := g.doCommit(raft.Effect{Index: pendingCommit}); err != nil {
			g.fail(err)
			return err
		}
	}
	g.flushSends(out, order)
	g.snapDataCache = nil
	return nil
}

// fillSnapshot loads Snapshot.Data for InstallSnapshot (§3.5); one read
// per round, index must match L3's snapMeta.
func (g *Group) fillSnapshot(m wire.Message) (wire.Message, error) {
	if m.Snapshot == nil {
		return m, errBadKind
	}
	if g.snapDataCache != nil && g.snapDataCache.Meta.Index == m.Snapshot.Meta.Index {
		cp := *m.Snapshot
		cp.Data = g.snapDataCache.Data
		m.Snapshot = &cp
		return m, nil
	}
	meta, rc, ok, err := g.snap.Open()
	if err != nil {
		return m, err
	}
	if !ok {
		return m, errorString("group: InstallSnapshot without stored snapshot")
	}
	data, rerr := io.ReadAll(rc)
	rc.Close() // P3-3: closed on both paths
	if rerr != nil {
		return m, rerr
	}
	if meta.Index != m.Snapshot.Meta.Index {
		return m, errorString("group: snapshot index mismatch")
	}
	cp := *m.Snapshot
	cp.Meta = meta
	cp.Data = data
	m.Snapshot = &cp
	g.snapDataCache = &cp
	return m, nil
}

// mergePersists merges proposal-round Persists (§3.2 step 4): Entries
// concatenated (contiguity asserted by overlay.Add), HardState Term/Vote
// from the LAST, Commit from the FIRST (last Commit would outrun unsynced
// entries — P2-1b/P2-4).
func mergePersists(ps []raft.Effect) raft.Effect {
	merged := ps[0]
	firstCommit := ps[0].HardState.Commit
	var entries []storage.Entry
	for i, p := range ps {
		entries = append(entries, p.Entries...)
		if i == len(ps)-1 {
			merged.HardState = p.HardState
		}
	}
	merged.HardState.Commit = firstCommit
	merged.Entries = entries
	return merged
}

var _ = bytes.NewReader
