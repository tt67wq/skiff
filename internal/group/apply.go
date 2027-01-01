package group

import (
	"github.com/tt67wq/skiff/internal/raft"
	"github.com/tt67wq/skiff/internal/storage"
)

// doApply applies (applied, commit] in order (§3.4), delivers waiters and
// drains deferred lookups. SM.Update errors fail-stop the group.
func (g *Group) doApply(e raft.Effect) error {
	if len(e.Entries) == 0 {
		return nil
	}
	if e.Entries[0].Index != g.applied+1 {
		return errorString("group: apply not contiguous")
	}
	for _, ent := range e.Entries {
		g.applied++
		var val any
		if ent.Type == storage.EntryNormal {
			var err error
			val, err = g.cfg.SM.Update(ent.Data)
			if err != nil {
				return err
			}
			if g.roundValues == nil {
				g.roundValues = make(map[uint64]any)
			}
			g.roundValues[g.applied] = val
		}
		// ProposeAndWait waiters
		if chs, ok := g.waiters[g.applied]; ok {
			for _, ch := range chs {
				ch <- applyResult{val: val}
			}
			delete(g.waiters, g.applied)
		}
		// AwaitApplied waiters at this exact index
		if chs, ok := g.awaiters[g.applied]; ok {
			for _, ch := range chs {
				ch <- nil
			}
			delete(g.awaiters, g.applied)
		}
		// remove-self detection (§3.7): committed config change dropped us
		if ent.Type == storage.EntryConfigChange && !g.st.Voters()[g.cfg.NodeID] {
			g.removed = true
		}
	}
	// AwaitApplied waiters below the applied watermark (index gaps:
	// registered for an index that was skipped by a batch)
	for idx, chs := range g.awaiters {
		if idx <= g.applied {
			for _, ch := range chs {
				ch <- nil
			}
			delete(g.awaiters, idx)
		}
	}
	// deferred lookups (§3.4 step 4)
	kept := g.lookups[:0]
	for _, j := range g.lookups {
		if j.index > g.applied {
			kept = append(kept, j)
			continue
		}
		select {
		case <-j.ctx.Done():
			j.reply <- applyResult{nil, j.ctx.Err()}
			continue
		default:
		}
		val, err := g.cfg.SM.Lookup(j.cmd)
		j.reply <- applyResult{val, err}
	}
	g.lookups = kept
	return nil
}
