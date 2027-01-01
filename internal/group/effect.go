package group

import "github.com/tt67wq/skiff/internal/raft"

// execEffects dispatches effects in L3 order (§3.3).
func (g *Group) execEffects(effs []raft.Effect) error { return errNotImplemented }

// mergePersists merges proposal-round Persists: Entries concatenated
// (contiguous), HardState Term/Vote from the LAST, Commit from the FIRST
// (§3.2 step 4 — last Commit would outrun unsynced entries).
func mergePersists(ps []raft.Effect) raft.Effect { return raft.Effect{} }
