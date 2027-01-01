package group

import "github.com/tt67wq/skiff/internal/raft"

func (g *Group) doPersist(e raft.Effect) error      { return errNotImplemented }
func (g *Group) doCommit(e raft.Effect) error       { return errNotImplemented }
func (g *Group) doTruncate(e raft.Effect) error     { return errNotImplemented }
func (g *Group) doTakeSnapshot(e raft.Effect) error { return errNotImplemented }
func (g *Group) doCompact(e raft.Effect) error      { return errNotImplemented }
func (g *Group) doReset(e raft.Effect) error        { return errNotImplemented }
