package group

import (
	"errors"
	"path/filepath"

	"github.com/tt67wq/skiff/internal/fileutil"
	"github.com/tt67wq/skiff/internal/meta"
	"github.com/tt67wq/skiff/internal/raft"
	"github.com/tt67wq/skiff/internal/snapshot"
	"github.com/tt67wq/skiff/internal/storage"
	"github.com/tt67wq/skiff/internal/wal"
)

// walOpener is the wal-open seam: recoverState only needs the logIO surface,
// so tests can install a wrapper (e.g. a short-read stub) around the real
// wal. Production always opens the real wal. Mutated only by serial tests
// before Start; the loop never reads it.
var walOpener = func(dir string, opts wal.Options) (logIO, error) {
	return wal.Open(dir, opts)
}

// deriveSeed = mix(clusterID) ^ mix(nodeID) ^ mix(salt), splitmix64 (§1).
func deriveSeed(clusterID, nodeID, salt uint64) uint64 {
	return mix64(clusterID) ^ mix64(nodeID) ^ mix64(salt)
}

func mix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// recoverState opens the stores, installs the snapshot, replays the log
// and validates (§3.1). Read-only: any failure returns an error with all
// opened resources closed.
func (g *Group) recoverState() (err error) {
	if err := fileutil.MkdirAll(g.cfg.Dir); err != nil {
		return err
	}
	ms, err := meta.New(g.cfg.Dir)
	if err != nil {
		return err
	}
	ss, err := snapshot.New(filepath.Join(g.cfg.Dir, "snapshot"))
	if err != nil {
		return err
	}
	hs, ok, err := ms.Load()
	if err != nil {
		return err
	}
	if !ok {
		hs = storage.HardState{}
	}
	snapMeta, rc, ok, err := ss.Open()
	if err != nil {
		return err
	}
	if ok {
		rerr := g.cfg.SM.RecoverFromSnapshot(rc)
		rc.Close() // P3-3: both success and error paths
		if rerr != nil {
			return rerr
		}
	} else {
		snapMeta = storage.SnapshotMeta{}
	}
	lg, err := walOpener(filepath.Join(g.cfg.Dir, "wal"), wal.Options{SegmentSize: g.cfg.WalSegmentSize})
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			lg.Close()
		}
	}()
	// clamp: legal Reset-crash state (§3.1 step 4). When the clamp raises
	// commit to the snapshot point, the log may still be the OLD one
	// (Reset step 3 pending) or already reset (marker only): both legal.
	clamped := false
	if hs.Commit < snapMeta.Index {
		hs.Commit = snapMeta.Index
		clamped = true
	}
	last, _, hasPos := lg.Last()
	if !hasPos && hs.Commit > 0 {
		return errors.New("group: log empty or broken (no position) with commit > 0; manual repair needed")
	}
	if hasPos && hs.Commit > last && !clamped {
		return errors.New("group: hs.Commit beyond log last (committed entries lost)")
	}
	if hs.Commit > snapMeta.Index {
		entries, rerr := lg.Read(snapMeta.Index+1, hs.Commit)
		if rerr != nil {
			return rerr
		}
		if uint64(len(entries)) != hs.Commit-snapMeta.Index {
			return errors.New("group: short replay (committed entries truncated)")
		}
		for _, e := range entries {
			if e.Type != storage.EntryNormal {
				continue
			}
			if _, uerr := g.cfg.SM.Update(e.Data); uerr != nil {
				return uerr
			}
		}
	}
	if len(snapMeta.Config) == 0 && len(g.cfg.Peers) == 0 {
		return errors.New("group: no membership (empty Peers and no snapshot Config)")
	}
	rcfg := g.cfg.Raft
	rcfg.ID = g.cfg.NodeID
	rcfg.Seed = deriveSeed(g.cfg.ClusterID, g.cfg.NodeID, g.cfg.Salt)
	g.log = lg
	g.meta = ms
	g.snap = ss
	g.hs = hs
	g.snapMeta = snapMeta
	g.applied = hs.Commit
	if snapMeta.Index > g.applied {
		g.applied = snapMeta.Index
	}
	g.baseView = walView{log: lg, snap: snapMeta}
	g.vs = &viewSwitch{cur: g.baseView}
	g.st = raft.NewState(rcfg, g.cfg.Peers, g.vs, hs, snapMeta)
	g.publishStatus()
	return nil
}
