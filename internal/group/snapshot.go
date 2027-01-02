package group

import (
	"errors"
	"io"
)

// AsyncSnapshotter is the optional async-snapshot capability (docs/L4.md
// v5 §1/§3.11): a Config.SM implementing it moves snapshot WRITING off the
// loop goroutine. PrepareSnapshot runs on the loop (memory-only); WriteTo
// runs on the snapshot goroutine; Release runs on the loop exactly once
// after WriteTo returns.
type AsyncSnapshotter interface {
	PrepareSnapshot(idx uint64) (SnapshotView, error)
}

// SnapshotView is a frozen checkpoint of the SM at idx.
type SnapshotView interface {
	WriteTo(w io.Writer, stop <-chan struct{}) error
	Release()
}

// ErrSnapshotAborted marks a deliberate snapshot abort: WriteTo must
// return it (possibly %w-wrapped) once stop is closed; L4 discards and
// retries instead of fail-stopping (D-L4-17).
var ErrSnapshotAborted = errors.New("group: snapshot aborted")
