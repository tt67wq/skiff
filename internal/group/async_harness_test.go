package group

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"runtime"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/tt67wq/skiff/internal/raft"
	"github.com/tt67wq/skiff/internal/storage"
	"github.com/tt67wq/skiff/internal/transport/mem"
	"github.com/tt67wq/skiff/internal/wal"
)

// ---- async snapshot test SM (T-37, docs/L4.md v5 §3.11) ----

// asyncSM implements StateMachine + AsyncSnapshotter. PrepareSnapshot
// freezes a deep copy (memory only, loop goroutine); WriteTo runs on the
// snapshot goroutine and can be gated / aborted / failed. Concurrency-safe
// (-race); goroutine ids recorded for the G1 exception check.
type asyncSM struct {
	*testSM
	mu            sync.Mutex
	prepares      int
	releases      int
	writes        int
	prepareGID    uint64
	releaseGID    uint64
	writeGIDs     []uint64
	gate          chan struct{} // non-nil: WriteTo blocks until closed or stop
	entered       chan struct{} // closed once when the first WriteTo starts
	enteredOnce   sync.Once
	selfAbort     bool // WriteTo returns ErrSnapshotAborted spontaneously
	writeErr      error
	prepErr       error
	writeDone     chan error    // current view's WriteTo return report
	writeDoneNext chan error    // installed on the NEXT PrepareSnapshot
	stopWatch     chan struct{} // non-nil: closed when WriteTo's stop closes
	ignoreStop    bool          // T-44/m13: WriteTo never selects stop; only
	// cancelWriter's Write interception stops it
}

func newAsyncSM() *asyncSM { return &asyncSM{testSM: newSM()} }

func gid() uint64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	f := bytes.Fields(buf[:n]) // "goroutine 123 [running]:..."
	if len(f) >= 2 {
		v, _ := strconv.ParseUint(string(f[1]), 10, 64)
		return v
	}
	return 0
}

func (s *asyncSM) PrepareSnapshot(idx uint64) (SnapshotView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.prepares++
	s.prepareGID = gid()
	if s.prepErr != nil {
		return nil, s.prepErr
	}
	var buf bytes.Buffer
	if err := s.testSM.SaveSnapshot(&buf); err != nil {
		return nil, err
	}
	return &asyncView{sm: s, data: buf.Bytes(), idx: idx, done: s.writeDoneNext}, nil
}

func (s *asyncSM) counters() (prepares, releases, writes int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.prepares, s.releases, s.writes
}

type asyncView struct {
	sm   *asyncSM
	data []byte
	idx  uint64
	done chan error // captured at Prepare time (race-free install)
	err  error      // WriteTo's return; sent on done from Release
}

func (v *asyncView) WriteTo(w io.Writer, stop <-chan struct{}) error {
	s := v.sm
	s.mu.Lock()
	s.writes++
	s.writeGIDs = append(s.writeGIDs, gid())
	gate := s.gate
	selfAbort := s.selfAbort
	writeErr := s.writeErr
	entered := s.entered
	done := v.done
	s.mu.Unlock()
	s.mu.Lock()
	watch := s.stopWatch
	s.stopWatch = nil
	s.mu.Unlock()
	if watch != nil {
		watchStop(stop, watch)
	}
	err := v.write(gate, selfAbort, writeErr, entered, w, stop)
	v.err = err // reported from Release (loop) — Stop waits for Release
	_ = done
	return err
}

func (v *asyncView) write(gate chan struct{}, selfAbort bool, writeErr error, entered chan struct{}, w io.Writer, stop <-chan struct{}) error {
	s := v.sm
	if entered != nil {
		s.enteredOnce.Do(func() { close(entered) })
	}
	if s.ignoreStop {
		// T-44 / m13: a stop-ignoring SM — no gate, no stop select; loop
		// writing until the WRITER returns an error (cancelWriter is the
		// only thing that can stop us), then %w-wrap per contract.
		for {
			if _, err := w.Write(v.data); err != nil {
				return fmt.Errorf("view write: %w", err)
			}
		}
	}
	if selfAbort {
		return ErrSnapshotAborted
	}
	if gate != nil {
		select {
		case <-gate:
		case <-stop:
			return ErrSnapshotAborted
		}
	}
	select {
	case <-stop:
		return ErrSnapshotAborted
	default:
	}
	if writeErr != nil {
		return writeErr
	}
	_, err := w.Write(v.data)
	return err
}

func (v *asyncView) Release() {
	v.sm.mu.Lock()
	v.sm.releases++
	v.sm.releaseGID = gid()
	v.sm.mu.Unlock()
	if v.done != nil {
		v.done <- v.err
	}
}

// probeLoopGID finds the goroutine running (*Group).loop in a stack dump.
func probeLoopGID(t *testing.T, g *Group) uint64 {
	t.Helper()
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	for _, st := range bytes.Split(buf[:n], []byte("\n\n")) {
		if bytes.Contains(st, []byte("(*Group).loop")) {
			f := bytes.Fields(st)
			if len(f) >= 2 {
				v, _ := strconv.ParseUint(string(f[1]), 10, 64)
				return v
			}
		}
	}
	t.Fatal("loop goroutine not found in stack dump")
	return 0
}

// waitSnap polls until cond or deadline, driving ticks on all nodes.
func waitSnap(t *testing.T, nodes []*testNode, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s", what)
		}
		for _, n := range nodes {
			if n != nil {
				n.tickSure()
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// proposeWaitVal proposes, waits for apply, returns this index's SM value.
func proposeWaitVal(t *testing.T, n *testNode, nodes []*testNode, cmd string) any {
	t.Helper()
	idx := proposeWait(t, n, nodes, cmd)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	val, err := n.g.LookupAfter(ctx, idx, []byte(keyOf(cmd)))
	if err != nil {
		t.Fatalf("LookupAfter(%d): %v", idx, err)
	}
	return val
}

func keyOf(cmd string) string {
	k, _, _ := bytes.Cut([]byte(cmd), []byte("="))
	return string(k)
}

// asyncTestNode starts a single node with an asyncSM installed pre-Start.
func asyncTestNode(t *testing.T, sm *asyncSM, rc raft.Config) *testNode {
	t.Helper()
	return startMemNode(t, mem.New(), 1, map[uint64]string{1: "n1"}, t.TempDir(), rc, sm)
}

// walFirstIndex opens the real wal briefly to read FirstIndex.
func walFirstIndex(t *testing.T, dir string) uint64 {
	t.Helper()
	lg, err := wal.Open(dir+"/wal", wal.Options{})
	if err != nil {
		t.Fatal(err)
	}
	fi := lg.FirstIndex()
	lg.Close()
	return fi
}

// contextWithTimeout is a tiny alias used by async subtests.
func contextWithTimeout(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), d)
}

// snapshotDataOf serializes an SM into snapshot bytes (scratch, no store).
func snapshotDataOf(t *testing.T, sm StateMachine) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := sm.SaveSnapshot(&buf); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// postSaveSnap wraps a snapIO: Save signals 'saved' AFTER the real Save
// returns (file renamed) and blocks on 'post' before returning, holding
// back the worker's completion event (T-35 P3-3 deterministic race).
type postSaveSnap struct {
	snapIO
	saved    chan struct{}
	post     chan struct{}
	once     sync.Once
	stopSeen chan struct{} // closed when the captured stop channel closes
}

func (p *postSaveSnap) Save(meta storage.SnapshotMeta, fn func(io.Writer) error) error {
	err := p.snapIO.Save(meta, fn)
	p.once.Do(func() { close(p.saved) })
	<-p.post
	return err
}

// watchStop observes a stop channel from the test side (no loop fields).
func watchStop(stop <-chan struct{}, seen chan struct{}) {
	go func() {
		<-stop
		close(seen)
	}()
}
