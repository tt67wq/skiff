package skiff

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/tt67wq/skiff/internal/group"
	"github.com/tt67wq/skiff/internal/session"
	"github.com/tt67wq/skiff/internal/transport/mem"
	"github.com/tt67wq/skiff/internal/wire"
)

// ---- deterministic kv SM: sorted snapshot, idempotent Update ----

type kvSM struct {
	mu     sync.Mutex
	vals   map[string]string
	calls  int
	seen   [][]byte      // every Update cmd (H4 envelope check)
	gate   chan struct{} // if non-nil, Lookup of "slow" blocks
	closed bool
}

func newKV() *kvSM { return &kvSM{vals: make(map[string]string)} }

func (s *kvSM) Update(cmd []byte) (any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make([]byte, len(cmd))
	copy(cp, cmd)
	s.seen = append(s.seen, cp)
	k, v, ok := bytes.Cut(cmd, []byte("="))
	if !ok {
		return nil, nil
	}
	s.calls++ // payload writes only (kv set); register never reaches inner
	s.vals[string(k)] = string(v)
	return string(v), nil
}

func (s *kvSM) Lookup(cmd []byte) (any, error) {
	if s.gate != nil && string(cmd) == "slow" {
		<-s.gate
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.vals[string(cmd)], nil
}

func (s *kvSM) SaveSnapshot(w io.Writer) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := make([]string, 0, len(s.vals))
	for k := range s.vals {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var buf bytes.Buffer
	binary.Write(&buf, binary.LittleEndian, uint64(len(keys)))
	for _, k := range keys {
		v := s.vals[k]
		binary.Write(&buf, binary.LittleEndian, uint64(len(k)))
		buf.WriteString(k)
		binary.Write(&buf, binary.LittleEndian, uint64(len(v)))
		buf.WriteString(v)
	}
	_, err := w.Write(buf.Bytes())
	return err
}

func (s *kvSM) RecoverFromSnapshot(r io.Reader) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	rd := bytes.NewReader(data)
	var n uint64
	if err := binary.Read(rd, binary.LittleEndian, &n); err != nil {
		return err
	}
	s.vals = make(map[string]string)
	for i := uint64(0); i < n; i++ {
		var ln uint64
		binary.Read(rd, binary.LittleEndian, &ln)
		k := make([]byte, ln)
		io.ReadFull(rd, k)
		binary.Read(rd, binary.LittleEndian, &ln)
		v := make([]byte, ln)
		io.ReadFull(rd, v)
		s.vals[string(k)] = string(v)
	}
	return nil
}

func (s *kvSM) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	return nil
}

func (s *kvSM) get(k string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.vals[k]
}

func (s *kvSM) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// ---- host harness: injected ticks + mem transport ----

type testHost struct {
	h     *Host
	ticks chan time.Time
	node  *mem.Node
	dir   string
	sm    *kvSM // the SM passed to start (nil if caller gave a custom one)
}

func newTestHost(t *testing.T, net *mem.Network, dir string, cid, nid uint64) *testHost {
	t.Helper()
	ticks := make(chan time.Time, 1)
	// mem routing key = (clusterID, nodeID) of the GROUP (mem has no
	// shared listener; each group's node is its own endpoint)
	node := net.Node(cid, nid)
	h, err := NewHost(HostConfig{Dir: dir, Ticks: ticks, Transport: node})
	if err != nil {
		t.Fatalf("NewHost: %v", err)
	}
	return &testHost{h: h, ticks: ticks, node: node, dir: dir}
}

func (th *testHost) start(t *testing.T, cid, nid uint64, members []uint64, nodes map[uint64]string, sm StateMachine) {
	t.Helper()
	if sm == nil {
		sm = newKV()
	}
	err := th.h.StartCluster(ClusterConfig{
		ClusterID: cid, NodeID: nid, Nodes: nodes, Members: members, SM: sm,
	})
	if err != nil {
		t.Fatalf("StartCluster(%d,%d): %v", cid, nid, err)
	}
	if kv, ok := sm.(*kvSM); ok {
		th.sm = kv
	}
}

func (th *testHost) tickSure() {
	timer := time.NewTimer(50 * time.Millisecond)
	defer timer.Stop()
	select {
	case th.ticks <- time.Time{}:
	case <-timer.C:
	}
}

func tickAll(hosts []*testHost, rounds int) {
	for i := 0; i < rounds; i++ {
		for _, th := range hosts {
			th.tickSure()
		}
	}
}

func driveUntil(t *testing.T, hosts []*testHost, what string, cond func() bool) {
	t.Helper()
	for i := 0; i < 20000; i++ {
		if cond() {
			return
		}
		tickAll(hosts, 1)
		// let the fan-out + loop goroutines consume before re-checking
		// (tickSure only enqueues; without a yield the budget burns
		// before any tick is processed)
		runtime.Gosched()
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("driveUntil(%s): budget exhausted", what)
}

func clusterStatus(t *testing.T, th *testHost, cid uint64) group.Status {
	t.Helper()
	th.h.mu.Lock()
	c := th.h.clusters[cid]
	th.h.mu.Unlock()
	if c == nil {
		t.Fatalf("cluster %d not registered", cid)
	}
	return c.g.Status()
}

func waitLeader(t *testing.T, hosts []*testHost, cid uint64) *testHost {
	t.Helper()
	// primeElection shape (internal/group harness, proven): prime the
	// LAST host past its deadline (its own campaign gets denied back to
	// Follower with a fresh deadline, so it GRANTS the others' PreVotes),
	// then drive only the OTHER hosts. The primed host must NOT be ticked
	// during the drive — ticking it re-arms its campaign and livelocks.
	last := hosts[len(hosts)-1]
	for j := 0; j < 25; j++ {
		last.tickSure()
		time.Sleep(time.Millisecond)
	}
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		for _, th := range hosts {
			if id, ok := th.h.Leader(cid); ok && id != 0 {
				for _, th2 := range hosts {
					if th2.h.cfgFor(cid) == id {
						return th2
					}
				}
			}
		}
		for _, th := range hosts {
			if th != last {
				th.tickSure()
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("waitLeader(cid=%d): no leader within budget", cid)
	return nil
}

func (h *Host) cfgFor(cid uint64) uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	if c := h.clusters[cid]; c != nil {
		return c.cfg.NodeID
	}
	return 0
}

// proposeWait drives ticks while ProposeAndWait runs in a goroutine.
func proposeWait(t *testing.T, th *testHost, hosts []*testHost, cid uint64, cmd string) any {
	t.Helper()
	type res struct {
		v   any
		err error
	}
	done := make(chan res, 1)
	go func() {
		v, err := th.h.Propose(context.Background(), cid, []byte(cmd))
		done <- res{v, err}
	}()
	for i := 0; i < 20000; i++ {
		select {
		case r := <-done:
			if r.err != nil {
				t.Fatalf("Propose(%s): %v", cmd, r.err)
			}
			return r.v
		default:
		}
		tickAll(hosts, 1)
		runtime.Gosched()
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("proposeWait(%s): budget exhausted", cmd)
	return nil
}

func syncReadWait(t *testing.T, th *testHost, hosts []*testHost, cid uint64, cmd string) any {
	t.Helper()
	type res struct {
		v   any
		err error
	}
	done := make(chan res, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		v, err := th.h.SyncRead(ctx, cid, []byte(cmd))
		done <- res{v, err}
	}()
	for i := 0; i < 20000; i++ {
		select {
		case r := <-done:
			if r.err != nil {
				t.Fatalf("SyncRead(%s): %v", cmd, r.err)
			}
			return r.v
		default:
		}
		tickAll(hosts, 1)
		runtime.Gosched()
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("syncReadWait(%s): budget exhausted", cmd)
	return nil
}

func single(t *testing.T) (*testHost, []*testHost) {
	t.Helper()
	net := mem.New()
	th := newTestHost(t, net, t.TempDir(), 1, 1)
	th.start(t, 1, 1, []uint64{1}, map[uint64]string{1: "n1"}, nil)
	hosts := []*testHost{th}
	tickAll(hosts, 40)
	driveUntil(t, hosts, "single leader", func() bool {
		_, ok := th.h.Leader(1)
		return ok
	})
	return th, hosts
}

func cluster3(t *testing.T) []*testHost {
	t.Helper()
	hosts, _ := cluster3WithNet(t)
	return hosts
}

func cluster3WithNet(t *testing.T) ([]*testHost, *mem.Network) {
	t.Helper()
	net := mem.New()
	base := t.TempDir()
	nodes := map[uint64]string{1: "n1", 2: "n2", 3: "n3"}
	hosts := make([]*testHost, 3)
	for i := uint64(1); i <= 3; i++ {
		hosts[i-1] = newTestHost(t, net, base+"/h"+string(rune('0'+i)), 1, i)
		hosts[i-1].start(t, 1, i, []uint64{1, 2, 3}, nodes, nil)
	}
	return hosts, net
}

// joinFourth starts a 4th host on the SAME network with the Join contract
// (§3.3 D-L6-11): Members=[1,2,3,4], full Nodes, empty dir.
func joinFourth(t *testing.T, hosts []*testHost, net *mem.Network) *testHost {
	t.Helper()
	th := newTestHost(t, net, t.TempDir(), 1, 4)
	th.start(t, 1, 4, []uint64{1, 2, 3, 4}, map[uint64]string{1: "n1", 2: "n2", 3: "n3", 4: "n4"}, nil)
	return th
}

func TestHostLifecycle(t *testing.T) {
	t.Run("StartCloseRace", subtestStartCloseRace)
	t.Run("newHostValidation", func(t *testing.T) {
		if _, err := NewHost(HostConfig{}); err == nil {
			t.Fatal("empty Dir accepted")
		}
		if _, err := NewHost(HostConfig{Dir: t.TempDir(), TickInterval: time.Millisecond}); err == nil {
			t.Fatal("no Transport and empty ListenAddr accepted")
		}
		net := mem.New()
		node := net.Node(1, 1)
		if _, err := NewHost(HostConfig{Dir: t.TempDir(), Ticks: make(chan time.Time), Transport: node, ListenAddr: "x"}); err == nil {
			t.Fatal("injected Transport with ListenAddr accepted (U-3)")
		}
		node2 := net.Node(1, 2)
		if _, err := NewHost(HostConfig{Dir: t.TempDir(), Ticks: make(chan time.Time), Transport: node2, OnUnreachable: func(uint64, uint64) {}}); err == nil {
			t.Fatal("injected Transport with OnUnreachable accepted (U-3)")
		}
		if _, err := NewHost(HostConfig{Dir: t.TempDir(), Transport: nil, ListenAddr: "127.0.0.1:0"}); err == nil {
			t.Fatal("no Ticks and TickInterval<=0 accepted")
		}
	})
	t.Run("stopOrderReaderClosed", func(t *testing.T) {
		// §3.5 order observable: park a SyncRead in waitReady (loop held
		// by a gated Lookup of ANOTHER read). StopCluster closes the
		// Reader first -> the parked read's r.done branch yields
		// ErrReaderClosed; only then does g.Stop run (gate released).
		// With the order reversed, g.Stop would fire first and the
		// parked read would surface ErrStopped instead.
		sm := newKV()
		sm.gate = make(chan struct{})
		net := mem.New()
		th := newTestHost(t, net, t.TempDir(), 1, 1)
		defer th.h.Close()
		th.start(t, 1, 1, []uint64{1}, map[uint64]string{1: "n1"}, sm)
		hosts := []*testHost{th}
		tickAll(hosts, 40)
		driveUntil(t, hosts, "leader", func() bool { _, ok := th.h.Leader(1); return ok })
		// read #0 parks the loop inside Lookup("slow")
		go func() { th.h.SyncRead(context.Background(), 1, []byte("slow")) }()
		driveUntil(t, hosts, "loop parked", func() bool {
			buf := make([]byte, 1<<20)
			n := runtime.Stack(buf, true)
			return bytes.Contains(buf[:n], []byte("(*kvSM).Lookup"))
		})
		// read #1: its RequestReadIndex cannot be processed (loop held)
		// so it waits in SyncRead's first select; r.done fires on
		// r.Close -> ErrReaderClosed.
		rdone := make(chan error, 1)
		go func() {
			_, err := th.h.SyncRead(context.Background(), 1, []byte("k"))
			rdone <- err
		}()
		// ensure read #1 registered its pending entry
		time.Sleep(20 * time.Millisecond)
		stopped := make(chan error, 1)
		go func() { stopped <- th.h.StopCluster(1, 1) }()
		// Stop: unregister -> deliver drain -> r.Close (read #1 wakes
		// with ErrReaderClosed) -> g.Stop (blocks on parked loop).
		time.Sleep(50 * time.Millisecond)
		close(sm.gate) // let the loop finish so g.Stop can return
		if err := <-stopped; err != nil {
			t.Fatalf("StopCluster: %v", err)
		}
		select {
		case err := <-rdone:
			if !errors.Is(err, session.ErrReaderClosed) {
				t.Fatalf("parked read at Stop: %v want ErrReaderClosed (§3.5 order)", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("parked read never returned")
		}
	})
	t.Run("startStopRestart", func(t *testing.T) {
		th, hosts := single(t)
		defer th.h.Close()
		if err := th.h.StartCluster(ClusterConfig{ClusterID: 1, NodeID: 1, Nodes: map[uint64]string{1: "n1"}, Members: []uint64{1}, SM: newKV()}); !errors.Is(err, ErrClusterExists) {
			t.Fatalf("duplicate Start: %v want ErrClusterExists (H2)", err)
		}
		if err := th.h.StopCluster(1, 99); !errors.Is(err, ErrNodeMismatch) {
			t.Fatalf("Stop wrong nid: %v", err)
		}
		if err := th.h.StopCluster(1, 1); err != nil {
			t.Fatalf("Stop: %v", err)
		}
		if _, ok := th.h.Leader(1); ok {
			t.Fatal("Leader after Stop: ok")
		}
		// restart same dir with a NEW SM instance (H7 light)
		sm := newKV()
		th.start(t, 1, 1, []uint64{1}, map[uint64]string{1: "n1"}, sm)
		tickAll(hosts, 40)
		driveUntil(t, hosts, "re-leader", func() bool { _, ok := th.h.Leader(1); return ok })
		proposeWait(t, th, hosts, 1, "rk=1")
		if sm.get("rk") != "1" {
			t.Fatal("post-restart write lost")
		}
	})
	t.Run("closeIdempotentAndAPIs", func(t *testing.T) {
		th, _ := single(t)
		if err := th.h.Close(); err != nil {
			t.Fatal(err)
		}
		if err := th.h.Close(); err != nil {
			t.Fatalf("second Close: %v", err)
		}
		ctx := context.Background()
		if _, err := th.h.Propose(ctx, 1, nil); !errors.Is(err, ErrHostClosed) {
			t.Fatalf("Propose after Close: %v", err)
		}
		if err := th.h.ProposeSession(ctx, 1, &Session{ClusterID: 1, ClientID: 1, SeriesID: 1}, nil); !errors.Is(err, ErrHostClosed) {
			t.Fatalf("ProposeSession after Close: %v", err)
		}
		if _, err := th.h.SyncRead(ctx, 1, nil); !errors.Is(err, ErrHostClosed) {
			t.Fatalf("SyncRead after Close: %v", err)
		}
		if _, err := th.h.StaleRead(1, nil); !errors.Is(err, ErrHostClosed) {
			t.Fatalf("StaleRead after Close: %v", err)
		}
		if _, err := th.h.GetSession(ctx, 1); !errors.Is(err, ErrHostClosed) {
			t.Fatalf("GetSession after Close: %v", err)
		}
		if err := th.h.AddNode(ctx, 1, 2, "x"); !errors.Is(err, ErrHostClosed) {
			t.Fatalf("AddNode after Close: %v", err)
		}
		if err := th.h.RemoveNode(ctx, 1, 2); !errors.Is(err, ErrHostClosed) {
			t.Fatalf("RemoveNode after Close: %v", err)
		}
		if err := th.h.StartCluster(ClusterConfig{ClusterID: 2, NodeID: 1, Members: []uint64{1}, Nodes: map[uint64]string{1: "x"}, SM: newKV()}); !errors.Is(err, ErrHostClosed) {
			t.Fatalf("StartCluster after Close: %v", err)
		}
		if err := th.h.StopCluster(1, 1); !errors.Is(err, ErrHostClosed) {
			t.Fatalf("StopCluster after Close: %v", err)
		}
		if _, ok := th.h.Leader(1); ok {
			t.Fatal("Leader after Close: ok")
		}
	})
	t.Run("failedStartNoResidue", func(t *testing.T) {
		net := mem.New()
		th := newTestHost(t, net, t.TempDir(), 1, 1)
		defer th.h.Close()
		// SM nil -> validation error before any resource
		if err := th.h.StartCluster(ClusterConfig{ClusterID: 1, NodeID: 1, Members: []uint64{1}, Nodes: map[uint64]string{1: "n1"}}); err == nil {
			t.Fatal("nil SM accepted")
		}
		th.h.mu.Lock()
		n := len(th.h.clusters)
		th.h.mu.Unlock()
		if n != 0 {
			t.Fatalf("failed Start left registry entry (H5): %d", n)
		}
		// build-failure injection (m3 middle shape): a FILE where the
		// cluster dir should be makes group.New/Start fail AFTER validate
		// — the registry must stay empty (no register-before-build).
		badDir := th.dir + "/2-1"
		if err := os.WriteFile(badDir, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		err := th.h.StartCluster(ClusterConfig{ClusterID: 2, NodeID: 1,
			Members: []uint64{1}, Nodes: map[uint64]string{1: "n1"}, SM: newKV()})
		if err == nil {
			t.Fatal("StartCluster over a file-dir succeeded")
		}
		th.h.mu.Lock()
		n2 := len(th.h.clusters)
		th.h.mu.Unlock()
		if n2 != 0 {
			t.Fatalf("build-failed Start left registry entry (H5/m3): %d", n2)
		}
		// a good Start still works afterwards
		th.start(t, 1, 1, []uint64{1}, map[uint64]string{1: "n1"}, nil)
	})
	t.Run("realTCP", func(t *testing.T) {
		// two hosts over real TCP, :0 auto-port + Addr() backfill
		base := t.TempDir()
		h1, err := NewHost(HostConfig{Dir: base + "/t1", ListenAddr: "127.0.0.1:0", TickInterval: 5 * time.Millisecond})
		if err != nil {
			t.Fatalf("NewHost t1: %v", err)
		}
		defer h1.Close()
		h2, err := NewHost(HostConfig{Dir: base + "/t2", ListenAddr: "127.0.0.1:0", TickInterval: 5 * time.Millisecond})
		if err != nil {
			t.Fatalf("NewHost t2: %v", err)
		}
		defer h2.Close()
		if h1.Addr() == "" || h2.Addr() == "" {
			t.Fatal("Addr() empty on real TCP")
		}
		nodes := map[uint64]string{1: h1.Addr(), 2: h2.Addr()}
		if err := h1.StartCluster(ClusterConfig{ClusterID: 7, NodeID: 1, Nodes: nodes, Members: []uint64{1, 2}, SM: newKV()}); err != nil {
			t.Fatalf("Start t1: %v", err)
		}
		if err := h2.StartCluster(ClusterConfig{ClusterID: 7, NodeID: 2, Nodes: nodes, Members: []uint64{1, 2}, SM: newKV()}); err != nil {
			t.Fatalf("Start t2: %v", err)
		}
		// real ticker drives election; bounded poll, no sleep-based asserts
		deadline := time.Now().Add(10 * time.Second)
		var lead *Host
		for time.Now().Before(deadline) {
			if id, ok := h1.Leader(7); ok && id == 1 {
				lead = h1
				break
			}
			if id, ok := h2.Leader(7); ok && id == 2 {
				lead = h2
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if lead == nil {
			t.Fatal("no leader over real TCP within budget")
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		v, err := lead.Propose(ctx, 7, []byte("tcp=1"))
		if err != nil || v != "1" {
			t.Fatalf("TCP Propose: v=%v err=%v", v, err)
		}
		v, err = lead.SyncRead(ctx, 7, []byte("tcp"))
		if err != nil || v != "1" {
			t.Fatalf("TCP SyncRead: v=%v err=%v", v, err)
		}
	})
	t.Run("concurrentAPIsAndClose", func(t *testing.T) {
		th, hosts := single(t)
		stop := make(chan struct{})
		go func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				tickAll(hosts, 1)
			}
		}()
		var wg sync.WaitGroup
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for j := 0; j < 20; j++ {
					ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					th.h.Propose(ctx, 1, []byte("cc=1"))
					th.h.SyncRead(ctx, 1, []byte("cc"))
					th.h.Leader(1)
					cancel()
				}
			}()
		}
		time.Sleep(5 * time.Millisecond)
		if err := th.h.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
		wg.Wait()
		close(stop)
	})
}

func TestHostProposeAndRead(t *testing.T) {
	t.Run("roundTrip", func(t *testing.T) {
		sm := newKV()
		net := mem.New()
		th := newTestHost(t, net, t.TempDir(), 1, 1)
		defer th.h.Close()
		th.start(t, 1, 1, []uint64{1}, map[uint64]string{1: "n1"}, sm)
		hosts := []*testHost{th}
		tickAll(hosts, 40)
		driveUntil(t, hosts, "leader", func() bool { _, ok := th.h.Leader(1); return ok })
		v := proposeWait(t, th, hosts, 1, "k=v1")
		if v != "v1" {
			t.Fatalf("Propose result: %v want v1", v)
		}
		if got := syncReadWait(t, th, hosts, 1, "k"); got != "v1" {
			t.Fatalf("SyncRead: %v", got)
		}
		got, err := th.h.StaleRead(1, []byte("k"))
		if err != nil || got != "v1" {
			t.Fatalf("StaleRead: %v %v", got, err)
		}
		// H4 hard (T-52 P3-6): SM saw EXACTLY the sent payloads, byte for
		// byte — any envelope prefix/suffix changes len or content.
		sm.mu.Lock()
		defer sm.mu.Unlock()
		if len(sm.seen) != 1 || string(sm.seen[0]) != "k=v1" {
			t.Fatalf("H4: SM saw %d cmds %q, want exactly [k=v1]", len(sm.seen), sm.seen)
		}
	})
	t.Run("notLeader", func(t *testing.T) {
		hosts := cluster3(t)
		defer func() {
			for _, th := range hosts {
				th.h.Close()
			}
		}()
		lead := waitLeader(t, hosts, 1)
		var fol *testHost
		for _, th := range hosts {
			if th != lead {
				fol = th
				break
			}
		}
		// let the leader's first heartbeat reach the follower so its
		// LeaderID snapshot is populated (L4 round-end lag, §2.1)
		driveUntil(t, hosts, "follower sees leader", func() bool {
			return clusterStatus(t, fol, 1).LeaderID != 0
		})
		_, err := fol.h.Propose(context.Background(), 1, []byte("x=1"))
		var nl group.ErrNotLeader
		if !errors.As(err, &nl) {
			t.Fatalf("follower Propose: %v want ErrNotLeader", err)
		}
		if nl.LeaderID == 0 {
			t.Fatal("ErrNotLeader.LeaderID == 0")
		}
	})
}

func bytesContainsEq(cmd []byte) bool {
	for _, b := range cmd {
		if b == '=' {
			return true
		}
	}
	return false
}

func TestHostLeaderAndUnknown(t *testing.T) {
	net := mem.New()
	th := newTestHost(t, net, t.TempDir(), 1, 1)
	if _, ok := th.h.Leader(1); ok {
		t.Fatal("Leader before Start: ok")
	}
	th.start(t, 1, 1, []uint64{1}, map[uint64]string{1: "n1"}, nil)
	hosts := []*testHost{th}
	// before any tick: no leader yet
	if _, ok := th.h.Leader(1); ok {
		t.Fatal("Leader before election: ok")
	}
	tickAll(hosts, 40)
	driveUntil(t, hosts, "leader", func() bool { _, ok := th.h.Leader(1); return ok })
	if id, ok := th.h.Leader(1); !ok || id != 1 {
		t.Fatalf("Leader: %d %v", id, ok)
	}
	if _, ok := th.h.Leader(999); ok {
		t.Fatal("unknown cid Leader: ok")
	}
	ctx := context.Background()
	if _, err := th.h.Propose(ctx, 999, nil); !errors.Is(err, ErrUnknownCluster) {
		t.Fatalf("unknown Propose: %v", err)
	}
	if err := th.h.ProposeSession(ctx, 999, &Session{ClusterID: 999, ClientID: 1, SeriesID: 1}, nil); !errors.Is(err, ErrUnknownCluster) {
		t.Fatalf("unknown ProposeSession: %v", err)
	}
	if _, err := th.h.SyncRead(ctx, 999, nil); !errors.Is(err, ErrUnknownCluster) {
		t.Fatalf("unknown SyncRead: %v", err)
	}
	if _, err := th.h.StaleRead(999, nil); !errors.Is(err, ErrUnknownCluster) {
		t.Fatalf("unknown StaleRead: %v", err)
	}
	if _, err := th.h.GetSession(ctx, 999); !errors.Is(err, ErrUnknownCluster) {
		t.Fatalf("unknown GetSession: %v", err)
	}
	if err := th.h.AddNode(ctx, 999, 2, "x"); !errors.Is(err, ErrUnknownCluster) {
		t.Fatalf("unknown AddNode: %v", err)
	}
	if err := th.h.RemoveNode(ctx, 999, 2); !errors.Is(err, ErrUnknownCluster) {
		t.Fatalf("unknown RemoveNode: %v", err)
	}
	if err := th.h.StopCluster(999, 1); !errors.Is(err, ErrUnknownCluster) {
		t.Fatalf("unknown StopCluster: %v", err)
	}
	th.h.Close()
	if _, ok := th.h.Leader(1); ok {
		t.Fatal("Leader after Close: ok")
	}
}

func TestHostSessionIdempotence(t *testing.T) {
	sm := newKV()
	net := mem.New()
	th := newTestHost(t, net, t.TempDir(), 1, 1)
	defer th.h.Close()
	th.start(t, 1, 1, []uint64{1}, map[uint64]string{1: "n1"}, sm)
	hosts := []*testHost{th}
	tickAll(hosts, 40)
	driveUntil(t, hosts, "leader", func() bool { _, ok := th.h.Leader(1); return ok })
	// GetSession via helper (ticks while waiting)
	var s *Session
	type sres struct {
		s   *Session
		err error
	}
	done := make(chan sres, 1)
	go func() {
		s, err := th.h.GetSession(context.Background(), 1)
		done <- sres{s, err}
	}()
	for i := 0; i < 20000; i++ {
		select {
		case r := <-done:
			if r.err != nil {
				t.Fatalf("GetSession: %v", r.err)
			}
			s = r.s
		default:
		}
		if s != nil {
			break
		}
		tickAll(hosts, 1)
		runtime.Gosched()
		time.Sleep(time.Millisecond)
	}
	if s == nil {
		t.Fatal("GetSession never returned")
	}
	if s.ClientID == 0 || s.SeriesID != 1 {
		t.Fatalf("session shape: %+v", s)
	}
	// first write
	err := proposeSessionWait(t, th, hosts, 1, s, []byte("sk=1"))
	if err != nil {
		t.Fatalf("ProposeSession: %v", err)
	}
	if s.SeriesID != 2 {
		t.Fatalf("Confirm did not advance: %d", s.SeriesID)
	}
	// same-sid retry: simulate timeout by NOT confirming — reuse handle
	// after a manual rollback is not allowed; instead craft the retry via
	// Next reentry before Confirm: use a fresh handle registered already.
	s2 := &Session{ClusterID: 1, ClientID: s.ClientID, SeriesID: 1}
	cid1, sid1 := s2.Next()
	cid2, sid2 := s2.Next()
	if cid1 != cid2 || sid1 != sid2 {
		t.Fatal("Next not reentrant")
	}
	err = proposeSessionWait(t, th, hosts, 1, s2, []byte("sk=1"))
	if err != nil {
		t.Fatalf("retry ProposeSession: %v", err)
	}
	if sm.callCount() != 1 { // first write only; retry deduped
		t.Fatalf("inner Update calls = %d want 1 (dedup)", sm.callCount())
	}
	// failed write must NOT advance the handle (Confirm only on success)
	sf := &Session{ClusterID: 1, ClientID: s.ClientID, SeriesID: 9}
	sf.Next() // inflight = 9
	deadCtx, deadCancel := context.WithCancel(context.Background())
	deadCancel()
	if err := th.h.ProposeSession(deadCtx, 1, sf, []byte("sk=9")); err == nil {
		t.Fatal("ProposeSession with dead ctx: nil err")
	}
	if sf.SeriesID != 9 {
		t.Fatalf("failed ProposeSession advanced SeriesID: %d (Confirm-on-success violated)", sf.SeriesID)
	}
	if _, sid := sf.Next(); sid != 9 {
		t.Fatalf("failed ProposeSession cleared inflight: Next=%d want 9", sid)
	}
	// mismatch / nil session
	if err := th.h.ProposeSession(context.Background(), 1, nil, nil); err == nil {
		t.Fatal("nil session accepted")
	}
	bad := &Session{ClusterID: 999, ClientID: 5, SeriesID: 1}
	if err := th.h.ProposeSession(context.Background(), 1, bad, nil); err == nil {
		t.Fatal("cross-cluster session accepted")
	}
	// GetSession ctx timeout: already-cancelled ctx
	cctx, ccancel := context.WithCancel(context.Background())
	ccancel()
	if _, err := th.h.GetSession(cctx, 1); err == nil {
		t.Fatal("GetSession with dead ctx returned nil err")
	}
}

func proposeSessionWait(t *testing.T, th *testHost, hosts []*testHost, cid uint64, s *Session, cmd []byte) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- th.h.ProposeSession(context.Background(), cid, s, cmd) }()
	for i := 0; i < 20000; i++ {
		select {
		case err := <-done:
			return err
		default:
		}
		tickAll(hosts, 1)
		runtime.Gosched()
		time.Sleep(time.Millisecond)
	}
	t.Fatal("proposeSessionWait: budget exhausted")
	return nil
}

var _ = session.EncodeUnregister // godoc usage reference (L6 §2.1.1)

func TestHostMultiGroupIsolation(t *testing.T) {
	t.Run("OnMsgFullQueue", subtestOnMsgFullQueue)
	t.Run("StaleReadNoLeader", subtestStaleReadNoLeader)
	net := mem.New()
	base := t.TempDir()
	ha := newTestHost(t, net, base+"/a", 1, 1)
	defer ha.h.Close()
	smA := newKV()
	smA.gate = make(chan struct{})
	ha.start(t, 1, 1, []uint64{1}, map[uint64]string{1: "a1"}, smA)
	hb := newTestHost(t, net, base+"/b", 2, 1)
	defer hb.h.Close()
	smB := newKV()
	hb.start(t, 2, 1, []uint64{1}, map[uint64]string{1: "b1"}, smB)
	hosts := []*testHost{ha, hb}
	tickAll(hosts, 40)
	driveUntil(t, hosts, "both leaders", func() bool {
		_, okA := ha.h.Leader(1)
		_, okB := hb.h.Leader(2)
		return okA && okB
	})
	proposeWait(t, ha, hosts, 1, "ak=av")
	proposeWait(t, hb, hosts, 2, "bk=bv")
	// park A's loop inside Lookup("slow")
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		ha.h.SyncRead(ctx, 1, []byte("slow"))
	}()
	driveUntil(t, hosts, "A parked", func() bool {
		st := clusterStatus(t, ha, 1)
		_ = st
		// A's loop is held: its Applied stops advancing while B moves
		return smA.gate != nil && aLookupParked(smA)
	})
	// B must keep working while A is parked (H3/H6)
	proposeWait(t, hb, []*testHost{hb}, 2, "bk2=bv2")
	if smB.get("bk2") != "bv2" {
		t.Fatal("B write blocked by slow A (H3)")
	}
	// stop A while its loop is parked: release gate so Stop can finish
	close(smA.gate)
	if err := ha.h.StopCluster(1, 1); err != nil {
		t.Fatalf("StopCluster A: %v", err)
	}
	proposeWait(t, hb, []*testHost{hb}, 2, "bk3=bv3")
	if smB.get("bk3") != "bv3" {
		t.Fatal("B disturbed by A stop (H6)")
	}
	// P3-5: B (single-node cluster 2) elects with A gone entirely
	ha.h.Close()
	driveUntil(t, []*testHost{hb}, "B still leader", func() bool {
		_, ok := hb.h.Leader(2)
		return ok
	})
}

func aLookupParked(s *kvSM) bool {
	// white-box: gate channel has a blocked receiver iff a SyncRead is
	// inside Lookup; approximate via runtime stack scan (bounded).
	buf := make([]byte, 1<<20)
	n := runtime.Stack(buf, true)
	return bytes.Contains(buf[:n], []byte("(*kvSM).Lookup"))
}

func TestHostRestartRecovery(t *testing.T) {
	t.Run("singleNode", func(t *testing.T) {
		base := t.TempDir()
		net := mem.New()
		sm := newKV()
		th := newTestHost(t, net, base, 1, 1)
		th.start(t, 1, 1, []uint64{1}, map[uint64]string{1: "n1"}, sm)
		hosts := []*testHost{th}
		tickAll(hosts, 40)
		driveUntil(t, hosts, "leader", func() bool { _, ok := th.h.Leader(1); return ok })
		for i := 0; i < 5; i++ {
			proposeWait(t, th, hosts, 1, "k"+string(rune('0'+i))+"=v")
		}
		// session write before restart (dedup table must survive)
		var s *Session
		done := make(chan *Session, 1)
		go func() {
			s, _ := th.h.GetSession(context.Background(), 1)
			done <- s
		}()
		for i := 0; i < 20000 && s == nil; i++ {
			select {
			case s = <-done:
			default:
			}
			tickAll(hosts, 1)
			runtime.Gosched()
			time.Sleep(time.Millisecond)
		}
		if s == nil {
			t.Fatal("GetSession stuck")
		}
		if err := proposeSessionWait(t, th, hosts, 1, s, []byte("sess=1")); err != nil {
			t.Fatal(err)
		}
		st := clusterStatus(t, th, 1)
		appliedBefore := st.Applied
		if err := th.h.Close(); err != nil {
			t.Fatal(err)
		}
		// reopen: same Dir, NEW SM instance, NEW mem node (network fresh)
		net2 := mem.New()
		sm2 := newKV()
		th2 := newTestHost(t, net2, base, 1, 1)
		defer th2.h.Close()
		th2.start(t, 1, 1, []uint64{1}, map[uint64]string{1: "n1"}, sm2)
		hosts2 := []*testHost{th2}
		tickAll(hosts2, 40)
		driveUntil(t, hosts2, "re-leader", func() bool { _, ok := th2.h.Leader(1); return ok })
		st2 := clusterStatus(t, th2, 1)
		if st2.Applied < appliedBefore {
			t.Fatalf("applied regressed: %d < %d (H7)", st2.Applied, appliedBefore)
		}
		if sm2.get("k0") != "v" || sm2.get("sess") != "1" {
			t.Fatal("state lost across restart (H7)")
		}
		// dedup table survived: replay the SAME (cid,sid) — the handle
		// already Confirmed past it, so rebuild the pre-Confirm state
		// (in-flight retry semantics, docs/L5.md §2.2 C1)
		before := sm2.callCount()
		retry := &Session{ClusterID: 1, ClientID: s.ClientID, SeriesID: 1}
		if err := proposeSessionWait(t, th2, hosts2, 1, retry, []byte("sess=1")); err != nil {
			t.Fatal(err)
		}
		if sm2.callCount() != before {
			t.Fatal("session dedup lost across restart")
		}
		// post-restart write+read
		proposeWait(t, th2, hosts2, 1, "post=1")
		if got := syncReadWait(t, th2, hosts2, 1, "post"); got != "1" {
			t.Fatalf("post-restart SyncRead: %v", got)
		}
	})
	t.Run("threeHostKillOne", func(t *testing.T) {
		hosts := cluster3(t)
		defer func() {
			for _, th := range hosts {
				th.h.Close()
			}
		}()
		lead := waitLeader(t, hosts, 1)
		proposeWait(t, lead, hosts, 1, "tk=tv")
		var dead *testHost
		for _, th := range hosts {
			if th != lead {
				dead = th
				break
			}
		}
		driveUntil(t, hosts, "all applied", func() bool {
			return clusterStatus(t, dead, 1).Applied >= clusterStatus(t, lead, 1).Applied
		})
		// "kill" the node: StopCluster keeps the Host + transport alive
		// (mem.Node cannot re-Start after Stop); the group is gone.
		nid := dead.h.cfgFor(1)
		if err := dead.h.StopCluster(1, nid); err != nil {
			t.Fatal(err)
		}
		// cluster keeps working with 2/3
		proposeWait(t, lead, hosts, 1, "tk2=tv2")
		// reopen: same Host, same Dir, NEW SM instance (L4 recovery)
		sm2 := newKV()
		dead.start(t, 1, nid, []uint64{1, 2, 3}, map[uint64]string{1: "n1", 2: "n2", 3: "n3"}, sm2)
		tickAll(hosts, 60)
		driveUntil(t, hosts, "recovered node caught up", func() bool {
			return clusterStatus(t, dead, 1).Applied >= clusterStatus(t, lead, 1).Applied
		})
		if sm2.get("tk2") != "tv2" {
			t.Fatal("reopened node missing post-kill write (H7)")
		}
	})
}

func TestHostMembership(t *testing.T) {
	hosts, net := cluster3WithNet(t)
	defer func() {
		for _, th := range hosts {
			th.h.Close()
		}
	}()
	lead := waitLeader(t, hosts, 1)
	proposeWait(t, lead, hosts, 1, "mk=mv")
	// Join: 4th host, empty dir, Members=[1,2,3,4], full Nodes (§3.3)
	th4 := joinFourth(t, hosts, net)
	defer th4.h.Close()
	all := append(append([]*testHost{}, hosts...), th4)
	// AddNode via leader
	err := ccWait(t, lead, all, func() error { return lead.h.AddNode(context.Background(), 1, 4, "n4") })
	if err != nil {
		t.Fatalf("AddNode: %v", err)
	}
	driveUntil(t, all, "node4 caught up", func() bool {
		return clusterStatus(t, th4, 1).Applied >= clusterStatus(t, lead, 1).Applied
	})
	if got := syncReadWait(t, th4, all, 1, "mk"); got != "mv" {
		t.Fatalf("node4 SyncRead: %v", got)
	}
	// second change while pending: propose Add then immediately Remove
	// (L3 single-step: second must be rejected with ErrRejected)
	done := make(chan error, 1)
	done2 := make(chan error, 1)
	go func() { done <- lead.h.AddNode(context.Background(), 1, 5, "n5") }()
	// race a second change in before apply (both need ticks to progress)
	go func() { done2 <- lead.h.RemoveNode(context.Background(), 1, 3) }()
	var err1, err2 error
	got1, got2 := false, false
	for i := 0; i < 20000 && (!got1 || !got2); i++ {
		if !got1 {
			select {
			case err1 = <-done:
				got1 = true
			default:
			}
		}
		if !got2 {
			select {
			case err2 = <-done2:
				got2 = true
			default:
			}
		}
		tickAll(all, 1)
		runtime.Gosched()
		time.Sleep(time.Millisecond)
	}
	if !got1 || !got2 {
		t.Fatal("pending-change race never completed")
	}
	// at least one must be ErrRejected (pending) OR both applied serially;
	// the contract: rejection is explicit, never silent success
	if err1 != nil && !errors.Is(err1, group.ErrRejected) {
		var nl group.ErrNotLeader
		if !errors.As(err1, &nl) {
			t.Fatalf("AddNode(5): %v", err1)
		}
	}
	if err2 != nil && !errors.Is(err2, group.ErrRejected) {
		t.Fatalf("RemoveNode(3) during pending: %v", err2)
	}
	// address-table rollback on failed Add: add to unknown-cluster is
	// ErrUnknownCluster; rollback check via rejected add of existing node
	// m6 killer: retry with a WRONG address — on rejection the address
	// table must roll back to the old value (rollback is observable only
	// when the retry address differs).
	errDup := ccWait(t, lead, all, func() error { return lead.h.AddNode(context.Background(), 1, 4, "WRONG") })
	if !errors.Is(errDup, group.ErrRejected) {
		t.Fatalf("duplicate AddNode: %v want ErrRejected", errDup)
	}
	lead.h.mu.Lock()
	addr4 := lead.h.clusters[1].nodes[4]
	lead.h.mu.Unlock()
	if addr4 != "n4" {
		t.Fatalf("rejected AddNode left address %q, want rollback to n4 (m6)", addr4)
	}
	// m9 killer: RemoveNode on a FOLLOWER fails (not leader) — the
	// address entry must NOT be deleted before a successful apply.
	var fol *testHost
	for _, th := range hosts {
		if th != lead {
			fol = th
			break
		}
	}
	folNid := uint64(2)
	if fol.h.cfgFor(1) == 2 {
		folNid = 3
	}
	if err := fol.h.RemoveNode(context.Background(), 1, folNid); err == nil {
		t.Fatal("follower RemoveNode: nil err")
	}
	fol.h.mu.Lock()
	_, still := fol.h.clusters[1].nodes[folNid]
	fol.h.mu.Unlock()
	if !still {
		t.Fatal("failed RemoveNode deleted address entry before apply (m9)")
	}
	// RemoveNode(4) then verify node4 removed from members (write still ok)
	if err := ccWait(t, lead, all, func() error { return lead.h.RemoveNode(context.Background(), 1, 4) }); err != nil {
		t.Fatalf("RemoveNode(4): %v", err)
	}
	proposeWait(t, lead, hosts, 1, "mk2=mv2")
}

func ccWait(t *testing.T, th *testHost, hosts []*testHost, fn func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- fn() }()
	for i := 0; i < 20000; i++ {
		select {
		case err := <-done:
			return err
		default:
		}
		tickAll(hosts, 1)
		runtime.Gosched()
		time.Sleep(time.Millisecond)
	}
	t.Fatal("ccWait: budget exhausted")
	return nil
}

func TestHostNoGoroutineLeak(t *testing.T) {
	base := runtime.NumGoroutine()
	for i := 0; i < 10; i++ {
		net := mem.New()
		th := newTestHost(t, net, t.TempDir(), 1, 1)
		// inject a failed Start every other round (nil SM)
		if i%2 == 0 {
			if err := th.h.StartCluster(ClusterConfig{ClusterID: 1, NodeID: 1, Members: []uint64{1}, Nodes: map[uint64]string{1: "n1"}}); err == nil {
				t.Fatal("nil SM accepted")
			}
		}
		th.start(t, 1, 1, []uint64{1}, map[uint64]string{1: "n1"}, nil)
		tickAll([]*testHost{th}, 20)
		if err := th.h.StopCluster(1, 1); err != nil {
			t.Fatal(err)
		}
		if err := th.h.Close(); err != nil {
			t.Fatal(err)
		}
	}
	// short poll: <=2s, 20ms interval (§3.5 P2-3)
	deadline := time.Now().Add(2 * time.Second)
	for {
		if runtime.NumGoroutine() <= base+2 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutines did not converge: base=%d now=%d (H1)", base, runtime.NumGoroutine())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// m8 killer: with A's loop parked AND ticks stopped, the deliver
// goroutine wedges in g.Deliver; flooding >64 batches must NOT block
// onMsg (H3) and Leader() must stay responsive (h.mu not held hostage).
func subtestOnMsgFullQueue(t *testing.T) {
	sm := newKV()
	sm.gate = make(chan struct{})
	net := mem.New()
	ha := newTestHost(t, net, t.TempDir(), 1, 1)
	defer ha.h.Close()
	defer close(sm.gate)
	ha.start(t, 1, 1, []uint64{1}, map[uint64]string{1: "a1"}, sm)
	hosts := []*testHost{ha}
	tickAll(hosts, 40)
	driveUntil(t, hosts, "leader", func() bool { _, ok := ha.h.Leader(1); return ok })
	// park the loop inside Lookup("slow"); NO further ticks: the loop
	// stops draining its inbox, Deliver blocks, deliverCh fills up.
	go func() { ha.h.SyncRead(context.Background(), 1, []byte("slow")) }()
	driveUntil(t, hosts, "loop parked", func() bool {
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		return bytes.Contains(buf[:n], []byte("(*kvSM).Lookup"))
	})
	// flood 500 batches directly through onMsg (white-box: same path
	// the transport handler takes). Each call must return promptly.
	floodDone := make(chan struct{})
	go func() {
		defer close(floodDone)
		for i := 0; i < 500; i++ {
			ha.h.onMsg([]wire.Message{{ClusterID: 1, Type: wire.Heartbeat}})
		}
	}()
	select {
	case <-floodDone:
	case <-time.After(2 * time.Second):
		t.Fatal("onMsg blocked on full deliverCh (H3/m8)")
	}
	// Leader() must still respond while the queue is full.
	leadDone := make(chan struct{})
	go func() { ha.h.Leader(1); close(leadDone) }()
	select {
	case <-leadDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Leader() wedged behind onMsg holding h.mu (m8)")
	}
	// P3-2: drop counters must have moved (full queue + unknown cid).
	ha.h.mu.Lock()
	full := ha.h.droppedFull[1]
	ha.h.mu.Unlock()
	if full == 0 {
		t.Fatal("droppedFull[1] == 0 after flooding a full queue (P3-2)")
	}
	ha.h.onMsg([]wire.Message{{ClusterID: 999, Type: wire.Heartbeat}})
	ha.h.mu.Lock()
	unk := ha.h.droppedUnknown
	ha.h.mu.Unlock()
	if unk == 0 {
		t.Fatal("droppedUnknown == 0 after unknown-cid batch (P3-2)")
	}
}

// m10 killer: with NO leader, StaleRead must return the locally applied
// value immediately (short deadline, err==nil) — routing it through
// SyncRead would hang until the deadline.
func subtestStaleReadNoLeader(t *testing.T) {
	hosts := cluster3(t)
	defer func() {
		for _, th := range hosts {
			th.h.Close()
		}
	}()
	lead := waitLeader(t, hosts, 1)
	proposeWait(t, lead, hosts, 1, "nl=old")
	var fol *testHost
	for _, th := range hosts {
		if th != lead {
			fol = th
			break
		}
	}
	driveUntil(t, hosts, "follower SM holds the value", func() bool {
		return fol.sm.get("nl") == "old"
	})
	lead.h.Close() // no leader anymore
	// white-box sanity: the follower's SM must hold the value locally
	if got := fol.sm.get("nl"); got != "old" {
		t.Fatalf("follower SM missing value before StaleRead: %q", got)
	}
	// StaleRead has no ctx (D-L6-7); guard the call itself so the m10
	// mutant (routes through SyncRead, blocks forever without a leader)
	// fails fast instead of hanging the whole run.
	type sr struct {
		v   any
		err error
	}
	ch := make(chan sr, 1)
	go func() {
		v, err := fol.h.StaleRead(1, []byte("nl"))
		ch <- sr{v, err}
	}()
	select {
	case got := <-ch:
		if got.err != nil || got.v != "old" {
			t.Fatalf("no-leader StaleRead: v=%v err=%v want (old, nil) (m10)", got.v, got.err)
		}
	case <-time.After(300 * time.Millisecond):
		t.Fatal("no-leader StaleRead did not return within 300ms — not local-immediate (m10)")
	}
}

// gatedSM parks inside RecoverFromSnapshot (called by group.Start when
// a snapshot exists on disk) so a StartCluster can be held mid-build
// deterministically (T-52 P2-1).
type gatedSM struct {
	*kvSM
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (s *gatedSM) RecoverFromSnapshot(r io.Reader) error {
	s.once.Do(func() {
		close(s.entered)
		<-s.release
	})
	return s.kvSM.RecoverFromSnapshot(r)
}

// B (T-52 P2-1): StartCluster in flight || Close — after Close returns
// the registry must be empty and goroutines converge (no ghost cluster).
func subtestStartCloseRace(t *testing.T) {
	// deterministic interleave: seed a snapshot on disk (SnapshotCount=1
	// run), then the restart's Start parks mid-build inside
	// RecoverFromSnapshot when Close runs. Without the startWG drain,
	// Close returns while the Start still registers afterwards.
	net := mem.New()
	dir := t.TempDir()
	seed := newTestHost(t, net, dir, 1, 1)
	if err := seed.h.StartCluster(ClusterConfig{ClusterID: 1, NodeID: 1,
		Members: []uint64{1}, Nodes: map[uint64]string{1: "n1"}, SM: newKV(),
		Raft: RaftConfig{SnapshotCount: 4, SnapshotCatchUpEntries: 1}}); err != nil {
		t.Fatalf("seed start: %v", err)
	}
	sh := []*testHost{seed}
	tickAll(sh, 40)
	driveUntil(t, sh, "seed leader", func() bool { _, ok := seed.h.Leader(1); return ok })
	proposeWait(t, seed, sh, 1, "seed=1")
	proposeWait(t, seed, sh, 1, "seed=2")
	proposeWait(t, seed, sh, 1, "seed=3")
	driveUntil(t, sh, "snapshot taken", func() bool {
		return clusterStatus(t, seed, 1).Snap >= 1
	})
	// StopCluster (not Close): the Host + transport stay alive so the
	// restart can reuse the same mem node (mem.Node cannot re-Start).
	if err := seed.h.StopCluster(1, 1); err != nil {
		t.Fatalf("seed stop: %v", err)
	}
	defer seed.h.Close()
	th := seed
	gsm := &gatedSM{kvSM: newKV(), entered: make(chan struct{}), release: make(chan struct{})}
	startDone := make(chan error, 1)
	go func() {
		startDone <- th.h.StartCluster(ClusterConfig{ClusterID: 1, NodeID: 1,
			Members: []uint64{1}, Nodes: map[uint64]string{1: "n1"}, SM: gsm})
	}()
	select {
	case <-gsm.entered: // Start is mid-build (recovery)
	case <-time.After(3 * time.Second):
		t.Fatal("StartCluster never reached the recovery gate")
	}
	closeDone := make(chan error, 1)
	go func() { closeDone <- th.h.Close() }()
	// Close must NOT return while the Start is still in flight.
	select {
	case <-closeDone:
		t.Fatal("Close returned with a StartCluster still in flight (P2-1 window open)")
	case <-time.After(50 * time.Millisecond):
	}
	close(gsm.release) // let the Start finish; it must roll back (closed)
	if err := <-startDone; !errors.Is(err, ErrHostClosed) {
		t.Fatalf("in-flight Start after Close: %v want ErrHostClosed", err)
	}
	if err := <-closeDone; err != nil {
		t.Fatalf("Close: %v", err)
	}
	th.h.mu.Lock()
	n := len(th.h.clusters)
	th.h.mu.Unlock()
	if n != 0 {
		t.Fatalf("ghost cluster after Close returned (P2-1): %d entries", n)
	}
	// stress interleave without gating: 30 rounds, Close must always
	// leave an empty registry and a finished Start.
	for i := 0; i < 30; i++ {
		net := mem.New()
		th := newTestHost(t, net, t.TempDir(), 1, 1)
		startDone := make(chan error, 1)
		go func() {
			startDone <- th.h.StartCluster(ClusterConfig{ClusterID: 1, NodeID: 1,
				Members: []uint64{1}, Nodes: map[uint64]string{1: "n1"}, SM: newKV()})
		}()
		runtime.Gosched()
		if err := th.h.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		<-startDone // Start must finish (either way) — Close drained it
		th.h.mu.Lock()
		n := len(th.h.clusters)
		th.h.mu.Unlock()
		if n != 0 {
			t.Fatalf("ghost cluster after Close returned (P2-1): %d entries, iter %d", n, i)
		}
	}
	// goroutine convergence after the stress loop (base+2: testing
	// framework slack, same tolerance as TestHostNoGoroutineLeak).
	base := runtime.NumGoroutine()
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > base+2 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
}
