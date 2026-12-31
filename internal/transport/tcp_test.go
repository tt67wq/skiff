package transport

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tt67wq/skiff/internal/codec"
	"github.com/tt67wq/skiff/internal/storage"
	"github.com/tt67wq/skiff/internal/wire"
)

// richMsg builds a message with every field filled; seq rides in LogIndex.
func richMsg(ty wire.MessageType, cluster, from, to, seq uint64) wire.Message {
	m := wire.Message{
		Type: ty, ClusterID: cluster, From: from, To: to,
		Term: seq + 1, LogTerm: seq + 2, LogIndex: seq, Commit: seq + 3,
		Reject: seq%2 == 0, Hint: seq + 4,
		Entries: []storage.Entry{
			{Index: seq + 1, Term: seq + 2, Type: storage.EntryNormal, Data: []byte(fmt.Sprintf("e-%d", seq))},
			{Index: seq + 2, Term: seq + 2, Type: storage.EntryConfigChange, Data: []byte{1, 2, 3}},
		},
	}
	if ty == wire.InstallSnapshot {
		m.Snapshot = &wire.Snapshot{
			Meta: storage.SnapshotMeta{Index: seq + 1, Term: seq + 2, Config: []byte{9}},
			Data: []byte(fmt.Sprintf("snap-%d", seq)),
		}
	}
	return m
}

type collector struct {
	mu   sync.Mutex
	msgs []wire.Message
	done chan struct{}
}

func newCollector() *collector { return &collector{done: make(chan struct{})} }

func (c *collector) onMsg(msgs []wire.Message) {
	c.mu.Lock()
	c.msgs = append(c.msgs, msgs...)
	c.mu.Unlock()
	select {
	case c.done <- struct{}{}:
	default:
	}
}

func (c *collector) wait(t *testing.T, n int, within time.Duration) []wire.Message {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		c.mu.Lock()
		got := len(c.msgs)
		c.mu.Unlock()
		if got >= n {
			c.mu.Lock()
			out := append([]wire.Message(nil), c.msgs...)
			c.mu.Unlock()
			return out
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d messages, got %d", n, got)
		}
		select {
		case <-c.done:
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// fastSend asserts Send returns within 20ms and reports the error.
// 20ms 只为抓真阻塞实现（阻塞入队会无限等或等到 Stop），不为测调度延迟；
// 1ms 在 -race + 高负载下试过 3.97ms 误伤（ISSUE-43）。
func fastSend(t *testing.T, tr *TCP, cluster, to uint64, msgs []wire.Message) error {
	t.Helper()
	start := time.Now()
	err := tr.Send(cluster, to, msgs)
	if d := time.Since(start); d > 20*time.Millisecond {
		t.Fatalf("Send blocked for %v (>20ms)", d)
	}
	return err
}

func mustNew(t *testing.T, addr string, resolve AddrFunc, opts Options) *TCP {
	t.Helper()
	tr, err := New(addr, resolve, opts)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return tr
}

func TestTCPLoopbackBothDirections(t *testing.T) {
	colA, colB := newCollector(), newCollector()
	var addrA, addrB string
	a := mustNew(t, "127.0.0.1:0", func(c, n uint64) (string, error) { return addrB, nil }, Options{})
	b := mustNew(t, "127.0.0.1:0", func(c, n uint64) (string, error) { return addrA, nil }, Options{})
	if err := a.Start(colA.onMsg); err != nil {
		t.Fatalf("Start A: %v", err)
	}
	if err := b.Start(colB.onMsg); err != nil {
		t.Fatalf("Start B: %v", err)
	}
	addrA, addrB = a.Addr(), b.Addr()
	t.Cleanup(func() { a.Stop(); b.Stop() })
	if addrA == "" || addrB == "" {
		t.Fatalf("Addr() empty after Start: %q %q", addrA, addrB)
	}

	// ErrQueueFull is documented drop semantics (raft retries on its tick);
	// the test plays that role: retry only on ErrQueueFull, bounded.
	sendRetry := func(tr *TCP, to uint64, m wire.Message, label string, i uint64) {
		deadline := time.Now().Add(5 * time.Second)
		for {
			err := fastSend(t, tr, 7, to, []wire.Message{m})
			if err == nil {
				return
			}
			if !errors.Is(err, ErrQueueFull) {
				t.Fatalf("Send %s #%d: %v", label, i, err)
			}
			if time.Now().After(deadline) {
				t.Fatalf("Send %s #%d: queue full for 5s", label, i)
			}
			time.Sleep(time.Millisecond)
		}
	}
	var sentAB, sentBA []wire.Message
	for i := uint64(0); i < 1000; i++ {
		mab := richMsg(wire.MessageType(i%12+1), 7, 1, 2, i)
		mba := richMsg(wire.MessageType((i+5)%12+1), 7, 2, 1, i)
		sentAB = append(sentAB, mab)
		sentBA = append(sentBA, mba)
		sendRetry(a, 2, mab, "A->B", i)
		sendRetry(b, 1, mba, "B->A", i)
	}
	gotB := colB.wait(t, 1000, 10*time.Second)
	gotA := colA.wait(t, 1000, 10*time.Second)
	checkOrdered(t, "A->B", sentAB, gotB, 1)
	checkOrdered(t, "B->A", sentBA, gotA, 2)
}

func checkOrdered(t *testing.T, dir string, want, got []wire.Message, from uint64) {
	t.Helper()
	var filtered []wire.Message
	for _, m := range got {
		if m.From == from {
			filtered = append(filtered, m)
		}
	}
	if len(filtered) != len(want) {
		t.Fatalf("%s: got %d msgs from %d, want %d", dir, len(filtered), from, len(want))
	}
	for i := range want {
		w, g := want[i], filtered[i]
		if g.LogIndex != w.LogIndex {
			t.Fatalf("%s: out of order at %d: LogIndex=%d want %d", dir, i, g.LogIndex, w.LogIndex)
		}
		if g.Type != w.Type || g.Term != w.Term || g.Commit != w.Commit || g.Reject != w.Reject || g.Hint != w.Hint || g.ClusterID != w.ClusterID || g.To != w.To {
			t.Fatalf("%s: field mismatch at %d: %+v vs %+v", dir, i, g, w)
		}
		if len(g.Entries) != len(w.Entries) {
			t.Fatalf("%s: entries len mismatch at %d", dir, i)
		}
		for j := range w.Entries {
			we, ge := w.Entries[j], g.Entries[j]
			if ge.Index != we.Index || ge.Term != we.Term || ge.Type != we.Type || !bytes.Equal(ge.Data, we.Data) {
				t.Fatalf("%s: entry mismatch at %d/%d", dir, i, j)
			}
		}
		if (g.Snapshot == nil) != (w.Snapshot == nil) {
			t.Fatalf("%s: snapshot presence mismatch at %d", dir, i)
		}
		if w.Snapshot != nil {
			if g.Snapshot.Meta.Index != w.Snapshot.Meta.Index || !bytes.Equal(g.Snapshot.Data, w.Snapshot.Data) || !bytes.Equal(g.Snapshot.Meta.Config, w.Snapshot.Meta.Config) {
				t.Fatalf("%s: snapshot mismatch at %d", dir, i)
			}
		}
	}
}

func TestTCPReconnect(t *testing.T) {
	colB := newCollector()
	var peerAddr atomic.Value
	var unreachableCalls atomic.Int32
	opts := Options{
		ReconnectMin: 20 * time.Millisecond,
		ReconnectMax: 50 * time.Millisecond,
		OnUnreachable: func(c, n uint64) {
			unreachableCalls.Add(1)
		},
	}
	a := mustNew(t, "127.0.0.1:0", func(c, n uint64) (string, error) {
		return peerAddr.Load().(string), nil
	}, opts)
	if err := a.Start(nil); err != nil {
		t.Fatalf("Start A: %v", err)
	}
	t.Cleanup(a.Stop)

	b := mustNew(t, "127.0.0.1:0", func(c, n uint64) (string, error) { return "", errors.New("unused") }, Options{})
	if err := b.Start(colB.onMsg); err != nil {
		t.Fatalf("Start B: %v", err)
	}
	addr1 := b.Addr()
	peerAddr.Store(addr1)

	msg := richMsg(wire.AppendEntries, 3, 1, 2, 42)
	// first delivery
	deadline := time.Now().Add(3 * time.Second)
	for {
		err := fastSend(t, a, 3, 2, []wire.Message{msg})
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("initial connect never succeeded: %v", err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	colB.wait(t, 1, 3*time.Second)

	stopAt := time.Now()
	b.Stop()

	// Bring B back on a fresh port immediately. The writer only notices the
	// dead connection on its next write, so keep sending while waiting for
	// OnUnreachable; the whole stop->redelivery budget is 2s (relaxed from
	// the 1s doc target per contract note).
	b2 := mustNew(t, "127.0.0.1:0", func(c, n uint64) (string, error) { return "", errors.New("unused") }, Options{})
	if err := b2.Start(colB.onMsg); err != nil {
		t.Fatalf("Start B2: %v", err)
	}
	t.Cleanup(b2.Stop)
	peerAddr.Store(b2.Addr())

	sawErrUnreachable := false
	reDeadline := stopAt.Add(2 * time.Second)
	for {
		err := fastSend(t, a, 3, 2, []wire.Message{msg})
		if err != nil && !errors.Is(err, ErrUnreachable) && !errors.Is(err, ErrQueueFull) {
			t.Fatalf("unexpected Send error during reconnect: %v", err)
		}
		if errors.Is(err, ErrUnreachable) {
			sawErrUnreachable = true
			// P3-2 hard assertion: notifyUnreachable sets the flag and then
			// invokes the callback synchronously, so by the time Send can
			// observe ErrUnreachable the callback must have fired >= 1.
			if unreachableCalls.Load() < 1 {
				t.Fatalf("Send returned ErrUnreachable but OnUnreachable never called (P3-2)")
			}
			// M6 pin: while the flag is set, Send must keep rejecting with
			// ErrUnreachable (or ErrQueueFull), never nil, until redial.
			if err2 := a.Send(3, 2, []wire.Message{msg}); err2 == nil {
				t.Fatalf("Send succeeded while peer unreachable (M6)")
			} else if !errors.Is(err2, ErrUnreachable) && !errors.Is(err2, ErrQueueFull) {
				t.Fatalf("unexpected error while unreachable: %v", err2)
			}
		}
		colB.mu.Lock()
		n := len(colB.msgs)
		colB.mu.Unlock()
		if n >= 2 {
			break
		}
		if time.Now().After(reDeadline) {
			t.Fatalf("reconnect not completed within 2s of B.Stop (got %d msgs)", n)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if sawErrUnreachable && unreachableCalls.Load() < 1 {
		t.Fatalf("ErrUnreachable observed but OnUnreachable count = 0 (P3-2)")
	}
	colB.mu.Lock()
	got := colB.msgs[len(colB.msgs)-1]
	colB.mu.Unlock()
	if got.LogIndex != msg.LogIndex || got.From != msg.From {
		t.Fatalf("redelivered message mismatch: %+v", got)
	}
}

func TestTCPSendAfterStop(t *testing.T) {
	boom := errors.New("resolve boom")
	tr := mustNew(t, "127.0.0.1:0", func(c, n uint64) (string, error) { return "127.0.0.1:1", nil }, Options{})

	msg := richMsg(wire.Heartbeat, 1, 1, 2, 1)
	if err := tr.Send(1, 2, []wire.Message{msg}); !errors.Is(err, ErrStopped) {
		t.Fatalf("Send before Start = %v, want ErrStopped", err)
	}
	if err := tr.Send(1, 2, nil); err != nil {
		t.Fatalf("empty Send before Start = %v, want nil", err)
	}
	if err := tr.Start(nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := tr.Start(nil); err == nil {
		t.Fatalf("second Start should fail")
	}
	tr.Stop()
	tr.Stop() // idempotent, no panic
	if tr.Addr() != "" {
		t.Fatalf("Addr after Stop = %q, want empty", tr.Addr())
	}
	if err := tr.Send(1, 2, []wire.Message{msg}); !errors.Is(err, ErrStopped) {
		t.Fatalf("Send after Stop = %v, want ErrStopped", err)
	}
	if err := tr.Send(1, 2, []wire.Message{}); err != nil {
		t.Fatalf("empty Send after Stop = %v, want nil", err)
	}
	if err := tr.Start(nil); err == nil {
		t.Fatalf("Start after Stop should fail")
	}

	// resolve error is wrapped with %w
	tr2 := mustNew(t, "127.0.0.1:0", func(c, n uint64) (string, error) {
		return "", fmt.Errorf("inner: %w", boom)
	}, Options{})
	if err := tr2.Start(nil); err != nil {
		t.Fatalf("Start tr2: %v", err)
	}
	t.Cleanup(tr2.Stop)
	err := tr2.Send(1, 2, []wire.Message{msg})
	if err == nil || !errors.Is(err, boom) {
		t.Fatalf("resolve error = %v, want errors.Is(boom)", err)
	}

	// New validation
	if _, err := New("127.0.0.1:0", nil, Options{}); err == nil {
		t.Fatalf("New with nil resolve should fail")
	}
	if _, err := New("", func(c, n uint64) (string, error) { return "", nil }, Options{}); err == nil {
		t.Fatalf("New with empty addr should fail")
	}
	// Stop before Start is a no-op
	tr3 := mustNew(t, "127.0.0.1:0", func(c, n uint64) (string, error) { return "", nil }, Options{})
	tr3.Stop()
}

func TestTCPStopNoGoroutineLeak(t *testing.T) {
	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	base := runtime.NumGoroutine()

	for round := 0; round < 2; round++ {
		colA, colB := newCollector(), newCollector()
		var addrA, addrB string
		a := mustNew(t, "127.0.0.1:0", func(c, n uint64) (string, error) { return addrB, nil }, Options{})
		b := mustNew(t, "127.0.0.1:0", func(c, n uint64) (string, error) { return addrA, nil }, Options{})
		if err := a.Start(colA.onMsg); err != nil {
			t.Fatalf("Start A: %v", err)
		}
		if err := b.Start(colB.onMsg); err != nil {
			t.Fatalf("Start B: %v", err)
		}
		addrA, addrB = a.Addr(), b.Addr()
		for i := uint64(0); i < 20; i++ {
			if err := a.Send(1, 2, []wire.Message{richMsg(wire.Heartbeat, 1, 1, 2, i)}); err != nil {
				t.Fatalf("Send: %v", err)
			}
			if err := b.Send(1, 1, []wire.Message{richMsg(wire.HeartbeatResp, 1, 2, 1, i)}); err != nil {
				t.Fatalf("Send: %v", err)
			}
		}
		colA.wait(t, 20, 5*time.Second)
		colB.wait(t, 20, 5*time.Second)
		a.Stop()
		b.Stop()

		deadline := time.Now().Add(200 * time.Millisecond)
		var cur int
		for {
			cur = runtime.NumGoroutine()
			if cur <= base {
				break
			}
			if time.Now().After(deadline) {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		if cur > base+2 {
			t.Fatalf("round %d: goroutines %d > baseline %d (+2 tolerance)", round, cur, base)
		}
		if cur > base {
			t.Logf("round %d: goroutines %d vs baseline %d (within +2 noise tolerance)", round, cur, base)
		}
	}
}

func TestTCPQueueFull(t *testing.T) {
	q := make(chan []wire.Message, 1)
	msg := []wire.Message{richMsg(wire.Heartbeat, 1, 1, 2, 1)}
	if err := enqueue(q, msg); err != nil {
		t.Fatalf("enqueue into empty queue: %v", err)
	}
	start := time.Now()
	if err := enqueue(q, msg); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("enqueue into full queue = %v, want ErrQueueFull", err)
	}
	// 20ms 只为抓真阻塞实现（阻塞入队会无限等或等到 Stop），不为测调度延迟；
	// 1ms 在 -race + 高负载下试过 3.97ms 误伤（ISSUE-43）。
	if d := time.Since(start); d > 20*time.Millisecond {
		t.Fatalf("enqueue on full queue blocked %v", d)
	}
	if len(q) != 1 {
		t.Fatalf("full-queue enqueue mutated queue: len=%d", len(q))
	}
}

func TestTCPBadFrameClosesConn(t *testing.T) {
	col := newCollector()
	tr := mustNew(t, "127.0.0.1:0", func(c, n uint64) (string, error) { return "", errors.New("unused") }, Options{})
	if err := tr.Start(col.onMsg); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(tr.Stop)

	conn, err := net.Dial("tcp", tr.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	// legal hello frame
	var enc codec.Encoder
	enc.U64(7)
	enc.U64(99)
	enc.U64(wire.ProtocolVersion)
	if err := codec.WriteFrame(conn, enc.Bytes()); err != nil {
		t.Fatalf("write hello: %v", err)
	}
	// corrupt frame: valid length, garbage crc+payload
	bad := make([]byte, 12)
	bad[0], bad[1], bad[2], bad[3] = 0, 0, 0, 4 // payload len 4
	// bytes 4..7 crc (wrong), 8..11 payload
	if _, err := conn.Write(bad); err != nil {
		t.Fatalf("write bad frame: %v", err)
	}
	// server must close the connection: reads hit EOF/error
	conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	buf := make([]byte, 1)
	if _, err := conn.Read(buf); err == nil {
		t.Fatalf("server did not close connection after bad frame")
	} else if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatalf("server kept connection open after bad frame (read timeout)")
	}
	col.mu.Lock()
	n := len(col.msgs)
	col.mu.Unlock()
	if n != 0 {
		t.Fatalf("onMsg called %d times on bad-frame connection", n)
	}

	// a healthy second connection still works: raw dial + hello + real batch
	conn2, err := net.Dial("tcp", tr.Addr())
	if err != nil {
		t.Fatalf("dial2: %v", err)
	}
	defer conn2.Close()
	var enc2 codec.Encoder
	enc2.U64(7)
	enc2.U64(100)
	enc2.U64(wire.ProtocolVersion)
	if err := codec.WriteFrame(conn2, enc2.Bytes()); err != nil {
		t.Fatalf("write hello2: %v", err)
	}
	good := richMsg(wire.Heartbeat, 7, 100, 1, 5)
	if err := wire.WriteBatch(conn2, []wire.Message{good}); err != nil {
		t.Fatalf("write batch2: %v", err)
	}
	got := col.wait(t, 1, 3*time.Second)
	if got[0].LogIndex != 5 || got[0].From != 100 {
		t.Fatalf("healthy connection message mismatch: %+v", got[0])
	}
}

// ---- T-22 additions: T-18R P2-1 / P3-1..P3-4 pins ----

// tempErr is a synthetic temporary accept error (EMFILE-style).
type tempErr struct{}

func (tempErr) Error() string   { return "synthetic temporary accept error" }
func (tempErr) Timeout() bool   { return false }
func (tempErr) Temporary() bool { return true }

// fakeListener feeds scripted Accept results to acceptLoop (white-box).
type fakeListener struct {
	mu      sync.Mutex
	results []acceptResult
	calls   int
	closed  chan struct{}
}

type acceptResult struct {
	conn net.Conn
	err  error
}

func (f *fakeListener) Accept() (net.Conn, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	i := f.calls
	f.calls++
	if i >= len(f.results) {
		return nil, net.ErrClosed
	}
	r := f.results[i]
	return r.conn, r.err
}

func (f *fakeListener) Close() error {
	select {
	case <-f.closed:
	default:
		close(f.closed)
	}
	return nil
}

func (f *fakeListener) Addr() net.Addr { return fakeAddr{} }

func (f *fakeListener) acceptCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

type fakeAddr struct{}

func (fakeAddr) Network() string { return "fake" }
func (fakeAddr) String() string  { return "fake" }

func TestTCPAcceptTemporaryErrorKeepsServing(t *testing.T) {
	col := newCollector()
	tr := mustNew(t, "127.0.0.1:0", func(c, n uint64) (string, error) { return "", errors.New("unused") }, Options{})
	tr.mu.Lock()
	tr.started = true
	tr.onMsg = col.onMsg
	tr.mu.Unlock()

	server, client := net.Pipe()
	fl := &fakeListener{
		results: []acceptResult{
			{nil, tempErr{}}, // temporary error: must NOT kill the loop
			{server, nil},    // real connection afterwards: must be served
		},
		closed: make(chan struct{}),
	}
	tr.wg.Add(1)
	go tr.acceptLoop(fl)
	t.Cleanup(func() { fl.Close(); tr.Stop() })

	// Wait until the loop retried Accept (calls >= 2 means it survived the
	// temporary error; old implementation returns after the first error).
	deadline := time.Now().Add(2 * time.Second)
	for fl.acceptCalls() < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("acceptLoop died on temporary error: Accept called %d times, want >=2", fl.acceptCalls())
		}
		time.Sleep(2 * time.Millisecond)
	}

	// The second connection must actually be served: hello + batch.
	var enc codec.Encoder
	enc.U64(5)
	enc.U64(6)
	enc.U64(wire.ProtocolVersion)
	client.SetWriteDeadline(time.Now().Add(2 * time.Second))
	if err := codec.WriteFrame(client, enc.Bytes()); err != nil {
		t.Fatalf("write hello: %v", err)
	}
	if err := wire.WriteBatch(client, []wire.Message{richMsg(wire.Heartbeat, 5, 6, 1, 77)}); err != nil {
		t.Fatalf("write batch: %v", err)
	}
	got := col.wait(t, 1, 2*time.Second)
	if got[0].LogIndex != 77 {
		t.Fatalf("delivered wrong message: %+v", got[0])
	}
	client.Close()

	// Now Accept yields net.ErrClosed (script exhausted) -> loop must exit.
	// Stop must return promptly (wg.Wait covers the accept goroutine).
	stopDone := make(chan struct{})
	go func() { tr.Stop(); close(stopDone) }()
	select {
	case <-stopDone:
	case <-time.After(2 * time.Second):
		t.Fatalf("Stop hung: acceptLoop did not exit on net.ErrClosed")
	}
}

func TestTCPUnknownClusterIDDelivered(t *testing.T) {
	col := newCollector()
	var addrB string
	a := mustNew(t, "127.0.0.1:0", func(c, n uint64) (string, error) { return addrB, nil }, Options{})
	b := mustNew(t, "127.0.0.1:0", func(c, n uint64) (string, error) { return "", errors.New("unused") }, Options{})
	if err := a.Start(nil); err != nil {
		t.Fatalf("Start A: %v", err)
	}
	if err := b.Start(col.onMsg); err != nil {
		t.Fatalf("Start B: %v", err)
	}
	t.Cleanup(func() { a.Stop(); b.Stop() })
	addrB = b.Addr()

	m := richMsg(wire.AppendEntries, 999888, 42, 2, 9)
	if err := a.Send(999888, 2, []wire.Message{m}); err != nil {
		t.Fatalf("Send unknown cluster: %v", err)
	}
	got := col.wait(t, 1, 3*time.Second)
	if got[0].ClusterID != 999888 || got[0].From != 42 || got[0].LogIndex != 9 {
		t.Fatalf("unknown-cluster message altered: %+v", got[0])
	}
}

func TestTCPBadHelloClosesConn(t *testing.T) {
	col := newCollector()
	tr := mustNew(t, "127.0.0.1:0", func(c, n uint64) (string, error) { return "", errors.New("unused") }, Options{})
	if err := tr.Start(col.onMsg); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(tr.Stop)

	for name, payload := range map[string][]byte{
		"one-u64":  func() []byte { var e codec.Encoder; e.U64(7); return e.Bytes() }(),
		"garbage":  {0xff, 0xff, 0xff},
		"trailing": func() []byte { var e codec.Encoder; e.U64(7); e.U64(8); e.U64(9); return e.Bytes() }(),
	} {
		conn, err := net.Dial("tcp", tr.Addr())
		if err != nil {
			t.Fatalf("%s dial: %v", name, err)
		}
		if err := codec.WriteFrame(conn, payload); err != nil {
			t.Fatalf("%s write hello: %v", name, err)
		}
		conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		buf := make([]byte, 1)
		if _, err := conn.Read(buf); err == nil {
			t.Fatalf("%s: server did not close connection after bad hello", name)
		} else if ne, ok := err.(net.Error); ok && ne.Timeout() {
			t.Fatalf("%s: server kept connection open (read timeout)", name)
		}
		conn.Close()
	}
	col.mu.Lock()
	n := len(col.msgs)
	col.mu.Unlock()
	if n != 0 {
		t.Fatalf("onMsg called %d times on bad-hello connections", n)
	}

	// healthy connection afterwards still served
	conn2, err := net.Dial("tcp", tr.Addr())
	if err != nil {
		t.Fatalf("dial2: %v", err)
	}
	defer conn2.Close()
	if err := codec.WriteFrame(conn2, helloPayload(7, 100)); err != nil {
		t.Fatalf("hello2: %v", err)
	}
	if err := wire.WriteBatch(conn2, []wire.Message{richMsg(wire.Heartbeat, 7, 100, 1, 5)}); err != nil {
		t.Fatalf("batch2: %v", err)
	}
	got := col.wait(t, 1, 3*time.Second)
	if got[0].From != 100 || got[0].LogIndex != 5 {
		t.Fatalf("healthy conn message mismatch: %+v", got[0])
	}
}

func TestTCPSendStopConcurrent(t *testing.T) {
	col := newCollector()
	var addrB string
	a := mustNew(t, "127.0.0.1:0", func(c, n uint64) (string, error) { return addrB, nil }, Options{})
	b := mustNew(t, "127.0.0.1:0", func(c, n uint64) (string, error) { return "", errors.New("unused") }, Options{})
	if err := a.Start(nil); err != nil {
		t.Fatalf("Start A: %v", err)
	}
	if err := b.Start(col.onMsg); err != nil {
		t.Fatalf("Start B: %v", err)
	}
	addrB = b.Addr()
	t.Cleanup(b.Stop)

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				err := a.Send(1, 2, []wire.Message{richMsg(wire.Heartbeat, 1, 1, 2, uint64(g*200+i))})
				if err != nil && !errors.Is(err, ErrStopped) && !errors.Is(err, ErrQueueFull) && !errors.Is(err, ErrUnreachable) {
					t.Errorf("unexpected Send error: %v", err)
					return
				}
			}
		}(g)
	}
	time.Sleep(2 * time.Millisecond)
	a.Stop() // concurrent with the senders; must wait its goroutines, no panic
	wg.Wait()
	a.Stop() // idempotent after concurrent use
}

func TestTCPBackoffSleepInterruptedByStop(t *testing.T) {
	tr := mustNew(t, "127.0.0.1:0", func(c, n uint64) (string, error) { return "127.0.0.1:1", nil }, Options{
		ReconnectMin: 2 * time.Second,
		ReconnectMax: 2 * time.Second,
		DialTimeout:  100 * time.Millisecond,
	})
	if err := tr.Start(nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	// connection refused is immediate on loopback -> writer enters the 2s
	// backoff sleep right away.
	if err := tr.Send(1, 2, []wire.Message{richMsg(wire.Heartbeat, 1, 1, 2, 1)}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	// wait for the unreachable flag: dial failed, writer is now sleeping.
	deadline := time.Now().Add(2 * time.Second)
	for {
		tr.mu.Lock()
		p := tr.peers[peerKey{1, 2}]
		tr.mu.Unlock()
		if p != nil && p.unreachable.Load() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("writer never entered backoff")
		}
		time.Sleep(time.Millisecond)
	}
	start := time.Now()
	tr.Stop()
	if d := time.Since(start); d > 300*time.Millisecond {
		t.Fatalf("Stop took %v (>300ms): backoff sleep not interrupted (M3)", d)
	}
}

func TestTCPStopCancelsInFlightDial(t *testing.T) {
	// TEST-NET blackhole address: dial hangs until DialTimeout (verified
	// 1.5s timeout on this host). Stop must cancel it, not wait it out.
	tr := mustNew(t, "127.0.0.1:0", func(c, n uint64) (string, error) { return "192.0.2.1:1234", nil }, Options{
		DialTimeout:  3 * time.Second,
		ReconnectMin: 10 * time.Millisecond,
	})
	if err := tr.Start(nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := tr.Send(1, 2, []wire.Message{richMsg(wire.Heartbeat, 1, 1, 2, 1)}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	time.Sleep(100 * time.Millisecond) // let the dial get in flight
	start := time.Now()
	tr.Stop()
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Fatalf("Stop took %v (>500ms): in-flight dial not canceled (P3-1)", d)
	}
}

func TestTCPWriteDeadlineClosesStuckConn(t *testing.T) {
	// M5 pin: peer accepts but never reads; the socket buffer fills and the
	// writer's SetWriteDeadline(WriteTimeout) must fire, closing the conn
	// and flagging the peer unreachable. Without the deadline the writer
	// would block forever and OnUnreachable would never fire.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	var held []net.Conn
	var heldMu sync.Mutex
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			heldMu.Lock()
			held = append(held, c) // accept but never read
			heldMu.Unlock()
		}
	}()
	t.Cleanup(func() {
		heldMu.Lock()
		for _, c := range held {
			c.Close()
		}
		heldMu.Unlock()
	})

	var unreachableCalls atomic.Int32
	addr := ln.Addr().String()
	tr := mustNew(t, "127.0.0.1:0", func(c, n uint64) (string, error) { return addr, nil }, Options{
		WriteTimeout: 100 * time.Millisecond,
		ReconnectMin: 10 * time.Millisecond,
		ReconnectMax: 20 * time.Millisecond,
		OnUnreachable: func(c, n uint64) {
			unreachableCalls.Add(1)
		},
	})
	if err := tr.Start(nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(tr.Stop)

	big := make([]byte, 512*1024)
	deadline := time.Now().Add(5 * time.Second)
	for unreachableCalls.Load() == 0 {
		m := wire.Message{Type: wire.AppendEntries, ClusterID: 1, From: 1, To: 2,
			Entries: []storage.Entry{{Index: 1, Term: 1, Data: big}}}
		err := tr.Send(1, 2, []wire.Message{m})
		if err != nil && !errors.Is(err, ErrQueueFull) && !errors.Is(err, ErrUnreachable) {
			t.Fatalf("Send: %v", err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("write deadline never fired within 5s (M5: SetWriteDeadline missing?)")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestTCPWriteDeadlineRefreshedAfterIdle(t *testing.T) {
	// M5 pin (companion): every batch write must refresh the write deadline.
	// If only hello sets it, the absolute deadline expires while the conn
	// sits idle and the next batch write fails, silently dropping the batch.
	// Correct impl: deliver after an idle gap longer than WriteTimeout.
	col := newCollector()
	var addrB string
	a := mustNew(t, "127.0.0.1:0", func(c, n uint64) (string, error) { return addrB, nil }, Options{
		WriteTimeout: 100 * time.Millisecond,
		ReconnectMin: 10 * time.Millisecond,
	})
	b := mustNew(t, "127.0.0.1:0", func(c, n uint64) (string, error) { return "", errors.New("unused") }, Options{})
	if err := a.Start(nil); err != nil {
		t.Fatalf("Start A: %v", err)
	}
	if err := b.Start(col.onMsg); err != nil {
		t.Fatalf("Start B: %v", err)
	}
	t.Cleanup(func() { a.Stop(); b.Stop() })
	addrB = b.Addr()

	if err := a.Send(1, 2, []wire.Message{richMsg(wire.Heartbeat, 1, 1, 2, 1)}); err != nil {
		t.Fatalf("Send 1: %v", err)
	}
	col.wait(t, 1, 3*time.Second)
	time.Sleep(250 * time.Millisecond) // idle > WriteTimeout: hello's deadline expires
	if err := a.Send(1, 2, []wire.Message{richMsg(wire.Heartbeat, 1, 1, 2, 2)}); err != nil {
		t.Fatalf("Send 2: %v", err)
	}
	got := col.wait(t, 2, 3*time.Second)
	if got[1].LogIndex != 2 {
		t.Fatalf("post-idle message mismatch: %+v", got[1])
	}
}

func TestTCPUnreachableRejectsSend(t *testing.T) {
	// M6 pin (deterministic): set the peer's unreachable flag directly
	// (white-box) and assert Send rejects with ErrUnreachable and does not
	// enqueue. No timing dependence on the writer's dial/backoff cadence.
	tr := mustNew(t, "127.0.0.1:0", func(c, n uint64) (string, error) { return "127.0.0.1:1", nil }, Options{
		ReconnectMin: time.Hour, // keep the writer asleep for the whole test
		ReconnectMax: time.Hour,
		DialTimeout:  100 * time.Millisecond,
	})
	if err := tr.Start(nil); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(tr.Stop)
	// create the peer via a first Send (dial fails fast: connection refused)
	if err := tr.Send(1, 2, []wire.Message{richMsg(wire.Heartbeat, 1, 1, 2, 1)}); err != nil {
		t.Fatalf("first Send: %v", err)
	}
	var p *outbound
	deadline := time.Now().Add(2 * time.Second)
	for {
		tr.mu.Lock()
		p = tr.peers[peerKey{1, 2}]
		tr.mu.Unlock()
		if p != nil && p.unreachable.Load() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("peer never became unreachable")
		}
		time.Sleep(time.Millisecond)
	}
	// The trigger Send legitimately enqueued before the first dial failed
	// (flag is set only on failure); snapshot the queue, then assert the
	// rejected Sends add nothing.
	base := len(p.queue)
	for i := 0; i < 5; i++ {
		if err := tr.Send(1, 2, []wire.Message{richMsg(wire.Heartbeat, 1, 1, 2, uint64(i))}); !errors.Is(err, ErrUnreachable) {
			t.Fatalf("Send while unreachable = %v, want ErrUnreachable (M6)", err)
		}
	}
	if n := len(p.queue); n != base {
		t.Fatalf("unreachable Sends enqueued %d extra batches, want 0 (M6)", n-base)
	}
}

// ---- T-25: hello protocol version ----

func TestHelloVersionMismatch(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()
	go func() {
		var e codec.Encoder
		e.U64(7)
		e.U64(8)
		e.U64(wire.ProtocolVersion + 1) // wrong version
		codec.WriteFrame(client, e.Bytes())
	}()
	_, _, err := readHello(server)
	if !errors.Is(err, wire.ErrVersion) {
		t.Fatalf("readHello wrong version = %v, want wire.ErrVersion", err)
	}
	// old two-field hello (no version): codec.ErrShort
	server2, client2 := net.Pipe()
	defer server2.Close()
	defer client2.Close()
	go func() {
		var e codec.Encoder
		e.U64(7)
		e.U64(8)
		codec.WriteFrame(client2, e.Bytes())
		client2.Close()
	}()
	if _, _, err := readHello(server2); !errors.Is(err, codec.ErrShort) {
		t.Fatalf("readHello old format = %v, want codec.ErrShort", err)
	}
	// correct three-field hello passes and returns identity
	server3, client3 := net.Pipe()
	defer server3.Close()
	defer client3.Close()
	go func() {
		codec.WriteFrame(client3, helloPayload(9, 10))
	}()
	cid, nid, err := readHello(server3)
	if err != nil || cid != 9 || nid != 10 {
		t.Fatalf("readHello good = (%d,%d,%v), want (9,10,nil)", cid, nid, err)
	}
}

func TestTCPHelloVersionMismatchClosesConn(t *testing.T) {
	col := newCollector()
	tr := mustNew(t, "127.0.0.1:0", func(c, n uint64) (string, error) { return "", errors.New("unused") }, Options{})
	if err := tr.Start(col.onMsg); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(tr.Stop)

	conn, err := net.Dial("tcp", tr.Addr())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	var e codec.Encoder
	e.U64(7)
	e.U64(99)
	e.U64(wire.ProtocolVersion + 1)
	if err := codec.WriteFrame(conn, e.Bytes()); err != nil {
		t.Fatalf("write hello: %v", err)
	}
	// a valid batch after the bad-version hello must never be delivered
	if err := wire.WriteBatch(conn, []wire.Message{richMsg(wire.Heartbeat, 7, 99, 1, 5)}); err != nil {
		t.Logf("write batch after bad hello: %v (conn may already be closed)", err)
	}
	conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	buf := make([]byte, 1)
	if _, err := conn.Read(buf); err == nil {
		t.Fatalf("server did not close connection after version-mismatch hello")
	} else if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatalf("server kept connection open after version-mismatch hello")
	}
	conn.Close()
	col.mu.Lock()
	n := len(col.msgs)
	col.mu.Unlock()
	if n != 0 {
		t.Fatalf("onMsg called %d times on version-mismatch connection", n)
	}
	// healthy connection with correct version still served
	conn2, err := net.Dial("tcp", tr.Addr())
	if err != nil {
		t.Fatalf("dial2: %v", err)
	}
	defer conn2.Close()
	if err := codec.WriteFrame(conn2, helloPayload(7, 100)); err != nil {
		t.Fatalf("hello2: %v", err)
	}
	if err := wire.WriteBatch(conn2, []wire.Message{richMsg(wire.Heartbeat, 7, 100, 1, 6)}); err != nil {
		t.Fatalf("batch2: %v", err)
	}
	got := col.wait(t, 1, 3*time.Second)
	if got[0].From != 100 || got[0].LogIndex != 6 {
		t.Fatalf("healthy conn mismatch: %+v", got[0])
	}
}
