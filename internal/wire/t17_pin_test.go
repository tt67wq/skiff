package wire

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/tt67wq/skiff/internal/codec"
	"github.com/tt67wq/skiff/internal/storage"
)

// TestGhostSnapshot pins T-15R P3-2①: a structurally complete snapshot blob
// trailing a message whose hasSnapshot byte is false must be rejected by
// Decoder.Done() as codec.ErrCorrupt, never silently absorbed.
func TestGhostSnapshot(t *testing.T) {
	m := fullMessage(AppendEntries, 1)
	m.Snapshot = nil
	payload := EncodeBatch([]Message{m}) // ends with hasSnapshot = 0

	// A well-formed snapshot structure: index=1, term=1, empty config, empty data.
	var e codec.Encoder
	e.U64(1) // Meta.Index
	e.U64(1) // Meta.Term
	e.PutBytes(nil)
	e.PutBytes(nil)
	ghost := append(append([]byte(nil), payload...), e.Bytes()...)

	if _, err := DecodeBatch(ghost); !errors.Is(err, codec.ErrCorrupt) {
		t.Fatalf("ghost snapshot bytes = %v, want codec.ErrCorrupt", err)
	}
	// Control: the same payload without the ghost bytes decodes cleanly.
	if _, err := DecodeBatch(payload); err != nil {
		t.Fatalf("control payload failed: %v", err)
	}
}

// errAfterBytes is the sentinel injected by failAfterWriter.
var errAfterBytes = errors.New("t17: writer broke midway")

// failAfterWriter accepts the first n bytes, then fails every further Write.
// A Write straddling the limit writes its allowed prefix (short write) and
// returns the sentinel, simulating a connection dying mid-frame.
type failAfterWriter struct {
	buf bytes.Buffer
	n   int
}

func (w *failAfterWriter) Write(p []byte) (int, error) {
	rem := w.n - w.buf.Len()
	if rem <= 0 {
		return 0, errAfterBytes
	}
	if len(p) > rem {
		w.buf.Write(p[:rem])
		return rem, errAfterBytes
	}
	return w.buf.Write(p)
}

var _ io.Writer = (*failAfterWriter)(nil)

// TestWriteMidwayError pins T-15R P3-2②: when the underlying writer fails in
// the middle of the second frame, WriteBatch passes the writer's error through
// unchanged (errors.Is) and the first frame is fully written.
func TestWriteMidwayError(t *testing.T) {
	msgs := mkMsgs(257) // forces 2 frames: 256 + 1
	frame1Len := codec.FrameSize(len(EncodeBatch(msgs[:256])))
	w := &failAfterWriter{n: frame1Len + 10} // die 10 bytes into frame 2

	err := WriteBatch(w, msgs)
	if !errors.Is(err, errAfterBytes) {
		t.Fatalf("WriteBatch = %v, want errors.Is(err, errAfterBytes)", err)
	}
	if w.buf.Len() != frame1Len+10 {
		t.Fatalf("wrote %d bytes, want %d (frame 1 + 10)", w.buf.Len(), frame1Len+10)
	}
	// The first frame must be complete and intact: it decodes to msgs[:256].
	got, err := ReadBatch(bytes.NewReader(w.buf.Bytes()[:frame1Len]), 0)
	if err != nil {
		t.Fatalf("first frame not intact: %v", err)
	}
	assertMsgsEqual(t, got, msgs[:256])
}

// TestOversizeFrame pins T-15R P3-2③: a single entry whose Data alone hits the
// 64 MiB frame ceiling makes the framed payload exceed codec.MaxFrameSize;
// WriteBatch must return codec.ErrTooLarge with zero bytes written.
func TestOversizeFrame(t *testing.T) {
	m := Message{
		Type:      AppendEntries,
		ClusterID: 1,
		From:      1,
		To:        2,
		Term:      1,
		Entries: []storage.Entry{
			{Index: 1, Term: 1, Type: storage.EntryNormal, Data: make([]byte, codec.MaxValueLen)},
		},
	}
	if len(EncodeBatch([]Message{m})) <= codec.MaxFrameSize {
		t.Fatal("test setup: payload must exceed MaxFrameSize")
	}
	var buf bytes.Buffer
	if err := WriteBatch(&buf, []Message{m}); !errors.Is(err, codec.ErrTooLarge) {
		t.Fatalf("WriteBatch = %v, want codec.ErrTooLarge", err)
	}
	if buf.Len() != 0 {
		t.Fatalf("oversize batch wrote %d bytes, want 0", buf.Len())
	}
}
