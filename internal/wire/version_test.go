package wire

import (
	"encoding/binary"
	"errors"
	"testing"

	"github.com/tt67wq/skiff/internal/codec"
)

// uvarintAt reads the first uvarint of b.
func uvarintAt(t *testing.T, b []byte) (uint64, int) {
	t.Helper()
	v, n := binary.Uvarint(b)
	if n <= 0 {
		t.Fatalf("no uvarint at head of %x", b)
	}
	return v, n
}

// TestBatchVersionHeader pins the v1 layout: payload starts with
// uvarint ProtocolVersion, then uvarint count, then per-message
// uvarint msgLen | body. Three messages make count(3) != version(1)
// distinguishable.
func TestBatchVersionHeader(t *testing.T) {
	msgs := mkMsgs(3)
	payload := EncodeBatch(msgs)
	v, n := uvarintAt(t, payload)
	if v != ProtocolVersion {
		t.Fatalf("payload head uvarint = %d, want ProtocolVersion %d", v, ProtocolVersion)
	}
	count, n2 := uvarintAt(t, payload[n:])
	if count != 3 {
		t.Fatalf("count = %d, want 3", count)
	}
	// walk the per-message length prefixes: each body must be msgLen bytes
	off := n + n2
	for i := 0; i < 3; i++ {
		ml, mn := uvarintAt(t, payload[off:])
		if ml == 0 {
			t.Fatalf("message %d: msgLen = 0", i)
		}
		off += mn + int(ml)
	}
	if off != len(payload) {
		t.Fatalf("length prefixes cover %d bytes, payload is %d", off, len(payload))
	}
	got, err := DecodeBatch(payload)
	if err != nil {
		t.Fatalf("DecodeBatch: %v", err)
	}
	assertMsgsEqual(t, got, msgs)
}

// TestDecodeVersionMismatch pins ErrVersion for any version != ProtocolVersion.
func TestDecodeVersionMismatch(t *testing.T) {
	payload := EncodeBatch([]Message{fullMessage(AppendEntries, 1)})
	for _, v := range []byte{2, 0, 127} {
		bad := append([]byte(nil), payload...)
		bad[0] = v // ProtocolVersion is 1: single-byte uvarint head
		if _, err := DecodeBatch(bad); !errors.Is(err, ErrVersion) {
			t.Fatalf("version %d = %v, want ErrVersion", v, err)
		}
	}
	// empty / truncated version field stays codec.ErrShort
	if _, err := DecodeBatch(nil); !errors.Is(err, codec.ErrShort) {
		t.Fatalf("empty payload = %v, want codec.ErrShort", err)
	}
	if _, err := DecodeBatch([]byte{0x80}); !errors.Is(err, codec.ErrShort) {
		t.Fatalf("truncated version uvarint = %v, want codec.ErrShort", err)
	}
}

// batchV1 hand-builds a v1 payload: version | count | (msgLen | body)...
func batchV1(bodies ...[]byte) []byte {
	out := binary.AppendUvarint(nil, ProtocolVersion)
	out = binary.AppendUvarint(out, uint64(len(bodies)))
	for _, b := range bodies {
		out = binary.AppendUvarint(out, uint64(len(b)))
		out = append(out, b...)
	}
	return out
}

// messageBody extracts the single message body from a v1 EncodeBatch payload.
func messageBody(t *testing.T, m Message) []byte {
	t.Helper()
	payload := EncodeBatch([]Message{m})
	_, n := uvarintAt(t, payload)      // version
	_, n2 := uvarintAt(t, payload[n:]) // count
	ml, mn := uvarintAt(t, payload[n+n2:])
	return payload[n+n2+mn : n+n2+mn+int(ml)]
}

// TestDecodeMessageTrailingBytesIgnored pins forward compatibility: unknown
// bytes appended INSIDE a message body (msgLen updated) are skipped; known
// fields decode unchanged.
func TestDecodeMessageTrailingBytesIgnored(t *testing.T) {
	m := fullMessage(AppendEntries, 1)
	body := messageBody(t, m)
	for _, tail := range [][]byte{{0x01}, {0xAA, 0xBB, 0xCC}, make([]byte, 64)} {
		extended := append(append([]byte(nil), body...), tail...)
		got, err := DecodeBatch(batchV1(extended))
		if err != nil {
			t.Fatalf("trailing %d bytes: %v", len(tail), err)
		}
		assertMsgsEqual(t, got, []Message{m})
	}
	// also with a snapshot message and a second message after the extended one
	snap := fullMessage(InstallSnapshot, 2)
	ext := append(append([]byte(nil), messageBody(t, snap)...), 0xEE, 0xFF)
	next := fullMessage(Heartbeat, 3)
	got, err := DecodeBatch(batchV1(ext, messageBody(t, next)))
	if err != nil {
		t.Fatalf("extended snapshot + next: %v", err)
	}
	assertMsgsEqual(t, got, []Message{snap, next})
	// payload-level trailing bytes (outside any msgLen) are still ErrCorrupt
	p := append(batchV1(body), 0x00)
	if _, err := DecodeBatch(p); !errors.Is(err, codec.ErrCorrupt) {
		t.Fatalf("payload trailing byte = %v, want codec.ErrCorrupt", err)
	}
}

// TestDecodeMessageLenErrors pins msgLen validation: 0 -> ErrCorrupt,
// beyond remaining payload -> ErrShort.
func TestDecodeMessageLenErrors(t *testing.T) {
	head := binary.AppendUvarint(nil, ProtocolVersion)
	head = binary.AppendUvarint(head, 1)
	zero := binary.AppendUvarint(append([]byte(nil), head...), 0)
	if _, err := DecodeBatch(zero); !errors.Is(err, codec.ErrCorrupt) {
		t.Fatalf("msgLen 0 = %v, want codec.ErrCorrupt", err)
	}
	huge := binary.AppendUvarint(append([]byte(nil), head...), 1000)
	huge = append(huge, 1, 2, 3) // only 3 bytes remain
	if _, err := DecodeBatch(huge); !errors.Is(err, codec.ErrShort) {
		t.Fatalf("msgLen beyond payload = %v, want codec.ErrShort", err)
	}
	// missing msgLen entirely
	if _, err := DecodeBatch(head); !errors.Is(err, codec.ErrShort) {
		t.Fatalf("missing msgLen = %v, want codec.ErrShort", err)
	}
}
