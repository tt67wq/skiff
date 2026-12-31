package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/tt67wq/skiff/internal/codec"
)

// batchOf wraps message bodies into a v1 batch payload:
// uvarint version | uvarint count | count × (uvarint msgLen | body).
func batchOf(bodies ...[]byte) []byte {
	payload := binary.AppendUvarint(nil, ProtocolVersion)
	payload = binary.AppendUvarint(payload, uint64(len(bodies)))
	for _, b := range bodies {
		payload = binary.AppendUvarint(payload, uint64(len(b)))
		payload = append(payload, b...)
	}
	return payload
}

// msgPrefix encodes the fixed field prefix of one message up to and including
// entryCount (type, clusterID, from, to, term, logTerm, logIndex, commit,
// reject, hint, entryCount).
func msgPrefix(typ MessageType, entryCount uint64) []byte {
	var e codec.Encoder
	e.U64(uint64(typ))
	e.U64(1) // clusterID
	e.U64(1) // from
	e.U64(2) // to
	e.U64(1) // term
	e.U64(0) // logTerm
	e.U64(0) // logIndex
	e.U64(0) // commit
	e.Bool(false)
	e.U64(0) // hint
	e.U64(entryCount)
	return append([]byte(nil), e.Bytes()...)
}

// TestDecodeErrors pins docs/L2.md §7/§8: malformed frames and payloads yield
// the documented codec errors and never panic.
func TestDecodeErrors(t *testing.T) {
	good := EncodeBatch([]Message{fullMessage(AppendEntries, 1)})
	var frameBuf bytes.Buffer
	if err := codec.WriteFrame(&frameBuf, good); err != nil {
		t.Fatal(err)
	}
	frame := frameBuf.Bytes()

	t.Run("truncated-frame", func(t *testing.T) {
		if _, err := ReadBatch(bytes.NewReader(frame[:len(frame)/2]), 0); !errors.Is(err, codec.ErrShort) {
			t.Fatalf("truncated frame = %v, want codec.ErrShort", err)
		}
	})

	t.Run("bad-crc", func(t *testing.T) {
		bad := append([]byte(nil), frame...)
		bad[len(bad)-1] ^= 0xFF
		if _, err := ReadBatch(bytes.NewReader(bad), 0); !errors.Is(err, codec.ErrCorrupt) {
			t.Fatalf("bad crc = %v, want codec.ErrCorrupt", err)
		}
	})

	t.Run("oversized-frame-len", func(t *testing.T) {
		var hdr [codec.FrameHeaderSize]byte
		binary.BigEndian.PutUint32(hdr[0:4], codec.MaxFrameSize+1)
		if _, err := ReadBatch(bytes.NewReader(hdr[:]), 0); !errors.Is(err, codec.ErrTooLarge) {
			t.Fatalf("oversized len = %v, want codec.ErrTooLarge", err)
		}
	})

	t.Run("invalid-type-0", func(t *testing.T) {
		if _, err := DecodeBatch(batchOf(msgPrefix(0, 0))); !errors.Is(err, codec.ErrCorrupt) {
			t.Fatalf("type 0 = %v, want codec.ErrCorrupt", err)
		}
	})

	t.Run("invalid-type-13", func(t *testing.T) {
		if _, err := DecodeBatch(batchOf(msgPrefix(13, 0))); !errors.Is(err, codec.ErrCorrupt) {
			t.Fatalf("type 13 = %v, want codec.ErrCorrupt", err)
		}
	})

	t.Run("count-too-large", func(t *testing.T) {
		payload := binary.AppendUvarint(nil, ProtocolVersion)
		payload = binary.AppendUvarint(payload, MaxBatchMsgs+1)
		if _, err := DecodeBatch(payload); !errors.Is(err, codec.ErrTooLarge) {
			t.Fatalf("count %d = %v, want codec.ErrTooLarge", MaxBatchMsgs+1, err)
		}
	})

	t.Run("entry-count-too-large", func(t *testing.T) {
		payload := batchOf(msgPrefix(AppendEntries, 1<<20+1))
		if _, err := DecodeBatch(payload); !errors.Is(err, codec.ErrTooLarge) {
			t.Fatalf("entryCount 1<<20+1 = %v, want codec.ErrTooLarge", err)
		}
	})

	t.Run("entry-data-too-large", func(t *testing.T) {
		body := msgPrefix(AppendEntries, 1)
		var e codec.Encoder
		e.U64(1) // index
		e.U64(1) // term
		e.U64(0) // type
		e.U64(codec.MaxValueLen + 1)
		body = append(body, e.Bytes()...)
		if _, err := DecodeBatch(batchOf(body)); !errors.Is(err, codec.ErrTooLarge) {
			t.Fatalf("data len > MaxValueLen = %v, want codec.ErrTooLarge", err)
		}
	})

	t.Run("snapshot-zero-index", func(t *testing.T) {
		body := msgPrefix(InstallSnapshot, 0)
		var e codec.Encoder
		e.Bool(true) // hasSnapshot
		e.U64(0)     // Meta.Index = 0: forbidden
		e.U64(1)     // Meta.Term
		e.PutBytes([]byte("cfg"))
		e.PutBytes([]byte("data"))
		body = append(body, e.Bytes()...)
		if _, err := DecodeBatch(batchOf(body)); !errors.Is(err, codec.ErrCorrupt) {
			t.Fatalf("snapshot index 0 = %v, want codec.ErrCorrupt", err)
		}
	})

	t.Run("trailing-bytes", func(t *testing.T) {
		payload := append(append([]byte(nil), good...), 0)
		if _, err := DecodeBatch(payload); !errors.Is(err, codec.ErrCorrupt) {
			t.Fatalf("trailing byte = %v, want codec.ErrCorrupt", err)
		}
	})

	t.Run("empty-payload", func(t *testing.T) {
		if _, err := DecodeBatch(nil); !errors.Is(err, codec.ErrShort) {
			t.Fatalf("empty payload = %v, want codec.ErrShort", err)
		}
	})
}

// TestWriteBatchRejectsInvalid pins the encode-side validation: an invalid
// Type or a Snapshot with Meta.Index == 0 must fail with codec.ErrCorrupt
// before a single byte is written, even if other messages in the batch are
// valid.
func TestWriteBatchRejectsInvalid(t *testing.T) {
	cases := []struct {
		name string
		mut  func(*Message)
	}{
		{"type-0", func(m *Message) { m.Type = 0 }},
		{"type-13", func(m *Message) { m.Type = 13 }},
		{"snapshot-index-0", func(m *Message) { m.Snapshot.Meta.Index = 0 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := fullMessage(InstallSnapshot, 1)
			tc.mut(&m)
			var buf bytes.Buffer
			if err := WriteBatch(&buf, []Message{m}); !errors.Is(err, codec.ErrCorrupt) {
				t.Fatalf("WriteBatch = %v, want codec.ErrCorrupt", err)
			}
			if buf.Len() != 0 {
				t.Fatalf("invalid batch wrote %d bytes, want 0", buf.Len())
			}
		})
	}

	t.Run("invalid-second-message", func(t *testing.T) {
		good := fullMessage(AppendEntries, 1)
		bad := fullMessage(AppendEntries, 2)
		bad.Type = 13
		var buf bytes.Buffer
		if err := WriteBatch(&buf, []Message{good, bad}); !errors.Is(err, codec.ErrCorrupt) {
			t.Fatalf("WriteBatch = %v, want codec.ErrCorrupt", err)
		}
		if buf.Len() != 0 {
			t.Fatalf("invalid batch wrote %d bytes, want 0", buf.Len())
		}
	})
}
