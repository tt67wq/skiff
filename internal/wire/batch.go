package wire

import (
	"encoding/binary"
	"io"
	"math"

	"github.com/tt67wq/skiff/internal/codec"
	"github.com/tt67wq/skiff/internal/storage"
)

// maxEntryCount caps the entryCount field of a single message.
const maxEntryCount = 1 << 20

// validate checks the encode-side invariants shared with the decoder: a legal
// Type and, when a Snapshot is attached, Meta.Index > 0.
func validate(m *Message) error {
	if m.Type < RequestPreVote || m.Type > ReadIndexResp {
		return codec.ErrCorrupt
	}
	if m.Snapshot != nil && m.Snapshot.Meta.Index == 0 {
		return codec.ErrCorrupt
	}
	return nil
}

// WriteBatch validates every message, then writes msgs as frames of at most
// MaxBatchMsgs messages each. An empty slice is a no-op (no frame written).
// On a validation error nothing is written; frame-level size overflow is
// reported by codec.WriteFrame as codec.ErrTooLarge.
func WriteBatch(w io.Writer, msgs []Message) error {
	for i := range msgs {
		if err := validate(&msgs[i]); err != nil {
			return err
		}
	}
	for len(msgs) > 0 {
		n := min(len(msgs), MaxBatchMsgs)
		if err := codec.WriteFrame(w, EncodeBatch(msgs[:n])); err != nil {
			return err
		}
		msgs = msgs[n:]
	}
	return nil
}

// ReadBatch reads one batch frame. maxLen <= 0 selects codec.MaxFrameSize;
// larger values are clamped to it. A count==0 batch yields a non-nil empty
// slice.
func ReadBatch(r io.Reader, maxLen int) ([]Message, error) {
	lim := codec.MaxFrameSize
	if maxLen > 0 && maxLen < lim {
		lim = maxLen
	}
	payload, err := codec.ReadFrame(r, uint32(lim))
	if err != nil {
		return nil, err
	}
	return DecodeBatch(payload)
}

// EncodeBatch encodes the batch payload:
// uvarint ProtocolVersion | uvarint count | count × (uvarint msgLen | body).
// It does not frame, split or check size limits; encoding cannot fail.
func EncodeBatch(msgs []Message) []byte {
	out := binary.AppendUvarint(nil, ProtocolVersion)
	out = binary.AppendUvarint(out, uint64(len(msgs)))
	for i := range msgs {
		body := encodeMessage(&msgs[i])
		out = binary.AppendUvarint(out, uint64(len(body)))
		out = append(out, body...)
	}
	return out
}

// encodeMessage encodes one message body in the strict positional order of
// docs/L2.md §3.2 (no length prefix; the batch layer adds it).
func encodeMessage(m *Message) []byte {
	var e codec.Encoder
	{
		e.U64(uint64(m.Type))
		e.U64(m.ClusterID)
		e.U64(m.From)
		e.U64(m.To)
		e.U64(m.Term)
		e.U64(m.LogTerm)
		e.U64(m.LogIndex)
		e.U64(m.Commit)
		e.Bool(m.Reject)
		e.U64(m.Hint)
		e.U64(uint64(len(m.Entries)))
		for j := range m.Entries {
			en := &m.Entries[j]
			e.U64(en.Index)
			e.U64(en.Term)
			e.U64(uint64(en.Type))
			e.PutBytes(en.Data)
		}
		e.Bool(m.Snapshot != nil)
		if s := m.Snapshot; s != nil {
			e.U64(s.Meta.Index)
			e.U64(s.Meta.Term)
			e.PutBytes(s.Meta.Config)
			e.PutBytes(s.Data)
		}
	}
	return append([]byte(nil), e.Bytes()...)
}

// copyBytes returns an independent copy of b, preserving nil vs empty so a
// decoded message re-encodes identically.
func copyBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	cp := make([]byte, len(b))
	copy(cp, b)
	return cp
}

// DecodeBatch decodes a batch payload. Malformed input yields codec.ErrShort,
// codec.ErrCorrupt or codec.ErrTooLarge. Every returned byte slice is copied
// out of payload: callers may reuse or mutate their buffer freely.
func DecodeBatch(payload []byte) ([]Message, error) {
	d := codec.NewDecoder(payload)
	version, err := d.U64()
	if err != nil {
		return nil, err
	}
	if version != ProtocolVersion {
		return nil, ErrVersion
	}
	count, err := d.U64()
	if err != nil {
		return nil, err
	}
	if count > MaxBatchMsgs {
		return nil, codec.ErrTooLarge
	}
	msgs := make([]Message, 0, count)
	for range count {
		msgLen, err := d.U64()
		if err != nil {
			return nil, err
		}
		if msgLen == 0 {
			return nil, codec.ErrCorrupt
		}
		if msgLen > uint64(d.Remaining()) {
			return nil, codec.ErrShort
		}
		// Slice exactly msgLen bytes for the body and rebase the outer
		// decoder onto the remainder (codec.Decoder has no raw-skip API).
		start := len(payload) - d.Remaining()
		body := payload[start : start+int(msgLen)]
		m, err := decodeMessage(codec.NewDecoder(body))
		if err != nil {
			return nil, err
		}
		d = codec.NewDecoder(payload[start+int(msgLen):])
		// Unknown trailing bytes INSIDE the body are ignored (forward
		// compatibility: additive fields within the same version).
		msgs = append(msgs, m)
	}
	if err := d.Done(); err != nil {
		return nil, err
	}
	return msgs, nil
}

// decodeMessage reads one message in the strict positional order of
// docs/L2.md §3.2.
func decodeMessage(d *codec.Decoder) (Message, error) {
	var m Message
	typ, err := d.U64()
	if err != nil {
		return m, err
	}
	m.Type = MessageType(typ)
	if m.Type < RequestPreVote || m.Type > ReadIndexResp {
		return m, codec.ErrCorrupt
	}
	for _, f := range []*uint64{&m.ClusterID, &m.From, &m.To, &m.Term, &m.LogTerm, &m.LogIndex, &m.Commit} {
		if *f, err = d.U64(); err != nil {
			return m, err
		}
	}
	if m.Reject, err = d.Bool(); err != nil {
		return m, err
	}
	if m.Hint, err = d.U64(); err != nil {
		return m, err
	}
	entryCount, err := d.U64()
	if err != nil {
		return m, err
	}
	if entryCount > maxEntryCount {
		return m, codec.ErrTooLarge
	}
	if entryCount > 0 {
		m.Entries = make([]storage.Entry, 0, entryCount)
	}
	for range entryCount {
		var en storage.Entry
		if en.Index, err = d.U64(); err != nil {
			return m, err
		}
		if en.Term, err = d.U64(); err != nil {
			return m, err
		}
		et, err := d.U64()
		if err != nil {
			return m, err
		}
		if et > math.MaxUint8 {
			// EntryType is a uint8; a larger value could not round-trip.
			return m, codec.ErrCorrupt
		}
		en.Type = storage.EntryType(et)
		data, err := d.Bytes()
		if err != nil {
			return m, err
		}
		en.Data = copyBytes(data)
		m.Entries = append(m.Entries, en)
	}
	hasSnapshot, err := d.Bool()
	if err != nil {
		return m, err
	}
	if hasSnapshot {
		s := &Snapshot{}
		if s.Meta.Index, err = d.U64(); err != nil {
			return m, err
		}
		if s.Meta.Index == 0 {
			return m, codec.ErrCorrupt
		}
		if s.Meta.Term, err = d.U64(); err != nil {
			return m, err
		}
		cfg, err := d.Bytes()
		if err != nil {
			return m, err
		}
		s.Meta.Config = copyBytes(cfg)
		data, err := d.Bytes()
		if err != nil {
			return m, err
		}
		s.Data = copyBytes(data)
		m.Snapshot = s
	}
	return m, nil
}
