package codec

import "encoding/binary"

// MaxValueLen is the default upper bound for a single length-prefixed value.
const MaxValueLen = 64 << 20

// Encoder appends values to an internal buffer using position-based encoding.
// The reader is expected to decode values in the same order.
type Encoder struct {
	buf []byte
}

// U64 appends a variable-length unsigned integer.
func (e *Encoder) U64(v uint64) { e.buf = binary.AppendUvarint(e.buf, v) }

// U32 appends a variable-length unsigned 32-bit integer.
func (e *Encoder) U32(v uint32) { e.buf = binary.AppendUvarint(e.buf, uint64(v)) }

// Bool appends a bool as a single byte, 0 or 1.
func (e *Encoder) Bool(v bool) {
	if v {
		e.buf = append(e.buf, 1)
		return
	}
	e.buf = append(e.buf, 0)
}

// PutBytes appends an uvarint length followed by the raw bytes.
func (e *Encoder) PutBytes(b []byte) {
	e.buf = binary.AppendUvarint(e.buf, uint64(len(b)))
	e.buf = append(e.buf, b...)
}

// String appends an uvarint length followed by the string bytes.
func (e *Encoder) String(s string) {
	e.buf = binary.AppendUvarint(e.buf, uint64(len(s)))
	e.buf = append(e.buf, s...)
}

// Bytes returns the encoded bytes. The slice is invalidated by the next write
// or Reset.
func (e *Encoder) Bytes() []byte { return e.buf }

// Len returns the number of bytes encoded so far.
func (e *Encoder) Len() int { return len(e.buf) }

// Reset clears the encoder while keeping the underlying buffer.
func (e *Encoder) Reset() { e.buf = e.buf[:0] }
