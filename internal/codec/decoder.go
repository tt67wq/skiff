package codec

import (
	"encoding/binary"
	"math"
)

// Decoder reads values written by Encoder from a byte slice. Every length
// field is checked against max before it is used, so a forged length cannot
// cause a large allocation.
type Decoder struct {
	buf []byte
	off int
	max int
}

// NewDecoder returns a decoder with the default value length limit.
func NewDecoder(buf []byte) *Decoder {
	return &Decoder{buf: buf, max: MaxValueLen}
}

// NewDecoderWithMax returns a decoder with a custom value length limit.
// A non-positive max selects the default.
func NewDecoderWithMax(buf []byte, max int) *Decoder {
	if max <= 0 {
		max = MaxValueLen
	}
	return &Decoder{buf: buf, max: max}
}

// U64 reads a variable-length unsigned integer.
func (d *Decoder) U64() (uint64, error) {
	v, n := binary.Uvarint(d.buf[d.off:])
	if n == 0 {
		return 0, ErrShort
	}
	if n < 0 {
		return 0, ErrCorrupt
	}
	d.off += n
	return v, nil
}

// U32 reads a variable-length unsigned 32-bit integer.
func (d *Decoder) U32() (uint32, error) {
	v, err := d.U64()
	if err != nil {
		return 0, err
	}
	if v > math.MaxUint32 {
		return 0, ErrCorrupt
	}
	return uint32(v), nil
}

// Bool reads a bool. Only the bytes 0 and 1 are accepted.
func (d *Decoder) Bool() (bool, error) {
	if d.off >= len(d.buf) {
		return false, ErrShort
	}
	switch d.buf[d.off] {
	case 0:
		d.off++
		return false, nil
	case 1:
		d.off++
		return true, nil
	default:
		return false, ErrCorrupt
	}
}

// Bytes reads an uvarint length followed by that many bytes. The returned
// slice aliases the decoder's buffer; copy it to keep it around.
func (d *Decoder) Bytes() ([]byte, error) {
	n, err := d.U64()
	if err != nil {
		return nil, err
	}
	if n > uint64(d.max) {
		return nil, ErrTooLarge
	}
	if n > uint64(len(d.buf)-d.off) {
		return nil, ErrShort
	}
	v := d.buf[d.off : d.off+int(n)]
	d.off += int(n)
	return v, nil
}

// String reads an uvarint length followed by the string bytes.
func (d *Decoder) String() (string, error) {
	b, err := d.Bytes()
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// Remaining returns the number of unread bytes.
func (d *Decoder) Remaining() int { return len(d.buf) - d.off }

// Done reports whether all bytes were consumed.
func (d *Decoder) Done() error {
	if d.Remaining() != 0 {
		return ErrCorrupt
	}
	return nil
}
