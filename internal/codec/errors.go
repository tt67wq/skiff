// Package codec provides the position-based encoding primitives and the
// framing format shared by the WAL, snapshot and wire layers.
package codec

import "errors"

var (
	// ErrShort means the data ended before the value was complete.
	ErrShort = errors.New("codec: short data")
	// ErrCorrupt means the data is malformed.
	ErrCorrupt = errors.New("codec: corrupt data")
	// ErrTooLarge means a length field exceeds the allowed limit.
	ErrTooLarge = errors.New("codec: value too large")
)
