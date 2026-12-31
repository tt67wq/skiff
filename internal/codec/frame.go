package codec

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
)

const (
	// FrameHeaderSize is the size of the frame header:
	// 4 bytes payload length + 4 bytes crc32c, both big endian.
	FrameHeaderSize = 8
	// MaxFrameSize is the upper bound of a single frame payload.
	MaxFrameSize = 64 << 20
)

var crc32cTable = crc32.MakeTable(crc32.Castagnoli)

// Checksum returns the crc32c checksum of data.
func Checksum(data []byte) uint32 { return crc32.Checksum(data, crc32cTable) }

// FrameSize returns the total size of a frame with a payloadLen byte payload.
func FrameSize(payloadLen int) int { return FrameHeaderSize + payloadLen }

// WriteFrame writes payload as a single frame.
func WriteFrame(w io.Writer, payload []byte) error {
	if len(payload) > MaxFrameSize {
		return ErrTooLarge
	}
	var hdr [FrameHeaderSize]byte
	binary.BigEndian.PutUint32(hdr[0:4], uint32(len(payload)))
	binary.BigEndian.PutUint32(hdr[4:8], Checksum(payload))
	if err := writeAll(w, hdr[:]); err != nil {
		return err
	}
	return writeAll(w, payload)
}

// ReadFrame reads a single frame from r. maxLen caps the payload size; the
// effective limit is min(maxLen, MaxFrameSize) when maxLen is positive.
// io.EOF and io.ErrUnexpectedEOF are reported as ErrShort.
func ReadFrame(r io.Reader, maxLen uint32) ([]byte, error) {
	var hdr [FrameHeaderSize]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, translateIOErr(err)
	}
	n := binary.BigEndian.Uint32(hdr[0:4])
	if n > MaxFrameSize || (maxLen > 0 && n > maxLen) {
		return nil, ErrTooLarge
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, translateIOErr(err)
	}
	if Checksum(payload) != binary.BigEndian.Uint32(hdr[4:8]) {
		return nil, ErrCorrupt
	}
	return payload, nil
}

// ScanFrame scans a complete frame at the front of buf and returns the offset
// just past its end. Unlike ReadFrame it never allocates.
func ScanFrame(buf []byte) (int, error) {
	if len(buf) < FrameHeaderSize {
		return 0, ErrShort
	}
	n := binary.BigEndian.Uint32(buf[0:4])
	if n > MaxFrameSize {
		return 0, ErrTooLarge
	}
	end := FrameHeaderSize + int(n)
	if len(buf) < end {
		return 0, ErrShort
	}
	if Checksum(buf[FrameHeaderSize:end]) != binary.BigEndian.Uint32(buf[4:8]) {
		return 0, ErrCorrupt
	}
	return end, nil
}

func writeAll(w io.Writer, b []byte) error {
	if len(b) == 0 {
		return nil
	}
	n, err := w.Write(b)
	if err == nil && n != len(b) {
		return io.ErrShortWrite
	}
	return err
}

func translateIOErr(err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return ErrShort
	}
	return err
}
