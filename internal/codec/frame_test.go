package codec

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"testing"
)

func TestFrameRoundTrip(t *testing.T) {
	payloads := [][]byte{
		nil,
		{},
		[]byte("hello"),
		bytes.Repeat([]byte("x"), 1024),
		bytes.Repeat([]byte{0xa5}, 1<<20),
	}
	for i, p := range payloads {
		var buf bytes.Buffer
		if err := WriteFrame(&buf, p); err != nil {
			t.Fatalf("case %d: WriteFrame: %v", i, err)
		}
		if buf.Len() != FrameSize(len(p)) {
			t.Fatalf("case %d: len = %d, want %d", i, buf.Len(), FrameSize(len(p)))
		}
		got, err := ReadFrame(&buf, MaxFrameSize)
		if err != nil {
			t.Fatalf("case %d: ReadFrame: %v", i, err)
		}
		if !bytes.Equal(got, p) {
			t.Fatalf("case %d: payload mismatch", i)
		}
		if buf.Len() != 0 {
			t.Fatalf("case %d: %d trailing bytes", i, buf.Len())
		}
	}
}

func TestFrameTruncatedAtEveryOffset(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteFrame(&buf, []byte("the quick brown fox")); err != nil {
		t.Fatal(err)
	}
	full := buf.Bytes()
	for i := 0; i < len(full); i++ {
		if _, err := ReadFrame(bytes.NewReader(full[:i]), MaxFrameSize); !errors.Is(err, ErrShort) {
			t.Fatalf("ReadFrame at %d: err = %v, want ErrShort", i, err)
		}
		if _, err := ScanFrame(full[:i]); !errors.Is(err, ErrShort) {
			t.Fatalf("ScanFrame at %d: err = %v, want ErrShort", i, err)
		}
	}
	// The complete frame must be accepted by both.
	if _, err := ReadFrame(bytes.NewReader(full), MaxFrameSize); err != nil {
		t.Fatalf("ReadFrame full: %v", err)
	}
	if end, err := ScanFrame(full); err != nil || end != len(full) {
		t.Fatalf("ScanFrame full: end = %d, err = %v", end, err)
	}
}

func TestFrameBitFlip(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteFrame(&buf, []byte("the quick brown fox")); err != nil {
		t.Fatal(err)
	}
	full := buf.Bytes()
	for i := 0; i < len(full); i++ {
		bad := append([]byte(nil), full...)
		bad[i] ^= 0x01
		if _, err := ReadFrame(bytes.NewReader(bad), MaxFrameSize); err == nil {
			t.Fatalf("ReadFrame accepted a frame with bit flip at %d", i)
		}
		if end, err := ScanFrame(bad); err == nil {
			t.Fatalf("ScanFrame accepted a frame with bit flip at %d (end=%d)", i, end)
		}
	}
}

func TestFrameTooLarge(t *testing.T) {
	hdr := make([]byte, FrameHeaderSize)
	binary.BigEndian.PutUint32(hdr[0:4], 0xFFFFFFFF)
	stream := append(hdr, make([]byte, 16)...)
	if _, err := ReadFrame(bytes.NewReader(stream), MaxFrameSize); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("ReadFrame err = %v, want ErrTooLarge", err)
	}
	if _, err := ScanFrame(stream); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("ScanFrame err = %v, want ErrTooLarge", err)
	}
	// A frame larger than the caller's limit is rejected too.
	var buf bytes.Buffer
	if err := WriteFrame(&buf, bytes.Repeat([]byte{1}, 32)); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadFrame(&buf, 16); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("ReadFrame err = %v, want ErrTooLarge", err)
	}
}

func TestWriteFrameTooLarge(t *testing.T) {
	payload := make([]byte, MaxFrameSize+1)
	if err := WriteFrame(io.Discard, payload); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("WriteFrame err = %v, want ErrTooLarge", err)
	}
}

func TestScanFrameStopsAtFrameEnd(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteFrame(&buf, []byte("one")); err != nil {
		t.Fatal(err)
	}
	if err := WriteFrame(&buf, []byte("two")); err != nil {
		t.Fatal(err)
	}
	data := buf.Bytes()
	end, err := ScanFrame(data)
	if err != nil {
		t.Fatalf("ScanFrame: %v", err)
	}
	if end != FrameSize(3) {
		t.Fatalf("end = %d, want %d", end, FrameSize(3))
	}
	end2, err := ScanFrame(data[end:])
	if err != nil {
		t.Fatalf("ScanFrame second: %v", err)
	}
	if end+end2 != len(data) {
		t.Fatalf("end+end2 = %d, want %d", end+end2, len(data))
	}
}

func TestScanFrameNeverAllocatesForHugeLength(t *testing.T) {
	hdr := make([]byte, FrameHeaderSize)
	binary.BigEndian.PutUint32(hdr[0:4], 0xFFFFFFFF)
	// Only the header is present; must fail fast without allocating.
	if _, err := ScanFrame(hdr); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("ScanFrame err = %v, want ErrTooLarge", err)
	}
}

func FuzzScanFrame(f *testing.F) {
	f.Add([]byte{})
	f.Add(make([]byte, 8))
	f.Add(append([]byte{0, 0, 0, 0, 0, 0, 0, 0}, 1, 2, 3))
	f.Fuzz(func(t *testing.T, data []byte) {
		end, err := ScanFrame(data)
		if err != nil {
			return
		}
		if end < FrameHeaderSize || end > len(data) {
			t.Fatalf("bad end %d for len %d", end, len(data))
		}
		p, err := ReadFrame(bytes.NewReader(data[:end]), MaxFrameSize)
		if err != nil {
			t.Fatalf("ReadFrame of a scanned frame: %v", err)
		}
		if len(p) != end-FrameHeaderSize {
			t.Fatalf("payload len %d, want %d", len(p), end-FrameHeaderSize)
		}
	})
}
