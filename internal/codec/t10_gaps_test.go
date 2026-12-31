package codec

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"math/rand"
	"testing"
)

// TestU64RandomRoundTrip supplements the fixed-sequence round trip with a
// random sequence (fixed seed) including the 1<<63 boundary the DoD requires
// (ISSUE-36).
func TestU64RandomRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	vals := []uint64{0, 1, 1 << 63, math.MaxUint64}
	for i := 0; i < 200; i++ {
		vals = append(vals, rng.Uint64())
	}
	var e Encoder
	for _, v := range vals {
		e.U64(v)
	}
	d := NewDecoder(e.Bytes())
	for i, want := range vals {
		got, err := d.U64()
		if err != nil || got != want {
			t.Fatalf("value %d: U64 = %d, %v; want %d", i, got, err, want)
		}
	}
	if err := d.Done(); err != nil {
		t.Fatalf("Done: %v", err)
	}
}

// TestNewDecoderWithMaxDefaultFallback pins the non-positive-max fallback
// (ISSUE-36).
func TestNewDecoderWithMaxDefaultFallback(t *testing.T) {
	payload := bytes.Repeat([]byte{7}, 100)
	var e Encoder
	e.PutBytes(payload)
	for _, max := range []int{0, -1} {
		d := NewDecoderWithMax(e.Bytes(), max)
		got, err := d.Bytes()
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("max=%d: Bytes = %d bytes, %v; want default limit applied", max, len(got), err)
		}
	}
}

// TestFrameBitFlipByRegion asserts the error KIND per corrupted region
// (ISSUE-36): len field high bit -> ErrTooLarge, crc field -> ErrCorrupt,
// payload -> ErrCorrupt.
func TestFrameBitFlipByRegion(t *testing.T) {
	payload := []byte("some frame payload")
	var buf bytes.Buffer
	if err := WriteFrame(&buf, payload); err != nil {
		t.Fatal(err)
	}
	orig := buf.Bytes()

	flip := func(idx int) []byte {
		b := append([]byte(nil), orig...)
		b[idx] ^= 0x80
		return b
	}

	// len region: setting the high bit of byte 0 makes len >= 1<<31 > MaxFrameSize.
	if _, err := ScanFrame(flip(0)); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("len flip err = %v, want ErrTooLarge", err)
	}
	if _, err := ReadFrame(bytes.NewReader(flip(0)), MaxFrameSize); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("ReadFrame len flip err = %v, want ErrTooLarge", err)
	}
	// crc region: checksum mismatch.
	if _, err := ScanFrame(flip(4)); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("crc flip err = %v, want ErrCorrupt", err)
	}
	if _, err := ReadFrame(bytes.NewReader(flip(4)), MaxFrameSize); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("ReadFrame crc flip err = %v, want ErrCorrupt", err)
	}
	// payload region: checksum mismatch.
	if _, err := ScanFrame(flip(FrameHeaderSize + 2)); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("payload flip err = %v, want ErrCorrupt", err)
	}
}

// TestScanFrameNoAllocs pins the "never allocates" claim (ISSUE-36) with
// testing.AllocsPerRun.
func TestScanFrameNoAllocs(t *testing.T) {
	payload := []byte("no-alloc payload")
	frame := make([]byte, FrameSize(len(payload)))
	binary.BigEndian.PutUint32(frame[0:4], uint32(len(payload)))
	binary.BigEndian.PutUint32(frame[4:8], Checksum(payload))
	copy(frame[FrameHeaderSize:], payload)

	allocs := testing.AllocsPerRun(100, func() {
		if _, err := ScanFrame(frame); err != nil {
			t.Fatalf("ScanFrame: %v", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("ScanFrame allocated %.1f times per run, want 0", allocs)
	}
	// The forged-length rejection path must not allocate either.
	bad := append([]byte(nil), frame...)
	binary.BigEndian.PutUint32(bad[0:4], 0xFFFFFFFF)
	allocs = testing.AllocsPerRun(100, func() {
		if _, err := ScanFrame(bad); !errors.Is(err, ErrTooLarge) {
			t.Fatalf("ScanFrame forged len err = %v, want ErrTooLarge", err)
		}
	})
	if allocs != 0 {
		t.Fatalf("ScanFrame rejection allocated %.1f times per run, want 0", allocs)
	}
}

// shortWriter fails after n bytes to exercise WriteFrame's short-write path.
type shortWriter struct{ n int }

func (w *shortWriter) Write(p []byte) (int, error) {
	if w.n <= 0 {
		return 0, io.ErrClosedPipe
	}
	if len(p) > w.n {
		n := w.n
		w.n = 0
		return n, nil // short write, no error
	}
	w.n -= len(p)
	return len(p), nil
}

// TestWriteFrameShortWrite pins writeAll's io.ErrShortWrite (ISSUE-36).
func TestWriteFrameShortWrite(t *testing.T) {
	// Short inside the header.
	if err := WriteFrame(&shortWriter{n: 3}, []byte("payload")); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("header short write err = %v, want io.ErrShortWrite", err)
	}
	// Header complete, payload short.
	if err := WriteFrame(&shortWriter{n: FrameHeaderSize + 2}, []byte("payload")); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("payload short write err = %v, want io.ErrShortWrite", err)
	}
	// Writer error passthrough (non-EOF).
	if err := WriteFrame(&shortWriter{n: 0}, []byte("payload")); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("writer error = %v, want io.ErrClosedPipe", err)
	}
}

// errReader returns a fixed non-EOF error to pin translateIOErr passthrough.
type errReader struct{ err error }

func (r errReader) Read([]byte) (int, error) { return 0, r.err }

// TestReadFrameNonEOFPassthrough pins that non-EOF reader errors are returned
// verbatim, while EOF/ErrUnexpectedEOF become ErrShort (ISSUE-36).
func TestReadFrameNonEOFPassthrough(t *testing.T) {
	if _, err := ReadFrame(errReader{io.ErrClosedPipe}, MaxFrameSize); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("non-EOF err = %v, want io.ErrClosedPipe", err)
	}
	if _, err := ReadFrame(errReader{io.EOF}, MaxFrameSize); !errors.Is(err, ErrShort) {
		t.Fatalf("EOF err = %v, want ErrShort", err)
	}
	if _, err := ReadFrame(errReader{io.ErrUnexpectedEOF}, MaxFrameSize); !errors.Is(err, ErrShort) {
		t.Fatalf("ErrUnexpectedEOF err = %v, want ErrShort", err)
	}
}

// TestReadFrameMaxLenZero pins the maxLen==0 semantics: only MaxFrameSize
// applies (ISSUE-35 F2 / ISSUE-36).
func TestReadFrameMaxLenZero(t *testing.T) {
	payload := bytes.Repeat([]byte{1}, 1000)
	var buf bytes.Buffer
	if err := WriteFrame(&buf, payload); err != nil {
		t.Fatal(err)
	}
	got, err := ReadFrame(&buf, 0)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("ReadFrame maxLen=0 = %d bytes, %v; want payload accepted", len(got), err)
	}
}
