package codec

import (
	"bytes"
	"errors"
	"math"
	"testing"
)

func TestEncoderDecoderRoundTrip(t *testing.T) {
	var e Encoder
	e.U64(0)
	e.U64(1)
	e.U64(300)
	e.U64(math.MaxUint64)
	e.U32(math.MaxUint32)
	e.Bool(true)
	e.Bool(false)
	e.PutBytes(nil)
	e.PutBytes([]byte("hello"))
	e.String("")
	e.String("世界")

	d := NewDecoder(e.Bytes())

	mustU64 := func(want uint64) {
		t.Helper()
		got, err := d.U64()
		if err != nil {
			t.Fatalf("U64: %v", err)
		}
		if got != want {
			t.Fatalf("U64 = %d, want %d", got, want)
		}
	}
	mustU32 := func(want uint32) {
		t.Helper()
		got, err := d.U32()
		if err != nil {
			t.Fatalf("U32: %v", err)
		}
		if got != want {
			t.Fatalf("U32 = %d, want %d", got, want)
		}
	}
	mustBool := func(want bool) {
		t.Helper()
		got, err := d.Bool()
		if err != nil {
			t.Fatalf("Bool: %v", err)
		}
		if got != want {
			t.Fatalf("Bool = %v, want %v", got, want)
		}
	}
	mustBytes := func(want string) {
		t.Helper()
		got, err := d.Bytes()
		if err != nil {
			t.Fatalf("Bytes: %v", err)
		}
		if !bytes.Equal(got, []byte(want)) {
			t.Fatalf("Bytes = %q, want %q", got, want)
		}
	}

	mustU64(0)
	mustU64(1)
	mustU64(300)
	mustU64(math.MaxUint64)
	mustU32(math.MaxUint32)
	mustBool(true)
	mustBool(false)
	mustBytes("")
	mustBytes("hello")
	got, err := d.String()
	if err != nil || got != "" {
		t.Fatalf("String = %q, %v", got, err)
	}
	got, err = d.String()
	if err != nil || got != "世界" {
		t.Fatalf("String = %q, %v", got, err)
	}
	if err := d.Done(); err != nil {
		t.Fatalf("Done: %v", err)
	}
	if d.Remaining() != 0 {
		t.Fatalf("Remaining = %d, want 0", d.Remaining())
	}
}

func TestEncoderLenAndReset(t *testing.T) {
	var e Encoder
	if e.Len() != 0 {
		t.Fatalf("Len = %d, want 0", e.Len())
	}
	e.U64(1)
	if e.Len() == 0 {
		t.Fatal("Len = 0 after write")
	}
	if e.Len() != len(e.Bytes()) {
		t.Fatalf("Len = %d, len(Bytes) = %d", e.Len(), len(e.Bytes()))
	}
	e.Reset()
	if e.Len() != 0 {
		t.Fatalf("Len = %d after Reset", e.Len())
	}
	// The encoder must stay usable after Reset.
	e.U64(42)
	d := NewDecoder(e.Bytes())
	if v, err := d.U64(); err != nil || v != 42 {
		t.Fatalf("U64 = %d, %v", v, err)
	}
}

func TestDecoderShort(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		d := NewDecoder(nil)
		if _, err := d.U64(); !errors.Is(err, ErrShort) {
			t.Fatalf("U64 err = %v, want ErrShort", err)
		}
		if _, err := d.U32(); !errors.Is(err, ErrShort) {
			t.Fatalf("U32 err = %v, want ErrShort", err)
		}
		if _, err := d.Bool(); !errors.Is(err, ErrShort) {
			t.Fatalf("Bool err = %v, want ErrShort", err)
		}
		if _, err := d.Bytes(); !errors.Is(err, ErrShort) {
			t.Fatalf("Bytes err = %v, want ErrShort", err)
		}
		if _, err := d.String(); !errors.Is(err, ErrShort) {
			t.Fatalf("String err = %v, want ErrShort", err)
		}
	})
	t.Run("truncated value", func(t *testing.T) {
		var e Encoder
		e.PutBytes([]byte("hello"))
		d := NewDecoder(e.Bytes()[:3]) // length prefix + 2 of 5 bytes
		if _, err := d.Bytes(); !errors.Is(err, ErrShort) {
			t.Fatalf("Bytes err = %v, want ErrShort", err)
		}
	})
	t.Run("truncated varint", func(t *testing.T) {
		d := NewDecoder([]byte{0x80})
		if _, err := d.U64(); !errors.Is(err, ErrShort) {
			t.Fatalf("U64 err = %v, want ErrShort", err)
		}
	})
}

func TestDecoderCorrupt(t *testing.T) {
	t.Run("varint overflow", func(t *testing.T) {
		d := NewDecoder(bytes.Repeat([]byte{0x80}, 11))
		if _, err := d.U64(); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("U64 err = %v, want ErrCorrupt", err)
		}
	})
	t.Run("bad bool", func(t *testing.T) {
		d := NewDecoder([]byte{2})
		if _, err := d.Bool(); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("Bool err = %v, want ErrCorrupt", err)
		}
	})
	t.Run("u32 overflow", func(t *testing.T) {
		var e Encoder
		e.U64(1 << 32)
		d := NewDecoder(e.Bytes())
		if _, err := d.U32(); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("U32 err = %v, want ErrCorrupt", err)
		}
	})
	t.Run("trailing bytes", func(t *testing.T) {
		d := NewDecoder([]byte{1, 2})
		if _, err := d.Bool(); err != nil {
			t.Fatalf("Bool: %v", err)
		}
		if err := d.Done(); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("Done err = %v, want ErrCorrupt", err)
		}
	})
}

func TestDecoderTooLarge(t *testing.T) {
	var e Encoder
	e.U64(1 << 40) // forged length, no payload follows
	d := NewDecoder(e.Bytes())
	// ErrTooLarge must win over ErrShort: check the limit before reading.
	if _, err := d.Bytes(); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("Bytes err = %v, want ErrTooLarge", err)
	}

	var e2 Encoder
	e2.PutBytes([]byte("hello"))
	d2 := NewDecoderWithMax(e2.Bytes(), 4)
	if _, err := d2.Bytes(); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("Bytes err = %v, want ErrTooLarge", err)
	}
}

func FuzzDecoder(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0, 1, 2, 3})
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff})
	f.Add([]byte{5, 'h', 'e', 'l', 'l', 'o'})
	f.Fuzz(func(t *testing.T, data []byte) {
		d := NewDecoder(data)
		for i := 0; i < 16 && d.Remaining() > 0; i++ {
			switch i % 5 {
			case 0:
				_, _ = d.U64()
			case 1:
				_, _ = d.U32()
			case 2:
				_, _ = d.Bool()
			case 3:
				_, _ = d.Bytes()
			case 4:
				_, _ = d.String()
			}
			if d.Remaining() < 0 {
				t.Fatalf("negative remaining: %d", d.Remaining())
			}
		}
		_ = d.Done()
	})
}
