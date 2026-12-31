package codec

import (
	"bytes"
	"errors"
	"testing"
)

// TestBytesLengthEqualsMaxAccepted pins the Bytes boundary semantics
// (ISSUE-36): n == max is accepted, n == max+1 is rejected with ErrTooLarge.
// The implementation already behaves this way (n > max check); this test
// closes the missing-coverage hole that let the >= mutation survive.
func TestBytesLengthEqualsMaxAccepted(t *testing.T) {
	payload := []byte("abcd")
	var e Encoder
	e.PutBytes(payload)
	d := NewDecoderWithMax(e.Bytes(), len(payload)) // max == n
	got, err := d.Bytes()
	if err != nil {
		t.Fatalf("Bytes with n == max: %v, want accepted", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("Bytes = %q, want %q", got, payload)
	}
	if err := d.Done(); err != nil {
		t.Fatalf("Done: %v", err)
	}
	// One over the limit must be ErrTooLarge (not ErrShort: limit first).
	d2 := NewDecoderWithMax(e.Bytes(), len(payload)-1)
	if _, err := d2.Bytes(); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("Bytes with n == max+1 err = %v, want ErrTooLarge", err)
	}
}
