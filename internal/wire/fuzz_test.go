package wire

import (
	"reflect"
	"testing"
)

// FuzzDecodeBatch pins docs/L2.md §8: arbitrary payloads must never panic;
// anything that decodes cleanly must re-encode and decode to itself.
func FuzzDecodeBatch(f *testing.F) {
	f.Add(EncodeBatch(nil))
	f.Add(EncodeBatch([]Message{fullMessage(AppendEntries, 1)}))
	f.Add(EncodeBatch([]Message{fullMessage(InstallSnapshot, 2)}))
	f.Add([]byte{0})
	f.Add([]byte{1, 0})
	f.Add([]byte{1, 13})
	f.Fuzz(func(t *testing.T, payload []byte) {
		msgs, err := DecodeBatch(payload)
		if err != nil {
			return
		}
		msgs2, err := DecodeBatch(EncodeBatch(msgs))
		if err != nil {
			t.Fatalf("re-decode of a decoded batch failed: %v", err)
		}
		if !reflect.DeepEqual(msgs, msgs2) {
			t.Fatal("decoded batch does not round-trip")
		}
	})
}
