package wire

import (
	"bytes"
	"errors"
	"io"
	"reflect"
	"testing"

	"github.com/tt67wq/skiff/internal/codec"
	"github.com/tt67wq/skiff/internal/storage"
)

// fullMessage builds a message of the given type with every field populated.
func fullMessage(typ MessageType, i uint64) Message {
	m := Message{
		Type:      typ,
		ClusterID: 42,
		From:      1 + i,
		To:        2 + i,
		Term:      3 + i,
		LogTerm:   2 + i,
		LogIndex:  100 + i,
		Commit:    99 + i,
		Reject:    true,
		Hint:      77 + i,
		Entries: []storage.Entry{
			{Index: 101 + i, Term: 3, Type: storage.EntryNormal, Data: []byte("cmd-a")},
			{Index: 102 + i, Term: 3, Type: storage.EntryConfigChange, Data: []byte("cfg")},
			{Index: 103 + i, Term: 4, Type: storage.EntryNoop, Data: []byte{}},
		},
	}
	if typ == InstallSnapshot {
		m.Snapshot = &Snapshot{
			Meta: storage.SnapshotMeta{Index: 50 + i, Term: 2, Config: []byte("voters")},
			Data: []byte("snapshot-bytes"),
		}
	}
	return m
}

func allTypes() []MessageType {
	return []MessageType{
		RequestPreVote, RequestPreVoteResp, RequestVote, RequestVoteResp,
		AppendEntries, AppendEntriesResp, Heartbeat, HeartbeatResp,
		InstallSnapshot, InstallSnapshotResp, ReadIndex, ReadIndexResp,
	}
}

func assertMsgsEqual(t *testing.T, got, want []Message) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d messages, want %d", len(got), len(want))
	}
	for i := range want {
		if !reflect.DeepEqual(got[i], want[i]) {
			t.Fatalf("message %d mismatch:\n got  %+v\n want %+v", i, got[i], want[i])
		}
	}
}

// mutateBytes flips every byte slice inside decoded messages so aliasing with
// the payload (or the source messages) becomes observable.
func mutateBytes(msgs []Message) {
	for i := range msgs {
		for j := range msgs[i].Entries {
			for k := range msgs[i].Entries[j].Data {
				msgs[i].Entries[j].Data[k] ^= 0xFF
			}
		}
		if s := msgs[i].Snapshot; s != nil {
			for k := range s.Data {
				s.Data[k] ^= 0xFF
			}
			for k := range s.Meta.Config {
				s.Meta.Config[k] ^= 0xFF
			}
		}
	}
}

// TestRoundTripAllTypes pins docs/L2.md §8: every one of the 12 types with all
// fields populated must survive EncodeBatch→DecodeBatch and the framed
// WriteBatch→ReadBatch path field-for-field, with copied (non-aliasing) slices.
func TestRoundTripAllTypes(t *testing.T) {
	var msgs []Message
	for i, typ := range allTypes() {
		msgs = append(msgs, fullMessage(typ, uint64(i)))
	}

	payload := EncodeBatch(msgs)
	pristine := append([]byte(nil), payload...)
	got, err := DecodeBatch(payload)
	if err != nil {
		t.Fatalf("DecodeBatch: %v", err)
	}
	assertMsgsEqual(t, got, msgs)

	// Decoded slices must be independent copies: mutating them must not
	// touch the payload nor the source messages.
	mutateBytes(got)
	if !bytes.Equal(payload, pristine) {
		t.Fatal("decoded byte slices alias the payload")
	}
	for i, typ := range allTypes() {
		if !reflect.DeepEqual(msgs[i], fullMessage(typ, uint64(i))) {
			t.Fatalf("source message %d mutated through decoded slices", i)
		}
	}

	// Same round trip through the framed path.
	var buf bytes.Buffer
	if err := WriteBatch(&buf, msgs); err != nil {
		t.Fatalf("WriteBatch: %v", err)
	}
	got2, err := ReadBatch(&buf, 0)
	if err != nil {
		t.Fatalf("ReadBatch: %v", err)
	}
	assertMsgsEqual(t, got2, msgs)
	if buf.Len() != 0 {
		t.Fatalf("%d bytes left after one batch", buf.Len())
	}
	if _, err := ReadBatch(&buf, 0); !errors.Is(err, codec.ErrShort) {
		t.Fatalf("ReadBatch at EOF = %v, want codec.ErrShort", err)
	}
}

// readBatches drains r frame by frame and returns the per-frame batches.
func readBatches(t *testing.T, r io.Reader) [][]Message {
	t.Helper()
	var batches [][]Message
	for {
		msgs, err := ReadBatch(r, 0)
		if errors.Is(err, codec.ErrShort) {
			return batches
		}
		if err != nil {
			t.Fatalf("ReadBatch: %v", err)
		}
		if len(msgs) == 0 {
			t.Fatal("unexpected empty batch frame in stream")
		}
		batches = append(batches, msgs)
	}
}

func flatten(batches [][]Message) []Message {
	var all []Message
	for _, b := range batches {
		all = append(all, b...)
	}
	return all
}

func mkMsgs(n int) []Message {
	msgs := make([]Message, n)
	for i := range msgs {
		msgs[i] = fullMessage(AppendEntries, uint64(i))
	}
	return msgs
}

// TestBatchSplitAndEmpty pins the batch/framing rules: 0 messages write no
// frame, 256 fit in exactly one frame, 257/600 split into 2/3 frames, and a
// hand-written count==0 batch decodes to a non-nil empty slice.
func TestBatchSplitAndEmpty(t *testing.T) {
	t.Run("empty-noop", func(t *testing.T) {
		var buf bytes.Buffer
		if err := WriteBatch(&buf, nil); err != nil {
			t.Fatalf("WriteBatch(nil): %v", err)
		}
		if err := WriteBatch(&buf, []Message{}); err != nil {
			t.Fatalf("WriteBatch(empty): %v", err)
		}
		if buf.Len() != 0 {
			t.Fatalf("empty WriteBatch wrote %d bytes, want 0", buf.Len())
		}
		if _, err := ReadBatch(&buf, 0); !errors.Is(err, codec.ErrShort) {
			t.Fatalf("ReadBatch on empty stream = %v, want codec.ErrShort (EOF)", err)
		}
	})

	t.Run("single", func(t *testing.T) {
		msgs := mkMsgs(1)
		var buf bytes.Buffer
		if err := WriteBatch(&buf, msgs); err != nil {
			t.Fatal(err)
		}
		batches := readBatches(t, &buf)
		if len(batches) != 1 {
			t.Fatalf("got %d frames, want 1", len(batches))
		}
		assertMsgsEqual(t, flatten(batches), msgs)
	})

	t.Run("full-256-one-frame", func(t *testing.T) {
		msgs := mkMsgs(MaxBatchMsgs)
		var buf bytes.Buffer
		if err := WriteBatch(&buf, msgs); err != nil {
			t.Fatal(err)
		}
		if want := codec.FrameSize(len(EncodeBatch(msgs))); buf.Len() != want {
			t.Fatalf("WriteBatch wrote %d bytes, want exactly one frame of %d", buf.Len(), want)
		}
		batches := readBatches(t, &buf)
		if len(batches) != 1 || len(batches[0]) != MaxBatchMsgs {
			t.Fatalf("got %d frames, want 1 frame of %d", len(batches), MaxBatchMsgs)
		}
		assertMsgsEqual(t, flatten(batches), msgs)
	})

	t.Run("split-257", func(t *testing.T) {
		msgs := mkMsgs(257)
		var buf bytes.Buffer
		if err := WriteBatch(&buf, msgs); err != nil {
			t.Fatal(err)
		}
		batches := readBatches(t, &buf)
		if len(batches) != 2 || len(batches[0]) != 256 || len(batches[1]) != 1 {
			t.Fatalf("frame layout = %d frames, want 256+1", len(batches))
		}
		assertMsgsEqual(t, flatten(batches), msgs)
	})

	t.Run("split-600", func(t *testing.T) {
		msgs := mkMsgs(600)
		var buf bytes.Buffer
		if err := WriteBatch(&buf, msgs); err != nil {
			t.Fatal(err)
		}
		batches := readBatches(t, &buf)
		if len(batches) != 3 || len(batches[0]) != 256 || len(batches[1]) != 256 || len(batches[2]) != 88 {
			t.Fatalf("frame layout = %d frames, want 256+256+88", len(batches))
		}
		assertMsgsEqual(t, flatten(batches), msgs)
	})

	t.Run("empty-batch-frame", func(t *testing.T) {
		var buf bytes.Buffer
		if err := codec.WriteFrame(&buf, []byte{ProtocolVersion, 0}); err != nil { // version | count = 0
			t.Fatal(err)
		}
		msgs, err := ReadBatch(&buf, 0)
		if err != nil {
			t.Fatalf("ReadBatch(count=0): %v", err)
		}
		if msgs == nil || len(msgs) != 0 {
			t.Fatalf("ReadBatch(count=0) = %#v, want non-nil empty slice", msgs)
		}
		got, err := DecodeBatch([]byte{ProtocolVersion, 0})
		if err != nil || got == nil || len(got) != 0 {
			t.Fatalf("DecodeBatch(count=0) = %#v, %v; want non-nil empty slice, nil", got, err)
		}
	})

	t.Run("maxLen", func(t *testing.T) {
		msgs := mkMsgs(2)
		var buf bytes.Buffer
		if err := WriteBatch(&buf, msgs); err != nil {
			t.Fatal(err)
		}
		frame := append([]byte(nil), buf.Bytes()...)
		if _, err := ReadBatch(bytes.NewReader(frame), 4); !errors.Is(err, codec.ErrTooLarge) {
			t.Fatalf("ReadBatch(maxLen=4) = %v, want codec.ErrTooLarge", err)
		}
		// maxLen <= 0 and > MaxFrameSize both mean the default cap.
		for _, lim := range []int{0, -1, codec.MaxFrameSize * 2} {
			got, err := ReadBatch(bytes.NewReader(frame), lim)
			if err != nil {
				t.Fatalf("ReadBatch(maxLen=%d): %v", lim, err)
			}
			assertMsgsEqual(t, got, msgs)
		}
	})
}
