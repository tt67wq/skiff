// Package wire defines the L2 message types and their position-based batch
// codec (docs/L2.md §1–§3). It only moves bytes between nodes: no raft logic,
// no retransmission of semantic messages.
//
// A batch is `uvarint count | count × message` wrapped in a codec frame.
// WriteBatch splits long slices into frames of at most MaxBatchMsgs messages;
// ReadBatch reads exactly one frame. EncodeBatch/DecodeBatch work on the bare
// payload without framing; size limits are the caller's responsibility on the
// encode side. Every byte slice returned by DecodeBatch is copied out of the
// payload (no shared backing with the caller's buffer).
package wire

import (
	"errors"
	"io"

	"github.com/tt67wq/skiff/internal/storage"
)

// MessageType identifies the kind of a Message (docs/L2.md §1).
type MessageType uint8

const (
	// RequestPreVote is a pre-vote probe: it does not raise the term.
	RequestPreVote MessageType = iota + 1
	// RequestPreVoteResp carries the pre-vote result.
	RequestPreVoteResp
	// RequestVote is the real vote request.
	RequestVote
	// RequestVoteResp carries the vote result.
	RequestVoteResp
	// AppendEntries replicates log entries (empty Entries = commit advance).
	AppendEntries
	// AppendEntriesResp reports the match index or a backtracking Hint.
	AppendEntriesResp
	// Heartbeat is a lightweight liveness probe (no entries).
	Heartbeat
	// HeartbeatResp reports the follower's last index.
	HeartbeatResp
	// InstallSnapshot ships a full snapshot in one message.
	InstallSnapshot
	// InstallSnapshotResp reports snapshot installation progress.
	InstallSnapshotResp
	// ReadIndex is the read-request entry point (records current commit).
	ReadIndex
	// ReadIndexResp confirms the read point to the requester.
	ReadIndexResp
)

// MaxBatchMsgs caps the number of messages in one batch frame.
const MaxBatchMsgs = 256

// Message is one wire message. Fields are positional on the wire (no tags);
// which fields carry meaning depends on Type (docs/L2.md §1/§3.2).
type Message struct {
	Type      MessageType
	ClusterID uint64
	From      uint64
	To        uint64
	Term      uint64
	LogTerm   uint64 // prevLogTerm / conflict term / lastLogTerm when voting
	LogIndex  uint64 // prevLogIndex / match index / lastLogIndex when voting
	Commit    uint64
	Reject    bool
	Hint      uint64 // backtracking hint on rejection (docs/L2.md §3.3)
	Entries   []storage.Entry
	Snapshot  *Snapshot // non-nil only for InstallSnapshot
}

// Snapshot is the full snapshot carried by InstallSnapshot.
type Snapshot struct {
	Meta storage.SnapshotMeta
	Data []byte
}

var errNotImplemented = errors.New("wire: not implemented")

// WriteBatch validates every message, then writes msgs as frames of at most
// MaxBatchMsgs messages each. An empty slice is a no-op (no frame written).
// On a validation error nothing is written.
func WriteBatch(w io.Writer, msgs []Message) error { return errNotImplemented }

// ReadBatch reads one batch frame. maxLen <= 0 selects codec.MaxFrameSize;
// larger values are clamped to it. A count==0 batch yields a non-nil empty
// slice.
func ReadBatch(r io.Reader, maxLen int) ([]Message, error) { return nil, errNotImplemented }

// EncodeBatch encodes the batch payload (uvarint count | count × message).
// It does not frame, split or check size limits; encoding cannot fail.
func EncodeBatch(msgs []Message) []byte { return nil }

// DecodeBatch decodes a batch payload. Malformed input yields codec.ErrShort,
// codec.ErrCorrupt or codec.ErrTooLarge; returned byte slices are copies.
func DecodeBatch(payload []byte) ([]Message, error) { return nil, errNotImplemented }
