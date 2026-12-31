// Package wire defines the L2 message types and their position-based batch
// codec (docs/L2.md §1–§3). It only moves bytes between nodes: no raft logic,
// no retransmission of semantic messages.
//
// A batch is `uvarint ProtocolVersion | uvarint count | count × (uvarint
// msgLen | message body)` wrapped in a codec frame. Unknown trailing bytes
// inside a message body are ignored (additive evolution within a version);
// incompatible changes must bump ProtocolVersion (docs/L2.md §3.2).
// WriteBatch splits long slices into frames of at most MaxBatchMsgs messages;
// ReadBatch reads exactly one frame. EncodeBatch/DecodeBatch work on the bare
// payload without framing; size limits are the caller's responsibility on the
// encode side. Every byte slice returned by DecodeBatch is copied out of the
// payload (no shared backing with the caller's buffer).
package wire

import "github.com/tt67wq/skiff/internal/storage"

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
