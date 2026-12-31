// TCP implementation notes (docs/L2.md §5):
//   - one outbound long-lived connection per (clusterID, nodeID), dialed lazily
//     on first Send; the writer goroutine owns dial/hello/backoff/queue drain.
//   - hello is one codec frame carrying U64(clusterID)|U64(nodeID)|uvarint
//     wire.ProtocolVersion (mismatch -> wire.ErrVersion, conn closed); both ends
//     exchange it before any batch. Inbound identity is informational only.
//   - batching: block for one queued batch, then non-blocking drain up to a
//     cumulative wire.MaxBatchMsgs messages; wire.WriteBatch splits frames.
//     No timer-based batching: empty queue means wait.
//   - write failure closes the connection and drops the batch (raft retries);
//     dial failure keeps the queue intact and retries with doubling backoff
//     (ReconnectMin..ReconnectMax); Send sees ErrUnreachable meanwhile.
//
// All code lives in transport.go; this file documents the TCP design.
package transport
