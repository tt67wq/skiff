package wire

import "errors"

// ProtocolVersion is the wire batch/hello protocol version (docs/L2.md §3.2).
// Within one version only additive trailing body fields are allowed; any
// other incompatible change must bump this constant.
const ProtocolVersion = 1

// ErrVersion reports a payload or hello frame whose protocol version does
// not match ProtocolVersion.
var ErrVersion = errors.New("wire: unsupported protocol version")
