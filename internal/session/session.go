package session

import (
	"encoding/binary"
	"errors"
)

// Session is a client handle: Next takes a number WITHOUT advancing;
// Confirm(sid) advances only after a successful write (docs/L5.md §1/§2.2).
// Not concurrency-safe: one in-flight write per handle (C1).
type Session struct {
	ClusterID uint64
	ClientID  uint64
	SeriesID  uint64 // next unconfirmed number, starts at 1
	inflight  uint64 // in-flight unconfirmed number (0 = none)
}

var errZeroClient = errors.New("session: clientID must be non-zero")

func NewSession(clusterID, clientID uint64) (*Session, error) {
	if clientID == 0 {
		return nil, errZeroClient
	}
	return &Session{ClusterID: clusterID, ClientID: clientID, SeriesID: 1}, nil
}

// Next reuses the in-flight number on retry; it never advances SeriesID.
func (s *Session) Next() (clientID, seriesID uint64) {
	if s.inflight == 0 {
		s.inflight = s.SeriesID
	}
	return s.ClientID, s.inflight
}

// Confirm advances only on sid==inflight (incl. duplicate (nil,nil)
// success); anything else (0 / stale / ahead / repeat) is a no-op.
func (s *Session) Confirm(seriesID uint64) {
	if seriesID != 0 && seriesID == s.inflight {
		s.SeriesID = seriesID + 1
		s.inflight = 0
	}
}

// cmd envelope kinds (§2.1). kind 0/1 payload is passed through verbatim
// (NO length prefix); trailing-extra check applies to kind 2/3 only.
const (
	kindPlain      = 0
	kindSession    = 1
	kindRegister   = 2
	kindUnregister = 3
)

func EncodePlain(cmd []byte) []byte {
	return append([]byte{kindPlain}, cmd...)
}

func EncodeSession(clientID, seriesID uint64, payload []byte) []byte {
	b := []byte{kindSession}
	b = binary.AppendUvarint(b, clientID)
	b = binary.AppendUvarint(b, seriesID)
	return append(b, payload...)
}

func EncodeRegister(clientID uint64) []byte {
	return binary.AppendUvarint([]byte{kindRegister}, clientID)
}

func EncodeUnregister(clientID uint64) []byte {
	return binary.AppendUvarint([]byte{kindUnregister}, clientID)
}

var errBadEnvelope = errors.New("session: bad envelope")

// decodeEnvelope splits cmd into kind/cid/sid/payload (§2.1). Errors are
// returned to the SM caller: a decode error from Update fails the group
// (fail-stop, §2.3) — that is the contract, not a bug.
func decodeEnvelope(cmd []byte) (kind byte, cid, sid uint64, payload []byte, err error) {
	if len(cmd) == 0 {
		return 0, 0, 0, nil, errBadEnvelope
	}
	kind = cmd[0]
	rest := cmd[1:]
	switch kind {
	case kindPlain:
		return kind, 0, 0, rest, nil
	case kindSession:
		var n int
		cid, n = binary.Uvarint(rest)
		if n <= 0 {
			return 0, 0, 0, nil, errBadEnvelope
		}
		rest = rest[n:]
		sid, n = binary.Uvarint(rest)
		if n <= 0 {
			return 0, 0, 0, nil, errBadEnvelope
		}
		return kind, cid, sid, rest[n:], nil
	case kindRegister, kindUnregister:
		var n int
		cid, n = binary.Uvarint(rest)
		if n <= 0 || n != len(rest) { // trailing extra rejected (§2.1)
			return 0, 0, 0, nil, errBadEnvelope
		}
		return kind, cid, 0, nil, nil
	default:
		return 0, 0, 0, nil, errBadEnvelope
	}
}
