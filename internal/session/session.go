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

func (s *Session) Next() (clientID, seriesID uint64) { return 0, 0 }
func (s *Session) Confirm(seriesID uint64)           {}

// cmd envelope kinds (§2.1). kind 0/1 payload is passed through verbatim
// (NO length prefix); trailing-extra check applies to kind 2/3 only.
const (
	kindPlain      = 0
	kindSession    = 1
	kindRegister   = 2
	kindUnregister = 3
)

func EncodePlain(cmd []byte) []byte                                  { return nil }
func EncodeSession(clientID, seriesID uint64, payload []byte) []byte { return nil }
func EncodeRegister(clientID uint64) []byte                          { return nil }
func EncodeUnregister(clientID uint64) []byte                        { return nil }

var errBadEnvelope = errors.New("session: bad envelope")

// decodeEnvelope splits cmd into kind/cid/sid/payload (§2.1).
func decodeEnvelope(cmd []byte) (kind byte, cid, sid uint64, payload []byte, err error) {
	return 0, 0, 0, nil, errBadEnvelope
}

var _ = binary.AppendUvarint
