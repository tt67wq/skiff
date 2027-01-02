package session

import (
	"context"
	"errors"
	"sync"

	"github.com/tt67wq/skiff/internal/group"
)

var (
	ErrReaderExists = errors.New("session: reader already exists for group")
	ErrReaderClosed = errors.New("session: reader closed")
)

// one Reader per group (§3.4): package-level registry, both constructors.
var readers = struct {
	mu sync.Mutex
	m  map[*group.Group]struct{}
}{m: make(map[*group.Group]struct{})}

type Reader struct {
	g       *group.Group
	mu      sync.Mutex
	pending map[uint64]chan group.ReadReady
	err     error
	seed    uint64
	counter uint64
}

func NewReader(g *group.Group) (*Reader, error)                      { return nil, errNotImpl }
func NewReaderWithSeed(g *group.Group, seed uint64) (*Reader, error) { return nil, errNotImpl }

func (r *Reader) SyncRead(ctx context.Context, cmd []byte) (any, error)  { return nil, errNotImpl }
func (r *Reader) StaleRead(ctx context.Context, cmd []byte) (any, error) { return nil, errNotImpl }
func (r *Reader) Close() error                                           { return errNotImpl }
