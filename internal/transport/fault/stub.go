package fault

import (
	"errors"

	"github.com/tt67wq/skiff/internal/wire"
)

var errStub = errors.New("fault: not implemented")

// Start forwards onMsg to the inner transport.
func (f *Fault) Start(onMsg func(msgs []wire.Message)) error { return errStub }

// Send applies fault injection then forwards (see FaultOptions).
func (f *Fault) Send(clusterID, to uint64, msgs []wire.Message) error { return errStub }

// Stop forwards to the inner transport (idempotent there).
func (f *Fault) Stop() {}
