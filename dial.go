package ethp2p

import (
	"context"

	"github.com/ethp2p/ethp2p/enr"
)

// dialState is the lifecycle of one dial attempt. err is valid only in
// dialDone (and in dialDisconnected, where it is ErrDisconnected).
type dialState uint8

const (
	dialInFlight dialState = iota
	// dialDisconnected: Disconnect landed mid-dial; the attempt's outbound
	// connection is rejected and its result is ErrDisconnected.
	dialDisconnected
	// dialDriverGone: the driving caller cancelled; a live waiter may
	// take over with a fresh attempt.
	dialDriverGone
	dialDone
)

type dialAttempt struct {
	rec    *enr.Record
	done   chan struct{}
	state  dialState
	err    error
	cancel context.CancelFunc
}
