package broadcast

import (
	"context"
	"sync/atomic"
	"time"
)

const (
	_ uint32 = iota // unresolved
	delivExpired
	delivRetired
)

// Delivery holds a decoded inbound object awaiting an application verdict.
// Data is shared and read-only; callers must not mutate it.
//
// Exactly one verdict method ([Delivery.Accept], [Delivery.Reject], or
// [Delivery.Ignore]) takes effect; subsequent verdict calls are no-ops.
type Delivery struct {
	ID   ObjectID
	Data []byte

	topic      *Topic
	sessID     uint64
	size       int
	serveUntil time.Time
	state      *atomic.Uint32
	decided    atomic.Bool
}

type verdictKind uint8

const (
	verdictAccept verdictKind = iota + 1
	verdictReject
	verdictIgnore
)

// Accept marks the object valid and enables forwarding (under [AfterValidation])
// for the remainder of its serving window. It returns [ErrExpired] if the
// serving window has passed or [ErrRetired] if [Topic.Retire] was called;
// Data remains valid for local import in both cases.
func (d *Delivery) Accept() error { return d.resolve(verdictAccept, nil) }

// Reject discards the candidate object, stops any serving, and reports
// [FaultInvalidObject] via [TopicConfig.OnFault] if the object has a single
// attributable supplier.
func (d *Delivery) Reject(err error) { _ = d.resolve(verdictReject, err) }

// Ignore discards the candidate object and stops any serving without reporting
// a peer fault.
func (d *Delivery) Ignore() { _ = d.resolve(verdictIgnore, nil) }

func (d *Delivery) resolve(kind verdictKind, rejectErr error) error {
	if !d.decided.CompareAndSwap(false, true) {
		return nil
	}
	if err := d.terminalErr(); err != nil {
		return err
	}
	var err error
	if !d.topic.call(context.Background(), func() {
		err = d.topic.applyVerdict(d, kind, rejectErr)
	}) {
		if terr := d.terminalErr(); terr != nil {
			return terr
		}
		return ErrClosed
	}
	return err
}

func (d *Delivery) terminalErr() error {
	switch d.state.Load() {
	case delivExpired:
		return ErrExpired
	case delivRetired:
		return ErrRetired
	default:
		return nil
	}
}
