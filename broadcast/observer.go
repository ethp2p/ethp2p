package broadcast

import (
	"errors"
	"sync"

	"github.com/ethp2p/ethp2p/identity"
)

// FaultKind classifies an attributable peer fault reported via [TopicConfig.OnFault].
type FaultKind uint8

const (
	// FaultBadOffer indicates TopicConfig.Admit rejected an offer wrapped with [Invalid].
	FaultBadOffer FaultKind = iota + 1
	// FaultBadPieceProof indicates Session.Verify or Session.Add rejected a piece.
	FaultBadPieceProof
	// FaultMalformedWire indicates malformed wire framing, invalid bounds, or scheme mismatch.
	FaultMalformedWire
	// FaultInvalidObject indicates a single-source object failed decode or Delivery.Reject.
	FaultInvalidObject
)

// Fault describes a misbehaving peer event delivered asynchronously to [TopicConfig.OnFault].
type Fault struct {
	Peer   identity.PeerID
	Topic  TopicID
	Object ObjectID
	Kind   FaultKind
	Err    error
}

type invalidError struct{ err error }

func (e *invalidError) Error() string { return e.err.Error() }
func (e *invalidError) Unwrap() error { return e.err }

// Invalid wraps a [TopicConfig.Admit] error to signal a peer fault for Offer.From.
func Invalid(err error) error {
	if err == nil {
		return nil
	}
	return &invalidError{err: err}
}

func isInvalidErr(err error) bool {
	_, ok := errors.AsType[*invalidError](err)
	return ok
}

// TopicStats is a point-in-time snapshot of one [Topic]'s counters and gauges.
type TopicStats struct {
	Peers                int
	ActiveSessions       int
	PendingDeliveries    int
	PendingBytes         int
	UnresolvedDeliveries int
	Published            uint64
	Delivered            uint64
	RefusedOverloaded    uint64
	ExpiredUnresolved    uint64
	PayloadBytesSent     uint64
	PayloadBytesRecv     uint64
	WastedBytesSent      uint64
}

// Observer receives non-blocking telemetry callbacks across an [Engine].
type Observer interface {
	OnPublish(topic TopicID, id ObjectID, size int)
	OnPieceRecv(topic TopicID, id ObjectID, from identity.PeerID, verdict Verdict, bytes int)
	OnPieceSent(topic TopicID, id ObjectID, to identity.PeerID, outcome SendOutcome, bytes int)
	OnDecoded(topic TopicID, id ObjectID, size int)
}

const maxQueuedFaults = 4096

type faultDispatcher struct {
	fn     func(Fault)
	mu     sync.Mutex
	queue  []Fault
	closed bool
	wake   chan struct{}
}

func newFaultDispatcher(fn func(Fault), wg *sync.WaitGroup) *faultDispatcher {
	if fn == nil {
		return nil
	}
	d := &faultDispatcher{fn: fn, wake: make(chan struct{}, 1)}
	wg.Go(d.run)
	return d
}

func (d *faultDispatcher) emit(f Fault) {
	if d == nil {
		return
	}
	d.mu.Lock()
	if !d.closed && len(d.queue) < maxQueuedFaults {
		d.queue = append(d.queue, f)
	}
	d.mu.Unlock()
	signalNonBlocking(d.wake)
}

// close stops accepting new faults and signals the dispatcher goroutine to
// drain any already-queued faults before exiting. Callers must not invoke
// Topic.Close or Engine.Close synchronously inside OnFault.
func (d *faultDispatcher) close() {
	if d == nil {
		return
	}
	d.mu.Lock()
	d.closed = true
	d.mu.Unlock()
	signalNonBlocking(d.wake)
}

func (d *faultDispatcher) run() {
	for {
		d.mu.Lock()
		if len(d.queue) == 0 {
			if d.closed {
				d.mu.Unlock()
				return
			}
			d.mu.Unlock()
			<-d.wake
			continue
		}
		f := popHead(&d.queue)
		d.mu.Unlock()
		d.fn(f)
	}
}

func popHead[T any](s *[]T) T {
	var zero T
	v := (*s)[0]
	(*s)[0] = zero
	*s = (*s)[1:]
	if len(*s) == 0 {
		*s = nil
	}
	return v
}

func signalNonBlocking(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}
