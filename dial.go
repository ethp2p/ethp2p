package ethp2p

import (
	"context"
	"errors"
	"net"
	"net/netip"

	"github.com/ethp2p/ethp2p/enr"
	"github.com/ethp2p/ethp2p/transport"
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

// dialAttempt is one dial to a peer, run by that peer's supervisor. Callers of
// Connect wait on done. The fields that follow state belong to the supervisor
// goroutine until done closes.
type dialAttempt struct {
	rec       *enr.Record
	endpoints []netip.AddrPort
	// ctx derives from the driving caller's context; cancel also lets
	// Disconnect and Close end the attempt.
	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}
	state  dialState // stack.mu
	err    error     // valid once done closes

	next     int // index of the next endpoint to dial
	failures []error
}

// dialNext dials d's next endpoint in a goroutine joined by Close, or ends the
// dial when its context ended or no endpoint is left. The outcome returns
// through the inbox (dialed), so run alone moves the dial on; the dial keeps
// run alive (tryExit), so that post is never dropped.
func (sup *peerSupervisor) dialNext(d *dialAttempt) {
	if err := d.ctx.Err(); err != nil {
		d.failures = append(d.failures, err)
		sup.finishDial(d)
		return
	}
	if d.next == len(d.endpoints) {
		sup.finishDial(d)
		return
	}
	addr := net.UDPAddrFromAddrPort(d.endpoints[d.next])
	d.next++
	s := sup.stack
	s.wg.Go(func() {
		conn, err := s.transport.Dial(d.ctx, addr, sup.id)
		sup.post(func() { sup.dialed(d, conn, err) })
	})
}

// dialed receives the outcome of dialing one endpoint: a failure moves the dial
// to its next endpoint, a connection starts its handshake.
func (sup *peerSupervisor) dialed(d *dialAttempt, conn *transport.Conn, err error) {
	if err != nil {
		d.failures = append(d.failures, err)
		if errors.Is(err, transport.ErrDialLegacyPeer) {
			// Every endpoint reaches the same libp2p-only peer, so stop
			// and leave retry policy to the caller; no peer entry exists.
			sup.finishDial(d)
			return
		}
		sup.dialNext(d)
		return
	}
	sup.startHandshake(d.ctx, conn, d)
}

// finishDial settles d's result for every caller and clears it from the
// supervisor, which may then exit once idle.
func (sup *peerSupervisor) finishDial(d *dialAttempt) {
	s := sup.stack
	s.mu.Lock()
	switch {
	case s.state == stateClosed:
		d.err = ErrStackClosed
	case sup.info != nil:
		// The attempt's own connection, or one that beat it under the duplicate
		// rule, is active: either way the peer is connected.
		sup.updateRecord(d.rec)
	case d.state == dialDisconnected:
		d.err = ErrDisconnected
	default:
		d.err = errors.Join(d.failures...)
		if d.err == nil {
			d.err = errors.New("admitted connection closed before Connect completed")
		}
		if d.ctx.Err() != nil {
			d.state = dialDriverGone
		}
	}
	if d.state == dialInFlight {
		d.state = dialDone
	}
	sup.dial = nil
	close(d.done)
	s.mu.Unlock()
	d.cancel()
}
