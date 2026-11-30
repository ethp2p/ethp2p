package ethp2p

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/ethp2p/ethp2p/control"
	"github.com/ethp2p/ethp2p/enr"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/internal/queue"
	"github.com/ethp2p/ethp2p/internal/streamio"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

// Registration is Level 2 of the three-level Go stdlib Accept model ([Stack] ->
// [Registration] -> [Peer]), analogous to net.Listener for one protocol's
// shared peers. Calling [Stack.Register] ties HELLO advertisement directly to
// the consumer serving that protocol.
type Registration struct {
	id    wire.Protocol
	peers *queue.Queue[*Peer]
}

// Protocol returns the registered protocol number.
func (r *Registration) Protocol() wire.Protocol { return r.id }

// Register declares protocol id on the stack before [Stack.Start]. id must not
// be the control protocol, the reserved protocol (19), or one already
// registered. Invalid registrations leave the stack unchanged.
func (s *Stack) Register(id wire.Protocol) (*Registration, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch s.state {
	case stateStarted:
		return nil, errors.New("stack registration is closed")
	case stateClosed:
		return nil, ErrStackClosed
	}
	if id == control.ControlProtocol || id == wire.ReservedProtocol {
		return nil, fmt.Errorf("protocol %d cannot be registered", id)
	}
	if len(s.registrations) == control.MaxProtocols {
		return nil, fmt.Errorf("too many protocols: limit %d", control.MaxProtocols)
	}
	for _, protocol := range s.registrations {
		if protocol.id == id {
			return nil, fmt.Errorf("protocol %d already registered", id)
		}
	}
	reg := &Registration{
		id:    id,
		peers: queue.New[*Peer](),
	}
	s.registrations = append(s.registrations, reg)
	return reg, nil
}

// AcceptPeer blocks until the next connection sharing this protocol is
// admitted, returning its [*Peer] handle (Level 3). Peers whose connections
// closed before acceptance are skipped automatically. Returns [ErrStackClosed]
// after [Stack.Close], or ctx.Err() if ctx ends first.
func (r *Registration) AcceptPeer(ctx context.Context) (*Peer, error) {
	for {
		peer, ok, err := r.peers.Pop(ctx)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, ErrStackClosed
		}
		if peer.ctx.Err() != nil {
			continue
		}
		return peer, nil
	}
}

// sharedWith reports whether the protocol's number is in the peer's protocols,
// which ReadHello validated as strictly ascending.
func (r *Registration) sharedWith(protocols []wire.Protocol) bool {
	_, found := slices.BinarySearch(protocols, r.id)
	return found
}

// Peer is Level 3 of the three-level Go stdlib Accept model ([Stack] ->
// [Registration] -> [Peer]), analogous to quic.Conn scoped to one protocol and
// one connection. A replacement connection yields a new *Peer after the old
// handle's Context ends.
type Peer struct {
	ctx       context.Context
	cancel    context.CancelCauseFunc
	id        identity.PeerID
	pc        *peerConn
	protocol  *Registration
	conn      *transport.Conn
	uniQ      *queue.Queue[*quic.ReceiveStream]
	bidiQ     *queue.Queue[*quic.Stream]
	closeOnce sync.Once
}

// ID returns the authenticated remote identity.
func (p *Peer) ID() identity.PeerID { return p.id }

// Record returns the highest-sequence record learned from HELLO or Dial, or
// nil when absent. Later Dial calls may update it.
func (p *Peer) Record() *enr.Record { return p.pc.record.Load() }

// Context ends when this handle ends, carrying a [*transport.ConnClosedError]
// (or local close code) as its cause.
func (p *Peer) Context() context.Context { return p.ctx }

func acceptPeerStream[Raw, Out any](
	ctx context.Context,
	p *Peer,
	q *queue.Queue[Raw],
	cancel func(Raw),
	wrap func(Raw) Out,
) (Out, error) {
	var zero Out
	if p.ctx.Err() != nil {
		return zero, context.Cause(p.ctx)
	}
	bound, cleanup := joinContext(ctx, p.ctx)
	defer cleanup()
	s, ok, err := q.Pop(bound)
	if err != nil {
		if p.ctx.Err() != nil {
			return zero, context.Cause(p.ctx)
		}
		return zero, err
	}
	if !ok {
		return zero, context.Cause(p.ctx)
	}
	if p.ctx.Err() != nil {
		cancel(s)
		return zero, context.Cause(p.ctx)
	}
	return wrap(s), nil
}

// AcceptUniStream blocks until the next inbound unidirectional stream routed to
// this protocol is available, the handle closes (returning its close cause,
// e.g. [*transport.ConnClosedError]), or ctx ends.
func (p *Peer) AcceptUniStream(ctx context.Context) (ReceiveStream, error) {
	return acceptPeerStream(ctx, p, p.uniQ, func(s *quic.ReceiveStream) {
		s.CancelRead(streamCode(wire.Closing))
	}, func(s *quic.ReceiveStream) ReceiveStream {
		return wrapRecvStream(s)
	})
}

// AcceptStream blocks until the next inbound bidirectional stream routed to
// this protocol is available, the handle closes (returning its close cause,
// e.g. [*transport.ConnClosedError]), or ctx ends.
func (p *Peer) AcceptStream(ctx context.Context) (Stream, error) {
	return acceptPeerStream(ctx, p, p.bidiQ, func(s *quic.Stream) {
		cancelReceived(s, wire.Closing)
	}, wrapBidiStream)
}

// OpenUniStream opens a unidirectional stream for the handle's protocol and
// writes its stream header. On success, the caller owns the stream and must
// close or cancel it.
func (p *Peer) OpenUniStream(ctx context.Context) (SendStream, error) {
	if p.ctx.Err() != nil {
		return nil, context.Cause(p.ctx)
	}
	bound, cleanup := joinContext(ctx, p.ctx)
	defer cleanup()
	raw, err := p.conn.OpenUniStream(bound)
	if err != nil {
		if p.ctx.Err() != nil {
			return nil, context.Cause(p.ctx)
		}
		return nil, err
	}
	wrapped := wrapSendStream(raw)
	if err := p.writeStreamHeader(bound, wrapped, raw); err != nil {
		return nil, err
	}
	return wrapped, nil
}

// OpenStream opens a bidirectional stream like OpenUniStream. On success, the
// caller owns the stream and must close or cancel each side with a code.
func (p *Peer) OpenStream(ctx context.Context) (Stream, error) {
	if p.ctx.Err() != nil {
		return nil, context.Cause(p.ctx)
	}
	bound, cleanup := joinContext(ctx, p.ctx)
	defer cleanup()
	raw, err := p.conn.OpenStream(bound)
	if err != nil {
		if p.ctx.Err() != nil {
			return nil, context.Cause(p.ctx)
		}
		return nil, err
	}
	if err := p.writeStreamHeader(bound, streamWriteCanceller{raw}, raw); err != nil {
		return nil, err
	}
	return wrapBidiStream(raw), nil
}

type headerWriter interface {
	Write([]byte) (int, error)
}

func (p *Peer) writeStreamHeader(bound context.Context, wc streamio.WriteCanceller, w headerWriter) error {
	err := streamio.WithWrite(bound, wc, 0, func(cause error) wire.Code {
		return wire.TimeoutOr(cause, wire.Unspecified)
	}, func() error {
		return wire.WriteHeader(w, p.protocol.id)
	})
	if err != nil {
		if bound.Err() == nil {
			wc.CancelWrite(wire.TimeoutOr(err, wire.Unspecified))
		}
		if p.ctx.Err() != nil {
			return context.Cause(p.ctx)
		}
		return err
	}
	if p.ctx.Err() != nil {
		wc.CancelWrite(wire.Unspecified)
		return context.Cause(p.ctx)
	}
	return nil
}

type streamWriteCanceller struct{ s *quic.Stream }

func (c streamWriteCanceller) SetWriteDeadline(t time.Time) error {
	return c.s.SetWriteDeadline(t)
}

func (c streamWriteCanceller) CancelWrite(code wire.Code) {
	cancelReceived(c.s, code)
}

func (p *Peer) teardown(code wire.Code, remote bool, resetCode wire.Code) bool {
	var ran bool
	p.closeOnce.Do(func() {
		ran = true
		p.cancel(&transport.ConnClosedError{Code: code, Remote: remote})
		for _, s := range p.uniQ.Close() {
			s.CancelRead(streamCode(resetCode))
		}
		for _, s := range p.bidiQ.Close() {
			cancelReceived(s, resetCode)
		}
	})
	return ran
}

// Close ends this handle: queued streams are reset with
// wire.UnsupportedProtocol, its context ends with code, and other protocols
// keep using the connection. When no protocol holds the connection, the stack
// closes it with wire.NoSharedProtocols. Idempotent.
func (p *Peer) Close(code wire.Code) {
	if p.teardown(code, false, wire.UnsupportedProtocol) {
		if p.pc.active.Add(-1) == 0 {
			p.pc.stack.evictAndTeardown(p.pc, wire.NoSharedProtocols, true)
		}
	}
}
