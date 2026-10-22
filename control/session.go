package control

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

// goAwayTimeout is GOAWAY_TIMEOUT. It bounds GOAWAY and FIN, so a peer
// that stops reading cannot stall a connection's release.
const goAwayTimeout = time.Second

// Control runs the control protocol for one stack: it owns our HELLO, fixed
// by New, and opens a Session on each connection.
type Control struct {
	hello        []byte        // our control stream's header and HELLO
	helloTimeout time.Duration // HELLO_TIMEOUT
}

// New fixes the HELLO every connection sends: the sorted protocols the stack
// serves and its optional ENR record. helloTimeout is HELLO_TIMEOUT.
func New(protocols []wire.Protocol, record []byte, helloTimeout time.Duration) (*Control, error) {
	hello, err := HelloBytes(protocols, record)
	if err != nil {
		return nil, err
	}
	return &Control{hello: hello, helloTimeout: helloTimeout}, nil
}

// Handshake writes our HELLO on conn (openSession), then waits for the peer's,
// both within HELLO_TIMEOUT of now. On failure the connection is released and
// the cause returned.
func (c *Control) Handshake(ctx context.Context, conn *transport.Conn) (*Session, PeerHello, error) {
	ctx, cancel := context.WithDeadline(ctx, time.Now().Add(c.helloTimeout))
	defer cancel()
	s, err := openSession(ctx, conn, c.hello)
	if err != nil {
		return nil, PeerHello{}, err
	}
	h, err := s.awaitHello(ctx)
	if err != nil {
		return nil, PeerHello{}, err
	}
	return s, h, nil
}

// Session runs the control protocol on one connection and exists only once
// our HELLO is written. The stack opens our control stream before any other
// stream on the connection, and every release of the connection goes through
// Close, so an outgoing GOAWAY always follows HELLO and precedes the release.
type Session struct {
	conn *transport.Conn
	out  *quic.SendStream
	// closing is set before Close cancels the peer's control stream, so a
	// reader can tell that cancellation from a reset by the peer.
	closing   atomic.Bool
	mu        sync.Mutex
	peer      *quic.ReceiveStream // mu; the peer's control stream once found
	closeOnce sync.Once
}

// openSession opens our control stream, the first stream the stack opens on
// the connection, and writes its header and HELLO before returning, so a connection's
// Session exists only once its HELLO is written and Close may always
// send GOAWAY. The open and the write both end when ctx ends; the caller
// gives ctx the HELLO deadline (HELLO_TIMEOUT from the handshake's start). A
// HELLO is at most MAX_CONTROL_FRAME, so the write blocks only on a peer that
// grants less stream or connection credit than that.
//
// On failure it releases the connection without GOAWAY, since the peer never read
// our HELLO, and returns the cause. One code, computed once, both resets a
// stream it opened and closes the connection: Closing when ctx ended, Timeout at
// the deadline, Unspecified otherwise. Nothing is reset when the connection
// ended, and a peer's STOP_SENDING has already reset the stream with the
// peer's code, which quic-go keeps.
func openSession(ctx context.Context, conn *transport.Conn, helloPayload []byte) (*Session, error) {
	out, err := conn.OpenUniStream(ctx)
	if err != nil {
		conn.CloseWithCode(helloWriteCode(ctx, err))
		return nil, err
	}
	deadline, _ := ctx.Deadline()
	_ = out.SetWriteDeadline(deadline)
	stop := context.AfterFunc(ctx, func() { _ = out.SetWriteDeadline(time.Now()) })
	_, err = out.Write(helloPayload)
	stop()
	if err != nil {
		code := helloWriteCode(ctx, err)
		if !transport.ConnectionClosed(err) {
			out.CancelWrite(streamCode(code))
		}
		conn.CloseWithCode(code)
		return nil, err
	}
	_ = out.SetWriteDeadline(time.Time{})
	return &Session{conn: conn, out: out}, nil
}

// helloWriteCode is the code a failed HELLO open or write ends with:
// caller cancellation ends with Closing, the HELLO deadline with Timeout.
func helloWriteCode(ctx context.Context, err error) wire.Code {
	if ctx.Err() != nil && !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return wire.Closing
	}
	return wire.TimeoutOr(err, wire.Unspecified)
}

// awaitHello waits until ctx ends for the peer's first unidirectional
// stream, its control stream, and reads its header and HELLO. The caller
// gives ctx the same HELLO deadline as openSession. Bidirectional streams
// stay in transport's queue until the connection is admitted.
// On failure it releases the connection and returns the cause; transport resets
// streams still queued with Closing.
func (s *Session) awaitHello(ctx context.Context) (PeerHello, error) {
	deadline, _ := ctx.Deadline()
	var in *quic.ReceiveStream
	for in == nil {
		stream, ok := s.conn.NextUniStream()
		if !ok {
			select {
			case <-s.conn.UniStreams():
				continue
			case <-s.conn.Done():
				return PeerHello{}, &transport.ConnClosedError{Code: s.conn.CloseCode()}
			case <-ctx.Done():
				if errors.Is(ctx.Err(), context.DeadlineExceeded) {
					s.Close(wire.ControlViolation, true)
					return PeerHello{}, &transport.ConnClosedError{Code: wire.ControlViolation}
				}
				s.Close(wire.Closing, true)
				return PeerHello{}, ctx.Err()
			}
		}
		in = stream
	}
	s.mu.Lock()
	if s.closing.Load() {
		s.mu.Unlock()
		in.CancelRead(streamCode(wire.Closing))
		return PeerHello{}, &transport.ConnClosedError{Code: wire.Closing}
	}
	s.peer = in
	s.mu.Unlock()
	// One context covers the read, so the caller cancelling ctx ends it at
	// once rather than at the HELLO deadline. The deadline itself is
	// left to the read: its stream deadline ends it at the same instant, and
	// readFailure classifies it ControlViolation, so the callback must not
	// win the close race with Closing.
	stop := context.AfterFunc(ctx, func() {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return
		}
		s.Close(wire.Closing, true)
	})
	defer stop()
	_ = in.SetReadDeadline(deadline)
	h, err := ReadHello(in)
	if err != nil {
		if ctx.Err() != nil && !errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return PeerHello{}, ctx.Err()
		}
		return PeerHello{}, s.readFailure(err)
	}
	_ = in.SetReadDeadline(time.Time{})
	return h, nil
}

// AwaitGoAway reads one frame from the peer's control stream after its HELLO,
// which must be GOAWAY. It reports the connection's closing code and whether we
// still owe the peer a GOAWAY. If the stream ends or fails first,
// classifyReadError decides. It reports ok false when the stack closed the
// connection itself or the underlying QUIC connection ended, since then
// nothing is left to do.
func (s *Session) AwaitGoAway() (code wire.Code, goAway, ok bool) {
	parsed, err := ReadGoAway(s.peer)
	if err != nil {
		return s.classifyReadError(err, false)
	}
	return parsed, false, true
}

// classifyReadError maps a failed control read to the connection's closing code and
// whether we send GOAWAY. ok is false when the stack is already closing the
// connection or the underlying QUIC connection ended.
func (s *Session) classifyReadError(err error, first bool) (code wire.Code, goAway, ok bool) {
	if s.closing.Load() || transport.ConnectionClosed(err) {
		return wire.Unspecified, false, false
	}
	if reset, isReset := errors.AsType[*quic.StreamError](err); isReset {
		// Only close cancels this stream locally, and it sets closing first,
		// so this reset is the peer's.
		if reset.ErrorCode&1 != 0 {
			return wire.ControlViolation, true, true
		}
		return wire.ParseCode(uint64(reset.ErrorCode)), false, true
	}
	if errors.Is(err, io.EOF) && !first {
		return wire.Unspecified, false, true
	}
	return wire.ControlViolation, true, true
}

// readFailure closes the connection for a failed HELLO read and returns the cause.
// An end of the underlying QUIC connection is left to the connection, which
// reports it through CloseCode.
func (s *Session) readFailure(err error) error {
	code, goAway, ok := s.classifyReadError(err, true)
	if !ok {
		return err
	}
	s.Close(code, goAway)
	return &transport.ConnClosedError{Code: code, Remote: !goAway}
}

// Conn returns the connection the session runs on.
func (s *Session) Conn() *transport.Conn { return s.conn }

// Close is the connection's only release: it ends our control stream within
// GOAWAY_TIMEOUT, writing GOAWAY first when goAway is set, cancels reading
// the peer's unless the peer closed it, and releases the connection with code.
// code must be a stack code.
func (s *Session) Close(code wire.Code, goAway bool) {
	s.closeOnce.Do(func() {
		s.closing.Store(true)
		_ = s.out.SetWriteDeadline(time.Now().Add(goAwayTimeout))
		if goAway {
			if raw := GoAwayBytes(code); raw != nil {
				_, _ = s.out.Write(raw)
			}
		}
		_ = s.out.Close()
		cancelCode := wire.Closing
		if code == wire.ControlViolation {
			cancelCode = wire.ControlViolation
		}
		s.mu.Lock()
		if s.peer != nil && goAway {
			s.peer.CancelRead(streamCode(cancelCode))
		}
		s.mu.Unlock()
		s.conn.CloseWithCode(code)
	})
}

func streamCode(code wire.Code) quic.StreamErrorCode { return quic.StreamErrorCode(code.Wire()) }
