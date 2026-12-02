package control

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

// Control runs the control protocol for one stack: it owns our HELLO, fixed
// by New, and runs the per-connection HELLO handshake.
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

// Handshake writes our HELLO on conn and closes the send side with FIN, then
// waits for the peer's HELLO and immediate EOF, both within HELLO_TIMEOUT of
// now. On failure the connection is closed and the cause returned.
func (c *Control) Handshake(ctx context.Context, conn *transport.Conn) (PeerHello, error) {
	ctx, cancel := context.WithTimeout(ctx, c.helloTimeout)
	defer cancel()
	if err := sendHello(ctx, conn, c.hello); err != nil {
		return PeerHello{}, err
	}
	return recvHello(ctx, conn)
}

// sendHello opens our control stream, the first unidirectional stream on the
// connection, writes its header and HELLO, and sends FIN within ctx.
func sendHello(ctx context.Context, conn *transport.Conn, helloPayload []byte) error {
	out, err := conn.OpenUniStream(ctx)
	if err != nil {
		conn.CloseWithCode(helloWriteCode(ctx, err))
		return err
	}
	deadline, _ := ctx.Deadline()
	_ = out.SetWriteDeadline(deadline)
	stop := context.AfterFunc(ctx, func() { _ = out.SetWriteDeadline(time.Now()) })
	_, err = out.Write(helloPayload)
	stop()
	if err == nil {
		_ = out.SetWriteDeadline(time.Time{})
		err = out.Close()
	}
	if err != nil {
		code := helloWriteCode(ctx, err)
		if !transport.ConnectionClosed(err) {
			out.CancelWrite(streamCode(code))
		}
		conn.CloseWithCode(code)
		return err
	}
	return nil
}

// helloWriteCode is the code a failed HELLO open, write, or close ends with:
// caller cancellation ends with Closing, the HELLO deadline with Timeout.
func helloWriteCode(ctx context.Context, err error) wire.Code {
	if ctx.Err() != nil && !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return wire.Closing
	}
	return wire.TimeoutOr(err, wire.Unspecified)
}

// recvHello waits for the peer's first unidirectional stream, reads its header
// and HELLO, and verifies immediate EOF within ctx.
func recvHello(ctx context.Context, conn *transport.Conn) (PeerHello, error) {
	in, err := conn.AcceptUniStream(ctx)
	if err != nil {
		if conn.Context().Err() != nil || transport.ConnectionClosed(err) || errors.Is(err, transport.ErrConnClosed) {
			return PeerHello{}, err
		}
		if ctx.Err() != nil && !errors.Is(ctx.Err(), context.DeadlineExceeded) {
			conn.CloseWithCode(wire.Closing)
			return PeerHello{}, ctx.Err()
		}
		conn.CloseWithCode(wire.ControlViolation)
		return PeerHello{}, &transport.ConnClosedError{Code: wire.ControlViolation}
	}

	// Caller cancellation closes the connection with Closing immediately;
	// deadline expiry is left to the stream read deadline so it classifies as
	// ControlViolation rather than racing Closing.
	stopRead := context.AfterFunc(ctx, func() {
		if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
			in.CancelRead(streamCode(wire.Closing))
			conn.CloseWithCode(wire.Closing)
		}
	})
	defer stopRead()
	deadline, _ := ctx.Deadline()
	_ = in.SetReadDeadline(deadline)

	h, err := ReadHello(in)
	if err == nil {
		var trailing [1]byte
		n, eofErr := in.Read(trailing[:])
		if n == 0 && errors.Is(eofErr, io.EOF) {
			_ = in.SetReadDeadline(time.Time{})
			return h, nil
		}
		if eofErr == nil || n > 0 {
			err = errUnexpectedControlFrame
		} else {
			err = eofErr
		}
	}

	if ctx.Err() != nil && !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return PeerHello{}, ctx.Err()
	}
	if transport.ConnectionClosed(err) || conn.Context().Err() != nil {
		return PeerHello{}, err
	}
	var code wire.Code
	var remote bool
	if reset, isReset := errors.AsType[*quic.StreamError](err); isReset {
		if reset.ErrorCode&1 != 0 {
			code = wire.ControlViolation
			remote = false
		} else {
			code = wire.ParseCode(uint64(reset.ErrorCode))
			remote = true
		}
	} else {
		in.CancelRead(streamCode(wire.ControlViolation))
		code = wire.ControlViolation
		remote = false
	}
	conn.CloseWithCode(code)
	return PeerHello{}, &transport.ConnClosedError{Code: code, Remote: remote}
}

func streamCode(code wire.Code) quic.StreamErrorCode { return quic.StreamErrorCode(code.Wire()) }
