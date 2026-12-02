package transport

import (
	"errors"
	"fmt"

	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

var (
	// ErrBidiDisabled reports that ethp2p bidirectional streams are disabled
	// on a [ProfileDirection] connection.
	ErrBidiDisabled = errors.New("bidirectional streams disabled in direction profile")
	// ErrDialLegacyPeer reports that [Endpoint.Dial] negotiated [AlpnLibp2p]
	// instead of an ethp2p profile.
	ErrDialLegacyPeer = errors.New("peer negotiated legacy libp2p ALPN")
	// ErrConnClosed matches any [*ConnClosedError] regardless of code or origin.
	ErrConnClosed = errors.New("ethp2p connection closed")
	// ErrClosed reports an operation on a closed [Endpoint] or [Libp2pListener].
	ErrClosed = errors.New("endpoint closed")

	errAlreadyListening = errors.New("already listening")
	errAlreadyStarted   = errors.New("transport: Start called twice")
	errNoKeyExtension   = errors.New("certificate missing libp2p key extension")
	errCertChain        = errors.New("expected exactly one certificate in chain")
	errNilPacketConn    = errors.New("nil PacketConn")
	errNilKey           = errors.New("nil identity key")
	errNilTLSConfig     = errors.New("nil TLS config")
	errInvalidSig       = errors.New("invalid certificate key signature")
)

const (
	appNoError quic.ApplicationErrorCode = 0
	appFailure quic.ApplicationErrorCode = 1
)

// ConnClosedError is the closure cause of an ethp2p connection: either a local
// [Conn.CloseWithCode] or, when Remote is true, a peer close carrying a defined
// stack [wire.Code].
type ConnClosedError struct {
	Code   wire.Code
	Remote bool
}

func (e *ConnClosedError) Error() string {
	if e.Remote {
		return fmt.Sprintf("peer closed ethp2p connection: %s", e.Code)
	}
	return fmt.Sprintf("closed ethp2p connection: %s", e.Code)
}

// Is matches [ErrConnClosed] regardless of code or origin.
func (e *ConnClosedError) Is(target error) bool { return target == ErrConnClosed }

// ConnError maps a remote QUIC application close carrying a defined even stack
// code to [*ConnClosedError]. Existing [*ConnClosedError] values are returned
// unchanged; odd, unknown, local, and non-application errors pass through.
func ConnError(err error) error {
	if _, ok := errors.AsType[*ConnClosedError](err); ok {
		return err
	}
	app, ok := errors.AsType[*quic.ApplicationError](err)
	if !ok || !app.Remote || uint64(app.ErrorCode)&1 != 0 {
		return err
	}
	raw := uint64(app.ErrorCode)
	code := wire.ParseCode(raw)
	if code.Wire() != raw {
		return err
	}
	return &ConnClosedError{Code: code, Remote: true}
}

// ConnectionClosed reports whether err indicates the underlying QUIC connection
// terminated (application close, transport error, stateless reset, or idle timeout).
func ConnectionClosed(err error) bool {
	_, app := errors.AsType[*quic.ApplicationError](err)
	_, tr := errors.AsType[*quic.TransportError](err)
	_, reset := errors.AsType[*quic.StatelessResetError](err)
	_, idle := errors.AsType[*quic.IdleTimeoutError](err)
	return app || tr || reset || idle
}
