package transport

import (
	"errors"
	"fmt"

	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

var (
	// ErrBidiDisabled reports that bidirectional ethp2p streams are disabled
	// because the endpoint uses direction-partitioned dual mode.
	ErrBidiDisabled = errors.New("bidirectional streams disabled in direction-partitioned dual mode")
	// ErrDialLegacyPeer reports that [Ethp2pTransport.Dial] authenticated the
	// peer but negotiated libp2p instead of ethp2p_0.
	ErrDialLegacyPeer = errors.New("peer dialed by ethp2p is legacy")
	// ErrConnClosed matches any ConnClosedError regardless of its code or origin.
	ErrConnClosed = errors.New("ethp2p connection closed")

	// ErrClosed reports an operation on a closed Endpoint or an Accept
	// on a detached libp2p listener.
	ErrClosed           = errors.New("endpoint closed")
	errAlreadyListening = errors.New("already listening")
	errNotWired         = errors.New("transport: Start before any view is wired")
	errAlreadyStarted   = errors.New("transport: Start called twice")
	errNoKeyExtension   = errors.New("expected certificate to contain the key extension")
	errCertChain        = errors.New("expected one certificate in the chain")
	errNilPacketConn    = errors.New("nil PacketConn")
	errNilKey           = errors.New("nil identity key")
	errNilTLSConfig     = errors.New("nil TLS config")
	errInvalidSig       = errors.New("signature invalid")
)

const (
	// appNoError is the normal QUIC application close code for non-stack closes
	// (such as legacy libp2p fallback). appFailure is an odd code outside the
	// even stack-code namespace for generic transport failures.
	appNoError quic.ApplicationErrorCode = 0
	appFailure quic.ApplicationErrorCode = 1
)

// ConnClosedError is the closure cause of an ethp2p connection: a local CloseWithCode,
// or, with Remote set, a peer that closed the connection with a stack code.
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

// Is matches ErrConnClosed independently of the code and origin.
func (e *ConnClosedError) Is(target error) bool { return target == ErrConnClosed }

// ConnError maps a remote connection close carrying a defined even stack
// code to a ConnClosedError; a local close's ConnClosedError is kept. An even
// code ParseCode does not round-trip is not a stack code: ParseCode's
// Unspecified fallback would misreport it as a view closure.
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

// ConnectionClosed reports whether a stream operation failed because the whole
// QUIC connection ended: an application or transport close, a stateless reset,
// or an idle timeout. quic-go returns these from blocked stream calls before
// [Conn.Context] is necessarily cancelled, so callers cannot use Context alone
// to tell a connection end from a stream-level failure.
func ConnectionClosed(err error) bool {
	_, app := errors.AsType[*quic.ApplicationError](err)
	_, transport := errors.AsType[*quic.TransportError](err)
	_, reset := errors.AsType[*quic.StatelessResetError](err)
	_, idle := errors.AsType[*quic.IdleTimeoutError](err)
	return app || transport || reset || idle
}
