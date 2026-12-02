package transport

import (
	"context"
	"net"

	"github.com/ethp2p/ethp2p/identity"
)

// Ethp2pTransport provides ethp2p connections on an [Endpoint].
// The application closes the owning [Endpoint] to shut down the endpoint.
type Ethp2pTransport struct{ endpoint *Endpoint }

// Accept waits for the next inbound ethp2p connection. Concurrent callers
// share the same connection queue. It returns ErrClosed after
// Endpoint.Close.
func (t *Ethp2pTransport) Accept(ctx context.Context) (*Conn, error) {
	select {
	case c := <-t.endpoint.ethQ:
		return c, nil
	case <-t.endpoint.ctx.Done():
		return nil, ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// PeerID returns the local identity, the same one [Endpoint.PeerID] reports.
func (t *Ethp2pTransport) PeerID() identity.PeerID { return t.endpoint.PeerID() }

// Addr returns the local packet connection address, the same one [Endpoint.Addr] reports.
func (t *Ethp2pTransport) Addr() net.Addr { return t.endpoint.Addr() }

// Dial connects to addr and returns once TLS has authenticated the peer. A
// nonempty expect requires that peer identity. It returns [ErrDialLegacyPeer]
// if the peer selects libp2p (when Libp2p coexistence is enabled), and
// ErrClosed after Endpoint.Close.
func (t *Ethp2pTransport) Dial(ctx context.Context, addr net.Addr, expect identity.PeerID) (*Conn, error) {
	libEnabled := t.endpoint.isWired(sideLibp2p)
	slot := &remoteIdentitySlot{}
	tlsConfig := t.endpoint.handshaker.connConfig(slot, expect, alpnProtos(true, libEnabled))
	raw, release, err := t.endpoint.dialRaw(ctx, addr, tlsConfig)
	if err != nil {
		return nil, ConnError(err)
	}
	defer release()

	alpn := raw.ConnectionState().TLS.NegotiatedProtocol
	if alpn == AlpnLibp2p {
		if libEnabled {
			t.endpoint.lib.offer(raw)
		} else {
			_ = raw.CloseWithError(appNoError, "legacy peer")
		}
		return nil, ErrDialLegacyPeer
	}

	conn, _ := t.endpoint.attachEthp2p(raw, slot.pubKey.PeerID(), true, libEnabled, false)
	if libEnabled {
		t.endpoint.lib.offer(newLibp2pConn(conn))
	}
	return conn, nil
}
