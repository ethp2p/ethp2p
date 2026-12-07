package libp2p

import (
	"context"
	"errors"
	"net"

	"github.com/ethp2p/ethp2p/transport"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	tpt "github.com/libp2p/go-libp2p/core/transport"
	p2ptls "github.com/libp2p/go-libp2p/p2p/security/tls"
	ma "github.com/multiformats/go-multiaddr"
	"github.com/quic-go/quic-go"
)

type listener struct {
	ln      transport.Libp2pListener
	t       *quicTransport
	localMA ma.Multiaddr
}

var _ tpt.Listener = (*listener)(nil)

func (l *listener) Accept() (tpt.CapableConn, error) {
	for {
		qconn, err := l.ln.Accept(context.Background())
		if err != nil {
			if errors.Is(err, transport.ErrClosed) {
				return nil, tpt.ErrListenerClosed
			}
			return nil, err
		}
		c, err := l.wrapConn(qconn)
		if err != nil {
			_ = qconn.CloseWithError(quic.ApplicationErrorCode(network.ConnResourceLimitExceeded), "")
			continue
		}
		if l.t.gater != nil && (!l.t.gater.InterceptAccept(c) || !l.t.gater.InterceptSecured(network.DirInbound, c.remotePeerID, c)) {
			_ = c.closeWithError(quic.ApplicationErrorCode(network.ConnGated), "connection gated")
			continue
		}
		return c, nil
	}
}

func (l *listener) wrapConn(qconn transport.Libp2pConn) (*conn, error) {
	remoteMA, err := toQuicMultiaddr(qconn.RemoteAddr(), qconn.ConnectionState().Version)
	if err != nil {
		return nil, err
	}
	scope, err := l.t.rcmgr.OpenConnection(network.DirInbound, false, remoteMA)
	if err != nil {
		return nil, err
	}
	scopeOwned := false
	defer func() {
		if !scopeOwned {
			scope.Done()
		}
	}()

	remotePubKey, err := p2ptls.PubKeyFromCertChain(qconn.ConnectionState().TLS.PeerCertificates)
	if err != nil {
		return nil, err
	}
	remotePeerID, err := peer.IDFromPublicKey(remotePubKey)
	if err != nil {
		return nil, err
	}
	if err := scope.SetPeer(remotePeerID); err != nil {
		return nil, err
	}

	c := l.t.newConn(qconn, scope, l.localMA, remoteMA, remotePeerID, remotePubKey)
	scopeOwned = true
	return c, nil
}

func (l *listener) Close() error            { return l.ln.Close() }
func (l *listener) Addr() net.Addr          { return l.ln.Addr() }
func (l *listener) Multiaddr() ma.Multiaddr { return l.localMA }
