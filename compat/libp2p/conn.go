package libp2p

import (
	"context"
	"sync"

	"github.com/ethp2p/ethp2p/transport"
	ic "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	tpt "github.com/libp2p/go-libp2p/core/transport"
	ma "github.com/multiformats/go-multiaddr"
	"github.com/quic-go/quic-go"
)

type conn struct {
	qconn     transport.Libp2pConn
	transport tpt.Transport
	scope     network.ConnManagementScope

	localPeer      peer.ID
	localMultiaddr ma.Multiaddr

	remotePeerID    peer.ID
	remotePubKey    ic.PubKey
	remoteMultiaddr ma.Multiaddr

	closeOnce sync.Once
	closeErr  error
}

var _ tpt.CapableConn = (*conn)(nil)

func (c *conn) Close() error {
	return c.closeWithError(0, "")
}

func (c *conn) CloseWithError(errCode network.ConnErrorCode) error {
	return c.closeWithError(quic.ApplicationErrorCode(errCode), "")
}

func (c *conn) closeWithError(errCode quic.ApplicationErrorCode, reason string) error {
	c.closeOnce.Do(func() {
		c.closeErr = c.qconn.CloseWithError(errCode, reason)
		c.scope.Done()
	})
	return c.closeErr
}

func (c *conn) IsClosed() bool {
	return c.qconn.Context().Err() != nil
}

func wrapStream(qstr *quic.Stream, err error) (network.MuxedStream, error) {
	if err != nil {
		return nil, parseStreamError(err)
	}
	return stream{qstr}, nil
}

func (c *conn) OpenStream(ctx context.Context) (network.MuxedStream, error) {
	return wrapStream(c.qconn.OpenStreamSync(ctx))
}

func (c *conn) AcceptStream() (network.MuxedStream, error) {
	return wrapStream(c.qconn.AcceptStream(context.Background()))
}

func (c *conn) As(target any) bool {
	if t, ok := target.(*transport.Libp2pConn); ok {
		*t = c.qconn
		return true
	}
	if t, ok := target.(**quic.Conn); ok {
		if qc, ok := c.qconn.(*quic.Conn); ok {
			*t = qc
			return true
		}
	}
	return false
}

func (c *conn) LocalPeer() peer.ID            { return c.localPeer }
func (c *conn) RemotePeer() peer.ID           { return c.remotePeerID }
func (c *conn) RemotePublicKey() ic.PubKey    { return c.remotePubKey }
func (c *conn) LocalMultiaddr() ma.Multiaddr  { return c.localMultiaddr }
func (c *conn) RemoteMultiaddr() ma.Multiaddr { return c.remoteMultiaddr }
func (c *conn) Transport() tpt.Transport      { return c.transport }
func (c *conn) Scope() network.ConnScope      { return c.scope }
func (c *conn) ConnState() network.ConnectionState {
	return network.ConnectionState{Transport: "quic-v1"}
}
