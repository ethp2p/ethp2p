package libp2p

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"

	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/libp2p/go-libp2p/core/connmgr"
	ic "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/pnet"
	tpt "github.com/libp2p/go-libp2p/core/transport"
	p2ptls "github.com/libp2p/go-libp2p/p2p/security/tls"
	ma "github.com/multiformats/go-multiaddr"
	mafmt "github.com/multiformats/go-multiaddr-fmt"
	manet "github.com/multiformats/go-multiaddr/net"
	"github.com/quic-go/quic-go"
)

var (
	dialMatcher = mafmt.And(mafmt.IP, mafmt.Base(ma.P_UDP), mafmt.Base(ma.P_QUIC_V1))
	quicV1MA    = ma.StringCast("/quic-v1")
)

type quicTransport struct {
	lib       *transport.Libp2pTransport
	localPeer peer.ID
	identity  *p2ptls.Identity
	gater     connmgr.ConnectionGater
	rcmgr     network.ResourceManager
}

var (
	_ tpt.Transport = (*quicTransport)(nil)
	_ io.Closer     = (*quicTransport)(nil)
)

// NewTransport returns a libp2p transport constructor backed by lib.
// Pass the returned constructor directly to libp2p.Transport(...).
func NewTransport(lib *transport.Libp2pTransport) func(key ic.PrivKey, psk pnet.PSK, gater connmgr.ConnectionGater, rcmgr network.ResourceManager) (tpt.Transport, error) {
	return func(key ic.PrivKey, psk pnet.PSK, gater connmgr.ConnectionGater, rcmgr network.ResourceManager) (tpt.Transport, error) {
		if lib == nil {
			return nil, errors.New("compat/libp2p: nil Libp2pTransport")
		}
		if len(psk) > 0 {
			return nil, errors.New("QUIC doesn't support private networks")
		}
		if key == nil {
			return nil, errors.New("compat/libp2p: nil private key")
		}
		localPeer, err := peer.IDFromPrivateKey(key)
		if err != nil {
			return nil, err
		}
		if identity.PeerID(localPeer) != lib.PeerID() {
			return nil, fmt.Errorf("compat/libp2p: private key peer ID %s does not match transport peer ID %x", localPeer, []byte(lib.PeerID()))
		}
		id, err := p2ptls.NewIdentity(key)
		if err != nil {
			return nil, err
		}
		if rcmgr == nil {
			rcmgr = &network.NullResourceManager{}
		}
		return &quicTransport{
			lib:       lib,
			localPeer: localPeer,
			identity:  id,
			gater:     gater,
			rcmgr:     rcmgr,
		}, nil
	}
}

func (t *quicTransport) Dial(ctx context.Context, raddr ma.Multiaddr, p peer.ID) (tpt.CapableConn, error) {
	udpAddr, err := fromQuicMultiaddr(raddr)
	if err != nil {
		return nil, err
	}
	scope, err := t.rcmgr.OpenConnection(network.DirOutbound, false, raddr)
	if err != nil {
		return nil, err
	}
	scopeOwned := false
	defer func() {
		if !scopeOwned {
			scope.Done()
		}
	}()

	if err := scope.SetPeer(p); err != nil {
		return nil, err
	}

	tlsConf, keyCh := t.identity.ConfigForPeer(p)
	qconn, err := t.lib.Dial(ctx, udpAddr, tlsConf)
	if err != nil {
		return nil, err
	}

	var remotePubKey ic.PubKey
	select {
	case remotePubKey = <-keyCh:
	default:
	}
	if remotePubKey == nil {
		_ = qconn.CloseWithError(1, "")
		return nil, errors.New("compat/libp2p: expected remote public key to be set")
	}

	remotePeerID := p
	if remotePeerID == "" {
		remotePeerID, err = peer.IDFromPublicKey(remotePubKey)
		if err != nil {
			_ = qconn.CloseWithError(1, "")
			return nil, err
		}
	}

	localMA, err := toQuicMultiaddr(qconn.LocalAddr(), qconn.ConnectionState().Version)
	if err != nil {
		_ = qconn.CloseWithError(1, "")
		return nil, err
	}

	c := t.newConn(qconn, scope, localMA, raddr, remotePeerID, remotePubKey)
	scopeOwned = true

	if t.gater != nil && !t.gater.InterceptSecured(network.DirOutbound, remotePeerID, c) {
		_ = c.closeWithError(quic.ApplicationErrorCode(network.ConnGated), "connection gated")
		return nil, errors.New("secured connection gated")
	}
	return c, nil
}

func (t *quicTransport) CanDial(addr ma.Multiaddr) bool {
	return dialMatcher.Matches(addr)
}

func (t *quicTransport) Listen(laddr ma.Multiaddr) (tpt.Listener, error) {
	if _, err := fromQuicMultiaddr(laddr); err != nil {
		return nil, err
	}
	ln, err := t.lib.Listen()
	if err != nil {
		return nil, err
	}
	localMA, err := toQuicMultiaddr(ln.Addr(), quic.Version1)
	if err != nil {
		_ = ln.Close()
		return nil, err
	}
	return &listener{ln: ln, t: t, localMA: localMA}, nil
}

func (t *quicTransport) Protocols() []int { return []int{ma.P_QUIC_V1} }
func (t *quicTransport) Proxy() bool      { return false }
func (t *quicTransport) ListenOrder() int { return 1 }
func (t *quicTransport) String() string   { return "ethp2p-quic" }

// Close returns nil; the application owns Endpoint.Close.
func (t *quicTransport) Close() error { return t.lib.Close() }

func (t *quicTransport) newConn(
	qconn transport.Libp2pConn,
	scope network.ConnManagementScope,
	localMA, remoteMA ma.Multiaddr,
	remotePeerID peer.ID,
	remotePubKey ic.PubKey,
) *conn {
	return &conn{
		qconn:           qconn,
		transport:       t,
		scope:           scope,
		localPeer:       t.localPeer,
		localMultiaddr:  localMA,
		remotePeerID:    remotePeerID,
		remotePubKey:    remotePubKey,
		remoteMultiaddr: remoteMA,
	}
}

func toQuicMultiaddr(na net.Addr, version quic.Version) (ma.Multiaddr, error) {
	if version != quic.Version1 {
		return nil, fmt.Errorf("unsupported QUIC version %v", version)
	}
	udpMA, err := manet.FromNetAddr(na)
	if err != nil {
		return nil, err
	}
	quicMA := udpMA.Encapsulate(quicV1MA)
	if !dialMatcher.Matches(quicMA) {
		return nil, fmt.Errorf("address %s is not a UDP address", na)
	}
	return quicMA, nil
}

func fromQuicMultiaddr(addr ma.Multiaddr) (*net.UDPAddr, error) {
	if !dialMatcher.Matches(addr) {
		return nil, fmt.Errorf("multiaddr %s is not /ip{4,6}/udp/quic-v1", addr)
	}
	netAddr, err := manet.ToNetAddr(addr.Decapsulate(quicV1MA))
	if err != nil {
		return nil, err
	}
	udpAddr, ok := netAddr.(*net.UDPAddr)
	if !ok {
		return nil, fmt.Errorf("address %s is not a *net.UDPAddr", netAddr)
	}
	return udpAddr, nil
}
