package libp2p

import (
	"fmt"
	"net"

	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/libp2p/go-libp2p"
	ic "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/quic-go/quic-go"
)

// NewEndpoint constructs a shared QUIC endpoint and the matching stock go-libp2p
// Option (identity + custom QUIC transport + virtual listen address on pc.LocalAddr()).
// Call host, err := libp2p.New(hostOpt, ...), wire ethp2p.NewStack(ep, ...), then ep.Start().
func NewEndpoint(key *identity.PrivKey, pc net.PacketConn, cfg transport.Config) (*transport.Endpoint, libp2p.Option, error) {
	ep, err := transport.NewEndpoint(key, pc, cfg)
	if err != nil {
		return nil, nil, err
	}
	lpKey, err := ic.UnmarshalSecp256k1PrivateKey(key.Bytes())
	if err != nil {
		_ = ep.Close()
		return nil, nil, fmt.Errorf("compat/libp2p: convert private key: %w", err)
	}
	listenMA, err := toQuicMultiaddr(pc.LocalAddr(), quic.Version1)
	if err != nil {
		_ = ep.Close()
		return nil, nil, fmt.Errorf("compat/libp2p: listen address: %w", err)
	}
	lib := ep.EnableLibp2p()
	opt := libp2p.ChainOptions(
		libp2p.Identity(lpKey),
		libp2p.Transport(NewTransport(lib)),
		libp2p.ListenAddrs(listenMA),
	)
	return ep, opt, nil
}
