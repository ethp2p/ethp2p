package transport_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/transport/transporttest"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	protocol "github.com/libp2p/go-libp2p/core/protocol"
	libp2pquic "github.com/libp2p/go-libp2p/p2p/transport/quic"
	"github.com/libp2p/go-libp2p/p2p/transport/quicreuse"
	ma "github.com/multiformats/go-multiaddr"
	manet "github.com/multiformats/go-multiaddr/net"
	"github.com/quic-go/quic-go"
)

const echoProtocol = "/ethp2p/interop/echo/1.0.0"

type node struct {
	host.Host
	endpoint *transport.Endpoint
}

type ethPair struct {
	dialed, accepted *transport.Conn
}

// The harness owns its nodes. Shared sockets bind the wildcard address for
// libp2p reuse; test dials target loopback.
type harness struct{ t *testing.T }

func newHarness(t *testing.T) *harness { return &harness{t: t} }

func (h *harness) context() (context.Context, context.CancelFunc) {
	return context.WithTimeout(h.t.Context(), 10*time.Second)
}

func (h *harness) listenUDP(ip net.IP) *net.UDPConn {
	h.t.Helper()
	udp, err := net.ListenUDP("udp4", &net.UDPAddr{IP: ip})
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(func() { _ = udp.Close() })
	return udp
}

func (h *harness) quicAddr(addr net.Addr) ma.Multiaddr {
	h.t.Helper()
	base, err := manet.FromNetAddr(addr)
	if err != nil {
		h.t.Fatal(err)
	}
	return base.Encapsulate(ma.StringCast("/quic-v1"))
}

func (h *harness) ethp2pNode(options ...libp2p.Option) *node {
	h.t.Helper()
	key, err := identity.GenPrivKey()
	if err != nil {
		h.t.Fatal(err)
	}
	udp := h.listenUDP(net.IPv4zero)
	endpoint, err := transport.NewEndpoint(key, udp, transport.Interop())
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(func() { _ = endpoint.Close() })
	libp2pKey, err := crypto.UnmarshalSecp256k1PrivateKey(key.Bytes())
	if err != nil {
		h.t.Fatal(err)
	}
	manager, err := quicreuse.NewConnManager(quic.StatelessResetKey{}, quic.TokenGeneratorKey{})
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(func() { _ = manager.Close() })
	if _, err := manager.LendTransport("udp4", endpoint.Libp2p(), udp); err != nil {
		h.t.Fatal(err)
	}
	// Register ethp2p interest as a production node would, so assertNoEthp2p is meaningful.
	endpoint.Ethp2p()
	opts := []libp2p.Option{
		libp2p.Identity(libp2pKey),
		libp2p.NoTransports,
		libp2p.Transport(libp2pquic.NewTransport),
		libp2p.QUICReuse(func() *quicreuse.ConnManager { return manager }),
		libp2p.ListenAddrs(h.quicAddr(udp.LocalAddr())),
	}
	lib, err := libp2p.New(append(opts, options...)...)
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(func() { _ = lib.Close() })
	if err := endpoint.Start(); err != nil {
		h.t.Fatal(err)
	}
	return &node{Host: lib, endpoint: endpoint}
}

func (h *harness) libp2pNode(options ...libp2p.Option) *node {
	h.t.Helper()
	key, _, err := crypto.GenerateKeyPair(crypto.Secp256k1, -1)
	if err != nil {
		h.t.Fatal(err)
	}
	opts := []libp2p.Option{
		libp2p.Identity(key),
		libp2p.NoTransports,
		libp2p.Transport(libp2pquic.NewTransport),
		libp2p.ListenAddrs(h.quicAddr(&net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})),
	}
	lib, err := libp2p.New(append(opts, options...)...)
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(func() { _ = lib.Close() })
	return &node{Host: lib}
}

func (h *harness) loopbackQUICAddr(n *node) ma.Multiaddr {
	h.t.Helper()
	for _, addr := range n.Addrs() {
		if _, err := addr.ValueForProtocol(ma.P_QUIC_V1); err != nil {
			continue
		}
		ip, err := manet.ToIP(addr)
		if err == nil && ip.Equal(net.IPv4(127, 0, 0, 1)) {
			return addr
		}
	}
	h.t.Fatalf("host %s has no loopback QUIC address", n.ID())
	return nil
}

func (h *harness) tryConnectLibp2p(ctx context.Context, from, to *node) error {
	return from.Connect(ctx, peer.AddrInfo{ID: to.ID(), Addrs: []ma.Multiaddr{h.loopbackQUICAddr(to)}})
}

func (h *harness) connectLibp2p(from, to *node) {
	h.t.Helper()
	ctx, cancel := h.context()
	defer cancel()
	if err := h.tryConnectLibp2p(ctx, from, to); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) ethp2pAddr(n *node) *net.UDPAddr {
	addr := *n.endpoint.Addr().(*net.UDPAddr)
	addr.IP = net.IPv4(127, 0, 0, 1)
	return &addr
}

// Accept runs alongside Dial so nodes without a libp2p listener start their
// ethp2p listener before the dial completes. The accept worker is always joined.
func (h *harness) connectEthp2p(from, to *node) ethPair {
	h.t.Helper()
	ctx, cancel := h.context()
	defer cancel()
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	type accepted struct {
		conn *transport.Conn
		err  error
	}
	result := make(chan accepted, 1)
	go func() {
		conn, err := to.endpoint.Ethp2p().Accept(ctx)
		result <- accepted{conn, err}
	}()
	dialed, dialErr := from.endpoint.Ethp2p().Dial(ctx, h.ethp2pAddr(to), to.endpoint.PeerID())
	if dialErr != nil {
		stop()
	}
	got := <-result
	if err := errors.Join(dialErr, got.err); err != nil {
		if dialed != nil {
			dialed.Close()
		}
		if got.conn != nil {
			got.conn.Close()
		}
		h.t.Fatal(err)
	}
	h.t.Cleanup(func() {
		dialed.Close()
		got.conn.Close()
	})
	return ethPair{dialed: dialed, accepted: got.conn}
}

func (h *harness) serveEcho(n *node, protocols ...string) {
	h.t.Helper()
	for _, name := range protocols {
		n.SetStreamHandler(protocol.ID(name), func(stream network.Stream) {
			defer stream.Close()
			payload, err := io.ReadAll(stream)
			if err != nil {
				_ = stream.Reset()
				return
			}
			if _, err := stream.Write(payload); err != nil {
				_ = stream.Reset()
				return
			}
			_ = stream.CloseWrite()
		})
	}
}

func (h *harness) exchange(ctx context.Context, from, to *node, name string, payload []byte) error {
	stream, err := from.NewStream(ctx, to.ID(), protocol.ID(name))
	if err != nil {
		return err
	}
	defer stream.Close()
	if _, err := stream.Write(payload); err != nil {
		return err
	}
	if err := stream.CloseWrite(); err != nil {
		return err
	}
	reply, err := io.ReadAll(stream)
	if err != nil {
		return err
	}
	if !bytes.Equal(reply, payload) {
		return fmt.Errorf("reply = %q, want %q", reply, payload)
	}
	return nil
}

func (h *harness) echo(from, to *node, name string, payload []byte) {
	h.t.Helper()
	ctx, cancel := h.context()
	defer cancel()
	if err := h.exchange(ctx, from, to, name, payload); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) exchangeEth(ctx context.Context, pair ethPair, payload []byte) error {
	out, err := transporttest.OpenStream(ctx, pair.dialed, 1)
	if err != nil {
		return err
	}
	defer out.Close()
	if _, err := out.Write(payload); err != nil {
		return err
	}
	in, protocol, err := transporttest.NextStream(ctx, pair.accepted)
	if err != nil {
		return err
	}
	if protocol != 1 {
		return fmt.Errorf("protocol = %v, want 1", protocol)
	}
	want := payload
	got := make([]byte, len(want))
	if _, err := io.ReadFull(in, got); err != nil {
		return err
	}
	if !bytes.Equal(got, want) {
		return fmt.Errorf("ethp2p payload = %q, want %q", got, want)
	}
	return nil
}

func (h *harness) waitConnected(a, b *node) {
	h.t.Helper()
	ctx, cancel := h.context()
	defer cancel()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if a.Network().Connectedness(b.ID()) == network.Connected && b.Network().Connectedness(a.ID()) == network.Connected {
			return
		}
		select {
		case <-ctx.Done():
			h.t.Fatalf("hosts %s and %s did not connect: %v", a.ID(), b.ID(), ctx.Err())
		case <-ticker.C:
		}
	}
}

func (h *harness) assertNoEthp2p(n *node) {
	h.t.Helper()
	if got := transport.PendingEthp2p(n.endpoint); got != 0 {
		h.t.Fatalf("unexpected %d queued ethp2p connections", got)
	}
}

func TestInteropRealLibp2pExchange(t *testing.T) {
	for _, tc := range []struct {
		name        string
		libp2pDials bool
	}{{name: "ethp2p host dials"}, {name: "libp2p host dials", libp2pDials: true}} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			eth, lib := h.ethp2pNode(), h.libp2pNode()
			longProtocol := "/" + strings.Repeat("selector", 20)
			h.serveEcho(eth, echoProtocol, longProtocol)
			h.serveEcho(lib, echoProtocol, longProtocol)
			from, to := eth, lib
			if tc.libp2pDials {
				from, to = lib, eth
			}
			h.connectLibp2p(from, to)
			h.echo(eth, lib, echoProtocol, []byte("shared to stock"))
			h.echo(lib, eth, echoProtocol, []byte("stock to shared"))
			h.echo(eth, lib, longProtocol, []byte("multibyte selector"))
			h.echo(eth, lib, echoProtocol, make([]byte, 4<<20))
			h.assertNoEthp2p(eth)
		})
	}
}

func TestInteropMixedTrafficOnEthp2pDial(t *testing.T) {
	h := newHarness(t)
	left, right := h.ethp2pNode(), h.ethp2pNode()
	h.serveEcho(right, echoProtocol)
	pair := h.connectEthp2p(left, right)
	h.waitConnected(left, right)
	ctx, cancel := h.context()
	defer cancel()
	var wg sync.WaitGroup
	wg.Go(func() {
		if err := h.exchange(ctx, left, right, echoProtocol, []byte("libp2p after ethp2p dial")); err != nil {
			t.Error(err)
		}
	})
	wg.Go(func() {
		if err := h.exchangeEth(ctx, pair, []byte("ethp2p initiated")); err != nil {
			t.Error(err)
		}
	})
	wg.Wait()
}

// A dialer offering no ALPN the endpoint supports is refused during the
// handshake, so no connection reaches either view.
func TestInteropNoCommonALPN(t *testing.T) {
	h := newHarness(t)
	server := h.ethp2pNode()
	clientTLS := &tls.Config{MinVersion: tls.VersionTLS13, InsecureSkipVerify: true, NextProtos: []string{"h3"}}
	ctx, cancel := h.context()
	defer cancel()
	addr, _, err := quicreuse.FromQuicMultiaddr(h.loopbackQUICAddr(server))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := quic.DialAddr(ctx, addr.String(), clientTLS, &quic.Config{}); err == nil {
		t.Fatal("inbound dial without a common ALPN succeeded")
	}
	h.assertNoEthp2p(server)
}

// A shared connection's libp2p view queues streams the application has not
// accepted without a count of its own: each is an open QUIC stream, so the
// peer's stream limit bounds the queue. More than eight must arrive intact.
func TestInteropLibp2pStreamsQueueUntilAccepted(t *testing.T) {
	const streams = 12
	server := transporttest.NewEndpoint(t)
	listener, err := server.Endpoint.Libp2p().Listen(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	ctx := transporttest.Context(t)
	raw, err := transporttest.DialRaw(t, ctx, server.Endpoint.Addr(), server.Endpoint.PeerID(), &quic.Config{})
	if err != nil {
		t.Fatal(err)
	}
	view, err := listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// A multistream-select header routes each stream to the libp2p view.
	head := append([]byte{19}, "/multistream/1.0.0\n"...)
	opened := make([]*quic.Stream, streams)
	for i := range opened {
		stream, err := raw.OpenStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := stream.Write(append(slices.Clone(head), byte(i))); err != nil {
			t.Fatal(err)
		}
		opened[i] = stream
	}
	// Accept nothing until every stream is classified, so the queue must hold
	// all of them at once.
	deadline := time.Now().Add(5 * time.Second)
	for transport.QueuedLibp2pStreams(view) != streams {
		if time.Now().After(deadline) {
			t.Fatalf("queued libp2p streams = %d, want %d", transport.QueuedLibp2pStreams(view), streams)
		}
		time.Sleep(time.Millisecond)
	}
	for range streams {
		stream, err := view.AcceptStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		got := make([]byte, len(head)+1)
		if _, err := io.ReadFull(stream, got); err != nil || !bytes.Equal(got[:len(head)], head) {
			t.Fatalf("accepted stream head = %q, %v", got, err)
		}
		if _, err := stream.Write(got[len(head):]); err != nil {
			t.Fatal(err)
		}
	}
	// Each reply proves its stream survived queueing on both sides.
	for i, stream := range opened {
		_ = stream.SetReadDeadline(time.Now().Add(5 * time.Second))
		reply := make([]byte, 1)
		if _, err := io.ReadFull(stream, reply); err != nil || reply[0] != byte(i) {
			t.Fatalf("stream %d reply = %v, %v", i, reply, err)
		}
	}
}

// certificate returns a self-signed P-256 certificate valid until validFor from
// now, carrying ext, if any, under the libp2p identity-binding extension ID.
func certificate(t *testing.T, ext func(certKey *ecdsa.PrivateKey) []byte, validFor time.Duration) tls.Certificate {
	t.Helper()
	certKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-2 * time.Hour),
		NotAfter:     time.Now().Add(validFor),
	}
	if ext != nil {
		template.ExtraExtensions = []pkix.Extension{{Id: asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 53594, 1, 1}, Value: ext(certKey)}}
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, certKey.Public(), certKey)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: certKey}
}

// identityBinding returns the identity-binding extension value in which a fresh
// identity key signs signed's PKIX encoding.
func identityBinding(t *testing.T, signed *ecdsa.PublicKey) []byte {
	t.Helper()
	type signedKey struct{ PubKey, Signature []byte }
	key := testKey(t)
	signedPub, err := x509.MarshalPKIXPublicKey(signed)
	if err != nil {
		t.Fatal(err)
	}
	value, err := asn1.Marshal(signedKey{
		PubKey:    key.Public().Marshal(),
		Signature: key.Sign(append([]byte("libp2p-tls-handshake:"), signedPub...)),
	})
	if err != nil {
		t.Fatal(err)
	}
	return value
}

// Certificate verification is the trust boundary for inbound handshakes. A
// dialer whose certificate does not bind a libp2p identity is refused with a
// TLS bad_certificate alert and never reaches a view.
func TestInteropInboundBadCertificateRejected(t *testing.T) {
	validBinding := func(certKey *ecdsa.PrivateKey) []byte { return identityBinding(t, &certKey.PublicKey) }
	for _, test := range []struct {
		name string
		cert func(t *testing.T) tls.Certificate
	}{
		{"no identity extension", func(t *testing.T) tls.Certificate { return certificate(t, nil, time.Hour) }},
		{"unparseable identity extension", func(t *testing.T) tls.Certificate {
			return certificate(t, func(*ecdsa.PrivateKey) []byte { return []byte{0xde, 0xad} }, time.Hour)
		}},
		{"signature over another key", func(t *testing.T) tls.Certificate {
			return certificate(t, func(*ecdsa.PrivateKey) []byte {
				other, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
				if err != nil {
					t.Fatal(err)
				}
				return identityBinding(t, &other.PublicKey)
			}, time.Hour)
		}},
		{"expired certificate", func(t *testing.T) tls.Certificate { return certificate(t, validBinding, -time.Hour) }},
		{"two certificates", func(t *testing.T) tls.Certificate {
			cert := certificate(t, validBinding, time.Hour)
			cert.Certificate = append(cert.Certificate, cert.Certificate[0])
			return cert
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := transporttest.NewEndpoint(t)
			listener, err := server.Endpoint.Libp2p().Listen(nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = listener.Close() })
			ctx := transporttest.Context(t)
			bad := &quic.Transport{Conn: testPacket(t)}
			t.Cleanup(func() { _ = bad.Close() })
			config := &tls.Config{
				MinVersion:         tls.VersionTLS13,
				InsecureSkipVerify: true,
				Certificates:       []tls.Certificate{test.cert(t)},
				NextProtos:         []string{transport.AlpnEthp2p, transport.AlpnLibp2p},
			}
			// TLS 1.3 lets the client finish before the server checks its
			// certificate, so the rejection may arrive as a close after Dial.
			conn, err := bad.Dial(ctx, server.Endpoint.Addr(), config, &quic.Config{})
			if err == nil {
				select {
				case <-conn.Context().Done():
					err = context.Cause(conn.Context())
				case <-ctx.Done():
					t.Fatal("dial with a bad certificate stayed open")
				}
			}
			const badCertificateAlert = 0x100 + 42
			if closed, ok := errors.AsType[*quic.TransportError](err); !ok || !closed.Remote || closed.ErrorCode != badCertificateAlert {
				t.Fatalf("bad certificate dial = %v, want remote bad_certificate alert", err)
			}
			// The listener delivers views in handshake order, so a good dial
			// made afterwards must be the first view it yields.
			good, err := transporttest.DialRaw(t, ctx, server.Endpoint.Addr(), server.Endpoint.PeerID(), &quic.Config{})
			if err != nil {
				t.Fatal(err)
			}
			view, err := listener.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if view.RemoteAddr().String() != good.LocalAddr().String() {
				t.Fatalf("first view from %s, want the good dialer %s", view.RemoteAddr(), good.LocalAddr())
			}
		})
	}
}
