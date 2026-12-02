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
	"io"
	"math/big"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/transport/transporttest"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

func TestCloseCodeFromConnectionClose(t *testing.T) {
	client, server := transporttest.NewEndpoint(t), transporttest.NewEndpoint(t)
	dialed, accepted := transporttest.Connect(t, client, server)
	ctx := connContext(t)
	// Keep both libp2p views open: under asymmetric fate-sharing, closing
	// ethp2p immediately closes the physical connection and both libp2p views.
	var libConns []transport.Libp2pConn
	for _, ep := range []*transporttest.Endpoint{client, server} {
		listener, err := ep.Endpoint.Libp2p().Listen()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = listener.Close() })
		libConn, err := listener.Accept(ctx)
		if err != nil {
			t.Fatal(err)
		}
		libConns = append(libConns, libConn)
	}
	dialed.CloseWithCode(wire.Duplicate)
	select {
	case <-accepted.Context().Done():
	case <-ctx.Done():
		t.Fatalf("acceptor Context did not close: %v", ctx.Err())
	}
	closed, ok := errors.AsType[*transport.ConnClosedError](context.Cause(accepted.Context()))
	if !ok || closed.Code != wire.Duplicate || !closed.Remote {
		t.Fatalf("close cause = %v, want remote %s", context.Cause(accepted.Context()), wire.Duplicate)
	}
	for _, libConn := range libConns {
		select {
		case <-libConn.Context().Done():
		case <-ctx.Done():
			t.Fatal("libp2p view did not close after ethp2p CloseWithCode")
		}
	}
}

func TestUnidirectionalCreditBackpressure(t *testing.T) {
	for _, payload := range [][]byte{{0xaa}, nil} {
		name := "payload"
		if payload == nil {
			name = "fin-only"
		}
		t.Run(name, func(t *testing.T) { testUniCredit(t, payload) })
	}
}

// A full ethp2p queue immediately closes the overflowing ethp2p_0 physical
// connection with wire.Unspecified without queueing anything to libp2p, while
// an unrelated legacy libp2p connection is still accepted promptly.
func TestFullEthp2pQueueDoesNotBlockOtherConnections(t *testing.T) {
	endpoint := transporttest.NewEndpoint(t)
	listener, err := endpoint.Endpoint.Libp2p().Listen()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	ctx := transporttest.Context(t)
	dialEth := func() *quic.Conn {
		raw, err := transporttest.DialRaw(t, ctx, endpoint.Endpoint.Addr(), endpoint.Endpoint.PeerID(), &quic.Config{})
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	// Fill the ethp2p queue, draining libp2p so no filler waits on it.
	for range 16 {
		dialEth()
		if _, err := listener.Accept(ctx); err != nil {
			t.Fatal(err)
		}
	}
	waitPending := time.After(5 * time.Second)
	for transport.PendingEthp2p(endpoint.Endpoint) != 16 {
		select {
		case <-waitPending:
			t.Fatalf("queued views = %d, want 16", transport.PendingEthp2p(endpoint.Endpoint))
		default:
			time.Sleep(time.Millisecond)
		}
	}

	overflow := dialEth()
	select {
	case <-overflow.Context().Done():
	case <-ctx.Done():
		t.Fatal("overflow physical connection remained open")
	}
	appErr, ok := errors.AsType[*quic.ApplicationError](context.Cause(overflow.Context()))
	if !ok || !appErr.Remote || uint64(appErr.ErrorCode) != wire.Unspecified.Wire() {
		t.Fatalf("overflow close cause = %v, want remote wire %d", context.Cause(overflow.Context()), wire.Unspecified.Wire())
	}

	// Dial an unrelated legacy libp2p connection; nothing from overflow was
	// queued to lib, so the legacy connection is the first delivered.
	legacyTLS, err := transport.ClientTLSConfig(testKey(t), endpoint.Endpoint.PeerID(), transport.AlpnLibp2p)
	if err != nil {
		t.Fatal(err)
	}
	legacyRaw := &quic.Transport{Conn: testPacket(t)}
	t.Cleanup(func() { _ = legacyRaw.Close() })
	start := time.Now()
	legacyClient, err := legacyRaw.Dial(ctx, endpoint.Endpoint.Addr(), legacyTLS, &quic.Config{})
	if err != nil {
		t.Fatal(err)
	}
	delivery, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	legacyServer, err := listener.Accept(delivery)
	if err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed >= 500*time.Millisecond {
		t.Fatalf("unrelated connection delayed %s by overload", elapsed)
	}
	if legacyServer.RemoteAddr().String() != legacyClient.LocalAddr().String() {
		t.Fatalf("listener delivered %s, want legacy %s (overflow must not queue to lib)",
			legacyServer.RemoteAddr(), legacyClient.LocalAddr())
	}
	out, err := legacyClient.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := append([]byte{0x13}, "/multistream/1.0.0\n"...)
	if _, err := out.Write(want); err != nil {
		t.Fatal(err)
	}
	in, err := legacyServer.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(want))
	if _, err := io.ReadFull(in, got); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("legacy libp2p read = %x, %v", got, err)
	}
}

func TestRawConnectionClosureKeepsQuicCause(t *testing.T) {
	endpoint := transporttest.NewEndpoint(t)
	ctx := transporttest.Context(t)
	accepted := make(chan *transport.Conn, 1)
	go func() { conn, _ := endpoint.Eth.Accept(ctx); accepted <- conn }()
	raw, err := transporttest.DialRaw(t, ctx, endpoint.Endpoint.Addr(), endpoint.Endpoint.PeerID(), &quic.Config{})
	if err != nil {
		t.Fatal(err)
	}
	server := <-accepted
	if server == nil {
		t.Fatal("server did not accept")
	}
	if err := raw.CloseWithError(99, "raw close"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-server.Context().Done():
	case <-ctx.Done():
		t.Fatal("raw connection closure did not stop view")
	}
	_, err = server.OpenStream(ctx)
	if app, ok := errors.AsType[*quic.ApplicationError](err); !ok || app.ErrorCode != 99 || !app.Remote {
		t.Fatalf("raw connection closure = %v, want quic ApplicationError", err)
	}
	if errors.Is(err, transport.ErrConnClosed) {
		t.Fatalf("raw connection closure mapped to view closure: %v", err)
	}
}

func TestStatelessResetAfterEndpointRestart(t *testing.T) {
	ctx := transporttest.Context(t)
	key := testKey(t)
	packet, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := packet.LocalAddr()
	server, err := transport.NewEndpoint(key, packet, transport.Interop())
	if err != nil {
		t.Fatal(err)
	}
	_ = server.Libp2p()
	_ = server.Ethp2p()
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	client := transporttest.NewEndpoint(t)
	accepted := make(chan *transport.Conn, 1)
	go func() { conn, _ := server.Ethp2p().Accept(ctx); accepted <- conn }()
	conn, err := client.Eth.Dial(ctx, addr, server.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	if <-accepted == nil {
		t.Fatal("server did not accept")
	}
	if err := packet.Close(); err != nil {
		t.Fatal(err)
	}
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	restartedPacket, err := net.ListenPacket("udp4", addr.String())
	if err != nil {
		t.Fatal(err)
	}
	restarted, err := transport.NewEndpoint(key, restartedPacket, transport.Interop())
	if err != nil {
		t.Fatal(err)
	}
	_ = restarted.Libp2p()
	_ = restarted.Ethp2p()
	if err := restarted.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = restarted.Close(); _ = restartedPacket.Close() })
	acceptCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _, _ = restarted.Ethp2p().Accept(acceptCtx) }()
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	closed := false
	for !closed {
		select {
		case <-ticker.C:
			// quic-go answers only packets longer than 42 bytes with a stateless
			// reset, so each tick sends a 128-byte payload.
			if s, err := conn.OpenUniStream(ctx); err == nil {
				_, _ = s.Write(bytes.Repeat([]byte{0x42}, 128))
			}
			select {
			case <-conn.Context().Done():
				closed = true
			default:
			}
		case <-deadline.C:
			t.Fatal("stateless reset did not close the connection within 3s")
		}
	}
	_, err = conn.OpenStream(ctx)
	if _, ok := errors.AsType[*quic.StatelessResetError](err); !ok {
		t.Fatalf("connection ended with %v, want stateless reset", err)
	}
}

// A dialer offering no ALPN the endpoint supports is refused during the
// handshake, so no connection reaches either view.
func TestNoCommonALPN(t *testing.T) {
	server := transporttest.NewEndpoint(t)
	ctx := transporttest.Context(t)
	clientTLS := &tls.Config{MinVersion: tls.VersionTLS13, InsecureSkipVerify: true, NextProtos: []string{"h3"}}
	if _, err := quic.DialAddr(ctx, server.Endpoint.Addr().String(), clientTLS, &quic.Config{}); err == nil {
		t.Fatal("inbound dial without a common ALPN succeeded")
	}
	if got := transport.PendingEthp2p(server.Endpoint); got != 0 {
		t.Fatalf("unexpected %d queued ethp2p connections", got)
	}
}

// A shared connection's libp2p view queues streams the application has not
// accepted without a count of its own: each is an open QUIC stream, so the
// peer's stream limit bounds the queue. More than eight must arrive intact.
func TestLibp2pStreamsQueueUntilAccepted(t *testing.T) {
	const streams = 12
	server := transporttest.NewEndpoint(t)
	listener, err := server.Endpoint.Libp2p().Listen()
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

// Certificate verification is the trust boundary for inbound handshakes. A
// dialer whose certificate does not bind a libp2p identity is refused with a
// TLS bad_certificate alert and never reaches a view.
func TestInboundBadCertificateRejected(t *testing.T) {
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
			listener, err := server.Endpoint.Libp2p().Listen()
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

func connContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func testUniCredit(t *testing.T, want []byte) {
	client := transporttest.NewEndpoint(t)
	key, err := identity.GenPrivKey()
	if err != nil {
		t.Fatal(err)
	}
	packet, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer packet.Close()
	// Transport opens no stream of its own, so all four credits are the
	// peer's.
	endpoint, err := transport.NewEndpoint(key, packet, transport.ConfigWithIncomingUniStreams(4))
	if err != nil {
		t.Fatal(err)
	}
	defer endpoint.Close()
	_ = endpoint.Libp2p()
	_ = endpoint.Ethp2p()
	if err := endpoint.Start(); err != nil {
		t.Fatal(err)
	}
	server := &transporttest.Endpoint{Endpoint: endpoint, Eth: endpoint.Ethp2p(), Packet: packet, Key: key}
	outConn, inConn := transporttest.Connect(t, client, server)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for range 4 {
		out, err := outConn.OpenUniStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := out.Write(want); err != nil {
			t.Fatal(err)
		}
		if err := out.Close(); err != nil {
			t.Fatal(err)
		}
	}
	short, stop := context.WithTimeout(ctx, 50*time.Millisecond)
	defer stop()
	if _, err := outConn.OpenUniStream(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("open without credit = %v", err)
	}
	readOne := func() {
		t.Helper()
		in, err := transporttest.NextRawUniStream(ctx, inConn)
		if err != nil {
			t.Fatal(err)
		}
		if len(want) == 0 {
			var one [1]byte
			n, err := in.Read(one[:])
			if n != 0 || err != io.EOF {
				t.Fatalf("first Read = %d, %v", n, err)
			}
			return
		}
		payload, err := io.ReadAll(in)
		if err != nil || !bytes.Equal(payload, want) {
			t.Fatalf("queued stream = %x, %v", payload, err)
		}
	}
	readOne()
	out, err := outConn.OpenUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_ = out.Close()
	for range 3 {
		readOne()
	}
}

func testPacket(t *testing.T) net.PacketConn {
	t.Helper()
	p, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

func testKey(t *testing.T) *identity.PrivKey {
	t.Helper()
	k, err := identity.GenPrivKey()
	if err != nil {
		t.Fatal(err)
	}
	return k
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
