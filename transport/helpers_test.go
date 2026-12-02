package transport

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/internal/queue"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

func newLegacyLibp2pServer(t *testing.T) (identity.PeerID, net.Addr, *quic.Listener) {
	t.Helper()
	hs, err := newHandshaker(testKey(t))
	if err != nil {
		t.Fatal(err)
	}
	tlsConf := hs.config.Clone()
	tlsConf.NextProtos = []string{AlpnLibp2p}
	pc := testPacketConn(t)
	tr := &quic.Transport{Conn: pc}
	t.Cleanup(func() { _ = tr.Close() })
	ln, err := tr.Listen(tlsConf, &quic.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	return hs.peerID, pc.LocalAddr(), ln
}

type viewPair struct {
	clientEth, serverEth *Conn
	clientLib, serverLib Libp2pConn
}

func assertSharedALPN(t *testing.T, conn Libp2pConn) {
	t.Helper()
	shared, ok := conn.(*libp2pConn)
	if !ok {
		t.Fatalf("connection type = %T, want *libp2pConn", conn)
	}
	if got := shared.conn.ConnectionState().TLS.NegotiatedProtocol; got != AlpnEthp2p {
		t.Fatalf("raw ALPN = %q, want %q", got, AlpnEthp2p)
	}
	if got := conn.ConnectionState().TLS.NegotiatedProtocol; got != AlpnEthp2p {
		t.Fatalf("ConnectionState ALPN = %q, want %q", got, AlpnEthp2p)
	}
}

func assertRawALPN(t *testing.T, conn Libp2pConn, want string) {
	t.Helper()
	raw, ok := conn.(*quic.Conn)
	if !ok {
		t.Fatalf("connection type = %T, want *quic.Conn", conn)
	}
	if got := raw.ConnectionState().TLS.NegotiatedProtocol; got != want {
		t.Fatalf("raw ALPN = %q, want %q", got, want)
	}
}

// assertPeer checks the identity reported for the remote endpoint. The local
// identity belongs to the endpoint rather than the connection, and the remote
// peer ID is derived from the authenticated certificate, so there is no
// separate public-key assertion left to make here.
func assertPeer(t *testing.T, conn *Conn, remote identity.PeerID) {
	t.Helper()
	if got := conn.RemotePeerID(); got != remote {
		t.Fatalf("remote peer ID = %x, want %x", got, remote)
	}
}

// nextStream pulls the next incoming bidirectional ethp2p stream, waiting up to
// 10 seconds. It fails tb on timeout or when the view closes.
func nextStream(tb testing.TB, c *Conn) *quic.Stream {
	tb.Helper()
	ctx, cancel := context.WithTimeout(tb.Context(), 10*time.Second)
	defer cancel()
	s, err := c.AcceptStream(ctx)
	if err != nil {
		tb.Fatal(err)
	}
	return s
}

// nextUniStream pulls the next incoming unidirectional ethp2p stream, waiting up
// to 10 seconds. It fails tb on timeout or when the view closes.
func nextUniStream(tb testing.TB, c *Conn) *quic.ReceiveStream {
	tb.Helper()
	ctx, cancel := context.WithTimeout(tb.Context(), 10*time.Second)
	defer cancel()
	s, err := c.AcceptUniStream(ctx)
	if err != nil {
		tb.Fatal(err)
	}
	return s
}

// openStream opens a bidirectional stream and writes sel's stream header, as
// the stack does.
func openStream(t *testing.T, ctx context.Context, c *Conn, sel wire.Protocol) *quic.Stream {
	t.Helper()
	s, err := c.OpenStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := wire.WriteHeader(s, sel); err != nil {
		t.Fatal(err)
	}
	return s
}

// nextSelected pulls the next incoming bidirectional ethp2p stream and reads
// its stream header, as the stack does.
func nextSelected(tb testing.TB, c *Conn) (*quic.Stream, wire.Protocol) {
	tb.Helper()
	s := nextStream(tb, c)
	sel, err := wire.ReadHeader(s)
	if err != nil {
		tb.Fatal(err)
	}
	return s, sel
}

func newEndpoint(t *testing.T) (*Endpoint, *Libp2pTransport, *Ethp2pTransport, *net.UDPConn) {
	t.Helper()
	return newEndpointWith(t, Interop())
}

// newEndpointWith builds a dual-view endpoint with an explicit connection config.
func newEndpointWith(t *testing.T, config Config) (*Endpoint, *Libp2pTransport, *Ethp2pTransport, *net.UDPConn) {
	t.Helper()
	return newEndpointWithKey(t, testKey(t), config)
}

func newEndpointWithKey(t *testing.T, key *identity.PrivKey, config Config) (*Endpoint, *Libp2pTransport, *Ethp2pTransport, *net.UDPConn) {
	t.Helper()
	packetConn := testPacketConn(t)
	endpoint, err := NewEndpoint(key, packetConn, config)
	if err != nil {
		t.Fatal(err)
	}
	libp2p, ethp2p := endpoint.Libp2p(), endpoint.Ethp2p()
	if err := endpoint.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = endpoint.Close() })
	return endpoint, libp2p, ethp2p, packetConn
}

// newPureEndpoint builds an ethp2p-only endpoint without wiring Libp2p.
func newPureEndpoint(t *testing.T, config Config) (*Endpoint, *Ethp2pTransport, *net.UDPConn) {
	t.Helper()
	packetConn := testPacketConn(t)
	endpoint, err := NewEndpoint(testKey(t), packetConn, config)
	if err != nil {
		t.Fatal(err)
	}
	ethp2p := endpoint.Ethp2p()
	if err := endpoint.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = endpoint.Close() })
	return endpoint, ethp2p, packetConn
}

func listen(t *testing.T, libp2p *Libp2pTransport) Libp2pListener {
	t.Helper()
	listener, err := libp2p.Listen()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	return listener
}

func testKey(t *testing.T) *identity.PrivKey {
	t.Helper()
	key, err := identity.GenPrivKey()
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func testPacketConn(t *testing.T) *net.UDPConn {
	t.Helper()
	packetConn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = packetConn.Close() })
	return packetConn
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func waitQueued[T any](t *testing.T, q *queue.Queue[T], n int) {
	t.Helper()
	deadline := time.After(time.Second)
	for {
		count := q.Len()
		if count == n {
			return
		}
		select {
		case <-deadline:
			t.Fatalf("queued = %d, want %d", count, n)
		default:
			time.Sleep(time.Millisecond)
		}
	}
}

func newViewPair(t *testing.T, incomingUni int64) viewPair {
	t.Helper()
	return newViewPairWithConfig(t, ConfigWithIncomingUniStreams(incomingUni))
}

func newViewPairWithConfig(t *testing.T, config Config) viewPair {
	t.Helper()
	ctx := testContext(t)
	_, clientLib, clientEth, _ := newEndpointWith(t, config)
	_, serverLib, serverEth, serverPC := newEndpointWith(t, config)
	clientListener := listen(t, clientLib)
	serverListener := listen(t, serverLib)
	client, err := clientEth.Dial(ctx, serverPC.LocalAddr(), serverEth.endpoint.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	server, err := serverEth.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	clientView, err := clientListener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	serverView, err := serverListener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		client.Close()
		server.Close()
		_ = clientView.CloseWithError(appNoError, "test done")
		_ = serverView.CloseWithError(appNoError, "test done")
	})
	return viewPair{client, server, clientView, serverView}
}

func waitViewError(t *testing.T, result <-chan error) {
	t.Helper()
	select {
	case err := <-result:
		if !errors.Is(err, ErrConnClosed) {
			t.Fatalf("pending view operation = %v, want view closed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("pending view operation did not stop within a second")
	}
}

func waitEthViewError(t *testing.T, result <-chan error, code wire.Code, remote bool) {
	t.Helper()
	select {
	case err := <-result:
		assertEthViewCause(t, err, code, remote)
	case <-time.After(time.Second):
		t.Fatal("pending ethp2p operation did not stop within a second")
	}
}

func assertEthViewCause(t *testing.T, err error, code wire.Code, remote bool) {
	t.Helper()
	closed, ok := errors.AsType[*ConnClosedError](err)
	if !ok || closed.Code != code || closed.Remote != remote || !errors.Is(err, ErrConnClosed) {
		t.Fatalf("view cause = %v, want {%s %t}", err, code, remote)
	}
}

func checkLibp2pRoundTrip(t *testing.T, ctx context.Context, from, to Libp2pConn) {
	t.Helper()
	out, err := from.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := append([]byte{0x13}, "/multistream/1.0.0\n/view-lifetime"...)
	if _, err := out.Write(want); err != nil {
		t.Fatal(err)
	}
	in, err := to.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(want))
	if _, err := io.ReadFull(in, got); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("received %x, %v; want %x", got, err, want)
	}
	if _, err := in.Write(got); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(out, got); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("reply %x, %v; want %x", got, err, want)
	}
}

func checkEthp2pUniRoundTrip(t *testing.T, ctx context.Context, from, to *Conn) {
	t.Helper()
	out, err := from.OpenUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	want := append(wire.AppendHeader(nil, 42), "uni-ping"...)
	if _, err := out.Write(want); err != nil {
		t.Fatal(err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	in, err := to.AcceptUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(in)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("uni received %x, %v; want %x", got, err, want)
	}
}

func checkEthp2pBidiRoundTrip(t *testing.T, ctx context.Context, from, to *Conn, sel wire.Protocol, want []byte) {
	t.Helper()
	out := openStream(t, ctx, from, sel)
	if _, err := out.Write(want); err != nil {
		t.Fatal(err)
	}
	_ = out.Close()
	in, protocol := nextSelected(t, to)
	if protocol != sel {
		t.Fatalf("protocol = %d, want %d", protocol, sel)
	}
	got := make([]byte, len(want))
	if _, err := io.ReadFull(in, got); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("ethp2p received %x, %v; want %x", got, err, want)
	}
	if _, err := in.Write(got); err != nil {
		t.Fatal(err)
	}
	_ = in.Close()
	if _, err := io.ReadFull(out, got); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("ethp2p reply %x, %v; want %x", got, err, want)
	}
}
