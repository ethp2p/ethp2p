package transport

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

func TestZeroConfigDefaultsClassifyTimeout(t *testing.T) {
	ep, err := NewEndpoint(testKey(t), testPacketConn(t), Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ep.Close() }()
	if ep.classifyTimeout != defaultClassifyTimeout {
		t.Fatalf("classifyTimeout = %s, want %s", ep.classifyTimeout, defaultClassifyTimeout)
	}
	if ep.config.StreamClassification() != ClassifyByPrefix {
		t.Fatalf("default StreamClassification = %v, want %v", ep.config.StreamClassification(), ClassifyByPrefix)
	}

	custom := Interop().WithClassifyTimeout(123 * time.Millisecond).WithStreamClassification(ClassifyByDirection)
	ep2, err := NewEndpoint(testKey(t), testPacketConn(t), custom)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ep2.Close() }()
	if ep2.classifyTimeout != 123*time.Millisecond {
		t.Fatalf("custom classifyTimeout = %s, want 123ms", ep2.classifyTimeout)
	}
	if ep2.config.StreamClassification() != ClassifyByDirection {
		t.Fatalf("custom StreamClassification = %v, want %v", ep2.config.StreamClassification(), ClassifyByDirection)
	}
}

// TestEndpointStartErrors pins Start's three refusals: before both views
// are wired, a second Start, and Start after Close.
func TestEndpointStartErrors(t *testing.T) {
	unwired, err := NewEndpoint(testKey(t), testPacketConn(t), Interop())
	if err != nil {
		t.Fatal(err)
	}
	if err := unwired.Start(); !errors.Is(err, errNotWired) {
		t.Fatalf("Start before wired = %v, want %v", err, errNotWired)
	}

	endpoint, _, _, _ := newEndpoint(t)
	if err := endpoint.Start(); !errors.Is(err, errAlreadyStarted) {
		t.Fatalf("second Start = %v, want %v", err, errAlreadyStarted)
	}

	closed, err := NewEndpoint(testKey(t), testPacketConn(t), Interop())
	if err != nil {
		t.Fatal(err)
	}
	_ = closed.Libp2p()
	_ = closed.Ethp2p()
	if err := closed.Close(); err != nil {
		t.Fatal(err)
	}
	if err := closed.Start(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Start after Close = %v, want %v", err, ErrClosed)
	}
}

// Close ends a dial blocked in the handshake: the dial reports ErrClosed
// instead of returning a live view, Close returns, and a dial started after
// Close is refused.
func TestEndpointCloseEndsInflightDial(t *testing.T) {
	tlsConf, err := ClientTLSConfig(testKey(t), "")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		dial func(*Endpoint, context.Context, net.Addr) error
	}{
		{"ethp2p", func(ep *Endpoint, ctx context.Context, addr net.Addr) error {
			conn, err := ep.Ethp2p().Dial(ctx, addr, "")
			if conn != nil {
				return errors.New("unexpected non-nil ethp2p conn")
			}
			return err
		}},
		{"libp2p", func(ep *Endpoint, ctx context.Context, addr net.Addr) error {
			conn, err := ep.Libp2p().Dial(ctx, addr, tlsConf)
			if conn != nil {
				return errors.New("unexpected non-nil libp2p conn")
			}
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			endpoint, _, _, _ := newEndpoint(t)
			// A bound socket that never answers keeps the handshake blocked until Close.
			silent := testPacketConn(t)

			dialDone := make(chan error, 1)
			go func() {
				dialDone <- tc.dial(endpoint, testContext(t), silent.LocalAddr())
			}()
			_ = silent.SetReadDeadline(time.Now().Add(5 * time.Second))
			if _, _, err := silent.ReadFrom(make([]byte, 2048)); err != nil {
				t.Fatalf("dial sent no Initial: %v", err)
			}
			if err := endpoint.Close(); err != nil {
				t.Fatal(err)
			}
			if err := <-dialDone; !errors.Is(err, ErrClosed) {
				t.Fatalf("in-flight dial = %v, want %v", err, ErrClosed)
			}
			if err := tc.dial(endpoint, testContext(t), silent.LocalAddr()); !errors.Is(err, ErrClosed) {
				t.Fatalf("dial after Close = %v, want ErrClosed", err)
			}
		})
	}
}

func TestShutdownEndsAccept(t *testing.T) {
	ctx := testContext(t)
	serverSt, serverLib, serverEth, _ := newEndpoint(t)
	listener := listen(t, serverLib)

	accepted := make(chan error, 1)
	go func() {
		_, err := serverEth.Accept(ctx)
		accepted <- err
	}()
	if err := serverSt.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-accepted; !errors.Is(err, ErrClosed) {
		t.Fatalf("eth Accept after Close = %v, want %v", err, ErrClosed)
	}
	if _, err := listener.Accept(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("lib Accept after Close = %v, want %v", err, ErrClosed)
	}
	if _, err := serverLib.Listen(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Listen after Close = %v, want %v", err, ErrClosed)
	}
	if err := serverSt.Close(); err != nil {
		t.Fatalf("second Close = %v, want nil", err)
	}
}

// Endpoint shutdown closes live views with Closing, on the side that shut down.
func TestEndpointShutdownClosesViewsWithClosing(t *testing.T) {
	ctx := testContext(t)
	_, _, clientEth, _ := newEndpoint(t)
	serverEndpoint, _, serverEth, serverPC := newEndpoint(t)
	if _, err := clientEth.Dial(ctx, serverPC.LocalAddr(), serverEth.endpoint.PeerID()); err != nil {
		t.Fatal(err)
	}
	serverConn, err := serverEth.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := serverEndpoint.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-serverConn.Context().Done():
	case <-ctx.Done():
		t.Fatal("view still live after endpoint shutdown")
	}
	assertEthViewCause(t, context.Cause(serverConn.Context()), wire.Closing, false)
}

func TestPureEthp2pEndpoint(t *testing.T) {
	ctx := testContext(t)
	clientEp, clientEth, _ := newPureEndpoint(t, Interop())
	serverEp, serverEth, serverPC := newPureEndpoint(t, Interop())

	// Calling Libp2p() after a pure-ethp2p Start must panic.
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected panic calling Libp2p after pure-ethp2p Start")
			}
		}()
		_ = serverEp.Libp2p()
	}()

	// Legacy libp2p-only dialer is rejected cleanly by pure-ethp2p ALPN.
	stockTLS, err := ClientTLSConfig(testKey(t), serverEp.PeerID(), AlpnLibp2p)
	if err != nil {
		t.Fatal(err)
	}
	stockRaw := &quic.Transport{Conn: testPacketConn(t)}
	t.Cleanup(func() { _ = stockRaw.Close() })
	if _, err := stockRaw.Dial(ctx, serverPC.LocalAddr(), stockTLS, Interop().quicConfig()); err == nil {
		t.Fatal("legacy libp2p-only dial succeeded against pure-ethp2p endpoint")
	}

	// Pure-ethp2p dialer exchanges uni and bidi streams directly without dispatchers.
	dialed, err := clientEth.Dial(ctx, serverPC.LocalAddr(), serverEp.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	accepted, err := serverEth.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	assertPeer(t, dialed, serverEp.PeerID())
	assertPeer(t, accepted, clientEp.PeerID())
	if !dialed.BidiEnabled() || dialed.PreclassifiedBidi() || dialed.PendingBidiReads() != 0 {
		t.Fatalf("unexpected pure mode flags: BidiEnabled=%t PreclassifiedBidi=%t PendingBidiReads=%d",
			dialed.BidiEnabled(), dialed.PreclassifiedBidi(), dialed.PendingBidiReads())
	}

	uniOut, err := dialed.OpenUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := uniOut.Write([]byte("uni-pure")); err != nil {
		t.Fatal(err)
	}
	_ = uniOut.Close()
	uniIn, err := accepted.AcceptUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var uniBuf [8]byte
	if _, err := io.ReadFull(uniIn, uniBuf[:]); err != nil || string(uniBuf[:]) != "uni-pure" {
		t.Fatalf("uni = %q, %v", uniBuf[:], err)
	}

	biOut, err := dialed.OpenStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := biOut.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	biIn, err := accepted.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var biBuf [4]byte
	if _, err := io.ReadFull(biIn, biBuf[:]); err != nil || string(biBuf[:]) != "ping" {
		t.Fatalf("bi = %q, %v", biBuf[:], err)
	}
	if _, err := biIn.Write([]byte("pong")); err != nil {
		t.Fatal(err)
	}
	_ = biIn.Close()
	if _, err := io.ReadFull(biOut, biBuf[:]); err != nil || string(biBuf[:]) != "pong" {
		t.Fatalf("bi reply = %q, %v", biBuf[:], err)
	}
	_ = biOut.Close()

	dialed.Close()
	select {
	case <-accepted.Context().Done():
	case <-ctx.Done():
		t.Fatal("closing pure-ethp2p view did not close physical connection")
	}
	assertEthViewCause(t, context.Cause(accepted.Context()), wire.Closing, true)
}

// With no libp2p listener draining libQ, the 17th connection finds it full and
// loses only its libp2p view: both ethp2p views stay live, and releasing either
// closes the physical connection.
func TestFullLibp2pQueueKeepsDialedEthp2pView(t *testing.T) {
	ctx := testContext(t)
	_, _, client, _ := newEndpoint(t)
	_, _, server, serverPC := newEndpoint(t)
	live := make([]*Conn, 0, maxConnsPendingDelivery)
	for range maxConnsPendingDelivery {
		c, err := client.Dial(ctx, serverPC.LocalAddr(), server.endpoint.PeerID())
		if err != nil {
			t.Fatal(err)
		}
		serverConn, err := server.Accept(ctx)
		if err != nil {
			t.Fatal(err)
		}
		live = append(live, c, serverConn)
	}
	t.Cleanup(func() {
		for _, c := range live {
			c.Close()
		}
	})
	conn, err := client.Dial(ctx, serverPC.LocalAddr(), server.endpoint.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	serverConn, err := server.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// The libp2p release is local only; neither ethp2p view may be closed by it.
	for _, c := range []*Conn{conn, serverConn} {
		select {
		case <-c.Context().Done():
			t.Fatalf("ethp2p view closed by the libp2p queue overflow: %v", context.Cause(c.Context()))
		default:
		}
	}
	out := openStream(t, ctx, conn, 1)
	defer out.CancelWrite(0)
	if _, protocol := nextSelected(t, serverConn); protocol != 1 {
		t.Fatalf("protocol = %d, want 1", protocol)
	}
	serverConn.Close()
	select {
	case <-conn.conn.Context().Done():
	case <-ctx.Done():
		t.Fatal("physical connection remained open after ethp2p close")
	}
}

// A connection arriving after libp2p detached has its libp2p view released at
// once while ethp2p continues normally; releasing ethp2p closes the physical connection.
func TestDialAfterLibp2pDetachClosesWithEthp2pViews(t *testing.T) {
	ctx := testContext(t)
	_, _, clientEth, _ := newEndpoint(t)
	_, serverLib, serverEth, serverPC := newEndpoint(t)
	_ = listen(t, serverLib).Close()
	clientConn, err := clientEth.Dial(ctx, serverPC.LocalAddr(), serverEth.endpoint.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	serverEthConn, err := serverEth.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	assertPeer(t, serverEthConn, clientEth.endpoint.PeerID())
	checkEthp2pUniRoundTrip(t, ctx, clientConn, serverEthConn)
	raw := clientConn.conn
	clientConn.Close()
	select {
	case <-raw.Context().Done():
	case <-ctx.Done():
		t.Fatal("physical connection remained open after ethp2p view closed")
	}
}

// Detaching releases the libp2p views nobody accepted without closing ethp2p.
func TestDetachReleasesQueuedLibp2pViews(t *testing.T) {
	ctx := testContext(t)
	_, _, clientEth, _ := newEndpoint(t)
	_, serverLib, serverEth, serverPC := newEndpoint(t)
	listener := listen(t, serverLib)
	clientConn, err := clientEth.Dial(ctx, serverPC.LocalAddr(), serverEth.endpoint.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	serverEthConn, err := serverEth.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// The server's libp2p view waits unaccepted in the listener's queue.
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	checkEthp2pUniRoundTrip(t, ctx, clientConn, serverEthConn)
	raw := serverEthConn.conn
	serverEthConn.Close()
	select {
	case <-raw.Context().Done():
	case <-ctx.Done():
		t.Fatal("physical connection remained open after ethp2p close")
	}
}
