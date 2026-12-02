package transport

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/ethp2p/ethp2p/wire"
)

// The libp2p listener is single-use: closing it detaches libp2p for good.
func TestLibp2pListenerIsSingleUse(t *testing.T) {
	ctx := testContext(t)
	_, serverLib, _, _ := newEndpointWithKey(t, testKey(t), Interop())
	listener := listen(t, serverLib)
	if _, err := serverLib.Listen(); !errors.Is(err, errAlreadyListening) {
		t.Fatalf("second Listen error = %v, want %v", err, errAlreadyListening)
	}
	for range 2 {
		if err := listener.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := listener.Accept(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("Accept after Close = %v, want %v", err, ErrClosed)
	}
	if _, err := serverLib.Listen(); !errors.Is(err, errAlreadyListening) {
		t.Fatalf("Listen after detach = %v, want %v", err, errAlreadyListening)
	}
}

func TestLibp2pViewCloseStopsAccept(t *testing.T) {
	ctx := testContext(t)
	pair := newViewPair(t, 32)
	pending := make(chan error, 1)
	go func() { _, err := pair.serverLib.AcceptStream(ctx); pending <- err }()
	if err := pair.serverLib.CloseWithError(appNoError, "test close"); err != nil {
		t.Fatal(err)
	}
	waitViewError(t, pending)
	if pair.serverLib.Context().Err() == nil {
		t.Fatal("libp2p view context is still live")
	}
	if pair.serverEth.conn.Context().Err() != nil {
		t.Fatal("physical connection closed with ethp2p view still live")
	}

	checkEthp2pUniRoundTrip(t, ctx, pair.clientEth, pair.serverEth)
	checkEthp2pBidiRoundTrip(t, ctx, pair.clientEth, pair.serverEth, 1, []byte{1})
}

// libp2pListener.Accept skips any queued view whose ethp2p owner already closed
// the physical connection before libp2p accepted it.
func TestLibp2pListenerSkipsClosedViews(t *testing.T) {
	ctx := testContext(t)
	_, _, clientEth, _ := newEndpoint(t)
	serverEp, serverLib, serverEth, serverPC := newEndpoint(t)
	listener := listen(t, serverLib)

	deadClient, err := clientEth.Dial(ctx, serverPC.LocalAddr(), serverEp.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	deadServer, err := serverEth.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	deadServer.Close()
	deadClient.Close()

	liveClient, err := clientEth.Dial(ctx, serverPC.LocalAddr(), serverEp.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	liveServer, err := serverEth.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer liveClient.Close()
	defer liveServer.Close()

	got, err := listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got.(*libp2pConn).conn != liveServer.conn {
		t.Fatal("listener returned dead view instead of skipping to live view")
	}
}

// Symmetric dual-dial (Lever 4): Libp2pTransport.Dial against a dual endpoint
// upgrades NextProtos to advertise ethp2p_0, queues an Outbound() == true *Conn
// in local ethQ, returns Libp2pConn, and carries concurrent libp2p + ethp2p traffic.
func TestLibp2pDialDualEndpoint(t *testing.T) {
	ctx := testContext(t)
	clientKey := testKey(t)
	clientEp, clientLib, clientEth, _ := newEndpointWithKey(t, clientKey, Interop())
	serverEp, serverLib, serverEth, serverPC := newEndpoint(t)
	serverListener := listen(t, serverLib)

	// Explicitly pass AlpnLibp2p only; Dial upgrades NextProtos to advertise ethp2p_0.
	tlsConf, err := ClientTLSConfig(clientKey, serverEp.PeerID(), AlpnLibp2p)
	if err != nil {
		t.Fatal(err)
	}
	clientLibConn, err := clientLib.Dial(ctx, serverPC.LocalAddr(), tlsConf)
	if err != nil {
		t.Fatal(err)
	}
	clientEthConn, err := clientEth.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	serverEthConn, err := serverEth.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	serverLibConn, err := serverListener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if !clientEthConn.Outbound() || serverEthConn.Outbound() {
		t.Fatalf("outbound flags = (%t, %t), want (true, false)", clientEthConn.Outbound(), serverEthConn.Outbound())
	}
	assertPeer(t, clientEthConn, serverEp.PeerID())
	assertPeer(t, serverEthConn, clientEp.PeerID())
	assertSharedALPN(t, clientLibConn)
	assertSharedALPN(t, serverLibConn)
	if clientLibConn.(*libp2pConn).conn != clientEthConn.conn {
		t.Fatal("libp2p and ethp2p views do not share the same physical QUIC connection")
	}

	var wg sync.WaitGroup
	wg.Go(func() { checkLibp2pRoundTrip(t, ctx, clientLibConn, serverLibConn) })
	wg.Go(func() { checkEthp2pUniRoundTrip(t, ctx, clientEthConn, serverEthConn) })
	wg.Go(func() { checkEthp2pBidiRoundTrip(t, ctx, clientEthConn, serverEthConn, 7, []byte("eth-bidi")) })
	wg.Wait()
}

// When local ethQ is full, Libp2pTransport.Dial immediately closes the physical
// connection with wire.Unspecified and returns ErrConnClosed.
func TestLibp2pDialFullEthp2pQueueClosesPhysicalConn(t *testing.T) {
	ctx := testContext(t)
	clientKey := testKey(t)
	_, clientLib, _, _ := newEndpointWithKey(t, clientKey, Interop())
	serverEp, _, serverEth, serverPC := newEndpoint(t)

	_, _, fillerEth, _ := newEndpoint(t)
	for range maxConnsPendingDelivery {
		if _, err := fillerEth.Dial(ctx, clientLib.Addr(), clientLib.PeerID()); err != nil {
			t.Fatal(err)
		}
	}
	for PendingEthp2p(clientLib.endpoint) != maxConnsPendingDelivery {
		select {
		case <-ctx.Done():
			t.Fatal("client ethQ did not fill")
		default:
		}
	}

	tlsConf, err := ClientTLSConfig(clientKey, serverEp.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	conn, err := clientLib.Dial(ctx, serverPC.LocalAddr(), tlsConf)
	if !errors.Is(err, ErrConnClosed) || conn != nil {
		t.Fatalf("Dial with full ethQ = (%v, %v), want (nil, ErrConnClosed)", conn, err)
	}
	if closed, ok := errors.AsType[*ConnClosedError](err); !ok || closed.Code != wire.Unspecified {
		t.Fatalf("error = %v, want ConnClosedError{Code: Unspecified}", err)
	}

	serverConn, err := serverEth.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-serverConn.Context().Done():
	case <-ctx.Done():
		t.Fatal("server connection did not close after client ethQ overflow")
	}
	assertEthViewCause(t, context.Cause(serverConn.Context()), wire.Unspecified, true)
}

// Libp2pTransport.Dial against a legacy AlpnLibp2p-only peer falls back to raw
// *quic.Conn without queuing anything into local ethQ.
func TestLibp2pDialLegacyPeer(t *testing.T) {
	ctx := testContext(t)
	clientKey := testKey(t)
	clientEp, clientLib, _, _ := newEndpointWithKey(t, clientKey, Interop())
	stockPeer, stockAddr, stockLn := newLegacyLibp2pServer(t)

	tlsConf, err := ClientTLSConfig(clientKey, stockPeer)
	if err != nil {
		t.Fatal(err)
	}
	libConn, err := clientLib.Dial(ctx, stockAddr, tlsConf)
	if err != nil {
		t.Fatal(err)
	}
	assertRawALPN(t, libConn, AlpnLibp2p)
	if got := PendingEthp2p(clientEp); got != 0 {
		t.Fatalf("PendingEthp2p = %d, want 0", got)
	}
	stockConn, err := stockLn.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stockConn.CloseWithError(appNoError, "done") })
	checkLibp2pRoundTrip(t, ctx, libConn, stockConn)
}

func TestLibp2pDialValidationAndMethods(t *testing.T) {
	ctx := testContext(t)
	ep, lib, _, _ := newEndpointWithKey(t, testKey(t), Interop())
	if lib.PeerID() != ep.PeerID() || lib.Addr().String() != ep.Addr().String() {
		t.Fatal("PeerID/Addr mismatch")
	}
	if err := lib.Close(); err != nil {
		t.Fatalf("Close = %v, want nil", err)
	}
	if _, err := lib.Dial(ctx, ep.Addr(), nil); !errors.Is(err, errNilTLSConfig) {
		t.Fatalf("Dial(nil tlsConf) = %v, want %v", err, errNilTLSConfig)
	}
	if _, err := ClientTLSConfig(nil, ""); !errors.Is(err, errNilKey) {
		t.Fatalf("ClientTLSConfig(nil) = %v, want %v", err, errNilKey)
	}

	// VerifyPeerCertificate from caller tlsConf is preserved across NextProtos upgrade.
	_, _, _, serverPC := newEndpoint(t)
	tlsConf, err := ClientTLSConfig(testKey(t), testKey(t).Public().PeerID(), AlpnLibp2p)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lib.Dial(ctx, serverPC.LocalAddr(), tlsConf); err == nil {
		t.Fatal("Dial succeeded despite pinned peer ID mismatch")
	}
}
