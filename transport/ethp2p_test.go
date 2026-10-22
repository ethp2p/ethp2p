package transport

import (
	"errors"
	"testing"

	"github.com/quic-go/quic-go"
)

func TestEthp2pDialFallsBackToLegacyLibp2p(t *testing.T) {
	ctx := testContext(t)
	_, clientLib, clientEth, _ := newEndpoint(t)
	clientListener := listen(t, clientLib, clientEth)
	stockKey := testKey(t)
	stockHandshake, err := newHandshaker(stockKey)
	if err != nil {
		t.Fatal(err)
	}
	stockTLS := stockHandshake.config.Clone()
	stockTLS.NextProtos = []string{AlpnLibp2p}
	stockPC := testPacketConn(t)
	stock := &quic.Transport{Conn: stockPC}
	t.Cleanup(func() { _ = stock.Close() })
	stockListener, err := stock.Listen(stockTLS, &quic.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stockListener.Close() })

	ethp2p, err := clientEth.Dial(ctx, stockPC.LocalAddr(), stockHandshake.peerID)
	if !errors.Is(err, ErrDialLegacyPeer) {
		t.Fatalf("dial error = %v, want %v", err, ErrDialLegacyPeer)
	}
	if ethp2p != nil {
		t.Fatal("ethp2p connection returned after libp2p fallback")
	}
	libp2p, err := clientListener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	assertRawALPN(t, libp2p, AlpnLibp2p)
	stockConn, err := stockListener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stockConn.CloseWithError(appNoError, "test done") })
}

func TestEthp2pDialPublishesBothViews(t *testing.T) {
	ctx := testContext(t)
	_, clientLib, clientEth, _ := newEndpoint(t)
	_, serverLib, serverEth, serverPC := newEndpoint(t)
	listener := listen(t, serverLib, serverEth)

	// The client attaches its lib side so the libp2p view published by the
	// dial is observable alongside the returned ethp2p view.
	clientListener := listen(t, clientLib, clientEth)

	clientEthConn, err := clientEth.Dial(ctx, serverPC.LocalAddr(), serverEth.endpoint.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	serverLibConn, err := listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	clientLibConn, err := clientListener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	serverEthConn, err := serverEth.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}

	assertSharedALPN(t, clientLibConn)
	assertSharedALPN(t, serverLibConn)
	assertPeer(t, clientEthConn, serverEth.endpoint.PeerID())
	assertPeer(t, serverEthConn, clientEth.endpoint.PeerID())
	if c, s := clientEthConn.conn.ConnectionState().SupportsDatagrams, serverEthConn.conn.ConnectionState().SupportsDatagrams; !c.Local || !c.Remote || !s.Local || !s.Remote {
		t.Fatal("shared QUIC configuration did not negotiate datagrams")
	}
}

// Dial requires the identity it was given: a peer presenting another one is
// refused during the handshake and never reaches either side's views.
func TestEthp2pDialPinsPeerID(t *testing.T) {
	ctx := testContext(t)
	_, _, clientEth, _ := newEndpoint(t)
	_, _, serverEth, serverPC := newEndpoint(t)
	conn, err := clientEth.Dial(ctx, serverPC.LocalAddr(), testKey(t).Public().PeerID())
	if err == nil || conn != nil {
		t.Fatalf("dial with the wrong peer ID = (%v, %v), want an error and no view", conn, err)
	}
	if errors.Is(err, ErrDialLegacyPeer) || errors.Is(err, ErrClosed) {
		t.Fatalf("dial error = %v, want a handshake failure", err)
	}
	// Views are delivered in handshake order, so a correct dial from another
	// identity made now must be the first view the server yields.
	_, _, otherEth, _ := newEndpoint(t)
	if _, err := otherEth.Dial(ctx, serverPC.LocalAddr(), serverEth.endpoint.PeerID()); err != nil {
		t.Fatal(err)
	}
	accepted, err := serverEth.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	assertPeer(t, accepted, otherEth.endpoint.PeerID())
}
