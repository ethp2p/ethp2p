package transport

import (
	"errors"
	"testing"

	"github.com/ethp2p/ethp2p/wire"
)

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

// The libp2p listener is single-use: closing it detaches libp2p for good.
func TestLibp2pListenerIsSingleUse(t *testing.T) {
	ctx := testContext(t)
	_, serverLib, serverEth, _ := newEndpoint(t)
	listener := listen(t, serverLib, serverEth)
	if _, err := serverLib.Listen(nil, nil); !errors.Is(err, errAlreadyListening) {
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
	if _, err := serverLib.Listen(nil, nil); !errors.Is(err, errAlreadyListening) {
		t.Fatalf("Listen after detach = %v, want %v", err, errAlreadyListening)
	}
}

// A connection arriving after libp2p detached has its libp2p view released at
// once, so releasing the ethp2p views closes the physical connection.
func TestDialAfterLibp2pDetachClosesWithEthp2pViews(t *testing.T) {
	ctx := testContext(t)
	_, _, clientEth, _ := newEndpoint(t)
	_, serverLib, serverEth, serverPC := newEndpoint(t)
	_ = listen(t, serverLib, serverEth).Close()
	clientConn, err := clientEth.Dial(ctx, serverPC.LocalAddr(), serverEth.endpoint.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	serverEthConn, err := serverEth.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	assertPeer(t, serverEthConn, clientEth.endpoint.PeerID())
	raw := clientConn.conn
	clientConn.Close()
	serverEthConn.Close()
	select {
	case <-raw.Context().Done():
	case <-ctx.Done():
		t.Fatal("physical connection remained open after both ethp2p views closed")
	}
}

// Detaching releases the libp2p views nobody accepted: with the ethp2p views
// then released too, the physical connection closes.
func TestDetachReleasesQueuedLibp2pViews(t *testing.T) {
	ctx := testContext(t)
	_, _, clientEth, _ := newEndpoint(t)
	_, serverLib, serverEth, serverPC := newEndpoint(t)
	listener := listen(t, serverLib, serverEth)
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
	raw := serverEthConn.conn
	clientConn.Close()
	serverEthConn.Close()
	select {
	case <-raw.Context().Done():
	case <-ctx.Done():
		t.Fatal("physical connection remained open: queued libp2p view was not released")
	}
}

func TestShutdownEndsAccept(t *testing.T) {
	ctx := testContext(t)
	serverSt, serverLib, serverEth, _ := newEndpoint(t)
	listener := listen(t, serverLib, serverEth)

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
	if _, err := serverLib.Listen(nil, nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("Listen after Close = %v, want %v", err, ErrClosed)
	}
	if err := serverSt.Close(); err != nil {
		t.Fatalf("second Close = %v, want nil", err)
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
	case <-serverConn.Done():
	case <-ctx.Done():
		t.Fatal("view still live after endpoint shutdown")
	}
	if got := serverConn.CloseCode(); got != wire.Closing {
		t.Fatalf("CloseCode after shutdown = %s, want %s", got, wire.Closing)
	}
}
