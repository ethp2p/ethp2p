package ethp2p

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/transport/transporttest"
	"github.com/ethp2p/ethp2p/wire"
)

func TestServeConcurrentSlowHelloDoesNotBlock(t *testing.T) {
	serverEp := transporttest.NewEndpoint(t)
	s := newTestStack(t, serverEp)
	reg := registerTestProtocol(t, s, 1)
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}

	serveCtx, cancelServe := context.WithCancel(t.Context())
	defer cancelServe()
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- Serve(serveCtx, s, nil)
	}()

	// Slow peer connects over QUIC and intentionally never sends HELLO.
	slowEp := transporttest.NewEndpoint(t)
	slowRaw, err := transporttest.DialRaw(t, t.Context(), serverEp.Endpoint.Addr(), serverEp.Endpoint.PeerID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = slowRaw.CloseWithError(0, "done") }()
	_ = slowEp

	// Fast peer must still be accepted and admitted immediately.
	fastEp := transporttest.NewEndpoint(t)
	fast := newTestStack(t, fastEp)
	registerTestProtocol(t, fast, 1)
	startTestStack(t, fast)

	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	if err := fast.Dial(ctx, serverEp.Record(t, 1)); err != nil {
		t.Fatalf("fast peer blocked by slow peer: %v", err)
	}
	if p := awaitPeer(t, reg); p.ID() != fastEp.Endpoint.PeerID() {
		t.Fatalf("accepted peer = %s, want %s", p.ID(), fastEp.Endpoint.PeerID())
	}

	// Cancelling serveCtx stops Serve and joins the in-flight slow handshake.
	cancelServe()
	select {
	case err := <-serveErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Serve = %v, want context.Canceled", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("Serve did not exit on context cancellation")
	}
}

func TestServeAdmitRejectsWithoutDisturbingExisting(t *testing.T) {
	serverEp := transporttest.NewEndpoint(t)
	goodEp := transporttest.NewEndpoint(t)
	badEp := transporttest.NewEndpoint(t)
	keepLibp2p(t, badEp)

	server := newTestStack(t, serverEp)
	good := newTestStack(t, goodEp)
	bad := newTestStack(t, badEp)

	serverReg := registerTestProtocol(t, server, 1)
	registerTestProtocol(t, good, 1)
	badReg := registerTestProtocol(t, bad, 1)

	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	startTestStack(t, good)
	startTestStack(t, bad)

	readyToReject := make(chan struct{})
	serveCtx, cancelServe := context.WithCancel(t.Context())
	defer cancelServe()
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- Serve(serveCtx, server, func(p *PendingConn) wire.Code {
			if p.PeerID() == badEp.Endpoint.PeerID() {
				<-readyToReject
				return wire.Refused
			}
			return wire.Unspecified
		})
	}()

	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	if err := good.Dial(ctx, serverEp.Record(t, 1)); err != nil {
		t.Fatal(err)
	}
	goodPeer := awaitPeer(t, serverReg)

	if err := bad.Dial(ctx, serverEp.Record(t, 1)); err != nil {
		t.Fatalf("bad Dial: %v", err)
	}
	badPeerOnBad := awaitPeer(t, badReg)
	close(readyToReject)
	awaitPeerDown(t, badPeerOnBad, wire.Refused)

	assertNoPeer(t, serverReg)
	select {
	case <-goodPeer.Context().Done():
		t.Fatal("existing peer closed by rejected connection")
	default:
	}

	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-serveDone:
		if !errors.Is(err, ErrStackClosed) {
			t.Fatalf("Serve after Close = %v, want ErrStackClosed", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("Serve did not exit on Stack.Close")
	}
}

func TestSelfGeneratedENRAndWildcardBind(t *testing.T) {
	// PrivKey identity mismatch rejected in NewStack.
	ep := transporttest.NewEndpoint(t)
	otherKey, err := identity.GenPrivKey()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewStack(ep.Eth, Config{PrivKey: otherKey}); err == nil {
		t.Fatal("mismatched PrivKey accepted")
	}

	// Loopback bind auto-signs ENR with IP + QUIC port and delivers it in HELLO.
	server, err := NewStack(ep.Eth, Config{PrivKey: ep.Key})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	registerTestProtocol(t, server, 1)
	if server.Record() != nil {
		t.Fatal("Record non-nil before Start")
	}
	startTestStack(t, server)

	rec := server.Record()
	if rec == nil || rec.PeerID() != ep.Endpoint.PeerID() {
		t.Fatalf("Record = %v, want peer %s", rec, ep.Endpoint.PeerID())
	}
	if len(rec.QUIC()) != 1 || rec.QUIC()[0].String() != ep.Endpoint.Addr().String() {
		t.Fatalf("Record QUIC = %v, want [%s]", rec.QUIC(), ep.Endpoint.Addr())
	}

	clientEp := transporttest.NewEndpoint(t)
	client, err := NewStack(clientEp.Eth, Config{PrivKey: clientEp.Key})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	clientReg := registerTestProtocol(t, client, 1)
	startTestStack(t, client)

	if err := client.Dial(t.Context(), rec); err != nil {
		t.Fatal(err)
	}
	cp := awaitPeer(t, clientReg)
	if cp.Record() == nil || cp.Record().PeerID() != ep.Endpoint.PeerID() {
		t.Fatalf("dialed peer record = %v", cp.Record())
	}

	// Wildcard 0.0.0.0:0 bind must still Start cleanly with PrivKey (skip unspecified IP).
	pkt, err := net.ListenPacket("udp4", "0.0.0.0:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pkt.Close() })
	wildKey, err := identity.GenPrivKey()
	if err != nil {
		t.Fatal(err)
	}
	wildEp, err := transport.NewEndpoint(wildKey, pkt, transport.Config{})
	if err != nil {
		t.Fatal(err)
	}
	ethTr := wildEp.Ethp2p()
	if err := wildEp.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = wildEp.Close() })
	wildStack, err := NewStack(ethTr, Config{PrivKey: wildKey})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = wildStack.Close() })
	if err := wildStack.Start(); err != nil {
		t.Fatalf("wildcard Start failed: %v", err)
	}
	if wildStack.Record() == nil || wildStack.Record().PeerID() != wildEp.PeerID() {
		t.Fatalf("wildcard Record = %v", wildStack.Record())
	}
}

func TestStatsTotalsPreserveClosedTraffic(t *testing.T) {
	a, b := transporttest.NewEndpoint(t), transporttest.NewEndpoint(t)
	left, err := NewStack(a.Eth, Config{PrivKey: a.Key})
	if err != nil {
		t.Fatal(err)
	}
	right, err := NewStack(b.Eth, Config{PrivKey: b.Key})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = left.Close(); _ = right.Close() })

	lReg := registerTestProtocol(t, left, 1)
	rReg := registerTestProtocol(t, right, 1)
	startTestStack(t, left)
	startTestStack(t, right)

	if err := left.Dial(t.Context(), right.Record()); err != nil {
		t.Fatal(err)
	}
	lp := awaitPeer(t, lReg)
	rp := awaitPeer(t, rReg)

	out, err := lp.OpenUniStream(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := out.Write([]byte("cumulative traffic check")); err != nil {
		t.Fatal(err)
	}
	if err := out.Close(); err != nil {
		t.Fatal(err)
	}
	in := awaitUniStream(t, rp)
	CancelRead(in, wire.Unspecified)

	activeStats := left.Stats()
	if len(activeStats.Connections) != 1 {
		t.Fatalf("active conns = %d, want 1", len(activeStats.Connections))
	}
	activeSent, activeRecv := activeStats.Totals()
	if activeSent == 0 || activeRecv == 0 {
		t.Fatalf("active totals = (%d, %d), want non-zero", activeSent, activeRecv)
	}

	if err := left.Disconnect(b.Endpoint.PeerID()); err != nil {
		t.Fatal(err)
	}
	closedStats := left.Stats()
	if len(closedStats.Connections) != 0 {
		t.Fatalf("active conns after disconnect = %d, want 0", len(closedStats.Connections))
	}
	closedSent, closedRecv := closedStats.Totals()
	if closedSent < activeSent || closedRecv < activeRecv {
		t.Fatalf("totals after close = (%d, %d), dropped below active (%d, %d)", closedSent, closedRecv, activeSent, activeRecv)
	}
}
