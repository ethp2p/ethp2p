package ethp2p

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p/control"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/transport/transporttest"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/libp2p/go-libp2p/p2p/transport/quicreuse"
)

// Test protocols; the raw endpoint in testPair.connect announces all three.
const (
	protocolAlpha  wire.Protocol = 3
	protocolCommon wire.Protocol = 7
	protocolGamma  wire.Protocol = 11
	testProtocol   wire.Protocol = 1
	testTimeout                  = 10 * time.Second
)

type testPair struct {
	client, server *transporttest.Endpoint
	// raw and clientConn are set when connect runs without a client stack.
	raw                  *transporttest.RawPeer
	clientConn           *transport.Conn
	clientLib, serverLib quicreuse.QUICConn
}

func newTestPair(t *testing.T) *testPair {
	return &testPair{client: transporttest.NewEndpoint(t), server: transporttest.NewEndpoint(t)}
}

// pendingHelloTimeout and pendingHeaderTimeout are consumed by the next
// newTestStack call; shortenHelloTimeout and shortenClassifyTimeout set
// them. Tests here run sequentially, so a consumed-once hand-off is safe.
var pendingHelloTimeout, pendingHeaderTimeout time.Duration

func newTestStack(t *testing.T, endpoint *transporttest.Endpoint) *Stack {
	t.Helper()
	cfg := Config{HelloTimeout: pendingHelloTimeout, HeaderTimeout: pendingHeaderTimeout}
	pendingHelloTimeout, pendingHeaderTimeout = 0, 0
	s, err := NewStack(endpoint.Eth, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func startTestStack(t *testing.T, s *Stack) {
	t.Helper()
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			pending, err := s.Accept(ctx)
			if err != nil {
				return
			}
			go func() { _ = pending.Admit() }()
		}
	}()
	t.Cleanup(func() {
		cancel()
		_ = s.Close()
		<-done
	})
}

func waitFor(t *testing.T, ready func() bool) {
	t.Helper()
	end := time.Now().Add(testTimeout)
	for time.Now().Before(end) {
		if ready() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("condition did not become true")
}

func (p *testPair) connect(t *testing.T, client, server *Stack) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	// Retain libp2p to exercise GoAway while the physical connection stays open.
	cl, err := p.client.Endpoint.Libp2p().Listen(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	sl, err := p.server.Endpoint.Libp2p().Listen(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	startTestStack(t, server)
	if client == nil {
		// A raw client speaks control by hand and announces every test protocol.
		raw, err := transporttest.DialHello(ctx, p.client, p.server, transporttest.Hello{Protocols: []wire.Protocol{protocolAlpha, protocolCommon, protocolGamma}})
		if err != nil {
			t.Fatal(err)
		}
		p.raw, p.clientConn = raw, raw.Conn
	} else {
		startTestStack(t, client)
		if err := client.Dial(ctx, p.server.Record(t, 1)); err != nil {
			t.Fatal(err)
		}
	}
	// The stack owns its connection; wait for admission instead of reaching in.
	waitFor(t, func() bool { return len(server.Connections()) == 1 })
	p.clientLib, err = cl.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	p.serverLib, err = sl.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
}

func disconnectTest(t *testing.T, s *Stack, id identity.PeerID) {
	t.Helper()
	if err := s.Disconnect(id); err != nil {
		t.Fatal(err)
	}
}

func registerTestProtocol(t *testing.T, s *Stack, id wire.Protocol) *Registration {
	t.Helper()
	reg, err := s.Register(id)
	if err != nil {
		t.Fatal(err)
	}
	return reg
}

func awaitPeer(t *testing.T, r *Registration) *Peer {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	peer, err := r.AcceptPeer(ctx)
	if err != nil {
		t.Fatalf("AcceptPeer: %v", err)
	}
	return peer
}

func awaitUniStream(t *testing.T, p *Peer) ReceiveStream {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	s, err := p.AcceptUniStream(ctx)
	if err != nil {
		t.Fatalf("AcceptUniStream: %v", err)
	}
	return s
}

func awaitBidiStream(t *testing.T, p *Peer) Stream {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	s, err := p.AcceptStream(ctx)
	if err != nil {
		t.Fatalf("AcceptStream: %v", err)
	}
	return s
}

func awaitPeerDown(t *testing.T, p *Peer, want wire.Code) {
	t.Helper()
	select {
	case <-p.Context().Done():
	case <-time.After(testTimeout):
		t.Fatalf("peer %s did not close", p.ID())
	}
	closed, ok := errors.AsType[*transport.ConnClosedError](context.Cause(p.Context()))
	if !ok || closed.Code != want {
		t.Fatalf("peer close cause = %v, want %s", context.Cause(p.Context()), want)
	}
}

func assertNoPeer(t *testing.T, r *Registration) {
	t.Helper()
	if r.peers.Len() != 0 {
		t.Fatalf("unexpected %d queued peers", r.peers.Len())
	}
}

func writeProtocolPayload(t *testing.T, conn *transport.Conn, protocol wire.Protocol, payload []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	stream, err := transporttest.OpenUniStream(ctx, conn, protocol)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestStackRegistrationAndLifecycle(t *testing.T) {
	p := newTestPair(t)
	if _, err := NewStack(nil, Config{}); err == nil {
		t.Fatal("nil transport accepted")
	}
	if _, err := NewStack(p.client.Eth, Config{ENR: p.server.Record(t, 1)}); err == nil {
		t.Fatal("wrong local identity accepted")
	}
	s := newTestStack(t, p.server)
	for _, id := range []wire.Protocol{control.ControlProtocol, wire.ReservedProtocol} {
		if _, err := s.Register(id); err == nil {
			t.Fatalf("invalid registration accepted: protocol %d", id)
		}
	}
	// Failed registrations leave the stack unchanged: the same protocol
	// registers cleanly afterwards.
	protocol := registerTestProtocol(t, s, protocolAlpha)
	if _, err := s.Register(protocolAlpha); err == nil {
		t.Fatal("collision accepted")
	}
	registerTestProtocol(t, s, protocolGamma)
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	if err := s.Start(); err == nil {
		t.Fatal("second Start succeeded")
	}
	if _, err := s.Register(5); err == nil {
		t.Fatal("late Register succeeded")
	}
	_ = protocol
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Start(); !errors.Is(err, ErrStackClosed) {
		t.Fatalf("Start = %v", err)
	}
	if err := s.Dial(t.Context(), p.client.Record(t, 1)); !errors.Is(err, ErrStackClosed) {
		t.Fatalf("Dial = %v", err)
	}
	if _, err := protocol.AcceptPeer(t.Context()); !errors.Is(err, ErrStackClosed) {
		t.Fatalf("AcceptPeer after Close = %v, want ErrStackClosed", err)
	}
}

func TestPeerStreamsAndProtocolIntersection(t *testing.T) {
	pair := newTestPair(t)
	client, server := newTestStack(t, pair.client), newTestStack(t, pair.server)
	// The server shares only alpha; the client's gamma protocol is never shared.
	cAlpha := registerTestProtocol(t, client, protocolAlpha)
	cGamma := registerTestProtocol(t, client, protocolGamma)
	sAlpha := registerTestProtocol(t, server, protocolAlpha)
	pair.connect(t, client, server)
	cp, sp := awaitPeer(t, cAlpha), awaitPeer(t, sAlpha)
	if cp.ID() != pair.server.Endpoint.PeerID() || sp.ID() != pair.client.Endpoint.PeerID() {
		t.Fatal("wrong identity")
	}
	// The dialing side holds the record it dialed; the accepting side has
	// neither a HELLO record nor a dial record.
	if r := cp.Record(); r == nil || r.PeerID() != pair.server.Endpoint.PeerID() {
		t.Fatalf("dialed peer record = %v", r)
	}
	if sp.Record() != nil {
		t.Fatal("unexpected peer record")
	}
	assertNoPeer(t, cGamma)
	uni, err := cp.OpenUniStream(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	_, _ = uni.Write([]byte("uni"))
	_ = uni.Close()
	got, err := io.ReadAll(awaitUniStream(t, sp))
	if err != nil || !bytes.Equal(got, []byte("uni")) {
		t.Fatalf("%q %v", got, err)
	}
	bi, err := cp.OpenStream(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	// Header-only bidi delivery must not await payload or FIN.
	incoming := awaitBidiStream(t, sp)
	_, _ = incoming.Write([]byte("/response"))
	_ = incoming.Close()
	got, err = io.ReadAll(bi)
	if err != nil || string(got) != "/response" {
		t.Fatalf("%q %v", got, err)
	}
	_ = bi.Close()
	disconnectTest(t, client, pair.server.Endpoint.PeerID())
	if _, err := cp.OpenStream(t.Context()); !errors.Is(err, transport.ErrConnClosed) {
		t.Fatalf("OpenStream after Disconnect = %v, want ErrConnClosed", err)
	}
}
