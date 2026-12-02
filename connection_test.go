package ethp2p

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p/control"
	"github.com/ethp2p/ethp2p/enr"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/transport/transporttest"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

func connectTest(t *testing.T, s *Stack, e *transporttest.Endpoint) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	if err := s.Dial(ctx, e.Record(t, 1)); err != nil {
		t.Fatal(err)
	}
}

func keepLibp2p(t *testing.T, e *transporttest.Endpoint) {
	t.Helper()
	if _, err := e.Endpoint.Libp2p().Listen(); err != nil {
		t.Fatal(err)
	}
}

func awaitConnClosed(t *testing.T, conn *transport.Conn, want wire.Code, remote bool) {
	t.Helper()
	select {
	case <-conn.Context().Done():
	case <-time.After(testTimeout):
		t.Fatalf("connection did not close (want %s)", want)
	}
	closed, ok := errors.AsType[*transport.ConnClosedError](context.Cause(conn.Context()))
	if !ok || closed.Code != want || closed.Remote != remote {
		t.Fatalf("connection close cause = %v, want ConnClosedError{Code:%s Remote:%t}", context.Cause(conn.Context()), want, remote)
	}
}

func TestRoutingUnsupported(t *testing.T) {
	pair := newTestPair(t)
	s := newTestStack(t, pair.server)
	accepted := registerTestProtocol(t, s, protocolCommon)
	// The peer never lists protocol 15, so it is never shared.
	unlisted := registerTestProtocol(t, s, 15)
	pair.connect(t, nil, s)
	awaitPeer(t, accepted)
	// Unregistered protocols and an unshared protocol are all unsupported.
	for _, protocol := range []wire.Protocol{protocolAlpha, protocolGamma, 15} {
		stream, err := transporttest.OpenStream(t.Context(), pair.clientConn, protocol)
		if err != nil {
			t.Fatal(err)
		}
		_ = stream.SetReadDeadline(time.Now().Add(testTimeout))
		_, err = stream.Read(make([]byte, 1))
		reset, ok := errors.AsType[*quic.StreamError](err)
		if !ok || uint64(reset.ErrorCode) != wire.UnsupportedProtocol.Wire() {
			t.Fatalf("read reset = %v, want wire %d", err, wire.UnsupportedProtocol.Wire())
		}
		_ = stream.SetWriteDeadline(time.Now().Add(testTimeout))
		_, err = stream.Write(make([]byte, 2<<20))
		writeReset, ok := errors.AsType[*quic.StreamError](err)
		if !ok || !writeReset.Remote || uint64(writeReset.ErrorCode) != wire.UnsupportedProtocol.Wire() {
			t.Fatalf("write reset = %v, want wire %d", err, wire.UnsupportedProtocol.Wire())
		}
	}
	assertNoPeer(t, unlisted)
}

func TestConnectRecordsAndSnapshot(t *testing.T) {
	a, b := transporttest.NewEndpoint(t), transporttest.NewEndpoint(t)
	keepLibp2p(t, a)
	keepLibp2p(t, b)
	left, err := NewStack(a.Eth, Config{ENR: a.Record(t, 1)})
	if err != nil {
		t.Fatal(err)
	}
	right, err := NewStack(b.Eth, Config{ENR: b.Record(t, 2)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = left.Close(); _ = right.Close() })
	ls := registerTestProtocol(t, left, 1)
	rs := registerTestProtocol(t, right, 1)
	startTestStack(t, left)
	startTestStack(t, right)
	before := time.Now()
	if err := left.Dial(t.Context(), b.Record(t, 3)); err != nil {
		t.Fatal(err)
	}
	lp, rp := awaitPeer(t, ls), awaitPeer(t, rs)
	if lp.Record().Seq() != 3 || rp.Record().Seq() != 1 {
		t.Fatal("wrong record sequence")
	}
	if err := left.Dial(t.Context(), b.Record(t, 5)); err != nil {
		t.Fatal(err)
	}
	if lp.Record().Seq() != 5 {
		t.Fatal("connected record not updated")
	}
	for _, x := range []struct {
		s   *Stack
		id  identity.PeerID
		out bool
	}{{left, b.Endpoint.PeerID(), true}, {right, a.Endpoint.PeerID(), false}} {
		infos := x.s.Stats().Connections
		if len(infos) != 1 || infos[0].ID != 1 || infos[0].Peer != x.id || infos[0].Outbound != x.out || infos[0].Since.Before(before) {
			t.Fatalf("connections = %+v", infos)
		}
		infos[0].Peer = "mutated"
		if x.s.Stats().Connections[0].Peer != x.id {
			t.Fatal("snapshot aliases table")
		}
	}
	out, err := lp.OpenUniStream(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	_, _ = out.Write([]byte("traffic"))
	_ = out.Close()
	s := awaitUniStream(t, rp)
	CancelRead(s, wire.Refused)
	sent, received := left.Stats().Totals()
	if sent == 0 || received == 0 {
		t.Fatalf("traffic %d %d", sent, received)
	}
}

func TestStackCloseReleasesConnections(t *testing.T) {
	a, b := transporttest.NewEndpoint(t), transporttest.NewEndpoint(t)
	// Listen on libp2p to verify Stack.Close closes the connection directly under asymmetric fate-sharing.
	keepLibp2p(t, a)
	keepLibp2p(t, b)
	left, err := NewStack(a.Eth, Config{ENR: a.Record(t, 1)})
	if err != nil {
		t.Fatal(err)
	}
	right, err := NewStack(b.Eth, Config{ENR: b.Record(t, 2)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = left.Close(); _ = right.Close() })
	ls := registerTestProtocol(t, left, 1)
	rs := registerTestProtocol(t, right, 1)
	startTestStack(t, left)
	startTestStack(t, right)
	if err := left.Dial(t.Context(), b.Record(t, 1)); err != nil {
		t.Fatal(err)
	}
	lp, rp := awaitPeer(t, ls), awaitPeer(t, rs)
	if err := left.Close(); err != nil {
		t.Fatal(err)
	}
	awaitPeerDown(t, lp, wire.Closing)
	awaitPeerDown(t, rp, wire.Closing)
	if len(left.Stats().Connections) != 0 {
		t.Fatal("Close returned before release")
	}
	if err := left.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestConnectValidationAndRejection(t *testing.T) {
	a, b := transporttest.NewEndpoint(t), transporttest.NewEndpoint(t)
	keepLibp2p(t, a)
	keepLibp2p(t, b)
	left, right := newTestStack(t, a), newTestStack(t, b)
	registerTestProtocol(t, left, 1)
	registerTestProtocol(t, right, 2)
	startTestStack(t, left)
	startTestStack(t, right)
	rec, err := enr.Sign(b.Key, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, record := range []*enr.Record{a.Record(t, 1), rec} {
		if err := left.Dial(t.Context(), record); err == nil {
			t.Fatal("invalid record accepted")
		}
	}
	err = left.Dial(t.Context(), b.Record(t, 1))
	closed, ok := errors.AsType[*transport.ConnClosedError](err)
	if !ok || closed.Code != wire.NoSharedProtocols {
		t.Fatalf("no shared = %v", err)
	}
	c := transporttest.NewEndpoint(t)
	// Sign B's endpoint with C's identity.
	copyEndpoint := *b
	copyEndpoint.Key = c.Key
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := left.Dial(ctx, copyEndpoint.Record(t, 1)); err == nil {
		t.Fatal("wrong endpoint identity accepted")
	}
}

// blackholeRecord returns a record for e's identity whose address never
// answers, so a dial to it stays in flight until it is cancelled.
func blackholeRecord(t *testing.T, e *transporttest.Endpoint) *enr.Record {
	t.Helper()
	blackhole, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = blackhole.Close() })
	addr, err := netip.ParseAddrPort(blackhole.LocalAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	rec, err := enr.Sign(e.Key, 1, enr.EntryIP(addr.Addr().Unmap()), enr.EntryQUIC(addr.Port()))
	if err != nil {
		t.Fatal(err)
	}
	return rec
}

// Cancelling Dial's context while connecting leaves no connection behind.
func TestDialContextCancellationAbortsDial(t *testing.T) {
	a, b := transporttest.NewEndpoint(t), transporttest.NewEndpoint(t)
	left := newTestStack(t, a)
	registerTestProtocol(t, left, 1)
	startTestStack(t, left)
	hole := blackholeRecord(t, b)
	dialCtx, cancel := context.WithCancel(t.Context())
	errs := make(chan error, 1)
	go func() { errs <- left.Dial(dialCtx, hole) }()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case err := <-errs:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Dial = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Dial still dialing after context cancellation")
	}
	if infos := left.Stats().Connections; len(infos) != 0 {
		t.Fatalf("cancelled dial admitted: %+v", infos)
	}
}

func TestSimultaneousConnectConverges(t *testing.T) {
	a, b := transporttest.NewEndpoint(t), transporttest.NewEndpoint(t)
	left, right := newTestStack(t, a), newTestStack(t, b)
	registerTestProtocol(t, left, 1)
	registerTestProtocol(t, right, 1)
	startTestStack(t, left)
	startTestStack(t, right)
	errs := make(chan error, 2)
	go func() { errs <- left.Dial(t.Context(), b.Record(t, 1)) }()
	go func() { errs <- right.Dial(t.Context(), a.Record(t, 1)) }()
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	// Opposite directions keep the connection dialed by the lower peer on both sides.
	lowerOutbound := a.Endpoint.PeerID() < b.Endpoint.PeerID()
	waitFor(t, func() bool {
		l, r := left.Stats().Connections, right.Stats().Connections
		return len(l) == 1 && len(r) == 1 && (l[0].Outbound == lowerOutbound) && (r[0].Outbound == !lowerOutbound)
	})
}

// Cancelling Dial's context mid-HELLO stops Dial and leaves no connection behind.
func TestDialContextCancellationDuringHandshake(t *testing.T) {
	a, b := transporttest.NewEndpoint(t), transporttest.NewEndpoint(t)
	left := newTestStack(t, a)
	registerTestProtocol(t, left, 1)
	startTestStack(t, left)
	// b runs no stack, so left's handshake waits for a HELLO that never comes.
	dialCtx, cancelDial := context.WithCancel(t.Context())
	errs := make(chan error, 1)
	go func() { errs <- left.Dial(dialCtx, b.Record(t, 1)) }()
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	conn, err := b.Eth.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// left's HELLO arrives once its handshake is under way.
	in, err := conn.AcceptUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := control.ReadHello(in); err != nil {
		t.Fatal(err)
	}
	cancelDial()
	if err := <-errs; !errors.Is(err, context.Canceled) {
		t.Fatalf("Dial = %v, want context.Canceled", err)
	}
	if infos := left.Stats().Connections; len(infos) != 0 {
		t.Fatalf("abandoned dial admitted: %+v", infos)
	}
}

// Disconnect applies only to admitted peers; Stack.Close aborts undecided PendingConns.
func TestStackCloseAbortsPendingAndDisconnectRequiresAdmitted(t *testing.T) {
	a, b := transporttest.NewEndpoint(t), transporttest.NewEndpoint(t)
	keepLibp2p(t, a)
	keepLibp2p(t, b)
	left, right := newTestStack(t, a), newTestStack(t, b)
	prot := registerTestProtocol(t, left, 1)
	rightProt := registerTestProtocol(t, right, 1)
	if err := left.Start(); err != nil {
		t.Fatal(err)
	}
	startTestStack(t, right)

	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()

	dialErr := make(chan error, 1)
	go func() { dialErr <- right.Dial(ctx, a.Record(t, 1)) }()
	pending, err := left.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := <-dialErr; err != nil {
		t.Fatalf("right Dial: %v", err)
	}
	rightPeer := awaitPeer(t, rightProt)
	// Disconnect for an unknown or merely pending peer is a no-op.
	if err := left.Disconnect("unknown"); err != nil {
		t.Fatal(err)
	}
	if err := left.Disconnect(b.Endpoint.PeerID()); err != nil {
		t.Fatal(err)
	}
	if err := left.Close(); err != nil {
		t.Fatal(err)
	}
	if err := pending.Admit(); !errors.Is(err, ErrStackClosed) {
		t.Fatalf("Admit after Close = %v, want ErrStackClosed", err)
	}
	awaitPeerDown(t, rightPeer, wire.Closing)
	if infos := left.Stats().Connections; len(infos) != 0 {
		t.Fatalf("stale admission committed: %+v", infos)
	}
	assertNoPeer(t, prot)
}

// Stack.Close aborts an inbound connection still waiting in control.Handshake.
func TestStackCloseCancelsPendingInboundHandshake(t *testing.T) {
	a, b := transporttest.NewEndpoint(t), transporttest.NewEndpoint(t)
	// Listen on libp2p to verify Stack.Close still sends CONNECTION_CLOSE directly.
	keepLibp2p(t, a)
	left := newTestStack(t, a)
	prot := registerTestProtocol(t, left, 1)
	startTestStack(t, left)
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	// b runs no stack, so it never answers left's HELLO by itself.
	conn, err := b.Eth.Dial(ctx, a.Endpoint.Addr(), a.Endpoint.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	in, err := conn.AcceptUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := control.ReadHello(in); err != nil {
		t.Fatal(err)
	}
	if err := left.Close(); err != nil {
		t.Fatal(err)
	}
	awaitConnClosed(t, conn, wire.Closing, true)
	if infos := left.Stats().Connections; len(infos) != 0 {
		t.Fatalf("closed stack admitted peer: %+v", infos)
	}
	assertNoPeer(t, prot)
}

func TestRestartReplacesConnection(t *testing.T) {
	a, b := transporttest.NewEndpoint(t), transporttest.NewEndpoint(t)
	left, right := newTestStack(t, a), newTestStack(t, b)
	lfam := registerTestProtocol(t, left, 1)
	registerTestProtocol(t, right, 1)
	startTestStack(t, left)
	startTestStack(t, right)
	connectTest(t, right, a)
	old := awaitPeer(t, lfam)
	packet, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	endpoint, err := transport.NewEndpoint(b.Key, packet, transport.Interop())
	if err != nil {
		t.Fatal(err)
	}
	_ = endpoint.Libp2p()
	_ = endpoint.Ethp2p()
	if err := endpoint.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = endpoint.Close(); _ = packet.Close() })
	restarted := &transporttest.Endpoint{Endpoint: endpoint, Eth: endpoint.Ethp2p(), Packet: packet, Key: b.Key}
	next := newTestStack(t, restarted)
	registerTestProtocol(t, next, 1)
	startTestStack(t, next)
	connectTest(t, next, a)
	awaitPeerDown(t, old, wire.Duplicate)
	up := awaitPeer(t, lfam)
	if up == old {
		t.Fatal("replacement delivered old peer handle")
	}
}

func TestHelloRecordMismatchRejected(t *testing.T) {
	client, server := transporttest.NewEndpoint(t), transporttest.NewEndpoint(t)
	// Listen on libp2p to confirm rejection closes the physical connection immediately.
	keepLibp2p(t, client)
	keepLibp2p(t, server)
	s := newTestStack(t, server)
	prot := registerTestProtocol(t, s, 1)
	startTestStack(t, s)
	// The client presents the server's record as its own.
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	raw, err := transporttest.DialHello(ctx, client, server, transporttest.Hello{Protocols: []wire.Protocol{1}, Record: server.Record(t, 1).Encode()})
	if err != nil {
		t.Fatal(err)
	}
	awaitConnClosed(t, raw.Conn, wire.ControlViolation, true)
	assertNoPeer(t, prot)
}

func TestPendingConnRejectRefusesWithoutDisplacing(t *testing.T) {
	a, b, c := transporttest.NewEndpoint(t), transporttest.NewEndpoint(t), transporttest.NewEndpoint(t)
	keepLibp2p(t, a)
	keepLibp2p(t, c)
	server := newTestStack(t, a)
	clientB := newTestStack(t, b)
	clientC := newTestStack(t, c)
	serverProt := registerTestProtocol(t, server, 1)
	registerTestProtocol(t, clientB, 1)
	clientCProt := registerTestProtocol(t, clientC, 1)
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	startTestStack(t, clientB)
	startTestStack(t, clientC)

	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()

	// Admit B normally.
	dialB := make(chan error, 1)
	go func() { dialB <- clientB.Dial(ctx, a.Record(t, 1)) }()
	pendingB, err := server.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if pendingB.PeerID() != b.Endpoint.PeerID() {
		t.Fatalf("PeerID = %s, want %s", pendingB.PeerID(), b.Endpoint.PeerID())
	}
	if protos := pendingB.Protocols(); len(protos) != 1 || protos[0] != 1 {
		t.Fatalf("Protocols = %v, want [1]", protos)
	}
	if err := pendingB.Admit(); err != nil {
		t.Fatal(err)
	}
	if err := <-dialB; err != nil {
		t.Fatal(err)
	}
	peerB := awaitPeer(t, serverProt)

	// Reject C with wire.Refused; B stays undisturbed and no Peer reaches Registration.
	dialC := make(chan error, 1)
	go func() { dialC <- clientC.Dial(ctx, a.Record(t, 1)) }()
	pendingC, err := server.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := <-dialC; err != nil {
		t.Fatalf("clientC Dial: %v", err)
	}
	peerCOnClient := awaitPeer(t, clientCProt)
	pendingC.Reject(wire.Refused)
	pendingC.Reject(wire.Closing) // idempotent no-op
	if err := pendingC.Admit(); err == nil {
		t.Fatal("Admit after Reject succeeded")
	}

	assertNoPeer(t, serverProt)
	awaitPeerDown(t, peerCOnClient, wire.Refused)
	select {
	case <-peerB.Context().Done():
		t.Fatal("existing peer evicted by rejected pending conn")
	default:
	}
}

func TestAcceptPeerSkipsClosedPeer(t *testing.T) {
	server := transporttest.NewEndpoint(t)
	s := newTestStack(t, server)
	prot := registerTestProtocol(t, s, 1)
	startTestStack(t, s)

	// Connect peer1 and disconnect it BEFORE calling AcceptPeer.
	ep1 := transporttest.NewEndpoint(t)
	st1 := newTestStack(t, ep1)
	registerTestProtocol(t, st1, 1)
	startTestStack(t, st1)
	connectTest(t, st1, server)
	waitFor(t, func() bool { return len(s.Stats().Connections) == 1 })
	disconnectTest(t, s, ep1.Endpoint.PeerID())

	// Connect peer2, then call AcceptPeer once: it must skip peer1 and return peer2.
	ep2 := transporttest.NewEndpoint(t)
	st2 := newTestStack(t, ep2)
	registerTestProtocol(t, st2, 1)
	startTestStack(t, st2)
	connectTest(t, st2, server)

	got := awaitPeer(t, prot)
	if got.ID() != ep2.Endpoint.PeerID() {
		t.Fatalf("AcceptPeer returned %s, want %s (closed peer1 must be skipped)", got.ID(), ep2.Endpoint.PeerID())
	}
}

func TestTripleSimultaneousReconnectStrictOrdering(t *testing.T) {
	server := transporttest.NewEndpoint(t)
	s := newTestStack(t, server)
	prot1 := registerTestProtocol(t, s, 1)
	prot2 := registerTestProtocol(t, s, 2)
	startTestStack(t, s)

	peerKey, err := identity.GenPrivKey()
	if err != nil {
		t.Fatal(err)
	}
	var dialWg sync.WaitGroup
	for range 3 {
		pkt, err := net.ListenPacket("udp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ep, err := transport.NewEndpoint(peerKey, pkt, transport.Interop())
		if err != nil {
			t.Fatal(err)
		}
		eth := ep.Ethp2p()
		if err := ep.Start(); err != nil {
			t.Fatal(err)
		}
		st, err := NewStack(eth, Config{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.Register(1); err != nil {
			t.Fatal(err)
		}
		if _, err := st.Register(2); err != nil {
			t.Fatal(err)
		}
		if err := st.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = st.Close()
			_ = ep.Close()
			_ = pkt.Close()
		})
		dialWg.Go(func() {
			ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
			defer cancel()
			_ = st.Dial(ctx, server.Record(t, 1))
		})
	}
	dialWg.Wait()

	// Every replacement seen on both registrations must see old closed BEFORE new is yielded.
	for _, reg := range []*Registration{prot1, prot2} {
		var prev *Peer
		seen := 0
		for seen < 3 {
			ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
			p, err := reg.AcceptPeer(ctx)
			cancel()
			if err != nil {
				break
			}
			seen++
			if prev != nil && prev.Context().Err() == nil {
				t.Fatalf("registration %d delivered new peer while previous peer context was still live", reg.Protocol())
			}
			prev = p
		}
		if seen == 0 {
			t.Fatalf("registration %d saw 0 peers", reg.Protocol())
		}
	}
}

func TestDialRemoteDuplicateWithoutPeerFails(t *testing.T) {
	for _, tc := range []struct {
		name           string
		remoteLessThan bool
	}{
		{name: "remote_lt_local", remoteLessThan: true},
		{name: "remote_gt_local", remoteLessThan: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			low, high := transporttest.NewEndpoint(t), transporttest.NewEndpoint(t)
			if high.Endpoint.PeerID() < low.Endpoint.PeerID() {
				low, high = high, low
			}
			local, remote := low, high
			if tc.remoteLessThan {
				local, remote = high, low
			}

			stack, err := NewStack(local.Eth, Config{HelloTimeout: 100 * time.Millisecond})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = stack.Close() })
			registerTestProtocol(t, stack, 1)
			if err := stack.Start(); err != nil {
				t.Fatal(err)
			}

			ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
			defer cancel()

			var wg sync.WaitGroup
			wg.Go(func() {
				conn, err := remote.Eth.Accept(ctx)
				if err == nil {
					conn.CloseWithCode(wire.Duplicate)
				}
			})

			err = stack.Dial(ctx, remote.Record(t, 1))
			wg.Wait()

			closed, ok := errors.AsType[*transport.ConnClosedError](err)
			if !ok || !closed.Remote || closed.Code != wire.Duplicate {
				t.Fatalf("Dial = %v, want remote ConnClosedError{Code: Duplicate}", err)
			}
		})
	}
}
