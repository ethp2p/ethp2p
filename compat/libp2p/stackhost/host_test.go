package stackhost

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/schedule"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/libp2p/go-libp2p/core/event"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/host/eventbus"
)

func testHost(t *testing.T, events bool) (*Host, *ethp2p.Stack) {
	t.Helper()
	key, err := identity.GenPrivKey()
	if err != nil {
		t.Fatal(err)
	}
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pc.Close() })
	ep, err := transport.NewEndpoint(key, pc, transport.Interop().WithProfiles(transport.ProfilePrefix))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ep.Close() })
	if err := ep.Start(); err != nil {
		t.Fatal(err)
	}
	stack, err := ethp2p.NewStack(ep, ethp2p.Config{PrivKey: key, EnableEvents: events})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stack.Close() })
	h, err := New(stack, 20)
	if !events {
		if !errors.Is(err, ethp2p.ErrEventsDisabled) {
			t.Fatalf("New without events: %v", err)
		}
		return nil, stack
	}
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = ethp2p.Serve(ctx, stack, ethp2p.ServeOptions{})
	}()
	t.Cleanup(func() {
		cancel()
		if err := h.Close(); err != nil {
			t.Error(err)
		}
		<-done
	})
	if err := h.Start(ctx); err != nil {
		t.Fatal(err)
	}
	return h, stack
}

func TestRequiresEvents(t *testing.T) {
	_, stack := testHost(t, false)
	if _, err := stack.Register(20); err != nil {
		t.Fatalf("failed construction consumed protocol: %v", err)
	}
}

func TestPrysmRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	client, _ := testHost(t, true)
	server, _ := testHost(t, true)
	const rpc = "/eth2/beacon_chain/req/status/1/ssz_snappy"
	const next = "/eth2/beacon_chain/req/status/2/ssz_snappy"
	received := make(chan string, 2)
	handler := func(s network.Stream) {
		defer s.Close()
		b, err := io.ReadAll(s)
		if err != nil {
			t.Error(err)
			return
		}
		received <- string(b)
		for _, chunk := range []string{"abc", "def", "ghi"} {
			if _, err := fmt.Fprint(s, chunk); err != nil {
				t.Error(err)
				return
			}
		}
	}
	server.SetStreamHandler(rpc, handler)
	server.SetStreamHandler(next, handler)
	serverEvents := make(chan network.Conn, 2)
	server.Network().Notify(&network.NotifyBundle{
		ConnectedF:    func(_ network.Network, c network.Conn) { serverEvents <- c },
		DisconnectedF: func(_ network.Network, c network.Conn) { serverEvents <- c },
	})
	serverInfo := peer.AddrInfo{ID: server.ID(), Addrs: server.Addrs()}
	if err := client.Connect(ctx, serverInfo); err != nil {
		t.Fatal(err)
	}
	waitServerEvent := func() network.Conn {
		t.Helper()
		select {
		case c := <-serverEvents:
			return c
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return nil
		}
	}
	_ = waitServerEvent()
	old := client.Network().ConnsToPeer(server.ID())[0]
	if s, err := client.NewStream(ctx, server.ID(), protocol.ID(strings.Repeat("x", 257))); s != nil || !errors.Is(err, errProtocolLength) {
		t.Fatalf("oversized protocol ID: stream=%v, err=%v", s, err)
	}
	call := func(s network.Stream) (string, error) {
		defer s.Close()
		if err := s.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
			return "", err
		}
		if _, err := io.WriteString(s, "request"); err != nil {
			return "", err
		}
		if err := s.CloseWrite(); err != nil {
			return "", err
		}
		reply, err := io.ReadAll(s)
		return string(reply), err
	}
	s, err := client.NewStream(ctx, server.ID(), rpc)
	if err != nil {
		t.Fatal(err)
	}
	if reply, err := call(s); err != nil || reply != "abcdefghi" || <-received != "request" {
		t.Fatalf("RPC reply %q, err=%v", reply, err)
	}
	server.RemoveStreamHandler(rpc)
	s, err = client.NewStream(ctx, server.ID(), rpc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := call(s); !errors.Is(err, network.ErrReset) {
		t.Fatalf("removed protocol returned %v", err)
	}
	s, err = client.NewStream(ctx, server.ID(), next)
	if err != nil {
		t.Fatal(err)
	}
	if reply, err := call(s); err != nil || reply != "abcdefghi" || <-received != "request" {
		t.Fatalf("fork RPC reply %q, err=%v", reply, err)
	}

	synctest.Test(t, func(t *testing.T) {
		budget := schedule.NewBudget(1, 1)
		if !budget.TryReserve(0, 1) {
			t.Fatal("could not drain burst")
		}
		span := schedule.New(t.Context(), schedule.Options{Budget: budget})
		defer span.Cancel()
		result := make(chan error, 1)
		go func() {
			s, err := client.NewStream(span.Context(), server.ID(), next)
			if s != nil {
				_ = s.Reset()
			}
			result <- err
		}()
		synctest.Wait()
		if st := budget.Stats(); st.Queued != 1 || len(old.GetStreams()) != 0 {
			t.Fatalf("budget=%+v, streams=%d", st, len(old.GetStreams()))
		}
		span.Cancel()
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled reservation: %v", err)
		}
		if st := budget.Stats(); st.Queued != 0 || st.Cancelled != 1 {
			t.Fatalf("budget after cancellation: %+v", st)
		}
	})

	if err := client.Network().ClosePeer(server.ID()); err != nil {
		t.Fatal(err)
	}
	if closed := waitServerEvent(); !closed.IsClosed() {
		t.Fatal("disconnect notification described an open connection")
	}
	handlerEntered, handlerDone := make(chan struct{}), make(chan struct{})
	server.SetStreamHandler("/blocking", func(s network.Stream) {
		defer close(handlerDone)
		close(handlerEntered)
		_, _ = io.Copy(io.Discard, s)
	})
	if err := client.Connect(ctx, serverInfo); err != nil {
		t.Fatal(err)
	}
	_ = waitServerEvent()
	fresh := client.Network().ConnsToPeer(server.ID())[0]
	if fresh.ID() == old.ID() {
		t.Fatal("reconnect reused a connection ID")
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	if client.Network().Connectedness(server.ID()) != network.Connected || fresh.IsClosed() {
		t.Fatal("stale connection closed the replacement")
	}

	s, err = client.NewStream(ctx, server.ID(), "/blocking")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	select {
	case <-handlerEntered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	other, err := client.NewStream(ctx, server.ID(), next)
	if err != nil {
		t.Fatal(err)
	}
	if reply, err := call(other); err != nil || reply != "abcdefghi" || <-received != "request" {
		t.Fatalf("concurrent RPC reply %q, err=%v", reply, err)
	}
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-handlerDone:
	default:
		t.Fatal("Close returned before the blocked stream handler exited")
	}
}

// Regression test for Astra #21: Host.Close must not deadlock when two
// undrained subscribers share the same event type and an emitter is blocked
// delivering to one of them while holding the upstream event-node lock.
func TestCloseDoesNotDeadlockWithTwoUndrainedSubscribers(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client, _ := testHost(t, true)
	server1, _ := testHost(t, true)
	server2, _ := testHost(t, true)
	server1.SetStreamHandler("/p/1", func(s network.Stream) { _ = s.Close() })
	server2.SetStreamHandler("/p/2", func(s network.Stream) { _ = s.Close() })

	// Two undrained subscribers to the same event type with buffer size 1.
	sub1, err := client.EventBus().Subscribe(new(event.EvtPeerProtocolsUpdated), eventbus.BufSize(1))
	if err != nil {
		t.Fatal(err)
	}
	sub2, err := client.EventBus().Subscribe(new(event.EvtPeerProtocolsUpdated), eventbus.BufSize(1))
	if err != nil {
		t.Fatal(err)
	}
	defer sub1.Close()
	defer sub2.Close()

	// Also test deterministic blocked delivery directly via an emitter on client's bus:
	// the 1st emit fills both size-1 buffers; the 2nd blocks inside Emit holding the node lock.
	emitter, err := client.EventBus().Emitter(new(event.EvtPeerProtocolsUpdated))
	if err != nil {
		t.Fatal(err)
	}
	defer emitter.Close()
	if err := emitter.Emit(event.EvtPeerProtocolsUpdated{Peer: server1.ID(), Added: []protocol.ID{"/p/1"}}); err != nil {
		t.Fatal(err)
	}
	emitStarted := make(chan struct{})
	emitDone := make(chan error, 1)
	go func() {
		close(emitStarted)
		emitDone <- emitter.Emit(event.EvtPeerProtocolsUpdated{Peer: server2.ID(), Added: []protocol.ID{"/p/2"}})
	}()
	<-emitStarted

	// Connect both servers too so real receiveAnnouncement emitters also hit the full subs.
	if err := client.Connect(ctx, peer.AddrInfo{ID: server1.ID(), Addrs: server1.Addrs()}); err != nil {
		t.Fatal(err)
	}
	if err := client.Connect(ctx, peer.AddrInfo{ID: server2.ID(), Addrs: server2.Addrs()}); err != nil {
		t.Fatal(err)
	}

	closeDone := make(chan error, 1)
	go func() { closeDone <- client.Close() }()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Host.Close returned %v", err)
		}
	case <-ctx.Done():
		t.Fatal("Host.Close deadlocked with two undrained event subscribers")
	}
	select {
	case <-emitDone:
	case <-ctx.Done():
		t.Fatal("blocked emitter did not unblock after Host.Close")
	}

	// Deterministic synctest proof: emitter is durably blocked delivering to one
	// of two undrained subscribers when hostBus.close() runs.
	synctest.Test(t, func(t *testing.T) {
		b := newHostBus()
		s1, err := b.Subscribe(new(event.EvtPeerProtocolsUpdated), eventbus.BufSize(1))
		if err != nil {
			t.Fatal(err)
		}
		s2, err := b.Subscribe(new(event.EvtPeerProtocolsUpdated), eventbus.BufSize(1))
		if err != nil {
			t.Fatal(err)
		}
		defer s1.Close()
		defer s2.Close()
		em, err := b.Emitter(new(event.EvtPeerProtocolsUpdated))
		if err != nil {
			t.Fatal(err)
		}
		defer em.Close()

		// Fill both size-1 buffers.
		if err := em.Emit(event.EvtPeerProtocolsUpdated{Peer: "p1", Added: []protocol.ID{"/a"}}); err != nil {
			t.Fatal(err)
		}
		// Second emit blocks while holding upstream event-node lock.
		blocked := make(chan error, 1)
		go func() {
			blocked <- em.Emit(event.EvtPeerProtocolsUpdated{Peer: "p2", Added: []protocol.ID{"/b"}})
		}()
		synctest.Wait()

		// Concurrent close of all subscriptions must unblock the emitter and return.
		b.close()
		synctest.Wait()
		select {
		case <-blocked:
		default:
			t.Fatal("emitter remained blocked after hostBus.close")
		}
	})
}

// Regression test for Astra #10: retiring a connection generation must clear
// host-owned peerstore protocol records so peer churn cannot leak entries and
// stale capabilities cannot survive reconnects.
func TestPeerstoreProtocolCleanupOnChurnAndReconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	client, _ := testHost(t, true)
	sub, err := client.EventBus().Subscribe(new(event.EvtPeerProtocolsUpdated))
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()

	waitAnnounced := func(wantPeer peer.ID) {
		t.Helper()
		for {
			select {
			case raw := <-sub.Out():
				ev := raw.(event.EvtPeerProtocolsUpdated)
				if ev.Peer == wantPeer {
					return
				}
			case <-ctx.Done():
				t.Fatalf("timed out waiting for protocol announcement from %s", wantPeer)
			}
		}
	}

	// Churn several distinct ephemeral peers and verify each peer's protocols
	// are removed from Peerstore upon disconnect.
	for i := range 3 {
		srv, _ := testHost(t, true)
		proto := protocol.ID(fmt.Sprintf("/churn/%d", i))
		srv.SetStreamHandler(proto, func(s network.Stream) { _ = s.Close() })
		disconnected := make(chan peer.ID, 1)
		n := &network.NotifyBundle{
			DisconnectedF: func(_ network.Network, c network.Conn) {
				if c.RemotePeer() == srv.ID() {
					select {
					case disconnected <- c.RemotePeer():
					default:
					}
				}
			},
		}
		client.Network().Notify(n)
		if err := client.Connect(ctx, peer.AddrInfo{ID: srv.ID(), Addrs: srv.Addrs()}); err != nil {
			t.Fatal(err)
		}
		waitAnnounced(srv.ID())
		protos, err := client.Peerstore().GetProtocols(srv.ID())
		if err != nil || !slices.Equal(protos, []protocol.ID{proto}) {
			t.Fatalf("connected protocols = (%v, %v), want [%s]", protos, err, proto)
		}
		if err := client.Network().ClosePeer(srv.ID()); err != nil {
			t.Fatal(err)
		}
		select {
		case <-disconnected:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		client.Network().StopNotify(n)
		if after, err := client.Peerstore().GetProtocols(srv.ID()); err != nil || len(after) != 0 {
			t.Fatalf("peer %d protocols after disconnect = (%v, %v), want empty", i, after, err)
		}
	}

	// Reconnect to a peer whose handler set changed: old protocols must not survive.
	srv, _ := testHost(t, true)
	srv.SetStreamHandler("/old/1", func(s network.Stream) { _ = s.Close() })
	srvInfo := peer.AddrInfo{ID: srv.ID(), Addrs: srv.Addrs()}
	if err := client.Connect(ctx, srvInfo); err != nil {
		t.Fatal(err)
	}
	waitAnnounced(srv.ID())
	disconnected := make(chan struct{}, 1)
	client.Network().Notify(&network.NotifyBundle{
		DisconnectedF: func(_ network.Network, c network.Conn) {
			if c.RemotePeer() == srv.ID() {
				select {
				case disconnected <- struct{}{}:
				default:
				}
			}
		},
	})
	if err := client.Network().ClosePeer(srv.ID()); err != nil {
		t.Fatal(err)
	}
	select {
	case <-disconnected:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	srv.RemoveStreamHandler("/old/1")
	srv.SetStreamHandler("/new/2", func(s network.Stream) { _ = s.Close() })
	if err := client.Connect(ctx, srvInfo); err != nil {
		t.Fatal(err)
	}
	waitAnnounced(srv.ID())
	got, err := client.Peerstore().GetProtocols(srv.ID())
	if err != nil || !slices.Equal(got, []protocol.ID{"/new/2"}) {
		t.Fatalf("protocols after reconnect = (%v, %v), want [/new/2]", got, err)
	}
}

// Regression test for Astra #11: NewStream negotiates the first offered
// protocol present in the current generation's announced inventory, falls back
// to ids[0] only when unannounced, and fails cleanly on empty intersection.
func TestNewStreamNegotiatesAnnouncedProtocols(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	client, _ := testHost(t, true)
	server, _ := testHost(t, true)

	const (
		v12 = protocol.ID("/meshsub/1.2.0")
		v11 = protocol.ID("/meshsub/1.1.0")
		v10 = protocol.ID("/meshsub/1.0.0")
	)
	negotiated := make(chan protocol.ID, 1)
	server.SetStreamHandler(v11, func(s network.Stream) {
		defer s.Close()
		negotiated <- s.Protocol()
		_, _ = io.WriteString(s, "ok-v11")
	})
	server.SetStreamHandler(v10, func(s network.Stream) {
		defer s.Close()
		negotiated <- s.Protocol()
		_, _ = io.WriteString(s, "ok-v10")
	})

	sub, err := client.EventBus().Subscribe(new(event.EvtPeerProtocolsUpdated))
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()

	if err := client.Connect(ctx, peer.AddrInfo{ID: server.ID(), Addrs: server.Addrs()}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-sub.Out():
	case <-ctx.Done():
		t.Fatal("timed out waiting for server protocol announcement")
	}

	// Offer [v12, v11, v10]; server only speaks [v11, v10] -> must pick v11.
	s, err := client.NewStream(ctx, server.ID(), v12, v11, v10)
	if err != nil {
		t.Fatalf("NewStream heterogeneous offer failed: %v", err)
	}
	if s.Protocol() != v11 {
		t.Fatalf("client stream protocol = %q, want %q", s.Protocol(), v11)
	}
	reply, err := io.ReadAll(s)
	_ = s.Close()
	if err != nil || string(reply) != "ok-v11" {
		t.Fatalf("reply = (%q, %v), want ok-v11", reply, err)
	}
	if srvProto := <-negotiated; srvProto != v11 {
		t.Fatalf("server stream protocol = %q, want %q", srvProto, v11)
	}

	// Empty intersection against announced inventory must fail cleanly without opening a stream.
	if s, err := client.NewStream(ctx, server.ID(), v12, "/other/1.0.0"); s != nil || !errors.Is(err, errProtocolNotSupported) {
		t.Fatalf("empty intersection NewStream = (%v, %v), want (nil, errProtocolNotSupported)", s, err)
	}

	// Unannounced fallback: before announcement completes, selectProtocol falls back to ids[0].
	c := &conn{net: client.net}
	if id, err := c.selectProtocol([]protocol.ID{v12, v11}); err != nil || id != v12 {
		t.Fatalf("unannounced selectProtocol = (%q, %v), want (%q, nil)", id, err, v12)
	}
	// Empty announced inventory (0 handlers) must reject offered protocols cleanly.
	c.announced = true
	if id, err := c.selectProtocol([]protocol.ID{v12}); !errors.Is(err, errProtocolNotSupported) || id != "" {
		t.Fatalf("empty-inventory selectProtocol = (%q, %v), want errProtocolNotSupported", id, err)
	}
}

// Regression test for Astra #12: network.WithNoDial must return network.ErrNoConn
// when no live connection exists, without initiating a dial, and reuse a live
// connection when already connected.
func TestNoDialReturnsErrNoConnWhenDisconnected(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	client, _ := testHost(t, true)
	server, _ := testHost(t, true)
	const proto = protocol.ID("/nodial/1")
	server.SetStreamHandler(proto, func(s network.Stream) {
		defer s.Close()
		_, _ = io.WriteString(s, "pong")
	})

	connectedOnServer := make(chan struct{}, 1)
	server.Network().Notify(&network.NotifyBundle{
		ConnectedF: func(network.Network, network.Conn) {
			select {
			case connectedOnServer <- struct{}{}:
			default:
			}
		},
	})

	// Seed server address in client peerstore while disconnected.
	client.Peerstore().AddAddrs(server.ID(), server.Addrs(), time.Minute)
	noDialCtx := network.WithNoDial(ctx, "test")

	if c, err := client.Network().DialPeer(noDialCtx, server.ID()); c != nil || !errors.Is(err, network.ErrNoConn) {
		t.Fatalf("DialPeer(NoDial) while disconnected = (%v, %v), want (nil, ErrNoConn)", c, err)
	}
	if s, err := client.NewStream(noDialCtx, server.ID(), proto); s != nil || !errors.Is(err, network.ErrNoConn) {
		t.Fatalf("NewStream(NoDial) while disconnected = (%v, %v), want (nil, ErrNoConn)", s, err)
	}
	if client.Network().Connectedness(server.ID()) != network.NotConnected {
		t.Fatal("NoDial initiated a connection")
	}
	select {
	case <-connectedOnServer:
		t.Fatal("server observed a dial despite WithNoDial")
	default:
	}

	// Once connected, NoDial must succeed using the existing live connection.
	if err := client.Connect(ctx, peer.AddrInfo{ID: server.ID(), Addrs: server.Addrs()}); err != nil {
		t.Fatal(err)
	}
	s, err := client.NewStream(noDialCtx, server.ID(), proto)
	if err != nil {
		t.Fatalf("NewStream(NoDial) while connected failed: %v", err)
	}
	reply, err := io.ReadAll(s)
	_ = s.Close()
	if err != nil || string(reply) != "pong" {
		t.Fatalf("NoDial connected stream = (%q, %v), want pong", reply, err)
	}
}

// Regression test for Astra #20: closing a stackhost.Host on a running Stack
// deactivates its protocol registration so future peers no longer negotiate it
// in HELLO while sibling protocols on the same Stack remain operational.
func TestHostCloseStopsAdvertisingProtocolOnRunningStack(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	makeStack := func(withHost bool) (*ethp2p.Stack, *ethp2p.Registration, *Host, net.Addr) {
		key, err := identity.GenPrivKey()
		if err != nil {
			t.Fatal(err)
		}
		pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = pc.Close() })
		ep, err := transport.NewEndpoint(key, pc, transport.Interop().WithProfiles(transport.ProfilePrefix))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ep.Close() })
		if err := ep.Start(); err != nil {
			t.Fatal(err)
		}
		st, err := ethp2p.NewStack(ep, ethp2p.Config{PrivKey: key, EnableEvents: withHost})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })
		sib, err := st.Register(1)
		if err != nil {
			t.Fatal(err)
		}
		var h *Host
		if withHost {
			h, err = New(st, 20)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = h.Close() })
		} else {
			if _, err := st.RegisterBidi(20); err != nil {
				t.Fatal(err)
			}
		}
		return st, sib, h, ep.Addr()
	}

	srvStack, _, srvHost, srvAddr := makeStack(true)
	serveCtx, cancelServe := context.WithCancel(ctx)
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = ethp2p.Serve(serveCtx, srvStack, ethp2p.ServeOptions{})
	}()
	t.Cleanup(func() { cancelServe(); <-serveDone })
	if err := srvHost.Start(ctx); err != nil {
		t.Fatal(err)
	}

	// Close the stackhost facade while leaving srvStack serving.
	if err := srvHost.Close(); err != nil {
		t.Fatal(err)
	}

	// A new peer dialing srvStack must negotiate only sibling protocol 1, NOT closed protocol 20.
	cliStack, _, _, _ := makeStack(false)
	info, err := cliStack.Dial(ctx, srvAddr.(*net.UDPAddr).AddrPort(), srvStack.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(info.Protocols, []wire.Protocol{1}) {
		t.Fatalf("protocols after Host.Close = %v, want [1]", info.Protocols)
	}
}

// Regression test for Astra #19: stackhost registers its protocol as bidi-required,
// so ProfileDirection (0d) connections exclude it from HELLO rather than admitting
// an unusable connection, and ConnState reports the negotiated profile.
func TestStackHostExcludedOnProfileDirection(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	makeDirNode := func() (*ethp2p.Stack, *Host, net.Addr) {
		key, err := identity.GenPrivKey()
		if err != nil {
			t.Fatal(err)
		}
		pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = pc.Close() })
		ep, err := transport.NewEndpoint(key, pc, transport.Interop().WithProfiles(transport.ProfileDirection))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ep.Close() })
		if err := ep.Start(); err != nil {
			t.Fatal(err)
		}
		st, err := ethp2p.NewStack(ep, ethp2p.Config{PrivKey: key, EnableEvents: true})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })
		h, err := New(st, 20)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = h.Close() })
		return st, h, ep.Addr()
	}

	srvStack, srvHost, srvAddr := makeDirNode()
	cliStack, cliHost, _ := makeDirNode()
	serveCtx, cancelServe := context.WithCancel(ctx)
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = ethp2p.Serve(serveCtx, srvStack, ethp2p.ServeOptions{})
	}()
	t.Cleanup(func() { cancelServe(); <-serveDone })
	if err := srvHost.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := cliHost.Start(ctx); err != nil {
		t.Fatal(err)
	}

	if _, err := cliStack.Dial(ctx, srvAddr.(*net.UDPAddr).AddrPort(), srvStack.PeerID()); err == nil {
		t.Fatal("expected ProfileDirection Dial for bidi-only stackhost to fail")
	} else if cc, ok := errors.AsType[*transport.ConnClosedError](err); !ok || cc.Code != wire.NoSharedProtocols {
		t.Fatalf("Dial err = %v, want NoSharedProtocols", err)
	}

	// Verify ConnState reflects the connection's actual negotiated profile.
	cDir := &conn{info: ethp2p.PeerInfo{Profile: transport.ProfileDirection}}
	if got := cDir.ConnState().StreamMultiplexer; got != protocol.ID(transport.AlpnEthp2pDir) {
		t.Fatalf("ConnState(0d).StreamMultiplexer = %q, want %q", got, transport.AlpnEthp2pDir)
	}
	cPrefix := &conn{info: ethp2p.PeerInfo{Profile: transport.ProfilePrefix}}
	if got := cPrefix.ConnState().StreamMultiplexer; got != protocol.ID(transport.AlpnEthp2pPrefix) {
		t.Fatalf("ConnState(0p).StreamMultiplexer = %q, want %q", got, transport.AlpnEthp2pPrefix)
	}
}
