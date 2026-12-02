package libp2p_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ethp2p "github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/broadcast/rs"
	compatlibp2p "github.com/ethp2p/ethp2p/compat/libp2p"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/transport/transporttest"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/connmgr"
	"github.com/libp2p/go-libp2p/core/control"
	ic "github.com/libp2p/go-libp2p/core/crypto"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	tpt "github.com/libp2p/go-libp2p/core/transport"
	"github.com/libp2p/go-libp2p/p2p/net/swarm"
	libp2pquic "github.com/libp2p/go-libp2p/p2p/transport/quic"
	ma "github.com/multiformats/go-multiaddr"
	"github.com/quic-go/quic-go"
)

type endpointFixture struct {
	ep     *transport.Endpoint
	lib    *transport.Libp2pTransport
	eth    *transport.Ethp2pTransport
	packet net.PacketConn
	ethKey *identity.PrivKey
	libKey ic.PrivKey
}

type dualNode struct {
	*endpointFixture
	host host.Host
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func toLibp2pPrivKey(t *testing.T, key *identity.PrivKey) ic.PrivKey {
	t.Helper()
	priv, err := ic.UnmarshalSecp256k1PrivateKey(key.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	return priv
}

func newEndpointFixture(t *testing.T, ethEnabled, start bool, cfg transport.Config) *endpointFixture {
	t.Helper()
	ethKey, err := identity.GenPrivKey()
	if err != nil {
		t.Fatal(err)
	}
	libKey := toLibp2pPrivKey(t, ethKey)
	packet, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = packet.Close() })

	ep, err := transport.NewEndpoint(ethKey, packet, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ep.Close() })

	lib := ep.Libp2p()
	var eth *transport.Ethp2pTransport
	if ethEnabled {
		eth = ep.Ethp2p()
	}
	if start {
		if err := ep.Start(); err != nil {
			t.Fatal(err)
		}
	}
	return &endpointFixture{ep: ep, lib: lib, eth: eth, packet: packet, ethKey: ethKey, libKey: libKey}
}

func newHost(t *testing.T, lib *transport.Libp2pTransport, libKey ic.PrivKey, opts ...libp2p.Option) host.Host {
	t.Helper()
	hostOpts := append([]libp2p.Option{
		libp2p.Identity(libKey),
		libp2p.Transport(compatlibp2p.NewTransport(lib)),
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/udp/0/quic-v1"),
	}, opts...)
	h, err := libp2p.New(hostOpts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	return h
}

func newHostNode(t *testing.T, ethEnabled bool, cfg transport.Config, opts ...libp2p.Option) *dualNode {
	t.Helper()
	f := newEndpointFixture(t, ethEnabled, true, cfg)
	return &dualNode{endpointFixture: f, host: newHost(t, f.lib, f.libKey, opts...)}
}

func newDirectTransport(t *testing.T, ethEnabled bool, cfg transport.Config, gater connmgr.ConnectionGater, rcmgr network.ResourceManager) (*endpointFixture, tpt.Transport, tpt.Listener, peer.ID) {
	t.Helper()
	f := newEndpointFixture(t, ethEnabled, true, cfg)
	tr, err := compatlibp2p.NewTransport(f.lib)(f.libKey, nil, gater, rcmgr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tr.(io.Closer).Close() })
	ln, err := tr.Listen(ma.StringCast("/ip4/127.0.0.1/udp/0/quic-v1"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	return f, tr, ln, peer.ID(f.ep.PeerID())
}

func installEchoHandler(h host.Host, proto protocol.ID) {
	h.SetStreamHandler(proto, func(s network.Stream) {
		defer s.Close()
		_, _ = io.Copy(s, s)
	})
}

func writeAndClose(t *testing.T, w io.Writer, closeWrite func() error, data []byte) {
	t.Helper()
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := closeWrite(); err != nil {
		t.Fatal(err)
	}
}

func readExpect(t *testing.T, r io.Reader, want []byte, label string) {
	t.Helper()
	got, err := io.ReadAll(r)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("%s = (%x, %v), want %x", label, got, err, want)
	}
}

func checkLibp2pEcho(t *testing.T, ctx context.Context, from, to host.Host, proto protocol.ID, payload []byte) {
	t.Helper()
	s, err := from.NewStream(network.WithNoDial(ctx, "reuse existing connection"), to.ID(), proto)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	var wg sync.WaitGroup
	var writeErr error
	wg.Go(func() {
		_, writeErr = s.Write(payload)
		if closeErr := s.CloseWrite(); writeErr == nil {
			writeErr = closeErr
		}
	})
	got, readErr := io.ReadAll(s)
	wg.Wait()
	if writeErr != nil {
		t.Fatalf("libp2p stream write: %v", writeErr)
	}
	if readErr != nil {
		t.Fatalf("libp2p stream read: %v", readErr)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("libp2p echo payload mismatch: got %d bytes, want %d bytes", len(got), len(payload))
	}
}

func checkEthp2pUniRoundTrip(t *testing.T, ctx context.Context, from, to *transport.Conn, proto wire.Protocol, payload []byte) {
	t.Helper()
	out, err := transporttest.OpenUniStream(ctx, from, proto)
	if err != nil {
		t.Fatal(err)
	}
	writeAndClose(t, out, out.Close, payload)
	in, gotProto, err := transporttest.NextUniStream(ctx, to)
	if err != nil {
		t.Fatal(err)
	}
	if gotProto != proto {
		t.Fatalf("ethp2p uni proto = %d, want %d", gotProto, proto)
	}
	readExpect(t, in, payload, "ethp2p uni read")
}

func checkEthp2pBidiRoundTrip(t *testing.T, ctx context.Context, from, to *transport.Conn, proto wire.Protocol, payload []byte) {
	t.Helper()
	out, err := transporttest.OpenStream(ctx, from, proto)
	if err != nil {
		t.Fatal(err)
	}
	writeAndClose(t, out, out.Close, payload)
	in, gotProto, err := transporttest.NextStream(ctx, to)
	if err != nil {
		t.Fatal(err)
	}
	if gotProto != proto {
		t.Fatalf("ethp2p bidi proto = %d, want %d", gotProto, proto)
	}
	readExpect(t, in, payload, "ethp2p bidi read")
	writeAndClose(t, in, in.Close, payload)
	readExpect(t, out, payload, "ethp2p bidi reply")
}

func waitUntil(t *testing.T, ctx context.Context, desc string, cond func() bool) {
	t.Helper()
	ticker := time.NewTicker(2 * time.Millisecond)
	defer ticker.Stop()
	for {
		if cond() {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s: %v", desc, ctx.Err())
		case <-ticker.C:
		}
	}
}

func waitConnectedness(t *testing.T, ctx context.Context, h host.Host, p peer.ID, want network.Connectedness) {
	t.Helper()
	waitUntil(t, ctx, "connectedness", func() bool {
		return h.Network().Connectedness(p) == want
	})
}

func assertNoPendingEthp2p(t *testing.T, ctx context.Context, eth *transport.Ethp2pTransport) {
	t.Helper()
	shortCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	if c, err := eth.Accept(shortCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unexpected ethp2p connection queued (%v, %v), want empty queue", c, err)
	}
}

func connectDualHosts(t *testing.T, ctx context.Context, cfg transport.Config, echoProto protocol.ID) (nodeA, nodeB *dualNode, ethConnA, ethConnB *transport.Conn) {
	t.Helper()
	nodeA = newHostNode(t, true, cfg)
	nodeB = newHostNode(t, true, cfg)
	if echoProto != "" {
		installEchoHandler(nodeB.host, echoProto)
	}
	if err := nodeA.host.Connect(ctx, peer.AddrInfo{ID: nodeB.host.ID(), Addrs: nodeB.host.Addrs()}); err != nil {
		t.Fatal(err)
	}
	waitConnectedness(t, ctx, nodeA.host, nodeB.host.ID(), network.Connected)
	waitConnectedness(t, ctx, nodeB.host, nodeA.host.ID(), network.Connected)

	var err error
	if ethConnA, err = nodeA.eth.Accept(ctx); err != nil {
		t.Fatal(err)
	}
	if ethConnB, err = nodeB.eth.Accept(ctx); err != nil {
		t.Fatal(err)
	}
	return nodeA, nodeB, ethConnA, ethConnB
}

func TestInteropRealLibp2pExchange(t *testing.T) {
	longProto := protocol.ID("/ethp2p/interop/long-selector/" + strings.Repeat("x", 150))
	payload := make([]byte, 4<<20)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}

	for _, dualDials := range []bool{true, false} {
		name := map[bool]string{true: "dual_dials_stock", false: "stock_dials_dual"}[dualDials]
		t.Run(name, func(t *testing.T) {
			ctx := testContext(t)
			dual := newHostNode(t, true, transport.Interop())
			stockKey, _, err := ic.GenerateSecp256k1Key(rand.Reader)
			if err != nil {
				t.Fatal(err)
			}
			stock, err := libp2p.New(
				libp2p.Identity(stockKey),
				libp2p.Transport(libp2pquic.NewTransport),
				libp2p.ListenAddrStrings("/ip4/127.0.0.1/udp/0/quic-v1"),
			)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = stock.Close() })

			installEchoHandler(dual.host, longProto)
			installEchoHandler(stock, longProto)

			initiator, responder := dual.host, stock
			if !dualDials {
				initiator, responder = stock, dual.host
			}
			if err := initiator.Connect(ctx, peer.AddrInfo{ID: responder.ID(), Addrs: responder.Addrs()}); err != nil {
				t.Fatal(err)
			}
			waitConnectedness(t, ctx, dual.host, stock.ID(), network.Connected)
			waitConnectedness(t, ctx, stock, dual.host.ID(), network.Connected)

			checkLibp2pEcho(t, ctx, initiator, responder, longProto, payload)
			assertNoPendingEthp2p(t, ctx, dual.eth)
		})
	}
}

func TestInteropSymmetricDialOnDualHosts(t *testing.T) {
	echoProto := protocol.ID("/ethp2p/interop/echo/1.0.0")

	for _, tc := range []struct {
		name     string
		strategy transport.StreamClassification
	}{
		{"ClassifyByPrefix", transport.ClassifyByPrefix},
		{"ClassifyByDirection", transport.ClassifyByDirection},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := transport.Interop().WithStreamClassification(tc.strategy)

			t.Run("ethp2p_dial", func(t *testing.T) {
				ctx := testContext(t)
				nodeA := newHostNode(t, true, cfg)
				nodeB := newHostNode(t, true, cfg)
				installEchoHandler(nodeB.host, echoProto)

				ethConnA, err := nodeA.eth.Dial(ctx, nodeB.ep.Addr(), nodeB.ep.PeerID())
				if err != nil {
					t.Fatal(err)
				}
				ethConnB, err := nodeB.eth.Accept(ctx)
				if err != nil {
					t.Fatal(err)
				}
				waitConnectedness(t, ctx, nodeA.host, nodeB.host.ID(), network.Connected)
				waitConnectedness(t, ctx, nodeB.host, nodeA.host.ID(), network.Connected)
				runConcurrentDualTraffic(t, ctx, nodeA, nodeB, ethConnA, ethConnB, echoProto, tc.strategy)
			})

			t.Run("libp2p_symmetric_dial", func(t *testing.T) {
				ctx := testContext(t)
				nodeA, nodeB, ethConnA, ethConnB := connectDualHosts(t, ctx, cfg, echoProto)
				connsA := nodeA.host.Network().ConnsToPeer(nodeB.host.ID())
				if len(connsA) != 1 || connsA[0].Stat().Direction != network.DirOutbound {
					t.Fatalf("nodeA conns = %v, want 1 outbound", connsA)
				}
				if !ethConnA.Outbound() || ethConnB.Outbound() {
					t.Fatalf("outbound flags = (%t, %t), want (true, false)", ethConnA.Outbound(), ethConnB.Outbound())
				}
				if ethConnA.RemotePeerID() != nodeB.ep.PeerID() || ethConnB.RemotePeerID() != nodeA.ep.PeerID() {
					t.Fatalf("unexpected remote peer IDs: A->%x, B->%x", ethConnA.RemotePeerID(), ethConnB.RemotePeerID())
				}
				runConcurrentDualTraffic(t, ctx, nodeA, nodeB, ethConnA, ethConnB, echoProto, tc.strategy)
			})

			if tc.strategy == transport.ClassifyByDirection {
				t.Run("direction_raw_non_0x13_bidi", func(t *testing.T) {
					ctx := testContext(t)
					fA, trA, _, _ := newDirectTransport(t, true, cfg, nil, nil)
					fB, _, lnB, peerB := newDirectTransport(t, true, cfg, nil, nil)

					tptConnA, err := trA.Dial(ctx, lnB.Multiaddr(), peerB)
					if err != nil {
						t.Fatal(err)
					}
					tptConnB, err := lnB.Accept()
					if err != nil {
						t.Fatal(err)
					}
					ethConnA, err := fA.eth.Accept(ctx)
					if err != nil {
						t.Fatal(err)
					}
					ethConnB, err := fB.eth.Accept(ctx)
					if err != nil {
						t.Fatal(err)
					}
					assertBidiDisabled(t, ctx, ethConnA, ethConnB)

					rawPayload := []byte{0x07, 'c', 'u', 's', 't', 'o', 'm', '-', 'b', 'i', 'd', 'i'}
					sOut, err := tptConnA.OpenStream(ctx)
					if err != nil {
						t.Fatal(err)
					}
					writeAndClose(t, sOut, sOut.CloseWrite, rawPayload)
					sIn, err := tptConnB.AcceptStream()
					if err != nil {
						t.Fatal(err)
					}
					readExpect(t, sIn, rawPayload, "raw bidi read")
					writeAndClose(t, sIn, sIn.CloseWrite, rawPayload)
					readExpect(t, sOut, rawPayload, "raw bidi reply")
					checkEthp2pUniRoundTrip(t, ctx, ethConnA, ethConnB, 42, []byte("uni-alongside-raw-bidi"))
				})
			}
		})
	}
}

func runConcurrentDualTraffic(t *testing.T, ctx context.Context, nodeA, nodeB *dualNode, ethConnA, ethConnB *transport.Conn, echoProto protocol.ID, strategy transport.StreamClassification) {
	t.Helper()
	if strategy == transport.ClassifyByDirection {
		assertBidiDisabled(t, ctx, ethConnA, ethConnB)
	} else if !ethConnA.BidiEnabled() || !ethConnA.PreclassifiedBidi() {
		t.Fatal("expected BidiEnabled && PreclassifiedBidi on Prefix strategy")
	}

	var wg sync.WaitGroup
	wg.Go(func() {
		checkLibp2pEcho(t, ctx, nodeA.host, nodeB.host, echoProto, []byte("libp2p-dual-echo-payload"))
	})
	wg.Go(func() {
		checkEthp2pUniRoundTrip(t, ctx, ethConnA, ethConnB, 42, []byte("ethp2p-uni-payload"))
	})
	if strategy == transport.ClassifyByPrefix {
		wg.Go(func() {
			checkEthp2pBidiRoundTrip(t, ctx, ethConnA, ethConnB, 7, []byte("ethp2p-bidi-payload"))
		})
	}
	wg.Wait()

	if len(nodeA.host.Network().ConnsToPeer(nodeB.host.ID())) != 1 || len(nodeB.host.Network().ConnsToPeer(nodeA.host.ID())) != 1 {
		t.Fatal("expected 1 libp2p connection per side after dual traffic")
	}
}

func assertBidiDisabled(t *testing.T, ctx context.Context, connA, connB *transport.Conn) {
	t.Helper()
	for _, c := range []*transport.Conn{connA, connB} {
		if c.BidiEnabled() || c.PreclassifiedBidi() {
			t.Fatal("expected BidiEnabled=false and PreclassifiedBidi=false in ClassifyByDirection")
		}
		if _, err := c.OpenStream(ctx); !errors.Is(err, transport.ErrBidiDisabled) {
			t.Fatalf("OpenStream error = %v, want ErrBidiDisabled", err)
		}
		if _, err := c.AcceptStream(ctx); !errors.Is(err, transport.ErrBidiDisabled) {
			t.Fatalf("AcceptStream error = %v, want ErrBidiDisabled", err)
		}
	}
}

func TestInteropAsymmetricFateSharing(t *testing.T) {
	echoProto := protocol.ID("/ethp2p/interop/fate/1.0.0")

	t.Run("close_libp2p_keeps_ethp2p_live", func(t *testing.T) {
		ctx := testContext(t)
		nodeA, nodeB, ethConnA, ethConnB := connectDualHosts(t, ctx, transport.Interop(), echoProto)
		checkLibp2pEcho(t, ctx, nodeA.host, nodeB.host, echoProto, []byte("before-close-peer"))

		if err := nodeA.host.Network().ClosePeer(nodeB.host.ID()); err != nil {
			t.Fatal(err)
		}
		waitConnectedness(t, ctx, nodeA.host, nodeB.host.ID(), network.NotConnected)
		if ethConnA.Context().Err() != nil || ethConnB.Context().Err() != nil {
			t.Fatal("ethp2p connection closed when libp2p closed")
		}
		checkEthp2pUniRoundTrip(t, ctx, ethConnA, ethConnB, 42, []byte("still-alive-a-to-b"))
		checkEthp2pUniRoundTrip(t, ctx, ethConnB, ethConnA, 42, []byte("still-alive-b-to-a"))
	})

	t.Run("close_ethp2p_drops_both_libp2p_hosts", func(t *testing.T) {
		ctx := testContext(t)
		nodeA, nodeB, ethConnA, ethConnB := connectDualHosts(t, ctx, transport.Interop(), "")

		ethConnA.CloseWithCode(wire.Duplicate)
		select {
		case <-ethConnB.Context().Done():
		case <-ctx.Done():
			t.Fatal("ethConnB did not close after CloseWithCode(wire.Duplicate)")
		}
		closed, ok := errors.AsType[*transport.ConnClosedError](context.Cause(ethConnB.Context()))
		if !ok || closed.Code != wire.Duplicate || !closed.Remote {
			t.Fatalf("ethConnB close cause = %v, want remote Duplicate", context.Cause(ethConnB.Context()))
		}
		waitConnectedness(t, ctx, nodeA.host, nodeB.host.ID(), network.NotConnected)
		waitConnectedness(t, ctx, nodeB.host, nodeA.host.ID(), network.NotConnected)
	})
}

func TestInteropRejectsKeyMismatchAndPSK(t *testing.T) {
	f := newEndpointFixture(t, false, true, transport.Interop())
	otherEthKey, err := identity.GenPrivKey()
	if err != nil {
		t.Fatal(err)
	}
	otherLibKey := toLibp2pPrivKey(t, otherEthKey)
	edKey, _, err := ic.GenerateEd25519Key(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	psk := make([]byte, 32)
	if _, err := rand.Read(psk); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name string
		lib  *transport.Libp2pTransport
		key  ic.PrivKey
		psk  []byte
	}{
		{"nil_transport", nil, f.libKey, nil},
		{"nil_key", f.lib, nil, nil},
		{"mismatched_secp256k1", f.lib, otherLibKey, nil},
		{"mismatched_ed25519", f.lib, edKey, nil},
		{"non_empty_psk", f.lib, f.libKey, psk},
	} {
		if _, err := compatlibp2p.NewTransport(tc.lib)(tc.key, tc.psk, nil, nil); err == nil {
			t.Fatalf("%s: expected error from NewTransport", tc.name)
		}
	}

	if _, err := libp2p.New(libp2p.Identity(otherLibKey), libp2p.Transport(compatlibp2p.NewTransport(f.lib))); err == nil {
		t.Fatal("libp2p.New succeeded with mismatched identity key")
	}
	if _, err := libp2p.New(libp2p.Identity(f.libKey), libp2p.PrivateNetwork(psk), libp2p.Transport(compatlibp2p.NewTransport(f.lib))); err == nil {
		t.Fatal("libp2p.New succeeded with non-empty PSK")
	}
}

type testGater struct {
	allowAccept  atomic.Bool
	allowSecured atomic.Bool
}

func newAllowingGater() *testGater {
	g := &testGater{}
	g.allowAccept.Store(true)
	g.allowSecured.Store(true)
	return g
}

func (g *testGater) InterceptPeerDial(peer.ID) bool               { return true }
func (g *testGater) InterceptAddrDial(peer.ID, ma.Multiaddr) bool { return true }
func (g *testGater) InterceptAccept(network.ConnMultiaddrs) bool  { return g.allowAccept.Load() }
func (g *testGater) InterceptSecured(network.Direction, peer.ID, network.ConnMultiaddrs) bool {
	return g.allowSecured.Load()
}
func (g *testGater) InterceptUpgraded(network.Conn) (bool, control.DisconnectReason) {
	return true, 0
}

func assertClosedGated(t *testing.T, err error) {
	t.Helper()
	if ce, ok := errors.AsType[*network.ConnError](err); ok && ce.ErrorCode == network.ConnGated && ce.Remote {
		return
	}
	if ae, ok := errors.AsType[*quic.ApplicationError](err); ok && ae.ErrorCode == quic.ApplicationErrorCode(network.ConnGated) && ae.Remote {
		return
	}
	t.Fatalf("error = %v (%T), want remote ConnGated", err, err)
}

func TestInteropConnectionGater(t *testing.T) {
	t.Run("outbound_gater_denial", func(t *testing.T) {
		ctx := testContext(t)
		clientGater := newAllowingGater()
		clientGater.allowSecured.Store(false)

		_, clientTr, _, _ := newDirectTransport(t, false, transport.Interop(), clientGater, nil)
		_, _, serverLn, serverPeer := newDirectTransport(t, false, transport.Interop(), nil, nil)

		acceptedCh := make(chan tpt.CapableConn, 1)
		go func() {
			for {
				c, err := serverLn.Accept()
				if err != nil {
					return
				}
				acceptedCh <- c
			}
		}()

		if _, err := clientTr.Dial(ctx, serverLn.Multiaddr(), serverPeer); err == nil || !strings.Contains(err.Error(), "connection gated") {
			t.Fatalf("gated Dial err = %v, want connection gated", err)
		}
		select {
		case serverConn := <-acceptedCh:
			s, err := serverConn.AcceptStream()
			if err == nil {
				_, err = s.Read(make([]byte, 1))
			}
			assertClosedGated(t, err)
			_ = serverConn.Close()
		case <-time.After(150 * time.Millisecond):
		}

		clientGater.allowSecured.Store(true)
		conn, err := clientTr.Dial(ctx, serverLn.Multiaddr(), serverPeer)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		serverConn := <-acceptedCh
		defer serverConn.Close()
	})

	t.Run("inbound_gater_denial", func(t *testing.T) {
		for _, tc := range []struct {
			name         string
			allowAccept  bool
			allowSecured bool
		}{
			{"intercept_accept", false, true},
			{"intercept_secured", true, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := testContext(t)
				serverGater := newAllowingGater()
				serverGater.allowAccept.Store(tc.allowAccept)
				serverGater.allowSecured.Store(tc.allowSecured)

				_, _, serverLn, serverPeer := newDirectTransport(t, false, transport.Interop(), serverGater, nil)
				_, clientTr, _, clientPeer := newDirectTransport(t, false, transport.Interop(), nil, nil)

				type acceptRes struct {
					conn tpt.CapableConn
					err  error
				}
				acceptCh := make(chan acceptRes, 1)
				go func() {
					c, err := serverLn.Accept()
					acceptCh <- acceptRes{c, err}
				}()

				c, err := clientTr.Dial(ctx, serverLn.Multiaddr(), serverPeer)
				if err == nil {
					defer c.Close()
					_, err = c.AcceptStream()
				}
				assertClosedGated(t, err)

				select {
				case res := <-acceptCh:
					t.Fatalf("server Accept returned gated connection (%v, %v)", res.conn, res.err)
				case <-time.After(50 * time.Millisecond):
				}

				serverGater.allowAccept.Store(true)
				serverGater.allowSecured.Store(true)

				good, err := clientTr.Dial(ctx, serverLn.Multiaddr(), serverPeer)
				if err != nil {
					t.Fatal(err)
				}
				defer good.Close()

				res := <-acceptCh
				if res.err != nil {
					t.Fatal(res.err)
				}
				defer res.conn.Close()
				if res.conn.RemotePeer() != clientPeer {
					t.Fatalf("accepted peer = %s, want %s", res.conn.RemotePeer(), clientPeer)
				}
			})
		}
	})

	t.Run("host_level_gater_denial", func(t *testing.T) {
		ctx := testContext(t)
		outboundGater := newAllowingGater()
		outboundGater.allowSecured.Store(false)
		inboundGater := newAllowingGater()

		nodeA := newHostNode(t, false, transport.Interop(), libp2p.ConnectionGater(outboundGater))
		nodeB := newHostNode(t, false, transport.Interop(), libp2p.ConnectionGater(inboundGater))

		if err := nodeA.host.Connect(ctx, peer.AddrInfo{ID: nodeB.host.ID(), Addrs: nodeB.host.Addrs()}); err == nil {
			t.Fatal("Connect succeeded despite outbound InterceptSecured denial")
		}
		if len(nodeA.host.Network().ConnsToPeer(nodeB.host.ID())) != 0 {
			t.Fatal("hostA kept a connection despite outbound gater denial")
		}

		nodeA.host.Network().(*swarm.Swarm).Backoff().Clear(nodeB.host.ID())
		outboundGater.allowSecured.Store(true)
		inboundGater.allowAccept.Store(false)

		_ = nodeA.host.Connect(ctx, peer.AddrInfo{ID: nodeB.host.ID(), Addrs: nodeB.host.Addrs()})
		waitConnectedness(t, ctx, nodeB.host, nodeA.host.ID(), network.NotConnected)
		waitConnectedness(t, ctx, nodeA.host, nodeB.host.ID(), network.NotConnected)

		nodeA.host.Network().(*swarm.Swarm).Backoff().Clear(nodeB.host.ID())
		inboundGater.allowAccept.Store(true)
		if err := nodeA.host.Connect(ctx, peer.AddrInfo{ID: nodeB.host.ID(), Addrs: nodeB.host.Addrs()}); err != nil {
			t.Fatal(err)
		}
	})
}

type trackingScope struct {
	network.NullScope
	doneCount atomic.Int32
}

func (s *trackingScope) Done() { s.doneCount.Add(1) }

type trackingRcmgr struct {
	network.NullResourceManager
	lastScope atomic.Pointer[trackingScope]
}

func (r *trackingRcmgr) OpenConnection(network.Direction, bool, ma.Multiaddr) (network.ConnManagementScope, error) {
	s := &trackingScope{}
	r.lastScope.Store(s)
	return s, nil
}

func TestInteropTransportMethodsAndResourceScope(t *testing.T) {
	ctx := testContext(t)
	rcmgrA, rcmgrB := &trackingRcmgr{}, &trackingRcmgr{}
	_, trA, lnA, peerA := newDirectTransport(t, false, transport.Interop(), nil, rcmgrA)
	_, _, lnB, peerB := newDirectTransport(t, false, transport.Interop(), nil, rcmgrB)

	if trA.Proxy() {
		t.Fatal("Proxy() = true, want false")
	}
	if got := trA.Protocols(); len(got) != 1 || got[0] != ma.P_QUIC_V1 {
		t.Fatalf("Protocols() = %v, want [P_QUIC_V1]", got)
	}
	if o, ok := trA.(interface{ ListenOrder() int }); !ok || o.ListenOrder() != 1 {
		t.Fatalf("ListenOrder() = (%v, %v), want 1", o, ok)
	}
	if s, ok := trA.(interface{ String() string }); !ok || s.String() != "ethp2p-quic" {
		t.Fatalf("String() = (%v, %v), want ethp2p-quic", s, ok)
	}
	if !trA.CanDial(ma.StringCast("/ip4/127.0.0.1/udp/1234/quic-v1")) {
		t.Fatal("CanDial rejected /ip4/.../udp/.../quic-v1")
	}
	if trA.CanDial(ma.StringCast("/ip4/127.0.0.1/tcp/1234")) || trA.CanDial(ma.StringCast("/ip4/127.0.0.1/udp/1234/quic")) {
		t.Fatal("CanDial accepted non-quic-v1 multiaddr")
	}
	if _, err := trA.Dial(ctx, ma.StringCast("/ip4/127.0.0.1/tcp/1234"), peerB); err == nil {
		t.Fatal("Dial accepted /tcp multiaddr")
	}
	if _, err := trA.Listen(ma.StringCast("/ip4/127.0.0.1/tcp/0")); err == nil {
		t.Fatal("Listen accepted /tcp multiaddr")
	}

	cA, err := trA.Dial(ctx, lnB.Multiaddr(), peerB)
	if err != nil {
		t.Fatal(err)
	}
	cB, err := lnB.Accept()
	if err != nil {
		t.Fatal(err)
	}
	if cA.LocalPeer() != peerA || cA.RemotePeer() != peerB {
		t.Fatalf("cA peers = (%s, %s), want (%s, %s)", cA.LocalPeer(), cA.RemotePeer(), peerA, peerB)
	}
	if cA.ConnState().Transport != "quic-v1" || cB.ConnState().Transport != "quic-v1" {
		t.Fatal("ConnState.Transport mismatch")
	}
	var qconn *quic.Conn
	var libConn transport.Libp2pConn
	if !cA.As(&qconn) || qconn == nil || !cA.As(&libConn) || libConn == nil {
		t.Fatal("As(**quic.Conn / *transport.Libp2pConn) failed")
	}

	strA, err := cA.OpenStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := strA.ResetWithError(42); err != nil {
		t.Fatal(err)
	}
	strB, err := cB.AcceptStream()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(strB); err == nil {
		t.Fatal("expected stream error after remote reset")
	} else if se, ok := errors.AsType[*network.StreamError](err); !ok || se.ErrorCode != 42 || !se.Remote {
		t.Fatalf("reset read err = %v, want remote StreamError(42)", err)
	}

	for range 3 {
		_ = cA.Close()
		_ = cA.CloseWithError(network.ConnShutdown)
		_ = cB.Close()
	}
	if !cA.IsClosed() {
		t.Fatal("cA.IsClosed() = false after Close")
	}
	if rcmgrA.lastScope.Load().doneCount.Load() != 1 || rcmgrB.lastScope.Load().doneCount.Load() != 1 {
		t.Fatal("expected scope.Done() exactly once per side")
	}

	if err := lnA.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := lnA.Accept(); !errors.Is(err, tpt.ErrListenerClosed) {
		t.Fatalf("Accept after Close = %v, want ErrListenerClosed", err)
	}
}

type fullStackNode struct {
	*endpointFixture
	stack   *ethp2p.Stack
	engine  *broadcast.Engine
	channel *broadcast.Channel[*rs.ChunkIdent, *rs.Bitmap]
	recvCh  chan broadcast.FullMessage
	host    host.Host
}

func newFullStackNode(t *testing.T, cfg transport.Config) *fullStackNode {
	t.Helper()
	f := newEndpointFixture(t, true, false, cfg)

	stack, err := ethp2p.NewStack(f.eth, ethp2p.Config{PrivKey: f.ethKey})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stack.Close() })
	reg, err := stack.Register(broadcast.Protocol)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.ep.Start(); err != nil {
		t.Fatal(err)
	}
	if err := stack.Start(); err != nil {
		t.Fatal(err)
	}

	engine := broadcast.NewEngine(broadcast.EngineConfig{})
	t.Cleanup(func() { _ = engine.Close() })
	channel, err := broadcast.AttachChannel(engine, "full-stack", rs.NewScheme(rs.DefaultConfig()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(channel.Stop)
	recvCh := make(chan broadcast.FullMessage, 16)
	if err := channel.Subscribe(recvCh); err != nil {
		t.Fatal(err)
	}

	serveCtx, cancelServe := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	wg.Go(func() { _ = ethp2p.Serve(serveCtx, stack, nil) })
	wg.Go(func() { _ = engine.Serve(serveCtx, reg) })
	t.Cleanup(func() { cancelServe(); wg.Wait() })

	return &fullStackNode{
		endpointFixture: f,
		stack:           stack,
		engine:          engine,
		channel:         channel,
		recvCh:          recvCh,
		host:            newHost(t, f.lib, f.libKey),
	}
}

func TestInteropFullStackBroadcastSymmetricDial(t *testing.T) {
	echoProto := protocol.ID("/ethp2p/interop/full-stack-echo/1.0.0")

	for _, tc := range []struct {
		name     string
		strategy transport.StreamClassification
	}{
		{"ClassifyByPrefix", transport.ClassifyByPrefix},
		{"ClassifyByDirection", transport.ClassifyByDirection},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := testContext(t)
			cfg := transport.Interop().WithStreamClassification(tc.strategy)
			nodeA := newFullStackNode(t, cfg)
			nodeB := newFullStackNode(t, cfg)
			installEchoHandler(nodeB.host, echoProto)

			if err := nodeA.host.Connect(ctx, peer.AddrInfo{ID: nodeB.host.ID(), Addrs: nodeB.host.Addrs()}); err != nil {
				t.Fatal(err)
			}
			waitUntil(t, ctx, "nodeA outbound stack conn", func() bool {
				conns := nodeA.stack.Stats().Connections
				return len(conns) == 1 && conns[0].Peer == nodeB.ep.PeerID() && conns[0].Outbound
			})
			waitUntil(t, ctx, "nodeB inbound stack conn", func() bool {
				conns := nodeB.stack.Stats().Connections
				return len(conns) == 1 && conns[0].Peer == nodeA.ep.PeerID() && !conns[0].Outbound
			})

			bcastPayload := make([]byte, 4096)
			for i := range bcastPayload {
				bcastPayload[i] = byte(i*17 + 3)
			}
			const msgID = broadcast.MessageID("full-stack-msg-1")

			var wg sync.WaitGroup
			var bcastErr error
			wg.Go(func() {
				checkLibp2pEcho(t, ctx, nodeA.host, nodeB.host, echoProto, []byte("full-stack-libp2p-echo-payload"))
			})
			wg.Go(func() {
				if err := nodeA.channel.Publish(msgID, bcastPayload); err != nil {
					bcastErr = err
					return
				}
				select {
				case msg := <-nodeB.recvCh:
					if msg.ChannelID != "full-stack" || msg.MessageID != msgID || !bytes.Equal(msg.Data, bcastPayload) {
						bcastErr = errors.New("broadcast message mismatch")
					}
				case <-ctx.Done():
					bcastErr = ctx.Err()
				}
			})
			wg.Wait()
			if bcastErr != nil {
				t.Fatal(bcastErr)
			}

			if len(nodeA.host.Network().ConnsToPeer(nodeB.host.ID())) != 1 || len(nodeB.host.Network().ConnsToPeer(nodeA.host.ID())) != 1 {
				t.Fatal("expected 1 libp2p connection per side after dual traffic")
			}
		})
	}
}
