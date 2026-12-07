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

	compatlibp2p "github.com/ethp2p/ethp2p/compat/libp2p"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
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
	ma "github.com/multiformats/go-multiaddr"
	manet "github.com/multiformats/go-multiaddr/net"
	"github.com/quic-go/quic-go"
)

type dualNode struct {
	key  *identity.PrivKey
	pc   net.PacketConn
	ep   *transport.Endpoint
	host host.Host
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func newDualNode(t *testing.T, cfg transport.Config, opts ...libp2p.Option) *dualNode {
	t.Helper()
	key, err := identity.GenPrivKey()
	if err != nil {
		t.Fatal(err)
	}
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ep, hostOpt, err := compatlibp2p.NewEndpoint(key, pc, cfg)
	if err != nil {
		_ = pc.Close()
		t.Fatal(err)
	}
	allOpts := append([]libp2p.Option{hostOpt}, opts...)
	h, err := libp2p.New(allOpts...)
	if err != nil {
		_ = ep.Close()
		_ = pc.Close()
		t.Fatal(err)
	}
	if err := ep.Start(); err != nil {
		_ = h.Close()
		_ = ep.Close()
		_ = pc.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = h.Close()
		_ = ep.Close()
		_ = pc.Close()
	})
	return &dualNode{key: key, pc: pc, ep: ep, host: h}
}

func (n *dualNode) addrInfo() peer.AddrInfo {
	return peer.AddrInfo{ID: n.host.ID(), Addrs: n.host.Addrs()}
}

func newStockLibp2pHost(t *testing.T, secp256k1Key bool) host.Host {
	t.Helper()
	opts := []libp2p.Option{
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/udp/0/quic-v1"),
	}
	if secp256k1Key {
		key, _, err := ic.GenerateSecp256k1Key(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		opts = append(opts, libp2p.Identity(key))
	}
	h, err := libp2p.New(opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	return h
}

func newDirectTransport(
	t *testing.T,
	cfg transport.Config,
	gater connmgr.ConnectionGater,
	rcmgr network.ResourceManager,
) (*transport.Endpoint, tpt.Transport, tpt.Listener, peer.ID) {
	t.Helper()
	key, err := identity.GenPrivKey()
	if err != nil {
		t.Fatal(err)
	}
	lpKey, err := ic.UnmarshalSecp256k1PrivateKey(key.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ep, err := transport.NewEndpoint(key, pc, cfg)
	if err != nil {
		_ = pc.Close()
		t.Fatal(err)
	}
	lib := ep.EnableLibp2p()
	ep.SetNativeAtCapacity(true)
	if err := ep.Start(); err != nil {
		_ = ep.Close()
		_ = pc.Close()
		t.Fatal(err)
	}
	tr, err := compatlibp2p.NewTransport(lib)(lpKey, nil, gater, rcmgr)
	if err != nil {
		_ = ep.Close()
		_ = pc.Close()
		t.Fatal(err)
	}
	ln, err := tr.Listen(ma.StringCast("/ip4/127.0.0.1/udp/0/quic-v1"))
	if err != nil {
		_ = tr.(io.Closer).Close()
		_ = ep.Close()
		_ = pc.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = ln.Close()
		_ = tr.(io.Closer).Close()
		_ = ep.Close()
		_ = pc.Close()
	})
	return ep, tr, ln, peer.ID(ep.PeerID())
}

func quicUDPAddr(t *testing.T, h host.Host) *net.UDPAddr {
	t.Helper()
	quicV1 := ma.StringCast("/quic-v1")
	for _, addr := range h.Addrs() {
		if _, err := addr.ValueForProtocol(ma.P_QUIC_V1); err != nil {
			continue
		}
		na, err := manet.ToNetAddr(addr.Decapsulate(quicV1))
		if err != nil {
			continue
		}
		if ua, ok := na.(*net.UDPAddr); ok {
			return ua
		}
	}
	t.Fatalf("no /quic-v1 UDP address found in %v", h.Addrs())
	return nil
}

func installEchoHandler(h host.Host, proto protocol.ID) {
	h.SetStreamHandler(proto, func(s network.Stream) {
		defer s.Close()
		_, _ = io.Copy(s, s)
	})
}

func waitConnEvent(t *testing.T, ctx context.Context, h host.Host, p peer.ID, want network.Connectedness) {
	t.Helper()
	ch := make(chan struct{}, 1)
	signal := func() {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	nb := &network.NotifyBundle{
		ConnectedF: func(_ network.Network, c network.Conn) {
			if c.RemotePeer() == p {
				signal()
			}
		},
		DisconnectedF: func(_ network.Network, c network.Conn) {
			if c.RemotePeer() == p {
				signal()
			}
		},
	}
	h.Network().Notify(nb)
	defer h.Network().StopNotify(nb)

	for h.Network().Connectedness(p) != want {
		select {
		case <-ch:
		case <-ctx.Done():
			t.Fatalf("timed out waiting for peer %s connectedness=%v (got %v): %v",
				p, want, h.Network().Connectedness(p), ctx.Err())
		}
	}
}

type asyncResult[T any] struct {
	v   T
	err error
}

func startAsync[T any](fn func() (T, error)) <-chan asyncResult[T] {
	ch := make(chan asyncResult[T], 1)
	go func() {
		v, err := fn()
		ch <- asyncResult[T]{v: v, err: err}
	}()
	return ch
}

// connectDualViaHost dials nodeA.host -> nodeB.host and releases both native views.
func connectDualViaHost(t *testing.T, ctx context.Context, nodeA, nodeB *dualNode) (ethConnA, ethConnB *transport.Conn) {
	t.Helper()
	acceptA := startAsync(func() (*transport.Conn, error) {
		c, err := nodeA.ep.Accept(ctx)
		if err == nil {
			c.ReleaseLibp2p()
		}
		return c, err
	})
	acceptB := startAsync(func() (*transport.Conn, error) {
		c, err := nodeB.ep.Accept(ctx)
		if err == nil {
			c.ReleaseLibp2p()
		}
		return c, err
	})
	if err := nodeA.host.Connect(ctx, nodeB.addrInfo()); err != nil {
		t.Fatalf("host.Connect: %v", err)
	}
	resA := <-acceptA
	if resA.err != nil {
		t.Fatalf("nodeA.ep.Accept: %v", resA.err)
	}
	resB := <-acceptB
	if resB.err != nil {
		t.Fatalf("nodeB.ep.Accept: %v", resB.err)
	}
	waitConnEvent(t, ctx, nodeA.host, nodeB.host.ID(), network.Connected)
	waitConnEvent(t, ctx, nodeB.host, nodeA.host.ID(), network.Connected)
	return resA.v, resB.v
}

// connectDualViaNative dials nodeA.ep -> nodeB.ep and releases both libp2p views.
func connectDualViaNative(t *testing.T, ctx context.Context, nodeA, nodeB *dualNode) (ethConnA, ethConnB *transport.Conn) {
	t.Helper()
	acceptB := startAsync(func() (*transport.Conn, error) {
		return nodeB.ep.Accept(ctx)
	})
	ethConnA, err := nodeA.ep.Dial(ctx, nodeB.ep.Addr(), nodeB.ep.PeerID())
	if err != nil {
		t.Fatalf("ep.Dial: %v", err)
	}
	resB := <-acceptB
	if resB.err != nil {
		t.Fatalf("nodeB.ep.Accept: %v", resB.err)
	}
	ethConnB = resB.v

	ethConnA.ReleaseLibp2p()
	ethConnB.ReleaseLibp2p()

	waitConnEvent(t, ctx, nodeA.host, nodeB.host.ID(), network.Connected)
	waitConnEvent(t, ctx, nodeB.host, nodeA.host.ID(), network.Connected)
	return ethConnA, ethConnB
}

func checkLibp2pEcho(t *testing.T, ctx context.Context, from, to host.Host, proto protocol.ID, payload []byte) {
	t.Helper()
	s, err := from.NewStream(network.WithNoDial(ctx, "reuse existing connection"), to.ID(), proto)
	if err != nil {
		t.Fatalf("NewStream: %v", err)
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

func checkEthp2pUniRoundTrip(t *testing.T, ctx context.Context, from, to *transport.Conn, payload []byte) {
	t.Helper()
	acceptCh := startAsync(func() (*quic.ReceiveStream, error) {
		return to.AcceptUniStream(ctx)
	})
	out, err := from.OpenUniStream(ctx)
	if err != nil {
		t.Fatalf("OpenUniStream: %v", err)
	}
	if _, err := out.Write(payload); err != nil {
		t.Fatalf("uni write: %v", err)
	}
	if err := out.Close(); err != nil {
		t.Fatalf("uni close: %v", err)
	}
	res := <-acceptCh
	if res.err != nil {
		t.Fatalf("AcceptUniStream: %v", res.err)
	}
	got, err := io.ReadAll(res.v)
	if err != nil {
		t.Fatalf("uni read: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("uni payload mismatch: got %q, want %q", got, payload)
	}
}

func checkEthp2pBidiRoundTrip(t *testing.T, ctx context.Context, from, to *transport.Conn, proto wire.Protocol, payload []byte) {
	t.Helper()
	wireReq := append(wire.AppendHeader(nil, proto), payload...)
	acceptCh := startAsync(func() (*quic.Stream, error) {
		return to.AcceptStream(ctx)
	})
	out, err := from.OpenStream(ctx)
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	if _, err := out.Write(wireReq); err != nil {
		t.Fatalf("bidi write req: %v", err)
	}
	if err := out.Close(); err != nil {
		t.Fatalf("bidi close req: %v", err)
	}
	res := <-acceptCh
	if res.err != nil {
		t.Fatalf("AcceptStream: %v", res.err)
	}
	gotReq, err := io.ReadAll(res.v)
	if err != nil {
		t.Fatalf("bidi read req: %v", err)
	}
	if !bytes.Equal(gotReq, wireReq) {
		t.Fatalf("bidi req mismatch: got %x, want %x", gotReq, wireReq)
	}
	if _, err := res.v.Write(payload); err != nil {
		t.Fatalf("bidi write resp: %v", err)
	}
	if err := res.v.Close(); err != nil {
		t.Fatalf("bidi close resp: %v", err)
	}
	gotResp, err := io.ReadAll(out)
	if err != nil {
		t.Fatalf("bidi read resp: %v", err)
	}
	if !bytes.Equal(gotResp, payload) {
		t.Fatalf("bidi resp mismatch: got %x, want %x", gotResp, payload)
	}
}

func checkEthp2pDatagramRoundTrip(t *testing.T, ctx context.Context, from, to *transport.Conn, payload []byte) {
	t.Helper()
	if maxDG := from.MaxDatagramSize(); maxDG < len(payload) {
		t.Fatalf("MaxDatagramSize() = %d, want >= %d", maxDG, len(payload))
	}
	recvCh := startAsync(func() ([]byte, error) {
		return to.ReceiveDatagram(ctx)
	})
	if err := from.SendDatagram(payload); err != nil {
		t.Fatalf("SendDatagram: %v", err)
	}
	res := <-recvCh
	if res.err != nil {
		t.Fatalf("ReceiveDatagram: %v", res.err)
	}
	if !bytes.Equal(res.v, payload) {
		t.Fatalf("datagram mismatch: got %q, want %q", res.v, payload)
	}
}

func unwrapLibp2pConn(t *testing.T, nc network.Conn) transport.Libp2pConn {
	t.Helper()
	var lc transport.Libp2pConn
	if !nc.As(&lc) || lc == nil {
		t.Fatalf("network.Conn.As(*transport.Libp2pConn) failed for %T", nc)
	}
	return lc
}

// assertNativeAcceptQueueEmpty uses a fresh native dial from probe as a FIFO
// barrier to prove deterministically (without sleeping) that target.ep.Accept
// had no prior connection queued.
func assertNativeAcceptQueueEmpty(t *testing.T, ctx context.Context, target, probe *dualNode) {
	t.Helper()
	acceptCh := startAsync(func() (*transport.Conn, error) {
		return target.ep.Accept(ctx)
	})
	probeConn, err := probe.ep.Dial(ctx, target.ep.Addr(), target.ep.PeerID())
	if err != nil {
		t.Fatalf("probe.ep.Dial: %v", err)
	}
	defer func() { _ = probeConn.CloseWithCode(wire.Closing) }()
	res := <-acceptCh
	if res.err != nil {
		t.Fatalf("target.ep.Accept(probe): %v", res.err)
	}
	defer func() { _ = res.v.CloseWithCode(wire.Closing) }()
	if res.v.RemotePeer() != probe.ep.PeerID() {
		t.Fatalf("unexpected earlier native conn queued from peer %x, want probe %x",
			[]byte(res.v.RemotePeer()), []byte(probe.ep.PeerID()))
	}
}

// TestStockLibp2pDualSharedSingleConn verifies G1: both native ep.Dial and
// stock libp2p host.Connect establish both views over ONE physical QUIC
// connection (identical local/remote UDP addrs, 1 QUIC conn byte accounting)
// while running libp2p bidi, ethp2p uni, and ethp2p datagrams concurrently.
func TestStockLibp2pDualSharedSingleConn(t *testing.T) {
	const echoProto = protocol.ID("/ethp2p/compat/echo/1.0.0")

	profiles := []struct {
		name    string
		profile transport.Profile
		alpn    string
	}{
		{"ProfilePrefix", transport.ProfilePrefix, transport.AlpnEthp2pPrefix},
		{"ProfileDirection", transport.ProfileDirection, transport.AlpnEthp2pDir},
	}

	for _, pf := range profiles {
		t.Run(pf.name, func(t *testing.T) {
			cfg := transport.Interop().WithProfiles(pf.profile)

			for _, viaHost := range []bool{false, true} {
				dialName := "native_dial"
				if viaHost {
					dialName = "host_connect"
				}
				t.Run(dialName, func(t *testing.T) {
					ctx := testContext(t)
					nodeA := newDualNode(t, cfg)
					nodeB := newDualNode(t, cfg)
					installEchoHandler(nodeB.host, echoProto)

					if nodeA.host.ID() != peer.ID(nodeA.ep.PeerID()) || nodeB.host.ID() != peer.ID(nodeB.ep.PeerID()) {
						t.Fatal("NewEndpoint host ID mismatch with transport.Endpoint PeerID")
					}

					var ethConnA, ethConnB *transport.Conn
					if viaHost {
						ethConnA, ethConnB = connectDualViaHost(t, ctx, nodeA, nodeB)
					} else {
						ethConnA, ethConnB = connectDualViaNative(t, ctx, nodeA, nodeB)
					}

					if ethConnA.Profile() != pf.profile || ethConnB.Profile() != pf.profile {
						t.Fatalf("profiles = (%v, %v), want %v", ethConnA.Profile(), ethConnB.Profile(), pf.profile)
					}
					if !ethConnA.Outbound() || ethConnB.Outbound() {
						t.Fatalf("outbound = (%t, %t), want (true, false)", ethConnA.Outbound(), ethConnB.Outbound())
					}
					if ethConnA.RemotePeer() != nodeB.ep.PeerID() || ethConnB.RemotePeer() != nodeA.ep.PeerID() {
						t.Fatal("ethp2p RemotePeer mismatch")
					}

					connsA := nodeA.host.Network().ConnsToPeer(nodeB.host.ID())
					connsB := nodeB.host.Network().ConnsToPeer(nodeA.host.ID())
					if len(connsA) != 1 || len(connsB) != 1 {
						t.Fatalf("libp2p conn counts = (%d, %d), want (1, 1)", len(connsA), len(connsB))
					}
					if viaHost && connsA[0].Stat().Direction != network.DirOutbound {
						t.Fatalf("host.Connect direction = %v, want DirOutbound", connsA[0].Stat().Direction)
					}

					// Prove single physical QUIC connection: dual view hides raw *quic.Conn,
					// reports exact negotiated ethp2p ALPN, and shares identical UDP addrs.
					var rawQC *quic.Conn
					if connsA[0].As(&rawQC) || connsB[0].As(&rawQC) {
						t.Fatal("dual connection exposed raw *quic.Conn via As")
					}
					lcA := unwrapLibp2pConn(t, connsA[0])
					lcB := unwrapLibp2pConn(t, connsB[0])
					if gotA, gotB := lcA.ConnectionState().TLS.NegotiatedProtocol, lcB.ConnectionState().TLS.NegotiatedProtocol; gotA != pf.alpn || gotB != pf.alpn {
						t.Fatalf("negotiated ALPN = (%q, %q), want %q", gotA, gotB, pf.alpn)
					}
					if lcA.LocalAddr().String() != ethConnA.LocalAddr().String() || lcA.RemoteAddr().String() != ethConnA.RemoteAddr().String() {
						t.Fatalf("nodeA addr mismatch: libp2p=(%s->%s) ethp2p=(%s->%s)",
							lcA.LocalAddr(), lcA.RemoteAddr(), ethConnA.LocalAddr(), ethConnA.RemoteAddr())
					}
					if lcB.LocalAddr().String() != ethConnB.LocalAddr().String() || lcB.RemoteAddr().String() != ethConnB.RemoteAddr().String() {
						t.Fatalf("nodeB addr mismatch: libp2p=(%s->%s) ethp2p=(%s->%s)",
							lcB.LocalAddr(), lcB.RemoteAddr(), ethConnB.LocalAddr(), ethConnB.RemoteAddr())
					}
					if ethConnA.LocalAddr().String() != ethConnB.RemoteAddr().String() || ethConnA.RemoteAddr().String() != ethConnB.LocalAddr().String() {
						t.Fatalf("cross-peer UDP addr mismatch: A=(%s->%s) B=(%s->%s)",
							ethConnA.LocalAddr(), ethConnA.RemoteAddr(), ethConnB.LocalAddr(), ethConnB.RemoteAddr())
					}

					// Prove both views literally share one *quic.Conn by verifying ethConnA.Traffic()
					// accounts for a 32 KiB stock libp2p echo while ethp2p is idle.
					const probeSize = 32 << 10
					probePayload := make([]byte, probeSize)
					if _, err := rand.Read(probePayload); err != nil {
						t.Fatal(err)
					}
					sentBefore, recvBefore := ethConnA.Traffic()
					checkLibp2pEcho(t, ctx, nodeA.host, nodeB.host, echoProto, probePayload)
					sentAfter, recvAfter := ethConnA.Traffic()
					if sentAfter-sentBefore < probeSize || recvAfter-recvBefore < probeSize {
						t.Fatalf("ethConnA.Traffic delta = (sent=%d, recv=%d), want >= %d each (separate physical conn?)",
							sentAfter-sentBefore, recvAfter-recvBefore, probeSize)
					}

					if pf.profile == transport.ProfileDirection {
						for _, c := range []*transport.Conn{ethConnA, ethConnB} {
							if _, err := c.OpenStream(ctx); !errors.Is(err, transport.ErrBidiDisabled) {
								t.Fatalf("OpenStream = %v, want ErrBidiDisabled", err)
							}
							if _, err := c.AcceptStream(ctx); !errors.Is(err, transport.ErrBidiDisabled) {
								t.Fatalf("AcceptStream = %v, want ErrBidiDisabled", err)
							}
						}
					}

					// Run stock libp2p bidi stream + ethp2p uni stream + ethp2p datagram simultaneously.
					var wg sync.WaitGroup
					wg.Go(func() {
						checkLibp2pEcho(t, ctx, nodeA.host, nodeB.host, echoProto, []byte("concurrent-libp2p-bidi-payload"))
					})
					wg.Go(func() {
						checkEthp2pUniRoundTrip(t, ctx, ethConnA, ethConnB, append(wire.AppendHeader(nil, 1), []byte("concurrent-ethp2p-uni")...))
					})
					wg.Go(func() {
						checkEthp2pDatagramRoundTrip(t, ctx, ethConnA, ethConnB, append(wire.AppendHeader(nil, 1), []byte("concurrent-ethp2p-dgram")...))
					})
					if pf.profile == transport.ProfilePrefix {
						wg.Go(func() {
							checkEthp2pBidiRoundTrip(t, ctx, ethConnA, ethConnB, 7, []byte("concurrent-ethp2p-bidi"))
						})
					}
					wg.Wait()

					if len(nodeA.host.Network().ConnsToPeer(nodeB.host.ID())) != 1 || len(nodeB.host.Network().ConnsToPeer(nodeA.host.ID())) != 1 {
						t.Fatal("expected still 1 libp2p connection per side after concurrent dual traffic")
					}
				})
			}
		})
	}
}

// TestStockLibp2pConnTrimKeepsEthp2pAlive verifies G2: closing a stock
// go-libp2p network.Conn leaves an active ethp2p stream (and subsequent streams
// and datagrams) alive, while closing ethp2p closes the libp2p view on both ends.
func TestStockLibp2pConnTrimKeepsEthp2pAlive(t *testing.T) {
	const echoProto = protocol.ID("/ethp2p/compat/trim/1.0.0")

	for _, pf := range []struct {
		name    string
		profile transport.Profile
	}{
		{"ProfilePrefix", transport.ProfilePrefix},
		{"ProfileDirection", transport.ProfileDirection},
	} {
		t.Run(pf.name, func(t *testing.T) {
			cfg := transport.Interop().WithProfiles(pf.profile)

			t.Run("trim_keeps_active_ethp2p_stream_alive", func(t *testing.T) {
				ctx := testContext(t)
				nodeA := newDualNode(t, cfg)
				nodeB := newDualNode(t, cfg)
				installEchoHandler(nodeB.host, echoProto)

				ethConnA, ethConnB := connectDualViaHost(t, ctx, nodeA, nodeB)
				checkLibp2pEcho(t, ctx, nodeA.host, nodeB.host, echoProto, []byte("before-trim"))

				// Open an active ethp2p uni stream and exchange the first half BEFORE trimming libp2p.
				acceptUni := startAsync(func() (*quic.ReceiveStream, error) {
					return ethConnB.AcceptUniStream(ctx)
				})
				uniOut, err := ethConnA.OpenUniStream(ctx)
				if err != nil {
					t.Fatalf("OpenUniStream: %v", err)
				}
				part1 := []byte("active-stream-part-1|")
				if _, err := uniOut.Write(part1); err != nil {
					t.Fatalf("uni write part1: %v", err)
				}
				uniRes := <-acceptUni
				if uniRes.err != nil {
					t.Fatalf("AcceptUniStream: %v", uniRes.err)
				}
				uniIn := uniRes.v
				buf1 := make([]byte, len(part1))
				if _, err := io.ReadFull(uniIn, buf1); err != nil {
					t.Fatalf("uni read part1: %v", err)
				}
				if !bytes.Equal(buf1, part1) {
					t.Fatalf("part1 = %q, want %q", buf1, part1)
				}

				// Trim the stock go-libp2p network.Conn directly on nodeA.
				connsA := nodeA.host.Network().ConnsToPeer(nodeB.host.ID())
				if len(connsA) != 1 {
					t.Fatalf("nodeA conns = %d, want 1", len(connsA))
				}
				if err := connsA[0].Close(); err != nil {
					t.Fatalf("libp2p network.Conn.Close: %v", err)
				}
				waitConnEvent(t, ctx, nodeA.host, nodeB.host.ID(), network.NotConnected)
				if !connsA[0].IsClosed() {
					t.Fatal("trimmed network.Conn.IsClosed() = false")
				}
				if ethConnA.Context().Err() != nil || ethConnB.Context().Err() != nil {
					t.Fatal("ethp2p connection closed when libp2p view was trimmed")
				}

				// Active ethp2p stream MUST continue exchanging data cleanly after trim.
				part2 := []byte("active-stream-part-2-after-trim")
				if _, err := uniOut.Write(part2); err != nil {
					t.Fatalf("uni write part2 after trim: %v", err)
				}
				if err := uniOut.Close(); err != nil {
					t.Fatalf("uni close after trim: %v", err)
				}
				gotPart2, err := io.ReadAll(uniIn)
				if err != nil {
					t.Fatalf("uni read part2 after trim: %v", err)
				}
				if !bytes.Equal(gotPart2, part2) {
					t.Fatalf("part2 = %q, want %q", gotPart2, part2)
				}

				// New ethp2p streams and datagrams also remain live in both directions.
				checkEthp2pUniRoundTrip(t, ctx, ethConnB, ethConnA, []byte("new-uni-b-to-a-after-trim"))
				checkEthp2pDatagramRoundTrip(t, ctx, ethConnA, ethConnB, []byte("dgram-after-trim"))
				if pf.profile == transport.ProfilePrefix {
					checkEthp2pBidiRoundTrip(t, ctx, ethConnA, ethConnB, 9, []byte("bidi-after-trim"))
				} else {
					// In ProfileDirection, post-trim peer bidi streams must be drained and
					// reset without hanging or disturbing the live ethp2p connection.
					if s, err := nodeB.host.NewStream(network.WithNoDial(ctx, "reuse"), nodeA.host.ID(), echoProto); err == nil {
						_, readErr := io.ReadAll(s)
						_ = s.Reset()
						if readErr == nil {
							t.Fatal("expected post-trim bidi stream from peer to fail/reset")
						}
					}
					checkEthp2pUniRoundTrip(t, ctx, ethConnA, ethConnB, []byte("uni-alive-after-peer-bidi-reset"))
				}

				// Closing ethp2p terminates the physical QUIC conn and nodeB's remaining libp2p view.
				if err := ethConnA.CloseWithCode(wire.Closing); err != nil {
					t.Fatalf("CloseWithCode: %v", err)
				}
				select {
				case <-ethConnB.Context().Done():
				case <-ctx.Done():
					t.Fatal("ethConnB did not close after ethConnA.CloseWithCode")
				}
				if ce, ok := errors.AsType[*transport.ConnClosedError](context.Cause(ethConnB.Context())); !ok || ce.Code != wire.Closing || !ce.Remote {
					t.Fatalf("ethConnB cause = %v, want remote Closing", context.Cause(ethConnB.Context()))
				}
				waitConnEvent(t, ctx, nodeB.host, nodeA.host.ID(), network.NotConnected)
			})

			t.Run("close_ethp2p_closes_both_libp2p_views", func(t *testing.T) {
				ctx := testContext(t)
				nodeA := newDualNode(t, cfg)
				nodeB := newDualNode(t, cfg)
				installEchoHandler(nodeB.host, echoProto)

				ethConnA, ethConnB := connectDualViaHost(t, ctx, nodeA, nodeB)
				checkLibp2pEcho(t, ctx, nodeA.host, nodeB.host, echoProto, []byte("live-before-eth-close"))

				if err := ethConnA.CloseWithCode(wire.Duplicate); err != nil {
					t.Fatalf("CloseWithCode: %v", err)
				}
				select {
				case <-ethConnB.Context().Done():
				case <-ctx.Done():
					t.Fatal("ethConnB did not close after CloseWithCode(wire.Duplicate)")
				}
				cause := context.Cause(ethConnB.Context())
				if ce, ok := errors.AsType[*transport.ConnClosedError](cause); !ok || ce.Code != wire.Duplicate || !ce.Remote || !errors.Is(cause, transport.ErrConnClosed) {
					t.Fatalf("ethConnB cause = %v, want remote Duplicate", cause)
				}
				waitConnEvent(t, ctx, nodeA.host, nodeB.host.ID(), network.NotConnected)
				waitConnEvent(t, ctx, nodeB.host, nodeA.host.ID(), network.NotConnected)
			})
		})
	}
}

// TestNativeDenialHidesConnFromLibp2pHost verifies G3: closing transport.Conn
// before ReleaseLibp2p() prevents stock go-libp2p hosts from ever seeing or
// holding the connection, on both inbound accept and outbound host.Connect.
func TestNativeDenialHidesConnFromLibp2pHost(t *testing.T) {
	t.Run("inbound_accept_denial", func(t *testing.T) {
		ctx := testContext(t)
		deniedPeer := newDualNode(t, transport.Interop())
		allowedPeer := newDualNode(t, transport.Interop())
		server := newDualNode(t, transport.Interop())

		var sawDenied atomic.Bool
		serverConnected := make(chan peer.ID, 4)
		nb := &network.NotifyBundle{
			ConnectedF: func(_ network.Network, c network.Conn) {
				if c.RemotePeer() == deniedPeer.host.ID() {
					sawDenied.Store(true)
				}
				serverConnected <- c.RemotePeer()
			},
		}
		server.host.Network().Notify(nb)
		defer server.host.Network().StopNotify(nb)

		// Inbound native dial from deniedPeer: server denies before ReleaseLibp2p().
		acceptDenied := startAsync(func() (*transport.Conn, error) {
			return server.ep.Accept(ctx)
		})
		cliDenied, err := deniedPeer.ep.Dial(ctx, server.ep.Addr(), server.ep.PeerID())
		if err != nil {
			t.Fatalf("deniedPeer.ep.Dial: %v", err)
		}
		srvRes := <-acceptDenied
		if srvRes.err != nil {
			t.Fatalf("server.ep.Accept(denied): %v", srvRes.err)
		}
		if err := srvRes.v.CloseWithCode(wire.Refused); err != nil {
			t.Fatalf("CloseWithCode(Refused): %v", err)
		}
		select {
		case <-cliDenied.Context().Done():
		case <-ctx.Done():
			t.Fatal("deniedPeer did not observe remote Refused")
		}
		if ce, ok := errors.AsType[*transport.ConnClosedError](context.Cause(cliDenied.Context())); !ok || ce.Code != wire.Refused || !ce.Remote {
			t.Fatalf("deniedPeer cause = %v, want remote Refused", context.Cause(cliDenied.Context()))
		}

		// FIFO barrier: admit allowedPeer next; server's libp2p host must observe
		// ONLY allowedPeer and never deniedPeer.
		_, _ = connectDualViaNative(t, ctx, allowedPeer, server)
		select {
		case firstPeer := <-serverConnected:
			if firstPeer != allowedPeer.host.ID() {
				t.Fatalf("first libp2p peer on server = %s, want allowedPeer %s", firstPeer, allowedPeer.host.ID())
			}
		case <-ctx.Done():
			t.Fatal("timed out waiting for allowedPeer on server.host")
		}
		if sawDenied.Load() || len(server.host.Network().ConnsToPeer(deniedPeer.host.ID())) != 0 {
			t.Fatal("server libp2p host observed denied peer connection")
		}
	})

	t.Run("outbound_host_connect_local_denial", func(t *testing.T) {
		ctx := testContext(t)
		client := newDualNode(t, transport.Interop())
		deniedServer := newDualNode(t, transport.Interop())
		allowedServer := newDualNode(t, transport.Interop())

		var clientSawDenied, serverSawClient atomic.Bool
		clientConnected := make(chan peer.ID, 4)
		serverConnected := make(chan peer.ID, 4)

		cNB := &network.NotifyBundle{
			ConnectedF: func(_ network.Network, c network.Conn) {
				if c.RemotePeer() == deniedServer.host.ID() {
					clientSawDenied.Store(true)
				}
				clientConnected <- c.RemotePeer()
			},
		}
		sNB := &network.NotifyBundle{
			ConnectedF: func(_ network.Network, c network.Conn) {
				if c.RemotePeer() == client.host.ID() {
					serverSawClient.Store(true)
				}
				serverConnected <- c.RemotePeer()
			},
		}
		client.host.Network().Notify(cNB)
		defer client.host.Network().StopNotify(cNB)
		deniedServer.host.Network().Notify(sNB)
		defer deniedServer.host.Network().StopNotify(sNB)

		acceptCli := startAsync(func() (*transport.Conn, error) {
			return client.ep.Accept(ctx)
		})
		acceptSrv := startAsync(func() (*transport.Conn, error) {
			return deniedServer.ep.Accept(ctx)
		})
		connectErrCh := make(chan error, 1)
		go func() {
			connectErrCh <- client.host.Connect(ctx, deniedServer.addrInfo())
		}()

		cliRes := <-acceptCli
		if cliRes.err != nil {
			t.Fatalf("client.ep.Accept: %v", cliRes.err)
		}
		if !cliRes.v.Outbound() {
			t.Fatal("expected Outbound() == true for host.Connect dual conn")
		}
		srvRes := <-acceptSrv
		if srvRes.err != nil {
			t.Fatalf("deniedServer.ep.Accept: %v", srvRes.err)
		}
		// Local native admission denies before ReleaseLibp2p().
		if err := cliRes.v.CloseWithCode(wire.Refused); err != nil {
			t.Fatalf("client CloseWithCode(Refused): %v", err)
		}
		select {
		case <-srvRes.v.Context().Done():
		case <-ctx.Done():
			t.Fatal("deniedServer did not observe remote Refused")
		}
		if ce, ok := errors.AsType[*transport.ConnClosedError](context.Cause(srvRes.v.Context())); !ok || ce.Code != wire.Refused || !ce.Remote {
			t.Fatalf("deniedServer cause = %v, want remote Refused", context.Cause(srvRes.v.Context()))
		}

		select {
		case err := <-connectErrCh:
			if err == nil {
				t.Fatal("client.host.Connect succeeded despite native denial before ReleaseLibp2p")
			}
		case <-ctx.Done():
			t.Fatal("timed out waiting for client.host.Connect error")
		}

		// FIFO barriers on both client.host and deniedServer.host.
		_, _ = connectDualViaHost(t, ctx, client, allowedServer)
		if first := <-clientConnected; first != allowedServer.host.ID() {
			t.Fatalf("first libp2p peer on client = %s, want allowedServer %s", first, allowedServer.host.ID())
		}
		if clientSawDenied.Load() || len(client.host.Network().ConnsToPeer(deniedServer.host.ID())) != 0 {
			t.Fatal("client libp2p host observed denied connection")
		}

		_, _ = connectDualViaNative(t, ctx, allowedServer, deniedServer)
		if first := <-serverConnected; first != allowedServer.host.ID() {
			t.Fatalf("first libp2p peer on deniedServer = %s, want allowedServer %s", first, allowedServer.host.ID())
		}
		if serverSawClient.Load() || len(deniedServer.host.Network().ConnsToPeer(client.host.ID())) != 0 {
			t.Fatal("deniedServer libp2p host observed denied connection")
		}
	})

	t.Run("outbound_host_connect_remote_denial", func(t *testing.T) {
		ctx := testContext(t)
		client := newDualNode(t, transport.Interop())
		deniedServer := newDualNode(t, transport.Interop())
		allowedServer := newDualNode(t, transport.Interop())

		var clientSawDenied, serverSawClient atomic.Bool
		clientConnected := make(chan peer.ID, 4)
		serverConnected := make(chan peer.ID, 4)

		cNB := &network.NotifyBundle{
			ConnectedF: func(_ network.Network, c network.Conn) {
				if c.RemotePeer() == deniedServer.host.ID() {
					clientSawDenied.Store(true)
				}
				clientConnected <- c.RemotePeer()
			},
		}
		sNB := &network.NotifyBundle{
			ConnectedF: func(_ network.Network, c network.Conn) {
				if c.RemotePeer() == client.host.ID() {
					serverSawClient.Store(true)
				}
				serverConnected <- c.RemotePeer()
			},
		}
		client.host.Network().Notify(cNB)
		defer client.host.Network().StopNotify(cNB)
		deniedServer.host.Network().Notify(sNB)
		defer deniedServer.host.Network().StopNotify(sNB)

		acceptCli := startAsync(func() (*transport.Conn, error) {
			return client.ep.Accept(ctx)
		})
		acceptSrv := startAsync(func() (*transport.Conn, error) {
			return deniedServer.ep.Accept(ctx)
		})
		connectErrCh := make(chan error, 1)
		go func() {
			connectErrCh <- client.host.Connect(ctx, deniedServer.addrInfo())
		}()

		cliRes := <-acceptCli
		if cliRes.err != nil {
			t.Fatalf("client.ep.Accept: %v", cliRes.err)
		}
		srvRes := <-acceptSrv
		if srvRes.err != nil {
			t.Fatalf("deniedServer.ep.Accept: %v", srvRes.err)
		}
		// Remote acceptor denies before ReleaseLibp2p().
		if err := srvRes.v.CloseWithCode(wire.Refused); err != nil {
			t.Fatalf("deniedServer CloseWithCode(Refused): %v", err)
		}
		select {
		case <-cliRes.v.Context().Done():
		case <-ctx.Done():
			t.Fatal("client native conn did not observe remote Refused")
		}
		if ce, ok := errors.AsType[*transport.ConnClosedError](context.Cause(cliRes.v.Context())); !ok || ce.Code != wire.Refused || !ce.Remote {
			t.Fatalf("client native cause = %v, want remote Refused", context.Cause(cliRes.v.Context()))
		}

		select {
		case err := <-connectErrCh:
			if err == nil {
				t.Fatal("client.host.Connect succeeded despite remote native denial")
			}
		case <-ctx.Done():
			t.Fatal("timed out waiting for client.host.Connect error")
		}

		// FIFO barriers confirm neither libp2p host saw the denied peer.
		_, _ = connectDualViaHost(t, ctx, client, allowedServer)
		if first := <-clientConnected; first != allowedServer.host.ID() {
			t.Fatalf("first libp2p peer on client = %s, want allowedServer %s", first, allowedServer.host.ID())
		}
		if clientSawDenied.Load() || len(client.host.Network().ConnsToPeer(deniedServer.host.ID())) != 0 {
			t.Fatal("client libp2p host observed remotely denied connection")
		}

		_, _ = connectDualViaNative(t, ctx, allowedServer, deniedServer)
		if first := <-serverConnected; first != allowedServer.host.ID() {
			t.Fatalf("first libp2p peer on deniedServer = %s, want allowedServer %s", first, allowedServer.host.ID())
		}
		if serverSawClient.Load() || len(deniedServer.host.Network().ConnsToPeer(client.host.ID())) != 0 {
			t.Fatal("deniedServer libp2p host observed denied connection")
		}
	})
}

// TestNativeCapacityFallsBackToPlainLibp2p verifies G3: SetNativeAtCapacity(true)
// causes both inbound and outbound libp2p connections to negotiate AlpnLibp2p
// and succeed cleanly while native accept queues remain untouched.
func TestNativeCapacityFallsBackToPlainLibp2p(t *testing.T) {
	const echoProto = protocol.ID("/ethp2p/compat/capacity/1.0.0")

	t.Run("inbound_at_capacity", func(t *testing.T) {
		ctx := testContext(t)
		nodeA := newDualNode(t, transport.Interop())
		nodeB := newDualNode(t, transport.Interop())
		probe := newDualNode(t, transport.Interop())
		installEchoHandler(nodeB.host, echoProto)

		nodeB.ep.SetNativeAtCapacity(true)

		if err := nodeA.host.Connect(ctx, nodeB.addrInfo()); err != nil {
			t.Fatalf("host.Connect to at-capacity dual node: %v", err)
		}
		waitConnEvent(t, ctx, nodeA.host, nodeB.host.ID(), network.Connected)
		waitConnEvent(t, ctx, nodeB.host, nodeA.host.ID(), network.Connected)

		for _, nc := range []network.Conn{
			nodeA.host.Network().ConnsToPeer(nodeB.host.ID())[0],
			nodeB.host.Network().ConnsToPeer(nodeA.host.ID())[0],
		} {
			lc := unwrapLibp2pConn(t, nc)
			if got := lc.ConnectionState().TLS.NegotiatedProtocol; got != transport.AlpnLibp2p {
				t.Fatalf("negotiated ALPN = %q, want %q", got, transport.AlpnLibp2p)
			}
			var rawQC *quic.Conn
			if !nc.As(&rawQC) || rawQC == nil {
				t.Fatal("expected plain AlpnLibp2p connection to wrap raw *quic.Conn")
			}
		}

		checkLibp2pEcho(t, ctx, nodeA.host, nodeB.host, echoProto, []byte("plain-libp2p-at-inbound-capacity"))

		// Prove neither nodeB nor nodeA enqueued anything into their native accept queues.
		nodeB.ep.SetNativeAtCapacity(false)
		assertNativeAcceptQueueEmpty(t, ctx, nodeB, probe)
		assertNativeAcceptQueueEmpty(t, ctx, nodeA, probe)
	})

	t.Run("outbound_at_capacity", func(t *testing.T) {
		ctx := testContext(t)
		nodeA := newDualNode(t, transport.Interop())
		nodeB := newDualNode(t, transport.Interop())
		probe := newDualNode(t, transport.Interop())
		installEchoHandler(nodeB.host, echoProto)

		nodeA.ep.SetNativeAtCapacity(true)

		// Outbound host.Connect from at-capacity dual node negotiates AlpnLibp2p directly.
		if err := nodeA.host.Connect(ctx, nodeB.addrInfo()); err != nil {
			t.Fatalf("host.Connect from at-capacity dual node: %v", err)
		}
		waitConnEvent(t, ctx, nodeA.host, nodeB.host.ID(), network.Connected)
		waitConnEvent(t, ctx, nodeB.host, nodeA.host.ID(), network.Connected)

		for _, nc := range []network.Conn{
			nodeA.host.Network().ConnsToPeer(nodeB.host.ID())[0],
			nodeB.host.Network().ConnsToPeer(nodeA.host.ID())[0],
		} {
			lc := unwrapLibp2pConn(t, nc)
			if got := lc.ConnectionState().TLS.NegotiatedProtocol; got != transport.AlpnLibp2p {
				t.Fatalf("negotiated ALPN = %q, want %q", got, transport.AlpnLibp2p)
			}
		}

		checkLibp2pEcho(t, ctx, nodeA.host, nodeB.host, echoProto, []byte("plain-libp2p-at-outbound-capacity"))

		// While nodeA is still at capacity, explicit native ep.Dial still negotiates ethp2p (§3.1 rule 4).
		acceptProbe := startAsync(func() (*transport.Conn, error) {
			return probe.ep.Accept(ctx)
		})
		nativeConn, err := nodeA.ep.Dial(ctx, probe.ep.Addr(), probe.ep.PeerID())
		if err != nil {
			t.Fatalf("explicit native ep.Dial while at capacity: %v", err)
		}
		probeRes := <-acceptProbe
		if probeRes.err != nil {
			t.Fatalf("probe.ep.Accept: %v", probeRes.err)
		}
		checkEthp2pUniRoundTrip(t, ctx, nativeConn, probeRes.v, []byte("explicit-native-dial-at-capacity"))
		_ = nativeConn.CloseWithCode(wire.Closing)

		// Prove nodeB's native accept queue stayed empty during the at-capacity libp2p connect.
		assertNativeAcceptQueueEmpty(t, ctx, nodeB, probe)
	})
}

// TestStockLegacyLibp2pPeerInterop verifies interop with a plain stock
// libp2p.New() peer using default QUIC transport (both default Ed25519 and
// secp256k1 keys): libp2p connects cleanly in both directions, and native
// ep.Dial returns transport.ErrDialLegacyPeer while the libp2p view works.
func TestStockLegacyLibp2pPeerInterop(t *testing.T) {
	longProto := protocol.ID("/ethp2p/compat/legacy/" + strings.Repeat("x", 150))
	payload := make([]byte, 256<<10)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name      string
		secp256k1 bool
	}{
		{"default_ed25519", false},
		{"secp256k1", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Run("stock_dials_dual", func(t *testing.T) {
				ctx := testContext(t)
				dual := newDualNode(t, transport.Interop())
				probe := newDualNode(t, transport.Interop())
				stock := newStockLibp2pHost(t, tc.secp256k1)
				installEchoHandler(dual.host, longProto)

				if err := stock.Connect(ctx, dual.addrInfo()); err != nil {
					t.Fatalf("stock.Connect(dual): %v", err)
				}
				waitConnEvent(t, ctx, dual.host, stock.ID(), network.Connected)
				waitConnEvent(t, ctx, stock, dual.host.ID(), network.Connected)

				lc := unwrapLibp2pConn(t, dual.host.Network().ConnsToPeer(stock.ID())[0])
				if got := lc.ConnectionState().TLS.NegotiatedProtocol; got != transport.AlpnLibp2p {
					t.Fatalf("negotiated ALPN = %q, want %q", got, transport.AlpnLibp2p)
				}
				checkLibp2pEcho(t, ctx, stock, dual.host, longProto, payload)
				assertNativeAcceptQueueEmpty(t, ctx, dual, probe)
			})

			t.Run("dual_host_dials_stock", func(t *testing.T) {
				ctx := testContext(t)
				dual := newDualNode(t, transport.Interop())
				probe := newDualNode(t, transport.Interop())
				stock := newStockLibp2pHost(t, tc.secp256k1)
				installEchoHandler(stock, longProto)

				stockInfo := peer.AddrInfo{ID: stock.ID(), Addrs: stock.Addrs()}
				if err := dual.host.Connect(ctx, stockInfo); err != nil {
					t.Fatalf("dual.host.Connect(stock): %v", err)
				}
				waitConnEvent(t, ctx, dual.host, stock.ID(), network.Connected)
				waitConnEvent(t, ctx, stock, dual.host.ID(), network.Connected)

				lc := unwrapLibp2pConn(t, dual.host.Network().ConnsToPeer(stock.ID())[0])
				if got := lc.ConnectionState().TLS.NegotiatedProtocol; got != transport.AlpnLibp2p {
					t.Fatalf("negotiated ALPN = %q, want %q", got, transport.AlpnLibp2p)
				}
				checkLibp2pEcho(t, ctx, dual.host, stock, longProto, payload)
				assertNativeAcceptQueueEmpty(t, ctx, dual, probe)
			})

			t.Run("native_dial_returns_ErrDialLegacyPeer", func(t *testing.T) {
				ctx := testContext(t)
				dual := newDualNode(t, transport.Interop())
				stock := newStockLibp2pHost(t, tc.secp256k1)
				installEchoHandler(stock, longProto)
				installEchoHandler(dual.host, longProto)

				conn, err := dual.ep.Dial(ctx, quicUDPAddr(t, stock), identity.PeerID(stock.ID()))
				if conn != nil || !errors.Is(err, transport.ErrDialLegacyPeer) {
					t.Fatalf("dual.ep.Dial(stock) = (%v, %v), want (nil, ErrDialLegacyPeer)", conn, err)
				}

				waitConnEvent(t, ctx, dual.host, stock.ID(), network.Connected)
				waitConnEvent(t, ctx, stock, dual.host.ID(), network.Connected)

				conns := dual.host.Network().ConnsToPeer(stock.ID())
				if len(conns) != 1 {
					t.Fatalf("dual.host conns to stock = %d, want 1", len(conns))
				}
				lc := unwrapLibp2pConn(t, conns[0])
				if got := lc.ConnectionState().TLS.NegotiatedProtocol; got != transport.AlpnLibp2p {
					t.Fatalf("negotiated ALPN = %q, want %q", got, transport.AlpnLibp2p)
				}
				checkLibp2pEcho(t, ctx, dual.host, stock, longProto, payload)
			})
		})
	}
}

type badAddrPacketConn struct{ net.PacketConn }

func (badAddrPacketConn) LocalAddr() net.Addr {
	return &net.UnixAddr{Name: "/tmp/not-udp", Net: "unixgram"}
}

func TestNewEndpointAndTransportValidation(t *testing.T) {
	key, err := identity.GenPrivKey()
	if err != nil {
		t.Fatal(err)
	}
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pc.Close() })

	if _, _, err := compatlibp2p.NewEndpoint(nil, pc, transport.Interop()); err == nil {
		t.Fatal("NewEndpoint accepted nil key")
	}
	if _, _, err := compatlibp2p.NewEndpoint(key, nil, transport.Interop()); err == nil {
		t.Fatal("NewEndpoint accepted nil PacketConn")
	}
	if _, _, err := compatlibp2p.NewEndpoint(key, badAddrPacketConn{pc}, transport.Interop()); err == nil {
		t.Fatal("NewEndpoint accepted non-UDP PacketConn")
	}

	ep, err := transport.NewEndpoint(key, pc, transport.Interop())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ep.Close() })
	lib := ep.EnableLibp2p()

	lpKey, err := ic.UnmarshalSecp256k1PrivateKey(key.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	otherKey, err := identity.GenPrivKey()
	if err != nil {
		t.Fatal(err)
	}
	otherLPKey, err := ic.UnmarshalSecp256k1PrivateKey(otherKey.Bytes())
	if err != nil {
		t.Fatal(err)
	}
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
		{"nil_transport", nil, lpKey, nil},
		{"nil_key", lib, nil, nil},
		{"mismatched_secp256k1", lib, otherLPKey, nil},
		{"mismatched_ed25519", lib, edKey, nil},
		{"non_empty_psk", lib, lpKey, psk},
	} {
		if _, err := compatlibp2p.NewTransport(tc.lib)(tc.key, tc.psk, nil, nil); err == nil {
			t.Fatalf("%s: expected error from NewTransport", tc.name)
		}
	}

	if _, err := libp2p.New(libp2p.Identity(otherLPKey), libp2p.Transport(compatlibp2p.NewTransport(lib))); err == nil {
		t.Fatal("libp2p.New succeeded with mismatched identity key")
	}
	if _, err := libp2p.New(libp2p.Identity(lpKey), libp2p.PrivateNetwork(psk), libp2p.Transport(compatlibp2p.NewTransport(lib))); err == nil {
		t.Fatal("libp2p.New succeeded with non-empty PSK")
	}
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

func TestTransportContractAndResourceScope(t *testing.T) {
	ctx := testContext(t)
	rcmgrA, rcmgrB := &trackingRcmgr{}, &trackingRcmgr{}
	_, trA, lnA, peerA := newDirectTransport(t, transport.Interop(), nil, rcmgrA)
	_, _, lnB, peerB := newDirectTransport(t, transport.Interop(), nil, rcmgrB)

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

func TestConnectionGater(t *testing.T) {
	t.Run("outbound_gater_denial", func(t *testing.T) {
		ctx := testContext(t)
		clientGater := newAllowingGater()
		clientGater.allowSecured.Store(false)

		_, clientTr, _, _ := newDirectTransport(t, transport.Interop(), clientGater, nil)
		_, _, serverLn, serverPeer := newDirectTransport(t, transport.Interop(), nil, nil)

		if _, err := clientTr.Dial(ctx, serverLn.Multiaddr(), serverPeer); err == nil || !strings.Contains(err.Error(), "connection gated") {
			t.Fatalf("gated Dial err = %v, want connection gated", err)
		}

		clientGater.allowSecured.Store(true)
		liveClient, err := clientTr.Dial(ctx, serverLn.Multiaddr(), serverPeer)
		if err != nil {
			t.Fatalf("subsequent allowed Dial: %v", err)
		}
		defer liveClient.Close()

		// Open a stream on the allowed connection so we can distinguish it cleanly
		// if the server accepted the earlier gated connection before its close arrived.
		out, err := liveClient.OpenStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := out.Write([]byte("ok")); err != nil {
			t.Fatal(err)
		}
		if err := out.CloseWrite(); err != nil {
			t.Fatal(err)
		}

		for {
			srvConn, err := serverLn.Accept()
			if err != nil {
				t.Fatal(err)
			}
			s, err := srvConn.AcceptStream()
			if err != nil {
				assertClosedGated(t, err)
				_ = srvConn.Close()
				continue
			}
			got, err := io.ReadAll(s)
			if err != nil {
				assertClosedGated(t, err)
				_ = srvConn.Close()
				continue
			}
			if string(got) != "ok" {
				t.Fatalf("stream payload = %q, want ok", got)
			}
			_ = srvConn.Close()
			return
		}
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

				_, _, serverLn, serverPeer := newDirectTransport(t, transport.Interop(), serverGater, nil)
				_, deniedTr, _, _ := newDirectTransport(t, transport.Interop(), nil, nil)
				_, allowedTr, _, allowedPeer := newDirectTransport(t, transport.Interop(), nil, nil)

				acceptCh := startAsync(func() (tpt.CapableConn, error) {
					return serverLn.Accept()
				})

				c, err := deniedTr.Dial(ctx, serverLn.Multiaddr(), serverPeer)
				if err == nil {
					defer c.Close()
					_, err = c.AcceptStream()
				}
				assertClosedGated(t, err)

				// FIFO barrier: allow a distinct peer and assert Accept returns allowedPeer first.
				serverGater.allowAccept.Store(true)
				serverGater.allowSecured.Store(true)

				good, err := allowedTr.Dial(ctx, serverLn.Multiaddr(), serverPeer)
				if err != nil {
					t.Fatal(err)
				}
				defer good.Close()

				res := <-acceptCh
				if res.err != nil {
					t.Fatal(res.err)
				}
				defer res.v.Close()
				if res.v.RemotePeer() != allowedPeer {
					t.Fatalf("first accepted peer = %s, want allowedPeer %s", res.v.RemotePeer(), allowedPeer)
				}
			})
		}
	})

	t.Run("host_level_gater_denial", func(t *testing.T) {
		ctx := testContext(t)
		outboundGater := newAllowingGater()
		outboundGater.allowSecured.Store(false)
		inboundGater := newAllowingGater()

		nodeA := newDualNode(t, transport.Interop(), libp2p.ConnectionGater(outboundGater))
		nodeB := newDualNode(t, transport.Interop(), libp2p.ConnectionGater(inboundGater))
		nodeA.ep.SetNativeAtCapacity(true)
		nodeB.ep.SetNativeAtCapacity(true)

		if err := nodeA.host.Connect(ctx, nodeB.addrInfo()); err == nil {
			t.Fatal("Connect succeeded despite outbound InterceptSecured denial")
		}
		if len(nodeA.host.Network().ConnsToPeer(nodeB.host.ID())) != 0 {
			t.Fatal("hostA kept a connection despite outbound gater denial")
		}

		nodeA.host.Network().(*swarm.Swarm).Backoff().Clear(nodeB.host.ID())
		outboundGater.allowSecured.Store(true)
		inboundGater.allowAccept.Store(false)

		_ = nodeA.host.Connect(ctx, nodeB.addrInfo())
		waitConnEvent(t, ctx, nodeB.host, nodeA.host.ID(), network.NotConnected)
		waitConnEvent(t, ctx, nodeA.host, nodeB.host.ID(), network.NotConnected)

		nodeA.host.Network().(*swarm.Swarm).Backoff().Clear(nodeB.host.ID())
		inboundGater.allowAccept.Store(true)
		if err := nodeA.host.Connect(ctx, nodeB.addrInfo()); err != nil {
			t.Fatalf("Connect after allowing gater: %v", err)
		}
	})
}

// TestDualShutdownBothOrders verifies G10: closing host and transport.Endpoint
// in either order with live dual connections returns cleanly without deadlock.
func TestDualShutdownBothOrders(t *testing.T) {
	const echoProto = protocol.ID("/ethp2p/compat/shutdown/1.0.0")

	for _, tc := range []struct {
		name           string
		closeConnFirst bool
		hostFirst      bool
	}{
		{"host_then_endpoint", false, true},
		{"endpoint_then_host", false, false},
		{"conn_then_host_then_endpoint", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := testContext(t)
			nodeA := newDualNode(t, transport.Interop())
			nodeB := newDualNode(t, transport.Interop())
			installEchoHandler(nodeB.host, echoProto)

			ethConnA, ethConnB := connectDualViaHost(t, ctx, nodeA, nodeB)
			checkLibp2pEcho(t, ctx, nodeA.host, nodeB.host, echoProto, []byte("before-shutdown"))
			checkEthp2pUniRoundTrip(t, ctx, ethConnA, ethConnB, []byte("uni-before-shutdown"))

			if tc.closeConnFirst {
				if err := ethConnA.CloseWithCode(wire.Closing); err != nil {
					t.Fatalf("ethConnA.CloseWithCode: %v", err)
				}
			}
			if tc.hostFirst {
				if err := nodeA.host.Close(); err != nil {
					t.Fatalf("host.Close: %v", err)
				}
				if err := nodeA.ep.Close(); err != nil {
					t.Fatalf("ep.Close: %v", err)
				}
			} else {
				if err := nodeA.ep.Close(); err != nil {
					t.Fatalf("ep.Close: %v", err)
				}
				if err := nodeA.host.Close(); err != nil {
					t.Fatalf("host.Close: %v", err)
				}
			}

			// Local connection and endpoint must be closed immediately.
			select {
			case <-ethConnA.Context().Done():
			case <-ctx.Done():
				t.Fatal("ethConnA did not close after nodeA shutdown")
			}
			if _, err := nodeA.ep.Accept(ctx); !errors.Is(err, transport.ErrClosed) {
				t.Fatalf("nodeA.ep.Accept after Close = %v, want ErrClosed", err)
			}

			// When connection was closed cleanly before Transport.Close, peer observes closure immediately.
			if tc.closeConnFirst {
				select {
				case <-ethConnB.Context().Done():
				case <-ctx.Done():
					t.Fatal("ethConnB did not close after graceful nodeA shutdown")
				}
				waitConnEvent(t, ctx, nodeB.host, nodeA.host.ID(), network.NotConnected)
			}
		})
	}
}
