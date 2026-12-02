package libp2p_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/broadcast/rs"
	"github.com/ethp2p/ethp2p/broadcast/whole"
	compatlibp2p "github.com/ethp2p/ethp2p/compat/libp2p"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/protocol/ping"
	"github.com/quic-go/quic-go"
)

const stockEchoProto = protocol.ID("/stock/echo/1.0.0")

type fullDualNode struct {
	key         *identity.PrivKey
	pc          net.PacketConn
	ep          *transport.Endpoint
	host        host.Host
	stack       *ethp2p.Stack
	eng         *broadcast.Engine
	customReg   *ethp2p.Registration
	serveCancel context.CancelFunc
	serveDone   chan error
	closeOnce   sync.Once
}

func newFullDualNode(t *testing.T, cfg transport.Config, customProto wire.Protocol, manualClose bool) *fullDualNode {
	t.Helper()
	key, err := identity.GenPrivKey()
	if err != nil {
		t.Fatalf("GenPrivKey: %v", err)
	}
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenPacket: %v", err)
	}
	ep, hostOpt, err := compatlibp2p.NewEndpoint(key, pc, cfg)
	if err != nil {
		_ = pc.Close()
		t.Fatalf("NewEndpoint: %v", err)
	}
	h, err := libp2p.New(hostOpt)
	if err != nil {
		_ = ep.Close()
		_ = pc.Close()
		t.Fatalf("libp2p.New: %v", err)
	}
	installEchoHandler(h, stockEchoProto)

	stack, err := ethp2p.NewStack(ep, ethp2p.Config{PrivKey: key})
	if err != nil {
		_ = h.Close()
		_ = ep.Close()
		_ = pc.Close()
		t.Fatalf("NewStack: %v", err)
	}
	customReg, err := stack.Register(customProto)
	if err != nil {
		_ = stack.Close()
		_ = h.Close()
		_ = ep.Close()
		_ = pc.Close()
		t.Fatalf("stack.Register(%d): %v", customProto, err)
	}
	eng, err := broadcast.New(stack, broadcast.Limits{})
	if err != nil {
		_ = stack.Close()
		_ = h.Close()
		_ = ep.Close()
		_ = pc.Close()
		t.Fatalf("broadcast.New: %v", err)
	}
	if err := ep.Start(); err != nil {
		_ = eng.Close()
		_ = stack.Close()
		_ = h.Close()
		_ = ep.Close()
		_ = pc.Close()
		t.Fatalf("ep.Start: %v", err)
	}

	serveCtx, serveCancel := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- ethp2p.Serve(serveCtx, stack, ethp2p.ServeOptions{})
	}()

	n := &fullDualNode{
		key:         key,
		pc:          pc,
		ep:          ep,
		host:        h,
		stack:       stack,
		eng:         eng,
		customReg:   customReg,
		serveCancel: serveCancel,
		serveDone:   serveDone,
	}
	if !manualClose {
		t.Cleanup(func() { _ = n.close(false) })
	}
	return n
}

func (n *fullDualNode) addrInfo() peer.AddrInfo {
	return peer.AddrInfo{ID: n.host.ID(), Addrs: n.host.Addrs()}
}

func (n *fullDualNode) close(stackFirst bool) error {
	var firstErr error
	record := func(err error) {
		if firstErr == nil && err != nil {
			firstErr = err
		}
	}
	n.closeOnce.Do(func() {
		if stackFirst {
			record(n.stack.Close())
			record(n.eng.Close())
			n.serveCancel()
			<-n.serveDone
		} else {
			record(n.eng.Close())
			n.serveCancel()
			<-n.serveDone
			record(n.stack.Close())
		}
		record(n.host.Close())
		record(n.ep.Close())
		record(n.pc.Close())
	})
	return firstErr
}

func waitDualCondition(t *testing.T, ctx context.Context, desc string, pred func() bool) {
	t.Helper()
	if pred() {
		return
	}
	tk := time.NewTicker(2 * time.Millisecond)
	defer tk.Stop()
	for {
		select {
		case <-tk.C:
			if pred() {
				return
			}
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s: %v", desc, ctx.Err())
		}
	}
}

func makeDualObject(seed uint64, size int) (broadcast.ObjectID, []byte) {
	data := make([]byte, size)
	for i := range data {
		data[i] = byte((uint64(i)*29 + seed*13 + 3) % 251)
	}
	var hdr [8]byte
	binary.BigEndian.PutUint64(hdr[:], seed)
	h := sha256.New()
	h.Write(hdr[:])
	h.Write(data)
	return broadcast.ObjectID(h.Sum(nil)), data
}

func checkStackPeerDatagram(t *testing.T, ctx context.Context, from, to *ethp2p.Peer, payload []byte) {
	t.Helper()
	if maxDG := from.MaxDatagramSize(); maxDG < len(payload) {
		t.Errorf("MaxDatagramSize() = %d, want >= %d", maxDG, len(payload))
		return
	}
	done := make(chan error, 1)
	go func() {
		for {
			got, err := to.ReceiveDatagram(ctx)
			if err != nil {
				done <- err
				return
			}
			if bytes.Equal(got, payload) {
				done <- nil
				return
			}
		}
	}()
	if err := from.SendDatagram(payload); err != nil {
		t.Errorf("SendDatagram: %v", err)
		return
	}
	tk := time.NewTicker(10 * time.Millisecond)
	defer tk.Stop()
	for {
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("ReceiveDatagram: %v", err)
			}
			return
		case <-tk.C:
			if err := from.SendDatagram(payload); err != nil {
				t.Errorf("SendDatagram retry: %v", err)
				return
			}
		case <-ctx.Done():
			t.Errorf("timed out waiting for datagram: %v", ctx.Err())
			return
		}
	}
}

func checkStackPeerUni(t *testing.T, ctx context.Context, from, to *ethp2p.Peer, payload []byte) {
	t.Helper()
	var wg sync.WaitGroup
	wg.Go(func() {
		s, err := to.AcceptUniStream(ctx)
		if err != nil {
			t.Errorf("AcceptUniStream: %v", err)
			return
		}
		got, err := io.ReadAll(s)
		if err != nil {
			t.Errorf("uni ReadAll: %v", err)
			return
		}
		if !bytes.Equal(got, payload) {
			t.Errorf("uni payload = %q, want %q", got, payload)
		}
	})
	out, err := from.OpenUniStream(ctx)
	if err != nil {
		t.Errorf("OpenUniStream: %v", err)
		return
	}
	if _, err := out.Write(payload); err != nil {
		t.Errorf("uni write: %v", err)
	}
	if err := out.Close(); err != nil {
		t.Errorf("uni close: %v", err)
	}
	wg.Wait()
}

func checkStackPeerBidi(t *testing.T, ctx context.Context, from, to *ethp2p.Peer, req, resp []byte) {
	t.Helper()
	var wg sync.WaitGroup
	wg.Go(func() {
		s, err := to.AcceptStream(ctx)
		if err != nil {
			t.Errorf("AcceptStream: %v", err)
			return
		}
		defer s.Close()
		got, err := io.ReadAll(s)
		if err != nil {
			t.Errorf("bidi read req: %v", err)
			return
		}
		if !bytes.Equal(got, req) {
			t.Errorf("bidi req = %q, want %q", got, req)
			return
		}
		if _, err := s.Write(resp); err != nil {
			t.Errorf("bidi write resp: %v", err)
		}
	})
	out, err := from.OpenStream(ctx)
	if err != nil {
		t.Errorf("OpenStream: %v", err)
		return
	}
	if _, err := out.Write(req); err != nil {
		t.Errorf("bidi write req: %v", err)
	}
	if err := out.Close(); err != nil {
		t.Errorf("bidi close write: %v", err)
	}
	gotResp, err := io.ReadAll(out)
	if err != nil {
		t.Errorf("bidi read resp: %v", err)
	} else if !bytes.Equal(gotResp, resp) {
		t.Errorf("bidi resp = %q, want %q", gotResp, resp)
	}
	wg.Wait()
}

func TestStockLibp2pDualStackBroadcastAndDatagrams(t *testing.T) {
	const customProto wire.Protocol = 42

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
				dialMode := "stack_dial"
				if viaHost {
					dialMode = "host_connect"
				}
				t.Run(dialMode, func(t *testing.T) {
					ctx := testContext(t)
					nodeA := newFullDualNode(t, cfg, customProto, false)
					nodeB := newFullDualNode(t, cfg, customProto, false)

					rsCfg := rs.DefaultConfig()
					rsCfg.DataShards, rsCfg.ParityShards = 4, 4
					rsSchemeA, err := rs.NewScheme(rsCfg)
					if err != nil {
						t.Fatal(err)
					}
					rsSchemeB, err := rs.NewScheme(rsCfg)
					if err != nil {
						t.Fatal(err)
					}

					verifyBoth := func(_ context.Context, offer broadcast.Offer) (time.Time, error) {
						if nodeA.key.Public().Verify(offer.Commitment[:], offer.Evidence) ||
							nodeB.key.Public().Verify(offer.Commitment[:], offer.Evidence) {
							return time.Now().Add(30 * time.Second), nil
						}
						return time.Time{}, broadcast.Invalid(errors.New("untrusted commitment signature"))
					}

					rsA, err := nodeA.eng.Join("dual-rs", broadcast.TopicConfig{
						Scheme: rsSchemeA,
						Relay:  broadcast.VerifiedCutThrough,
						Admit:  verifyBoth,
					})
					if err != nil {
						t.Fatal(err)
					}
					rsB, err := nodeB.eng.Join("dual-rs", broadcast.TopicConfig{
						Scheme: rsSchemeB,
						Relay:  broadcast.VerifiedCutThrough,
						Admit:  verifyBoth,
					})
					if err != nil {
						t.Fatal(err)
					}
					wA, err := nodeA.eng.Join("dual-whole", broadcast.TopicConfig{Scheme: whole.NewScheme()})
					if err != nil {
						t.Fatal(err)
					}
					wB, err := nodeB.eng.Join("dual-whole", broadcast.TopicConfig{Scheme: whole.NewScheme()})
					if err != nil {
						t.Fatal(err)
					}

					// Establish the single shared QUIC connection either via stock go-libp2p
					// host.Connect or via ethp2p.DialRecord.
					if viaHost {
						if err := nodeA.host.Connect(ctx, nodeB.addrInfo()); err != nil {
							t.Fatalf("host.Connect: %v", err)
						}
					} else {
						if _, err := ethp2p.DialRecord(ctx, nodeA.stack, nodeB.stack.LocalRecord()); err != nil {
							t.Fatalf("DialRecord: %v", err)
						}
					}

					waitConnEvent(t, ctx, nodeA.host, nodeB.host.ID(), network.Connected)
					waitConnEvent(t, ctx, nodeB.host, nodeA.host.ID(), network.Connected)

					peerA, err := nodeA.customReg.AcceptPeer(ctx)
					if err != nil {
						t.Fatalf("nodeA.customReg.AcceptPeer: %v", err)
					}
					peerB, err := nodeB.customReg.AcceptPeer(ctx)
					if err != nil {
						t.Fatalf("nodeB.customReg.AcceptPeer: %v", err)
					}

					waitDualCondition(t, ctx, "topics peer discovery", func() bool {
						return slices.Contains(rsA.Peers(), nodeB.ep.PeerID()) &&
							slices.Contains(rsB.Peers(), nodeA.ep.PeerID()) &&
							slices.Contains(wA.Peers(), nodeB.ep.PeerID()) &&
							slices.Contains(wB.Peers(), nodeA.ep.PeerID())
					})

					// Prove single shared physical QUIC connection (G1).
					connsA := nodeA.host.Network().ConnsToPeer(nodeB.host.ID())
					connsB := nodeB.host.Network().ConnsToPeer(nodeA.host.ID())
					if len(connsA) != 1 || len(connsB) != 1 {
						t.Fatalf("libp2p conn counts = (%d, %d), want (1, 1)", len(connsA), len(connsB))
					}
					if len(nodeA.stack.Peers()) != 1 || len(nodeB.stack.Peers()) != 1 {
						t.Fatalf("ethp2p peer counts = (%d, %d), want (1, 1)", len(nodeA.stack.Peers()), len(nodeB.stack.Peers()))
					}
					var rawQC *quic.Conn
					if connsA[0].As(&rawQC) || connsB[0].As(&rawQC) {
						t.Fatal("dual connection exposed raw *quic.Conn via As")
					}
					lcA := unwrapLibp2pConn(t, connsA[0])
					lcB := unwrapLibp2pConn(t, connsB[0])
					if gotA, gotB := lcA.ConnectionState().TLS.NegotiatedProtocol, lcB.ConnectionState().TLS.NegotiatedProtocol; gotA != pf.alpn || gotB != pf.alpn {
						t.Fatalf("negotiated ALPN = (%q, %q), want %q", gotA, gotB, pf.alpn)
					}
					if lcA.LocalAddr().String() != nodeA.ep.Addr().String() || lcA.RemoteAddr().String() != nodeB.ep.Addr().String() {
						t.Fatalf("nodeA addr mismatch: libp2p=(%s->%s) ep=(%s->%s)",
							lcA.LocalAddr(), lcA.RemoteAddr(), nodeA.ep.Addr(), nodeB.ep.Addr())
					}

					// Prove both views literally share one physical *quic.Conn by confirming
					// nodeA.stack.Stats().Totals() accounts for a 32 KiB stock libp2p echo.
					const probeSize = 32 << 10
					probe := make([]byte, probeSize)
					if _, err := rand.Read(probe); err != nil {
						t.Fatal(err)
					}
					sentBefore, recvBefore := nodeA.stack.Stats().Totals()
					checkLibp2pEcho(t, ctx, nodeA.host, nodeB.host, stockEchoProto, probe)
					sentAfter, recvAfter := nodeA.stack.Stats().Totals()
					if sentAfter-sentBefore < probeSize || recvAfter-recvBefore < probeSize {
						t.Fatalf("stack traffic delta = (sent=%d, recv=%d), want >= %d each",
							sentAfter-sentBefore, recvAfter-recvBefore, probeSize)
					}

					if pf.profile == transport.ProfileDirection {
						for _, p := range []*ethp2p.Peer{peerA, peerB} {
							if _, err := p.OpenStream(ctx); !errors.Is(err, transport.ErrBidiDisabled) {
								t.Fatalf("OpenStream = %v, want ErrBidiDisabled", err)
							}
							if _, err := p.AcceptStream(ctx); !errors.Is(err, transport.ErrBidiDisabled) {
								t.Fatalf("AcceptStream = %v, want ErrBidiDisabled", err)
							}
						}
					}

					// Concurrently exercise stock go-libp2p (/stock/echo/1.0.0 + ping),
					// v2 RS broadcast, v2 whole broadcast, RFC 9221 datagrams, and native streams.
					rsID1, rsData1 := makeDualObject(701, 64<<10)
					rsID2, rsData2 := makeDualObject(702, 32<<10)
					wID1, wData1 := makeDualObject(703, 16<<10)
					wID2, wData2 := makeDualObject(704, 12<<10)

					attestWith := func(k *identity.PrivKey) func(context.Context, broadcast.Manifest) ([]byte, error) {
						return func(_ context.Context, m broadcast.Manifest) ([]byte, error) {
							return k.Sign(m.Commitment[:]), nil
						}
					}

					var wg sync.WaitGroup
					wg.Go(func() {
						checkLibp2pEcho(t, ctx, nodeA.host, nodeB.host, stockEchoProto, []byte("concurrent-stock-echo-a-to-b"))
						checkLibp2pEcho(t, ctx, nodeB.host, nodeA.host, stockEchoProto, []byte("concurrent-stock-echo-b-to-a"))
					})
					wg.Go(func() {
						pingCtx, cancel := context.WithCancel(network.WithNoDial(ctx, "reuse existing connection"))
						defer cancel()
						res := <-ping.Ping(pingCtx, nodeA.host, nodeB.host.ID())
						if res.Error != nil {
							t.Errorf("stock libp2p ping: %v", res.Error)
						}
					})
					wg.Go(func() {
						if err := rsA.Publish(ctx, broadcast.Object{ID: rsID1, Data: rsData1}, broadcast.PublishOptions{
							Attest: attestWith(nodeA.key),
						}); err != nil {
							t.Errorf("rsA.Publish: %v", err)
							return
						}
						d, err := rsB.Receive(ctx)
						if err != nil {
							t.Errorf("rsB.Receive: %v", err)
							return
						}
						if d.ID != rsID1 || !bytes.Equal(d.Data, rsData1) {
							t.Errorf("rsB received mismatched object %x", d.ID[:4])
							return
						}
						if err := d.Accept(); err != nil {
							t.Errorf("rsB.Accept: %v", err)
						}
					})
					wg.Go(func() {
						if err := rsB.Publish(ctx, broadcast.Object{ID: rsID2, Data: rsData2}, broadcast.PublishOptions{
							Attest: attestWith(nodeB.key),
						}); err != nil {
							t.Errorf("rsB.Publish: %v", err)
							return
						}
						d, err := rsA.Receive(ctx)
						if err != nil {
							t.Errorf("rsA.Receive: %v", err)
							return
						}
						if d.ID != rsID2 || !bytes.Equal(d.Data, rsData2) {
							t.Errorf("rsA received mismatched object %x", d.ID[:4])
							return
						}
						if err := d.Accept(); err != nil {
							t.Errorf("rsA.Accept: %v", err)
						}
					})
					wg.Go(func() {
						if err := wA.Publish(ctx, broadcast.Object{ID: wID1, Data: wData1}, broadcast.PublishOptions{}); err != nil {
							t.Errorf("wA.Publish: %v", err)
							return
						}
						d, err := wB.Receive(ctx)
						if err != nil {
							t.Errorf("wB.Receive: %v", err)
							return
						}
						if d.ID != wID1 || !bytes.Equal(d.Data, wData1) {
							t.Errorf("wB received mismatched object %x", d.ID[:4])
							return
						}
						if err := d.Accept(); err != nil {
							t.Errorf("wB.Accept: %v", err)
						}
					})
					wg.Go(func() {
						if err := wB.Publish(ctx, broadcast.Object{ID: wID2, Data: wData2}, broadcast.PublishOptions{}); err != nil {
							t.Errorf("wB.Publish: %v", err)
							return
						}
						d, err := wA.Receive(ctx)
						if err != nil {
							t.Errorf("wA.Receive: %v", err)
							return
						}
						if d.ID != wID2 || !bytes.Equal(d.Data, wData2) {
							t.Errorf("wA received mismatched object %x", d.ID[:4])
							return
						}
						if err := d.Accept(); err != nil {
							t.Errorf("wA.Accept: %v", err)
						}
					})
					wg.Go(func() {
						checkStackPeerDatagram(t, ctx, peerA, peerB, []byte("dual-e2e-dgram-a-to-b"))
						checkStackPeerDatagram(t, ctx, peerB, peerA, []byte("dual-e2e-dgram-b-to-a"))
					})
					wg.Go(func() {
						checkStackPeerUni(t, ctx, peerA, peerB, []byte("dual-e2e-uni-a-to-b"))
						checkStackPeerUni(t, ctx, peerB, peerA, []byte("dual-e2e-uni-b-to-a"))
					})
					if pf.profile == transport.ProfilePrefix {
						wg.Go(func() {
							checkStackPeerBidi(t, ctx, peerA, peerB, []byte("dual-e2e-bidi-req"), []byte("dual-e2e-bidi-resp"))
						})
					}
					wg.Wait()

					// Still exactly one physical QUIC connection on both hosts and stacks.
					if len(nodeA.host.Network().ConnsToPeer(nodeB.host.ID())) != 1 || len(nodeB.host.Network().ConnsToPeer(nodeA.host.ID())) != 1 {
						t.Fatal("expected still 1 stock libp2p connection per side after concurrent workload")
					}
					if len(nodeA.stack.Peers()) != 1 || len(nodeB.stack.Peers()) != 1 {
						t.Fatal("expected still 1 ethp2p peer per side after concurrent workload")
					}

					// Asymmetric fate sharing (G2): trimming the stock go-libp2p connection
					// keeps v2 RS broadcast and RFC 9221 datagrams alive on the same QUIC conn.
					if err := connsA[0].Close(); err != nil {
						t.Fatalf("connsA[0].Close: %v", err)
					}
					waitConnEvent(t, ctx, nodeA.host, nodeB.host.ID(), network.NotConnected)

					postID, postData := makeDualObject(705, 16<<10)
					if err := rsA.Publish(ctx, broadcast.Object{ID: postID, Data: postData}, broadcast.PublishOptions{
						Attest: attestWith(nodeA.key),
					}); err != nil {
						t.Fatalf("post-trim rsA.Publish: %v", err)
					}
					d, err := rsB.Receive(ctx)
					if err != nil {
						t.Fatalf("post-trim rsB.Receive: %v", err)
					}
					if d.ID != postID || !bytes.Equal(d.Data, postData) {
						t.Fatalf("post-trim RS object mismatch")
					}
					if err := d.Accept(); err != nil {
						t.Fatalf("post-trim rsB.Accept: %v", err)
					}
					checkStackPeerDatagram(t, ctx, peerA, peerB, []byte("post-trim-dual-dgram"))
				})
			}
		})
	}
}

func TestStockLibp2pDualStackShutdownBothOrders(t *testing.T) {
	const customProto wire.Protocol = 43

	for _, stackFirst := range []bool{false, true} {
		name := "ConsumerFirst"
		if stackFirst {
			name = "StackFirst"
		}
		t.Run(name, func(t *testing.T) {
			ctx := testContext(t)
			cfg := transport.Interop().WithProfiles(transport.ProfilePrefix)
			nodeA := newFullDualNode(t, cfg, customProto, true)
			nodeB := newFullDualNode(t, cfg, customProto, true)

			rsCfg := rs.DefaultConfig()
			rsCfg.DataShards, rsCfg.ParityShards = 4, 4
			rsSchemeA, err := rs.NewScheme(rsCfg)
			if err != nil {
				t.Fatal(err)
			}
			rsSchemeB, err := rs.NewScheme(rsCfg)
			if err != nil {
				t.Fatal(err)
			}
			tA, err := nodeA.eng.Join("shut-dual", broadcast.TopicConfig{Scheme: rsSchemeA})
			if err != nil {
				t.Fatal(err)
			}
			tB, err := nodeB.eng.Join("shut-dual", broadcast.TopicConfig{Scheme: rsSchemeB})
			if err != nil {
				t.Fatal(err)
			}

			if err := nodeA.host.Connect(ctx, nodeB.addrInfo()); err != nil {
				t.Fatalf("host.Connect: %v", err)
			}
			waitConnEvent(t, ctx, nodeA.host, nodeB.host.ID(), network.Connected)
			waitConnEvent(t, ctx, nodeB.host, nodeA.host.ID(), network.Connected)
			waitDualCondition(t, ctx, "topic peers connected", func() bool {
				return slices.Contains(tA.Peers(), nodeB.ep.PeerID()) && slices.Contains(tB.Peers(), nodeA.ep.PeerID())
			})

			objID, objData := makeDualObject(720, 8<<10)
			if err := tA.Publish(ctx, broadcast.Object{ID: objID, Data: objData}, broadcast.PublishOptions{}); err != nil {
				t.Fatal(err)
			}
			d, err := tB.Receive(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if d.ID != objID || !bytes.Equal(d.Data, objData) {
				t.Fatal("payload mismatch")
			}
			_ = d.Accept()

			recvErr := make(chan error, 1)
			go func() {
				_, err := tB.Receive(ctx)
				recvErr <- err
			}()

			if err := nodeA.close(stackFirst); err != nil {
				t.Fatalf("nodeA.close(%t): %v", stackFirst, err)
			}
			if err := nodeB.close(stackFirst); err != nil {
				t.Fatalf("nodeB.close(%t): %v", stackFirst, err)
			}

			select {
			case err := <-recvErr:
				if !errors.Is(err, broadcast.ErrClosed) {
					t.Fatalf("blocked Receive returned %v, want ErrClosed", err)
				}
			case <-ctx.Done():
				t.Fatal("blocked Receive did not unblock on dual-stack shutdown")
			}
		})
	}
}
