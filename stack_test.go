package ethp2p

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"encoding/binary"
	"errors"
	"io"
	"math/big"
	"net"
	"net/netip"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p/enr"
	"github.com/ethp2p/ethp2p/frame"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
	"google.golang.org/protobuf/encoding/protowire"
)

type testStack struct {
	key  *identity.PrivKey
	pc   net.PacketConn
	ep   *transport.Endpoint
	lib  *transport.Libp2pTransport
	ln   transport.Libp2pListener
	st   *Stack
	addr netip.AddrPort
}

func newTestStack(t *testing.T, tcfg transport.Config, scfg Config, dual bool) *testStack {
	t.Helper()
	key, err := identity.GenPrivKey()
	if err != nil {
		t.Fatal(err)
	}
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ep, err := transport.NewEndpoint(key, pc, tcfg)
	if err != nil {
		_ = pc.Close()
		t.Fatal(err)
	}
	ts := &testStack{
		key:  key,
		pc:   pc,
		ep:   ep,
		addr: pc.LocalAddr().(*net.UDPAddr).AddrPort(),
	}
	if dual {
		ts.lib = ep.EnableLibp2p()
		ln, err := ts.lib.Listen()
		if err != nil {
			_ = ep.Close()
			_ = pc.Close()
			t.Fatal(err)
		}
		ts.ln = ln
	}
	if err := ep.Start(); err != nil {
		_ = ep.Close()
		_ = pc.Close()
		t.Fatal(err)
	}
	if scfg.PrivKey == nil && scfg.LocalRecord == nil {
		scfg.PrivKey = key
	}
	st, err := NewStack(ep, scfg)
	if err != nil {
		_ = ep.Close()
		_ = pc.Close()
		t.Fatal(err)
	}
	ts.st = st
	t.Cleanup(func() {
		_ = st.Close()
		if ts.ln != nil {
			_ = ts.ln.Close()
		}
		_ = ep.Close()
		_ = pc.Close()
	})
	return ts
}

func newRawEndpoint(t *testing.T, cfg transport.Config) (*identity.PrivKey, *transport.Endpoint) {
	t.Helper()
	key, err := identity.GenPrivKey()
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
	if err := ep.Start(); err != nil {
		_ = ep.Close()
		_ = pc.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = ep.Close()
		_ = pc.Close()
	})
	return key, ep
}

func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func mustRegister(t *testing.T, s *Stack, id wire.Protocol) *Registration {
	t.Helper()
	reg, err := s.Register(id)
	if err != nil {
		t.Fatalf("Register(%d): %v", id, err)
	}
	return reg
}

func assertUniEcho(t *testing.T, ctx context.Context, sender, receiver *Peer, payload []byte) {
	t.Helper()
	errCh := make(chan error, 1)
	go func() {
		ws, err := sender.OpenUniStream(ctx)
		if err != nil {
			errCh <- err
			return
		}
		if _, err := ws.Write(payload); err != nil {
			errCh <- err
			return
		}
		errCh <- ws.Close()
	}()
	rs, err := receiver.AcceptUniStream(ctx)
	if err != nil {
		t.Fatalf("AcceptUniStream: %v", err)
	}
	got, err := io.ReadAll(rs)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("sender write: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("uni payload mismatch: got %q, want %q", got, payload)
	}
}

func assertBidiEcho(t *testing.T, ctx context.Context, initiator, responder *Peer, msg []byte) {
	t.Helper()
	errCh := make(chan error, 1)
	go func() {
		s, err := responder.AcceptStream(ctx)
		if err != nil {
			errCh <- err
			return
		}
		buf, err := io.ReadAll(s)
		if err != nil {
			errCh <- err
			return
		}
		if _, err := s.Write(buf); err != nil {
			errCh <- err
			return
		}
		errCh <- s.Close()
	}()
	s, err := initiator.OpenStream(ctx)
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	if _, err := s.Write(msg); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close write: %v", err)
	}
	got, err := io.ReadAll(s)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("responder: %v", err)
	}
	if !bytes.Equal(got, msg) {
		t.Fatalf("bidi payload mismatch: got %q, want %q", got, msg)
	}
}

func TestStackRegisterFreezeOnFirstUse(t *testing.T) {
	t.Run("ValidationAndZeroGoroutines", func(t *testing.T) {
		key, err := identity.GenPrivKey()
		if err != nil {
			t.Fatal(err)
		}
		pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ep, err := transport.NewEndpoint(key, pc, transport.Interop())
		if err != nil {
			_ = pc.Close()
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = ep.Close()
			_ = pc.Close()
		})
		before := runtime.NumGoroutine()
		st, err := NewStack(ep, Config{PrivKey: key})
		if err != nil {
			t.Fatal(err)
		}
		defer st.Close()
		if after := runtime.NumGoroutine(); after > before {
			t.Fatalf("NewStack spawned goroutines: before=%d after=%d", before, after)
		}
		if _, err := st.Register(0); !errors.Is(err, ErrInvalidProtocol) {
			t.Fatalf("Register(0) = %v, want ErrInvalidProtocol", err)
		}
		if _, err := st.Register(wire.ReservedProtocol); !errors.Is(err, ErrInvalidProtocol) {
			t.Fatalf("Register(19) = %v, want ErrInvalidProtocol", err)
		}
		reg, err := st.Register(1)
		if err != nil || reg.Protocol() != 1 {
			t.Fatalf("Register(1) = (%v, %v)", reg, err)
		}
		if _, err := st.Register(1); !errors.Is(err, ErrInvalidProtocol) {
			t.Fatalf("duplicate Register(1) = %v, want ErrInvalidProtocol", err)
		}
	})

	for _, trigger := range []string{"Accept", "Dial", "Serve"} {
		t.Run("FreezeOn"+trigger, func(t *testing.T) {
			n := newTestStack(t, transport.Interop(), Config{}, false)
			mustRegister(t, n.st, 1)

			cctx, cancel := context.WithCancel(t.Context())
			cancel()
			switch trigger {
			case "Accept":
				_, _ = n.st.Accept(cctx, nil)
			case "Dial":
				_, _ = n.st.Dial(cctx, n.addr, "")
			case "Serve":
				_ = Serve(cctx, n.st, ServeOptions{})
			}

			if _, err := n.st.Register(2); !errors.Is(err, ErrAlreadyActive) {
				t.Fatalf("Register after %s = %v, want ErrAlreadyActive", trigger, err)
			}
			_ = n.st.Close()
			if _, err := n.st.Register(3); !errors.Is(err, ErrStackClosed) {
				t.Fatalf("Register after Close = %v, want ErrStackClosed", err)
			}
		})
	}
}

func TestHelloForwardCompatIgnoresUnknownFields(t *testing.T) {
	for _, packed := range []bool{true, false} {
		name := "Packed"
		if !packed {
			name = "Unpacked"
		}
		t.Run(name, func(t *testing.T) {
			ctx := testCtx(t)
			srv := newTestStack(t, transport.Interop(), Config{}, false)
			reg := mustRegister(t, srv.st, 1)

			clientKey, clientEp := newRawEndpoint(t, transport.Interop())
			clientRec, err := enr.Sign(clientKey, 7)
			if err != nil {
				t.Fatal(err)
			}

			acceptCh := make(chan struct {
				info PeerInfo
				err  error
			}, 1)
			go func() {
				info, err := srv.st.Accept(ctx, nil)
				acceptCh <- struct {
					info PeerInfo
					err  error
				}{info, err}
			}()

			conn, err := clientEp.Dial(ctx, srv.ep.Addr(), srv.st.PeerID())
			if err != nil {
				t.Fatalf("raw Dial: %v", err)
			}
			defer conn.CloseWithCode(wire.Closing)

			// Craft HELLO with unknown proto3 fields (varint, bytes, fixed64, fixed32).
			var msg []byte
			if packed {
				msg = protowire.AppendBytes(protowire.AppendTag(msg, 1, protowire.BytesType), protowire.AppendVarint(nil, 1))
			} else {
				msg = protowire.AppendVarint(protowire.AppendTag(msg, 1, protowire.VarintType), 1)
			}
			msg = protowire.AppendVarint(protowire.AppendTag(msg, 99, protowire.VarintType), 123456)
			msg = protowire.AppendBytes(protowire.AppendTag(msg, 100, protowire.BytesType), []byte("future-extension"))
			msg = protowire.AppendFixed64(protowire.AppendTag(msg, 101, protowire.Fixed64Type), 0xdeadbeef)
			msg = protowire.AppendFixed32(protowire.AppendTag(msg, 102, protowire.Fixed32Type), 0xcafe)
			msg = protowire.AppendBytes(protowire.AppendTag(msg, 2, protowire.BytesType), clientRec.Encode())

			rawHello := frame.Append(wire.AppendHeader(nil, controlProtocol), helloFrameType, msg)
			ws, err := conn.OpenUniStream(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ws.Write(rawHello); err != nil {
				t.Fatal(err)
			}
			if err := ws.Close(); err != nil {
				t.Fatal(err)
			}

			// Read server's HELLO + FIN cleanly.
			rs, err := conn.AcceptUniStream(ctx)
			if err != nil {
				t.Fatal(err)
			}
			proto, err := wire.ReadHeader(rs)
			if err != nil || proto != controlProtocol {
				t.Fatalf("server hello header = (%d, %v)", proto, err)
			}
			ftyp, fraw, err := frame.Read(rs, maxHelloFrame)
			if err != nil || ftyp != helloFrameType {
				t.Fatalf("server hello frame = (%d, %v)", ftyp, err)
			}
			sprotos, _, err := decodeHello(fraw)
			if err != nil || !slices.Equal(sprotos, []wire.Protocol{1}) {
				t.Fatalf("server hello protos = (%v, %v)", sprotos, err)
			}
			if extra, err := io.ReadAll(rs); err != nil || len(extra) != 0 {
				t.Fatalf("server hello trailing = (%d, %v)", len(extra), err)
			}

			res := <-acceptCh
			if res.err != nil {
				t.Fatalf("Accept failed on unknown proto3 fields: %v", res.err)
			}
			if res.info.ID != clientEp.PeerID() || !slices.Equal(res.info.Protocols, []wire.Protocol{1}) {
				t.Fatalf("unexpected PeerInfo: %+v", res.info)
			}
			if res.info.Record == nil || res.info.Record.Seq() != 7 {
				t.Fatalf("unexpected remote record: %v", res.info.Record)
			}
			p, err := reg.AcceptPeer(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if p.Record() == nil || p.Record().Seq() != 7 {
				t.Fatalf("Peer.Record() = %v, want seq 7", p.Record())
			}
		})
	}
}

func TestHelloRejectsTrailingBytesAndBadENR(t *testing.T) {
	otherKey, err := identity.GenPrivKey()
	if err != nil {
		t.Fatal(err)
	}
	otherRec, err := enr.Sign(otherKey, 1)
	if err != nil {
		t.Fatal(err)
	}

	makeHelloMsg := func(protos []uint32, rec []byte) []byte {
		var msg []byte
		if len(protos) > 0 {
			var packed []byte
			for _, p := range protos {
				packed = protowire.AppendVarint(packed, uint64(p))
			}
			msg = protowire.AppendBytes(protowire.AppendTag(msg, 1, protowire.BytesType), packed)
		}
		if len(rec) > 0 {
			msg = protowire.AppendBytes(protowire.AppendTag(msg, 2, protowire.BytesType), rec)
		}
		return msg
	}

	overMax := make([]uint32, maxProtocols+1)
	for i := range overMax {
		p := uint32(i + 1)
		if p >= uint32(wire.ReservedProtocol) {
			p++
		}
		overMax[i] = p
	}

	cases := []struct {
		name     string
		wantCode wire.Code
		payload  []byte
		stall    bool
	}{
		{
			name:     "TrailingBytes",
			wantCode: wire.ControlViolation,
			payload:  append(frame.Append(wire.AppendHeader(nil, controlProtocol), helloFrameType, makeHelloMsg([]uint32{1}, nil)), 0x00),
		},
		{
			name:     "BadENRMismatchedPeerID",
			wantCode: wire.ControlViolation,
			payload:  frame.Append(wire.AppendHeader(nil, controlProtocol), helloFrameType, makeHelloMsg([]uint32{1}, otherRec.Encode())),
		},
		{
			name:     "BadENRCorruptBytes",
			wantCode: wire.ControlViolation,
			payload:  frame.Append(wire.AppendHeader(nil, controlProtocol), helloFrameType, makeHelloMsg([]uint32{1}, []byte{0xff, 0x01, 0x02})),
		},
		{
			name:     "UnsortedProtocols",
			wantCode: wire.ControlViolation,
			payload:  frame.Append(wire.AppendHeader(nil, controlProtocol), helloFrameType, makeHelloMsg([]uint32{2, 1}, nil)),
		},
		{
			name:     "DuplicateProtocols",
			wantCode: wire.ControlViolation,
			payload:  frame.Append(wire.AppendHeader(nil, controlProtocol), helloFrameType, makeHelloMsg([]uint32{1, 1}, nil)),
		},
		{
			name:     "ContainsControlProtocol",
			wantCode: wire.ControlViolation,
			payload:  frame.Append(wire.AppendHeader(nil, controlProtocol), helloFrameType, makeHelloMsg([]uint32{0, 1}, nil)),
		},
		{
			name:     "ContainsReservedProtocol",
			wantCode: wire.ControlViolation,
			payload:  frame.Append(wire.AppendHeader(nil, controlProtocol), helloFrameType, makeHelloMsg([]uint32{1, uint32(wire.ReservedProtocol)}, nil)),
		},
		{
			name:     "ExceedsMaxProtocols",
			wantCode: wire.ControlViolation,
			payload:  frame.Append(wire.AppendHeader(nil, controlProtocol), helloFrameType, makeHelloMsg(overMax, nil)),
		},
		{
			name:     "WrongFrameType",
			wantCode: wire.ControlViolation,
			payload:  frame.Append(wire.AppendHeader(nil, controlProtocol), frame.Type(0), makeHelloMsg([]uint32{1}, nil)),
		},
		{
			name:     "WrongStreamProtocol",
			wantCode: wire.ControlViolation,
			payload:  frame.Append(wire.AppendHeader(nil, 1), helloFrameType, makeHelloMsg([]uint32{1}, nil)),
		},
		{
			name:     "NoSharedProtocols",
			wantCode: wire.NoSharedProtocols,
			payload:  frame.Append(wire.AppendHeader(nil, controlProtocol), helloFrameType, makeHelloMsg([]uint32{2}, nil)),
		},
		{
			name:     "HelloTimeout",
			wantCode: wire.Timeout,
			stall:    true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := testCtx(t)
			srv := newTestStack(t, transport.Interop(), Config{HelloTimeout: 120 * time.Millisecond}, false)
			mustRegister(t, srv.st, 1)
			_, clientEp := newRawEndpoint(t, transport.Interop())

			acceptErrCh := make(chan error, 1)
			go func() {
				_, err := srv.st.Accept(ctx, nil)
				acceptErrCh <- err
			}()

			conn, err := clientEp.Dial(ctx, srv.ep.Addr(), srv.st.PeerID())
			if err != nil {
				t.Fatalf("raw Dial: %v", err)
			}
			defer conn.CloseWithCode(wire.Closing)

			if !tc.stall {
				ws, err := conn.OpenUniStream(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := ws.Write(tc.payload); err != nil {
					t.Fatal(err)
				}
				if err := ws.Close(); err != nil {
					t.Fatal(err)
				}
			}

			err = <-acceptErrCh
			cc, ok := errors.AsType[*transport.ConnClosedError](err)
			if !ok || cc.Code != tc.wantCode {
				t.Fatalf("server Accept err = %v, want ConnClosedError{%s}", err, tc.wantCode)
			}
			select {
			case <-conn.Context().Done():
			case <-ctx.Done():
				t.Fatal("client did not observe connection close")
			}
			rcc, ok := errors.AsType[*transport.ConnClosedError](context.Cause(conn.Context()))
			if !ok || !rcc.Remote || rcc.Code != tc.wantCode {
				t.Fatalf("client close cause = %v, want remote ConnClosedError{%s}", context.Cause(conn.Context()), tc.wantCode)
			}
		})
	}
}

func TestScopedAdmissionAllowDenyAndCapacity(t *testing.T) {
	t.Run("AllowAndDenyGateLibp2pRelease", func(t *testing.T) {
		ctx := testCtx(t)
		srv := newTestStack(t, transport.Interop(), Config{}, true)
		mustRegister(t, srv.st, 1)
		denied := newTestStack(t, transport.Interop(), Config{}, false)
		deniedReg := mustRegister(t, denied.st, 1)
		allowed := newTestStack(t, transport.Interop(), Config{}, false)
		mustRegister(t, allowed.st, 1)

		errDenied := errors.New("not allowed")
		admit := func(_ context.Context, c Candidate) error {
			if c.Outbound {
				return errors.New("expected inbound candidate")
			}
			if c.ID == denied.st.PeerID() {
				return errDenied
			}
			return nil
		}

		// Denied peer closes with Refused and MUST NOT appear on Libp2pListener.
		acceptCh := make(chan error, 1)
		go func() {
			_, err := srv.st.Accept(ctx, admit)
			acceptCh <- err
		}()
		_, dialErr := denied.st.Dial(ctx, srv.addr, srv.st.PeerID())
		if err := <-acceptCh; !errors.Is(err, errDenied) {
			t.Fatalf("server Accept err = %v, want errDenied", err)
		}
		// Because HELLO is 1-RTT concurrent, Refused arrives either during Dial or
		// immediately on the client's Peer.Context() once server's Admit rejects.
		clientErr := dialErr
		if clientErr == nil {
			dp, err := deniedReg.AcceptPeer(ctx)
			if err != nil {
				t.Fatalf("denied AcceptPeer: %v", err)
			}
			select {
			case <-dp.Context().Done():
				clientErr = context.Cause(dp.Context())
			case <-ctx.Done():
				t.Fatal("denied client never observed remote Refused")
			}
		}
		if cc, ok := errors.AsType[*transport.ConnClosedError](clientErr); !ok || !cc.Remote || cc.Code != wire.Refused {
			t.Fatalf("denied client err = %v, want remote Refused", clientErr)
		}
		if len(srv.st.Peers()) != 0 {
			t.Fatalf("Peers = %v, want empty", srv.st.Peers())
		}

		// Allowed peer commits and releases libp2p view; the FIRST connection
		// delivered by Libp2pListener MUST be the allowed peer (proving denied was hidden).
		go func() {
			_, err := srv.st.Accept(ctx, admit)
			acceptCh <- err
		}()
		info, err := allowed.st.Dial(ctx, srv.addr, srv.st.PeerID())
		if err != nil {
			t.Fatalf("allowed dial: %v", err)
		}
		if err := <-acceptCh; err != nil {
			t.Fatalf("server Accept allowed: %v", err)
		}
		if info.ID != srv.st.PeerID() || !info.Outbound {
			t.Fatalf("unexpected allowed PeerInfo: %+v", info)
		}
		lc, err := srv.ln.Accept(ctx)
		if err != nil {
			t.Fatalf("Libp2pListener.Accept: %v", err)
		}
		if lc.RemoteAddr().String() != allowed.ep.Addr().String() {
			t.Fatalf("first libp2p conn remote = %s, want allowed %s (denied leaked!)", lc.RemoteAddr(), allowed.ep.Addr())
		}
	})

	t.Run("Libp2pDialPreservesOutboundFlag", func(t *testing.T) {
		ctx := testCtx(t)
		srv := newTestStack(t, transport.Interop(), Config{}, true)
		mustRegister(t, srv.st, 1)
		cli := newTestStack(t, transport.Interop(), Config{}, true)
		mustRegister(t, cli.st, 1)

		serveCtx, cancelServe := context.WithCancel(ctx)
		var wg sync.WaitGroup
		wg.Go(func() { _ = Serve(serveCtx, srv.st, ServeOptions{}) })
		outboundSeen := make(chan bool, 2)
		var deny atomic.Bool
		deny.Store(true)
		wg.Go(func() {
			_ = Serve(serveCtx, cli.st, ServeOptions{
				Admit: func(_ context.Context, c Candidate) error {
					outboundSeen <- c.Outbound
					if deny.Load() {
						return errors.New("denied outbound")
					}
					return nil
				},
			})
		})
		defer func() {
			cancelServe()
			wg.Wait()
		}()

		// Dial from cli.lib using a TLS config carrying cli's secp256k1 identity cert.
		// Verify denial aborts Libp2pTransport.Dial, and allow delivers Libp2pConn with Outbound == true.
		dialTLS := mustClientTLSConfig(t, cli.key, srv.st.PeerID())
		if _, err := cli.lib.Dial(ctx, srv.ep.Addr(), dialTLS); err == nil {
			t.Fatal("expected Libp2pTransport.Dial to fail when native Admit denied")
		}
		if got := <-outboundSeen; !got {
			t.Fatal("Candidate.Outbound = false for Libp2pTransport.Dial, want true")
		}

		deny.Store(false)
		lc, err := cli.lib.Dial(ctx, srv.ep.Addr(), dialTLS)
		if err != nil {
			t.Fatalf("Libp2pTransport.Dial after allow: %v", err)
		}
		defer lc.CloseWithError(0, "")
		if got := <-outboundSeen; !got {
			t.Fatal("Candidate.Outbound = false on allowed Libp2pTransport.Dial, want true")
		}
		peers := cli.st.Peers()
		if len(peers) != 1 || !peers[0].Outbound {
			t.Fatalf("cli.Peers() = %+v, want 1 outbound peer", peers)
		}
	})

	t.Run("ServeMaxPeersCapacityAndFallback", func(t *testing.T) {
		ctx := testCtx(t)
		srv := newTestStack(t, transport.Interop(), Config{}, true)
		srvReg := mustRegister(t, srv.st, 1)
		p1 := newTestStack(t, transport.Interop(), Config{}, false)
		mustRegister(t, p1.st, 1)
		p2 := newTestStack(t, transport.Interop(), Config{}, true)
		mustRegister(t, p2.st, 1)
		p3 := newTestStack(t, transport.Interop(), Config{}, false)
		mustRegister(t, p3.st, 1)

		serveCtx, cancelServe := context.WithCancel(ctx)
		serveDone := make(chan error, 1)
		go func() {
			serveDone <- Serve(serveCtx, srv.st, ServeOptions{MaxPeers: 1})
		}()
		defer func() {
			cancelServe()
			<-serveDone
		}()

		// Peer 1 fills MaxPeers=1.
		info1, err := p1.st.Dial(ctx, srv.addr, srv.st.PeerID())
		if err != nil {
			t.Fatalf("p1 dial: %v", err)
		}
		srvPeer1, err := srvReg.AcceptPeer(ctx)
		if err != nil {
			t.Fatal(err)
		}
		// Drain peer 1's dual libp2p view on server.
		if _, err := srv.ln.Accept(ctx); err != nil {
			t.Fatal(err)
		}

		// At capacity: Peer 2 libp2p dial negotiates plain AlpnLibp2p and succeeds!
		lc, err := p2.lib.Dial(ctx, srv.ep.Addr(), mustClientTLSConfig(t, p2.key, srv.st.PeerID()))
		if err != nil {
			t.Fatalf("p2 libp2p dial at capacity: %v", err)
		}
		if alpn := lc.ConnectionState().TLS.NegotiatedProtocol; alpn != transport.AlpnLibp2p {
			t.Fatalf("negotiated ALPN at capacity = %q, want %q", alpn, transport.AlpnLibp2p)
		}
		_ = lc.CloseWithError(0, "")
		if len(srv.st.Peers()) != 1 {
			t.Fatalf("native peers = %d, want 1", len(srv.st.Peers()))
		}

		// Disconnect Peer 1 -> capacity drops below MaxPeers -> Peer 3 is admitted natively.
		if !srv.st.Disconnect(p1.st.PeerID(), srvPeer1.ConnID()) {
			t.Fatalf("Disconnect(p1, %d) returned false", info1.Conn)
		}
		if _, err := p3.st.Dial(ctx, srv.addr, srv.st.PeerID()); err != nil {
			t.Fatalf("p3 dial after slot freed: %v", err)
		}
		srvPeer3, err := srvReg.AcceptPeer(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if srvPeer3.ID() != p3.st.PeerID() {
			t.Fatalf("accepted peer = %x, want p3", srvPeer3.ID())
		}
	})

	t.Run("PureNativeMaxPeersRefusesExcess", func(t *testing.T) {
		ctx := testCtx(t)
		srv := newTestStack(t, transport.Interop(), Config{}, false)
		srvReg := mustRegister(t, srv.st, 1)
		p1 := newTestStack(t, transport.Interop(), Config{}, false)
		mustRegister(t, p1.st, 1)
		p2 := newTestStack(t, transport.Interop(), Config{}, false)
		mustRegister(t, p2.st, 1)

		serveCtx, cancelServe := context.WithCancel(ctx)
		errCh := make(chan error, 4)
		serveDone := make(chan error, 1)
		go func() {
			serveDone <- Serve(serveCtx, srv.st, ServeOptions{
				MaxPeers: 1,
				OnError:  func(err error) { errCh <- err },
			})
		}()
		defer func() {
			cancelServe()
			<-serveDone
		}()

		if _, err := p1.st.Dial(ctx, srv.addr, srv.st.PeerID()); err != nil {
			t.Fatalf("p1 dial: %v", err)
		}
		if _, err := srvReg.AcceptPeer(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := p2.st.Dial(ctx, srv.addr, srv.st.PeerID()); err == nil {
			t.Fatal("expected p2 dial to fail at MaxPeers=1")
		} else if cc, ok := errors.AsType[*transport.ConnClosedError](err); !ok || cc.Code != wire.Refused {
			t.Fatalf("p2 dial err = %v, want Refused", err)
		}
		select {
		case err := <-errCh:
			if cc, ok := errors.AsType[*transport.ConnClosedError](err); !ok || cc.Code != wire.Refused {
				t.Fatalf("OnError = %v, want Refused", err)
			}
		case <-ctx.Done():
			t.Fatal("expected OnError for capacity refusal")
		}
	})
}

func TestDuplicateCrossedDialDeterministicConvergence(t *testing.T) {
	orderedPair := func(t *testing.T) (low, high *testStack, regLow, regHigh *Registration) {
		t.Helper()
		a := newTestStack(t, transport.Interop(), Config{}, false)
		b := newTestStack(t, transport.Interop(), Config{}, false)
		if a.st.PeerID() > b.st.PeerID() {
			a, b = b, a
		}
		return a, b, mustRegister(t, a.st, 1), mustRegister(t, b.st, 1)
	}

	t.Run("HighToLowThenLowToHighReplaces", func(t *testing.T) {
		ctx := testCtx(t)
		low, high, regLow, regHigh := orderedPair(t)

		// First: high dials low (low has inbound, high has outbound).
		accCh := make(chan error, 1)
		go func() { _, err := low.st.Accept(ctx, nil); accCh <- err }()
		highInfo1, err := high.st.Dial(ctx, low.addr, low.st.PeerID())
		if err != nil {
			t.Fatal(err)
		}
		if err := <-accCh; err != nil {
			t.Fatal(err)
		}
		lowP1, err := regLow.AcceptPeer(ctx)
		if err != nil {
			t.Fatal(err)
		}
		highP1, err := regHigh.AcceptPeer(ctx)
		if err != nil {
			t.Fatal(err)
		}

		// Second: low dials high -> low < high so low's outbound MUST win on both sides!
		go func() { _, err := high.st.Accept(ctx, nil); accCh <- err }()
		lowInfo2, err := low.st.Dial(ctx, high.addr, high.st.PeerID())
		if err != nil {
			t.Fatalf("low->high dial failed: %v", err)
		}
		if err := <-accCh; err != nil {
			t.Fatalf("high Accept low->high failed: %v", err)
		}
		lowP2, err := regLow.AcceptPeer(ctx)
		if err != nil {
			t.Fatal(err)
		}
		highP2, err := regHigh.AcceptPeer(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if lowP1.Context().Err() == nil || highP1.Context().Err() == nil {
			t.Fatal("incumbent handles were not closed on replacement")
		}
		if !lowInfo2.Outbound || highP2.ConnID() <= highInfo1.Conn {
			t.Fatalf("unexpected post-tiebreak state: lowInfo2=%+v highP2=%d", lowInfo2, highP2.ConnID())
		}
		assertUniEcho(t, ctx, lowP2, highP2, []byte("low-outbound-wins"))
	})

	t.Run("LowToHighThenHighToLowRejectedDuplicate", func(t *testing.T) {
		ctx := testCtx(t)
		low, high, regLow, regHigh := orderedPair(t)

		// First: low dials high (winning direction already established).
		accCh := make(chan error, 1)
		go func() { _, err := high.st.Accept(ctx, nil); accCh <- err }()
		lowInfo1, err := low.st.Dial(ctx, high.addr, high.st.PeerID())
		if err != nil {
			t.Fatal(err)
		}
		if err := <-accCh; err != nil {
			t.Fatal(err)
		}
		lowP1, _ := regLow.AcceptPeer(ctx)
		highP1, _ := regHigh.AcceptPeer(ctx)

		// Second: high dials low -> BOTH sides reject incoming as Duplicate.
		go func() { _, err := low.st.Accept(ctx, nil); accCh <- err }()
		_, dialErr := high.st.Dial(ctx, low.addr, low.st.PeerID())
		accErr := <-accCh

		if cc, ok := errors.AsType[*transport.ConnClosedError](dialErr); !ok || cc.Code != wire.Duplicate {
			t.Fatalf("high->low Dial err = %v, want Duplicate", dialErr)
		}
		if cc, ok := errors.AsType[*transport.ConnClosedError](accErr); !ok || cc.Code != wire.Duplicate {
			t.Fatalf("low Accept err = %v, want Duplicate", accErr)
		}
		if peers := low.st.Peers(); len(peers) != 1 || peers[0].Conn != lowInfo1.Conn || !peers[0].Outbound {
			t.Fatalf("low.Peers() = %+v, want original outbound conn %d", peers, lowInfo1.Conn)
		}
		assertUniEcho(t, ctx, lowP1, highP1, []byte("incumbent-survives"))
	})

	t.Run("ConcurrentCrossedDial", func(t *testing.T) {
		ctx := testCtx(t)
		low, high, regLow, regHigh := orderedPair(t)

		serveCtx, cancelServe := context.WithCancel(ctx)
		var serveWG sync.WaitGroup
		serveWG.Go(func() { _ = Serve(serveCtx, low.st, ServeOptions{}) })
		serveWG.Go(func() { _ = Serve(serveCtx, high.st, ServeOptions{}) })
		defer func() {
			cancelServe()
			serveWG.Wait()
		}()

		var dialWG sync.WaitGroup
		lowDialErr := make(chan error, 1)
		highDialErr := make(chan error, 1)
		dialWG.Go(func() {
			_, err := low.st.Dial(ctx, high.addr, high.st.PeerID())
			lowDialErr <- err
		})
		dialWG.Go(func() {
			_, err := high.st.Dial(ctx, low.addr, low.st.PeerID())
			highDialErr <- err
		})
		dialWG.Wait()

		if err := <-lowDialErr; err != nil {
			t.Fatalf("low->high dial must always win: %v", err)
		}
		// high->low either lost locally/remotely with Duplicate or committed briefly before replacement.
		_ = <-highDialErr

		// Drain until each registration yields the surviving peer matching Peers()[0].Conn.
		var lowPeer, highPeer *Peer
		for {
			p, err := regLow.AcceptPeer(ctx)
			if err != nil {
				t.Fatal(err)
			}
			lowPeer = p
			if peers := low.st.Peers(); len(peers) == 1 && peers[0].Outbound && peers[0].Conn == p.ConnID() {
				break
			}
		}
		for {
			p, err := regHigh.AcceptPeer(ctx)
			if err != nil {
				t.Fatal(err)
			}
			highPeer = p
			if peers := high.st.Peers(); len(peers) == 1 && !peers[0].Outbound && peers[0].Conn == p.ConnID() {
				break
			}
		}
		assertUniEcho(t, ctx, lowPeer, highPeer, []byte("crossed-converged"))
	})
}

func TestPeerReplacementOldStopsBeforeNewDelivered(t *testing.T) {
	ctx := testCtx(t)
	srv := newTestStack(t, transport.Interop(), Config{}, false)
	cli := newTestStack(t, transport.Interop(), Config{}, false)
	srvReg := mustRegister(t, srv.st, 1)
	cliReg := mustRegister(t, cli.st, 1)

	serveCtx, cancelServe := context.WithCancel(ctx)
	serveDone := make(chan error, 1)
	go func() { serveDone <- Serve(serveCtx, srv.st, ServeOptions{}) }()
	defer func() {
		cancelServe()
		<-serveDone
	}()

	// Connection 1.
	if _, err := cli.st.Dial(ctx, srv.addr, srv.st.PeerID()); err != nil {
		t.Fatal(err)
	}
	oldCli, err := cliReg.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	oldSrv, err := srvReg.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// Connection 2 (same direction -> incoming newer wins and replaces incumbent).
	if _, err := cli.st.Dial(ctx, srv.addr, srv.st.PeerID()); err != nil {
		t.Fatalf("replacement dial: %v", err)
	}
	newCli, err := cliReg.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	newSrv, err := srvReg.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// Strict old-before-new invariant: old contexts MUST ALREADY be done when new peers arrive.
	for name, pair := range map[string][2]*Peer{"client": {oldCli, newCli}, "server": {oldSrv, newSrv}} {
		oldP, newP := pair[0], pair[1]
		if newP.ConnID() <= oldP.ConnID() {
			t.Fatalf("%s: new ConnID %d <= old ConnID %d", name, newP.ConnID(), oldP.ConnID())
		}
		select {
		case <-oldP.Context().Done():
		default:
			t.Fatalf("%s: old Peer.Context() was NOT cancelled before new Peer was delivered", name)
		}
		if _, err := oldP.OpenUniStream(ctx); !errors.Is(err, ErrPeerClosed) {
			t.Fatalf("%s: old OpenUniStream = %v, want ErrPeerClosed", name, err)
		}
		if _, err := oldP.AcceptUniStream(ctx); !errors.Is(err, ErrPeerClosed) {
			t.Fatalf("%s: old AcceptUniStream = %v, want ErrPeerClosed", name, err)
		}
		if err := oldP.SendDatagram([]byte("x")); !errors.Is(err, ErrPeerClosed) {
			t.Fatalf("%s: old SendDatagram = %v, want ErrPeerClosed", name, err)
		}
		if _, err := oldP.ReceiveDatagram(ctx); !errors.Is(err, ErrPeerClosed) {
			t.Fatalf("%s: old ReceiveDatagram = %v, want ErrPeerClosed", name, err)
		}
	}

	assertUniEcho(t, ctx, newCli, newSrv, []byte("replacement-uni"))
	assertBidiEcho(t, ctx, newCli, newSrv, []byte("replacement-bidi"))
}

func TestConnIDScopedDisconnectIgnoresStaleConn(t *testing.T) {
	ctx := testCtx(t)
	srv := newTestStack(t, transport.Interop(), Config{}, false)
	cli := newTestStack(t, transport.Interop(), Config{}, false)
	srvReg := mustRegister(t, srv.st, 1)
	cliReg := mustRegister(t, cli.st, 1)

	serveCtx, cancelServe := context.WithCancel(ctx)
	serveDone := make(chan error, 1)
	go func() { serveDone <- Serve(serveCtx, srv.st, ServeOptions{}) }()
	defer func() {
		cancelServe()
		<-serveDone
	}()

	info1, err := cli.st.Dial(ctx, srv.addr, srv.st.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	_, _ = cliReg.AcceptPeer(ctx)
	_, _ = srvReg.AcceptPeer(ctx)

	info2, err := cli.st.Dial(ctx, srv.addr, srv.st.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	cliP2, _ := cliReg.AcceptPeer(ctx)
	srvP2, _ := srvReg.AcceptPeer(ctx)

	// Stale ConnID and zero ConnID MUST be ignored.
	if cli.st.Disconnect(srv.st.PeerID(), info1.Conn) {
		t.Fatalf("Disconnect with stale ConnID %d succeeded, want false", info1.Conn)
	}
	if cli.st.Disconnect(srv.st.PeerID(), 0) {
		t.Fatal("Disconnect with zero ConnID succeeded, want false")
	}
	assertUniEcho(t, ctx, cliP2, srvP2, []byte("still-alive"))

	// Current ConnID succeeds and closes connection on both sides.
	if !cli.st.Disconnect(srv.st.PeerID(), info2.Conn) {
		t.Fatalf("Disconnect with active ConnID %d returned false", info2.Conn)
	}
	if cli.st.Disconnect(srv.st.PeerID(), info2.Conn) {
		t.Fatal("second Disconnect returned true, want false")
	}
	if len(cli.st.Peers()) != 0 {
		t.Fatalf("cli.Peers() = %v, want empty", cli.st.Peers())
	}
	select {
	case <-srvP2.Context().Done():
	case <-ctx.Done():
		t.Fatal("server peer did not observe disconnect")
	}
	// Traffic from closed connections must be preserved in Stats.Totals().
	sent, recv := cli.st.Stats().Totals()
	if sent == 0 || recv == 0 {
		t.Fatalf("Stats.Totals() after disconnect = (%d, %d), want non-zero", sent, recv)
	}
}

func TestPeerStopLeavesPhysicalConnAndOtherProtocolsAlive(t *testing.T) {
	ctx := testCtx(t)
	srv := newTestStack(t, transport.Interop(), Config{}, false)
	cli := newTestStack(t, transport.Interop(), Config{}, false)
	srvReg1 := mustRegister(t, srv.st, 1)
	srvReg2 := mustRegister(t, srv.st, 2)
	cliReg1 := mustRegister(t, cli.st, 1)
	cliReg2 := mustRegister(t, cli.st, 2)

	accErr := make(chan error, 1)
	go func() { _, err := srv.st.Accept(ctx, nil); accErr <- err }()
	if _, err := cli.st.Dial(ctx, srv.addr, srv.st.PeerID()); err != nil {
		t.Fatal(err)
	}
	if err := <-accErr; err != nil {
		t.Fatal(err)
	}

	cliP1, _ := cliReg1.AcceptPeer(ctx)
	cliP2, _ := cliReg2.AcceptPeer(ctx)
	srvP1, _ := srvReg1.AcceptPeer(ctx)
	srvP2, _ := srvReg2.AcceptPeer(ctx)

	// Stop protocol 1 on server.
	srvP1.Stop()
	if srvP1.Context().Err() == nil {
		t.Fatal("srvP1.Context() not cancelled after Stop")
	}
	if _, err := srvP1.AcceptUniStream(ctx); !errors.Is(err, ErrPeerClosed) {
		t.Fatalf("srvP1.AcceptUniStream = %v, want ErrPeerClosed", err)
	}

	// Protocol 2 MUST remain completely alive (uni, bidi, and datagram).
	assertUniEcho(t, ctx, cliP2, srvP2, []byte("proto2-uni"))
	assertBidiEcho(t, ctx, cliP2, srvP2, []byte("proto2-bidi"))
	if err := cliP2.SendDatagram([]byte("proto2-dgram")); err != nil {
		t.Fatalf("cliP2.SendDatagram: %v", err)
	}
	gotDgram, err := srvP2.ReceiveDatagram(ctx)
	if err != nil || !bytes.Equal(gotDgram, []byte("proto2-dgram")) {
		t.Fatalf("srvP2.ReceiveDatagram = (%q, %v)", gotDgram, err)
	}

	// Stop the LAST protocol route (protocol 2) on server: physical QUIC MUST stay alive!
	srvP2.Stop()
	if len(srv.st.Peers()) != 1 {
		t.Fatalf("srv.Peers() after stopping last protocol = %d, want 1 (physical conn must stay open)", len(srv.st.Peers()))
	}
	// Prove server actively rejects a new stream on stopped proto 2 at the stream level
	// while leaving the physical QUIC connection open on both sides.
	s, err := cliP2.OpenStream(ctx)
	if err != nil {
		t.Fatalf("cliP2.OpenStream after srvP2.Stop: %v", err)
	}
	var buf [1]byte
	if _, err := s.Read(buf[:]); err == nil {
		t.Fatal("expected stream reset on stopped protocol route")
	} else if transport.ConnectionClosed(err) {
		t.Fatalf("physical connection closed instead of stream reset: %v", err)
	}
	if cliP1.Context().Err() != nil || len(cli.st.Peers()) != 1 || len(srv.st.Peers()) != 1 {
		t.Fatalf("physical connection closed after Peer.Stop: cliPeers=%d srvPeers=%d ctxErr=%v",
			len(cli.st.Peers()), len(srv.st.Peers()), cliP1.Context().Err())
	}
}

func TestDialRecordSingleFlightCoalescingAndIncumbent(t *testing.T) {
	waitForInFlight := func(t *testing.T, ctx context.Context, st *Stack, peer identity.PeerID, want int) {
		t.Helper()
		for {
			if ctx.Err() != nil {
				t.Fatalf("timed out waiting for %d coalesced waiters", want)
			}
			st.dialMu.Lock()
			call := st.inFlight[peer]
			w := 0
			if call != nil {
				w = call.waiters
			}
			st.dialMu.Unlock()
			if w == want {
				return
			}
			runtime.Gosched()
		}
	}

	t.Run("CoalescingAndIncumbent", func(t *testing.T) {
		ctx := testCtx(t)
		srv := newTestStack(t, transport.Interop(), Config{}, false)
		cli := newTestStack(t, transport.Interop(), Config{}, false)
		srvReg := mustRegister(t, srv.st, 1)
		mustRegister(t, cli.st, 1)

		const callers = 5
		results := make([]PeerInfo, callers)
		errs := make([]error, callers)
		var wg sync.WaitGroup
		rec := srv.st.LocalRecord()
		// Start all 5 DialRecord calls BEFORE srv starts accepting so the single
		// dial blocks in HELLO until all 5 callers coalesce onto one inFlight call.
		for i := range callers {
			wg.Go(func() {
				results[i], errs[i] = DialRecord(ctx, cli.st, rec)
			})
		}
		waitForInFlight(t, ctx, cli.st, srv.st.PeerID(), callers)

		var admitCalls atomic.Int32
		serveCtx, cancelServe := context.WithCancel(ctx)
		serveDone := make(chan error, 1)
		go func() {
			serveDone <- Serve(serveCtx, srv.st, ServeOptions{
				Admit: func(_ context.Context, _ Candidate) error {
					admitCalls.Add(1)
					return nil
				},
			})
		}()
		defer func() {
			cancelServe()
			<-serveDone
		}()

		wg.Wait()
		if _, err := srvReg.AcceptPeer(ctx); err != nil {
			t.Fatalf("server AcceptPeer: %v", err)
		}

		for i := range callers {
			if errs[i] != nil {
				t.Fatalf("caller %d error: %v", i, errs[i])
			}
			if results[i].Conn != results[0].Conn || results[i].ID != srv.st.PeerID() {
				t.Fatalf("caller %d info = %+v, want Conn %d", i, results[i], results[0].Conn)
			}
		}
		if got := admitCalls.Load(); got != 1 {
			t.Fatalf("server Admit called %d times, want 1 (single-flight)", got)
		}

		// Incumbent fast path: calling DialRecord again returns current PeerInfo immediately without redialing.
		inc, err := DialRecord(ctx, cli.st, rec)
		if err != nil {
			t.Fatalf("incumbent DialRecord: %v", err)
		}
		if inc.Conn != results[0].Conn {
			t.Fatalf("incumbent ConnID = %d, want %d", inc.Conn, results[0].Conn)
		}
		if got := admitCalls.Load(); got != 1 {
			t.Fatalf("server Admit called %d times after incumbent check, want 1", got)
		}
	})

	t.Run("SingleWaiterCancelPreservesOtherWaiters", func(t *testing.T) {
		ctx := testCtx(t)
		srv := newTestStack(t, transport.Interop(), Config{}, false)
		cli := newTestStack(t, transport.Interop(), Config{}, false)
		mustRegister(t, srv.st, 1)
		mustRegister(t, cli.st, 1)

		ctx1, cancel1 := context.WithCancel(ctx)
		err1Ch := make(chan error, 1)
		res2Ch := make(chan struct {
			info PeerInfo
			err  error
		}, 1)
		rec := srv.st.LocalRecord()
		go func() { _, err := DialRecord(ctx1, cli.st, rec); err1Ch <- err }()
		go func() {
			info, err := DialRecord(ctx, cli.st, rec)
			res2Ch <- struct {
				info PeerInfo
				err  error
			}{info, err}
		}()

		// Hold srv.Accept until both callers have coalesced, then cancel caller 1.
		waitForInFlight(t, ctx, cli.st, srv.st.PeerID(), 2)
		cancel1()
		if err := <-err1Ch; !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled waiter err = %v, want context.Canceled", err)
		}

		// Now accept on server: surviving caller 2 must succeed on the shared dial.
		accErr := make(chan error, 1)
		go func() { _, err := srv.st.Accept(ctx, nil); accErr <- err }()
		res2 := <-res2Ch
		if res2.err != nil || res2.info.ID != srv.st.PeerID() {
			t.Fatalf("surviving waiter got (%+v, %v)", res2.info, res2.err)
		}
		if err := <-accErr; err != nil {
			t.Fatalf("server Accept: %v", err)
		}
	})

	t.Run("AllWaitersCancelDetachesInFlight", func(t *testing.T) {
		ctx := testCtx(t)
		srv := newTestStack(t, transport.Interop(), Config{}, false)
		cli := newTestStack(t, transport.Interop(), Config{}, false)
		mustRegister(t, srv.st, 1)
		mustRegister(t, cli.st, 1)

		rec := srv.st.LocalRecord()
		ctx1, cancel1 := context.WithCancel(ctx)
		err1Ch := make(chan error, 1)
		go func() { _, err := DialRecord(ctx1, cli.st, rec); err1Ch <- err }()
		waitForInFlight(t, ctx, cli.st, srv.st.PeerID(), 1)
		cancel1()
		if err := <-err1Ch; !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled sole waiter = %v, want context.Canceled", err)
		}

		// Immediately calling DialRecord with a fresh ctx must start a new dial and succeed.
		serveCtx, cancelServe := context.WithCancel(ctx)
		serveDone := make(chan error, 1)
		go func() { serveDone <- Serve(serveCtx, srv.st, ServeOptions{}) }()
		defer func() {
			cancelServe()
			<-serveDone
		}()
		info, err := DialRecord(ctx, cli.st, rec)
		if err != nil || info.ID != srv.st.PeerID() {
			t.Fatalf("fresh DialRecord after cancel = (%+v, %v)", info, err)
		}
	})

	t.Run("StopsEarlyOnLegacyPeer", func(t *testing.T) {
		ctx := testCtx(t)
		srv := newTestStack(t, transport.Interop(), Config{}, true)
		srv.ep.SetNativeAtCapacity(true) // negotiates AlpnLibp2p only
		cli := newTestStack(t, transport.Interop(), Config{}, true)
		mustRegister(t, cli.st, 1)

		// Include a second invalid/unreachable IPv6 endpoint to verify DialRecord
		// stops immediately on ErrDialLegacyPeer without trying subsequent addresses.
		rec, err := enr.Sign(srv.key, 1,
			enr.EntryIP(srv.addr.Addr()),
			enr.EntryQUIC(srv.addr.Port()),
			enr.EntryIP6(netip.MustParseAddr("2001:db8::1")),
			enr.EntryQUIC6(9999),
		)
		if err != nil {
			t.Fatal(err)
		}
		_, err = DialRecord(ctx, cli.st, rec)
		if !errors.Is(err, transport.ErrDialLegacyPeer) {
			t.Fatalf("DialRecord on legacy peer = %v, want ErrDialLegacyPeer", err)
		}
	})

	t.Run("StopsEarlyOnRemoteDuplicate", func(t *testing.T) {
		ctx := testCtx(t)
		srvKey, srvEp := newRawEndpoint(t, transport.Interop())
		cli := newTestStack(t, transport.Interop(), Config{}, false)
		mustRegister(t, cli.st, 1)

		// Remote peer immediately closes with wire.Duplicate during handshake.
		accDone := make(chan struct{})
		go func() {
			defer close(accDone)
			conn, err := srvEp.Accept(ctx)
			if err == nil {
				_ = conn.CloseWithCode(wire.Duplicate)
			}
		}()

		srvAddr := srvEp.Addr().(*net.UDPAddr).AddrPort()
		srvRec, err := enr.Sign(srvKey, 1,
			enr.EntryIP(srvAddr.Addr()),
			enr.EntryQUIC(srvAddr.Port()),
			enr.EntryIP6(netip.MustParseAddr("2001:db8::1")),
			enr.EntryQUIC6(9999),
		)
		if err != nil {
			t.Fatal(err)
		}
		_, dialErr := DialRecord(ctx, cli.st, srvRec)
		<-accDone
		if cc, ok := errors.AsType[*transport.ConnClosedError](dialErr); !ok || !cc.Remote || cc.Code != wire.Duplicate {
			t.Fatalf("DialRecord on remote duplicate = %v, want remote Duplicate", dialErr)
		}
	})
}

func TestSetLocalRecordReflectedInSubsequentHello(t *testing.T) {
	ctx := testCtx(t)
	srv := newTestStack(t, transport.Interop(), Config{}, false)
	mustRegister(t, srv.st, 1)

	if rec := srv.st.LocalRecord(); rec == nil || rec.Seq() != 1 {
		t.Fatalf("initial LocalRecord = %v, want seq 1", rec)
	}
	if err := srv.st.SetLocalRecord(nil); err == nil {
		t.Fatal("SetLocalRecord(nil) succeeded, want error")
	}
	otherKey, _ := identity.GenPrivKey()
	otherRec, _ := enr.Sign(otherKey, 2)
	if err := srv.st.SetLocalRecord(otherRec); err == nil {
		t.Fatal("SetLocalRecord(wrong peer) succeeded, want error")
	}

	serveCtx, cancelServe := context.WithCancel(ctx)
	serveDone := make(chan error, 1)
	go func() { serveDone <- Serve(serveCtx, srv.st, ServeOptions{}) }()
	defer func() {
		cancelServe()
		<-serveDone
	}()

	// Client 1 sees initial seq 1 record.
	c1 := newTestStack(t, transport.Interop(), Config{}, false)
	reg1 := mustRegister(t, c1.st, 1)
	info1, err := c1.st.Dial(ctx, srv.addr, srv.st.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	p1, _ := reg1.AcceptPeer(ctx)
	if info1.Record == nil || info1.Record.Seq() != 1 || p1.Record().Seq() != 1 {
		t.Fatalf("c1 saw record %v, want seq 1", info1.Record)
	}

	// Update server local record to seq 42 with EntryEthp2p capability.
	rec42, err := enr.Sign(srv.key, 42, enr.EntryEthp2p(enr.Ethp2pCapPrefix|enr.Ethp2pCapDirection))
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.st.SetLocalRecord(rec42); err != nil {
		t.Fatalf("SetLocalRecord: %v", err)
	}
	if srv.st.LocalRecord().Seq() != 42 {
		t.Fatalf("LocalRecord.Seq() = %d, want 42", srv.st.LocalRecord().Seq())
	}

	// Client 2 sees updated seq 42 record in HELLO.
	c2 := newTestStack(t, transport.Interop(), Config{}, false)
	reg2 := mustRegister(t, c2.st, 1)
	info2, err := c2.st.Dial(ctx, srv.addr, srv.st.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	p2, _ := reg2.AcceptPeer(ctx)
	if info2.Record == nil || info2.Record.Seq() != 42 || p2.Record().Seq() != 42 {
		t.Fatalf("c2 saw record %v, want seq 42", info2.Record)
	}
	caps, err := info2.Record.Get[enr.EntryEthp2p]()
	if err != nil || caps != enr.Ethp2pCapPrefix|enr.Ethp2pCapDirection {
		t.Fatalf("c2 EntryEthp2p = (%v, %v)", caps, err)
	}
}

func TestDatagramSendReceiveAndDropOnOverflow(t *testing.T) {
	t.Run("RingDropNewestDeterministic", func(t *testing.T) {
		ctx := testCtx(t)
		q := newWaitQueue[[]byte](datagramRingSize)
		for i := range datagramRingSize + 72 {
			msg := make([]byte, 4)
			binary.BigEndian.PutUint32(msg, uint32(i))
			ok := q.push(msg)
			if i < datagramRingSize && !ok {
				t.Fatalf("push %d failed before ring full", i)
			}
			if i >= datagramRingSize && ok {
				t.Fatalf("push %d succeeded past ring capacity %d", i, datagramRingSize)
			}
		}
		if got := q.droppedCount(); got != 72 {
			t.Fatalf("droppedCount = %d, want 72", got)
		}
		for i := range datagramRingSize {
			got, err := q.pop(ctx, ctx, func() error { return ErrPeerClosed })
			if err != nil {
				t.Fatalf("pop %d: %v", i, err)
			}
			if seq := int(binary.BigEndian.Uint32(got)); seq != i {
				t.Fatalf("pop %d = %d, want %d (must drop newest)", i, seq, i)
			}
		}
		// Ring accepts again after draining.
		if !q.push([]byte("recovered")) {
			t.Fatal("push after drain failed")
		}
		got, err := q.pop(ctx, ctx, func() error { return ErrPeerClosed })
		if err != nil || string(got) != "recovered" {
			t.Fatalf("pop after drain = (%q, %v)", got, err)
		}
	})

	t.Run("LiveSendReceiveBoundsAndNonBlockingOverflow", func(t *testing.T) {
		ctx := testCtx(t)
		srv := newTestStack(t, transport.Interop(), Config{}, false)
		cli := newTestStack(t, transport.Interop(), Config{}, false)
		srvReg1 := mustRegister(t, srv.st, 1)
		srvReg2 := mustRegister(t, srv.st, 2)
		cliReg1 := mustRegister(t, cli.st, 1)
		cliReg2 := mustRegister(t, cli.st, 2)

		accErr := make(chan error, 1)
		go func() { _, err := srv.st.Accept(ctx, nil); accErr <- err }()
		if _, err := cli.st.Dial(ctx, srv.addr, srv.st.PeerID()); err != nil {
			t.Fatal(err)
		}
		if err := <-accErr; err != nil {
			t.Fatal(err)
		}
		cliP1, _ := cliReg1.AcceptPeer(ctx)
		cliP2, _ := cliReg2.AcceptPeer(ctx)
		srvP1, _ := srvReg1.AcceptPeer(ctx)
		srvP2, _ := srvReg2.AcceptPeer(ctx)

		maxSize := cliP1.MaxDatagramSize()
		if maxSize <= 0 {
			t.Fatalf("MaxDatagramSize() = %d, want > 0", maxSize)
		}
		if err := cliP1.SendDatagram(make([]byte, maxSize+1)); !errors.Is(err, ErrDatagramTooLarge) {
			t.Fatalf("oversized SendDatagram = %v, want ErrDatagramTooLarge", err)
		}

		// Protocol 0 and unshared protocol datagrams sent directly on raw conn MUST be silently dropped.
		_ = cliP1.pc.conn.SendDatagram(append(wire.AppendHeader(nil, 0), []byte("bad-proto0")...))
		_ = cliP1.pc.conn.SendDatagram(append(wire.AppendHeader(nil, 99), []byte("unshared")...))

		// Fill srvP1's bounded ring without reading srvP1, while verifying srvP2 keeps receiving
		// immediately (proving readDatagrams NEVER blocks when one protocol's ring is full).
		var seq uint32
		for srvP1.dgrams.droppedCount() == 0 {
			if ctx.Err() != nil {
				t.Fatal("timed out filling datagram ring")
			}
			for range 64 {
				var buf [4]byte
				binary.BigEndian.PutUint32(buf[:], seq)
				seq++
				if err := cliP1.SendDatagram(buf[:]); err != nil {
					t.Fatalf("cliP1.SendDatagram: %v", err)
				}
			}
			// Send a probe on protocol 2 to deterministically sync with readDatagrams.
			var probe [4]byte
			binary.BigEndian.PutUint32(probe[:], seq)
			if err := cliP2.SendDatagram(probe[:]); err != nil {
				t.Fatalf("cliP2.SendDatagram: %v", err)
			}
			got, err := srvP2.ReceiveDatagram(ctx)
			if err != nil {
				t.Fatalf("srvP2.ReceiveDatagram blocked while srvP1 ring full: %v", err)
			}
			if !bytes.Equal(got, probe[:]) {
				t.Fatalf("srvP2 probe mismatch: got %x, want %x", got, probe[:])
			}
		}

		// Drain the 128 buffered datagrams from srvP1; each must be a valid 4-byte sequence number.
		var prev uint32
		for i := range datagramRingSize {
			got, err := srvP1.ReceiveDatagram(ctx)
			if err != nil {
				t.Fatalf("srvP1.ReceiveDatagram(%d): %v", i, err)
			}
			if len(got) != 4 {
				t.Fatalf("srvP1 datagram %d len = %d, want 4", i, len(got))
			}
			cur := binary.BigEndian.Uint32(got)
			if i > 0 && cur <= prev {
				t.Fatalf("srvP1 datagrams out of order: prev=%d cur=%d", prev, cur)
			}
			prev = cur
		}
	})
}

func TestServeBoundedInFlightAndCleanShutdown(t *testing.T) {
	t.Run("BoundedMaxInFlightAndCancelShutdown", func(t *testing.T) {
		ctx := testCtx(t)
		srv := newTestStack(t, transport.Interop(), Config{}, false)
		mustRegister(t, srv.st, 1)

		const maxInFlight = 2
		const totalPeers = 5
		var active, maxSeen atomic.Int32
		entered := make(chan struct{}, totalPeers)
		release := make(chan struct{})

		serveCtx, cancelServe := context.WithCancel(ctx)
		serveDone := make(chan error, 1)
		go func() {
			serveDone <- Serve(serveCtx, srv.st, ServeOptions{
				MaxInFlight: maxInFlight,
				Admit: func(ctx context.Context, _ Candidate) error {
					cur := active.Add(1)
					for prev := maxSeen.Load(); cur > prev && !maxSeen.CompareAndSwap(prev, cur); prev = maxSeen.Load() {
					}
					defer active.Add(-1)
					entered <- struct{}{}
					select {
					case <-release:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				},
			})
		}()

		dialCtx, cancelDials := context.WithCancel(ctx)
		defer cancelDials()
		clients := make([]*testStack, totalPeers)
		var dialWG sync.WaitGroup
		for i := range totalPeers {
			c := newTestStack(t, transport.Interop(), Config{}, false)
			mustRegister(t, c.st, 1)
			clients[i] = c
			dialWG.Go(func() {
				_, _ = c.st.Dial(dialCtx, srv.addr, srv.st.PeerID())
			})
		}

		// Wait for first 2 handshakes to occupy all MaxInFlight slots, then release them one by one.
		<-entered
		<-entered
		if got := maxSeen.Load(); got > maxInFlight {
			t.Fatalf("in-flight handshakes = %d, exceeded MaxInFlight=%d", got, maxInFlight)
		}
		release <- struct{}{}
		release <- struct{}{}
		<-entered
		<-entered
		if got := maxSeen.Load(); got > maxInFlight {
			t.Fatalf("in-flight handshakes = %d, exceeded MaxInFlight=%d", got, maxInFlight)
		}

		// Cancel Serve while remaining handshakes are blocked inside Admit: must unwind cleanly.
		cancelServe()
		if err := <-serveDone; !errors.Is(err, context.Canceled) {
			t.Fatalf("Serve returned %v, want context.Canceled", err)
		}
		cancelDials()
		dialWG.Wait()
		if got := maxSeen.Load(); got != maxInFlight {
			t.Fatalf("maxSeen = %d, want %d", got, maxInFlight)
		}
	})

	t.Run("StackCloseStopsServeAndDirectionProfileBidiDisabled", func(t *testing.T) {
		ctx := testCtx(t)
		base := runtime.NumGoroutine()

		// Isolated endpoints closed explicitly before checking goroutine baseline.
		dirCfg := transport.Interop().WithProfiles(transport.ProfileDirection)
		k1, _ := identity.GenPrivKey()
		k2, _ := identity.GenPrivKey()
		pc1, err := net.ListenPacket("udp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		pc2, err := net.ListenPacket("udp4", "127.0.0.1:0")
		if err != nil {
			_ = pc1.Close()
			t.Fatal(err)
		}
		ep1, err := transport.NewEndpoint(k1, pc1, dirCfg)
		if err != nil {
			t.Fatal(err)
		}
		ep2, err := transport.NewEndpoint(k2, pc2, dirCfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := ep1.Start(); err != nil {
			t.Fatal(err)
		}
		if err := ep2.Start(); err != nil {
			t.Fatal(err)
		}
		st1, err := NewStack(ep1, Config{PrivKey: k1})
		if err != nil {
			t.Fatal(err)
		}
		st2, err := NewStack(ep2, Config{PrivKey: k2})
		if err != nil {
			t.Fatal(err)
		}
		reg1 := mustRegister(t, st1, 1)
		reg2 := mustRegister(t, st2, 1)

		serveDone := make(chan error, 1)
		go func() { serveDone <- Serve(ctx, st1, ServeOptions{}) }()

		addr1 := pc1.LocalAddr().(*net.UDPAddr).AddrPort()
		if _, err := st2.Dial(ctx, addr1, st1.PeerID()); err != nil {
			t.Fatal(err)
		}
		p1, err := reg1.AcceptPeer(ctx)
		if err != nil {
			t.Fatal(err)
		}
		p2, err := reg2.AcceptPeer(ctx)
		if err != nil {
			t.Fatal(err)
		}

		// Direction profile disables bidi while keeping uni streams working.
		if _, err := p2.OpenStream(ctx); !errors.Is(err, transport.ErrBidiDisabled) {
			t.Fatalf("OpenStream in ProfileDirection = %v, want ErrBidiDisabled", err)
		}
		if _, err := p1.AcceptStream(ctx); !errors.Is(err, transport.ErrBidiDisabled) {
			t.Fatalf("AcceptStream in ProfileDirection = %v, want ErrBidiDisabled", err)
		}
		assertUniEcho(t, ctx, p2, p1, []byte("direction-uni-ok"))

		// Closing st1 stops Serve with ErrStackClosed and unblocks AcceptPeer.
		acceptPeerErr := make(chan error, 1)
		go func() { _, err := reg1.AcceptPeer(ctx); acceptPeerErr <- err }()
		if err := st1.Close(); err != nil {
			t.Fatal(err)
		}
		if err := <-serveDone; !errors.Is(err, ErrStackClosed) {
			t.Fatalf("Serve after Stack.Close = %v, want ErrStackClosed", err)
		}
		if err := <-acceptPeerErr; !errors.Is(err, ErrStackClosed) {
			t.Fatalf("AcceptPeer after Stack.Close = %v, want ErrStackClosed", err)
		}
		_ = st2.Close()
		_ = ep1.Close()
		_ = ep2.Close()
		_ = pc1.Close()
		_ = pc2.Close()

		// Allow runtime/quic-go finalizers to settle without fixed sleeps.
		deadline := time.Now().Add(2 * time.Second)
		for runtime.NumGoroutine() > base+2 && time.Now().Before(deadline) {
			runtime.Gosched()
		}
		if after := runtime.NumGoroutine(); after > base+2 {
			t.Fatalf("goroutine leak after close: baseline=%d after=%d", base, after)
		}
	})
}

func mustClientTLSConfig(t *testing.T, key *identity.PrivKey, _ identity.PeerID) *tls.Config {
	t.Helper()
	certKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	certPub, err := x509.MarshalPKIXPublicKey(certKey.Public())
	if err != nil {
		t.Fatal(err)
	}
	sig := key.Sign(append([]byte("libp2p-tls-handshake:"), certPub...))
	extVal, err := asn1.Marshal(struct {
		PubKey    []byte
		Signature []byte
	}{PubKey: key.Public().Marshal(), Signature: sig})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    now.Add(-time.Hour),
		NotAfter:     now.Add(24 * time.Hour),
		Subject:      pkix.Name{SerialNumber: "1"},
		ExtraExtensions: []pkix.Extension{{
			Id:    asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 53594, 1, 1},
			Value: extVal,
		}},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, certKey.Public(), certKey)
	if err != nil {
		t.Fatal(err)
	}
	return &tls.Config{
		MinVersion:             tls.VersionTLS13,
		InsecureSkipVerify:     true,
		SessionTicketsDisabled: true,
		Certificates:           []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: certKey}},
		NextProtos:             []string{transport.AlpnLibp2p},
	}
}

func waitUntil(t *testing.T, ctx context.Context, pred func() bool) {
	t.Helper()
	for !pred() {
		if ctx.Err() != nil {
			t.Fatalf("condition not met before context done: %v", ctx.Err())
		}
		runtime.Gosched()
	}
}

func TestPerRouteStreamQueueBoundedAndIdleRegPurgesRetired(t *testing.T) {
	ctx := testCtx(t)
	srv := newTestStack(t, transport.Interop(), Config{}, false)
	cli := newTestStack(t, transport.Interop(), Config{}, false)
	srvReg := mustRegister(t, srv.st, 1)
	cliReg := mustRegister(t, cli.st, 1)

	// 1. Connect, disconnect, reconnect while srvReg is idle: retired Peer MUST be purged.
	for range 3 {
		accErr := make(chan error, 1)
		go func() { _, err := srv.st.Accept(ctx, nil); accErr <- err }()
		info, err := cli.st.Dial(ctx, srv.addr, srv.st.PeerID())
		if err != nil {
			t.Fatal(err)
		}
		if err := <-accErr; err != nil {
			t.Fatal(err)
		}
		if !cli.st.Disconnect(srv.st.PeerID(), info.Conn) {
			t.Fatal("disconnect failed")
		}
		waitUntil(t, ctx, func() bool { return len(srv.st.Peers()) == 0 })
	}

	// Final live connection: idle srvReg must deliver ONLY this live peer (not 3 dead ones).
	accErr := make(chan error, 1)
	go func() { _, err := srv.st.Accept(ctx, nil); accErr <- err }()
	if _, err := cli.st.Dial(ctx, srv.addr, srv.st.PeerID()); err != nil {
		t.Fatal(err)
	}
	if err := <-accErr; err != nil {
		t.Fatal(err)
	}
	cliPeer, err := cliReg.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	srvPeer, err := srvReg.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if srvPeer.Context().Err() != nil {
		t.Fatal("srvReg delivered a retired closed Peer instead of the live Peer")
	}

	// 2. Flood more than maxQueuedUniStreams empty header+FIN uni streams while srvPeer is idle.
	// Dispatcher MUST bound the per-route queue rather than growing unboundedly.
	for range maxQueuedUniStreams + 64 {
		s, err := cliPeer.OpenUniStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		_ = s.Close()
	}
	waitUntil(t, ctx, func() bool { return srvPeer.uniQ.droppedCount() > 0 })
}

func TestAdmissionCancelsOnCandidateDisconnectAndDialEnforcesMaxPeers(t *testing.T) {
	ctx := testCtx(t)
	srv := newTestStack(t, transport.Interop(), Config{}, false)
	c1 := newTestStack(t, transport.Interop(), Config{}, false)
	c2 := newTestStack(t, transport.Interop(), Config{}, false)
	mustRegister(t, srv.st, 1)
	mustRegister(t, c1.st, 1)
	mustRegister(t, c2.st, 1)

	// 1. Candidate disconnects while Admit is waiting -> Admit ctx cancels promptly.
	admitEntered := make(chan struct{})
	admitCancelled := make(chan error, 1)
	accDone := make(chan error, 1)
	go func() {
		_, err := srv.st.Accept(ctx, func(aCtx context.Context, _ Candidate) error {
			close(admitEntered)
			<-aCtx.Done()
			admitCancelled <- aCtx.Err()
			return aCtx.Err()
		})
		accDone <- err
	}()
	dialDone := make(chan error, 1)
	go func() {
		_, err := c1.st.Dial(ctx, srv.addr, srv.st.PeerID())
		dialDone <- err
	}()
	<-admitEntered
	_ = c1.ep.Close()
	if err := <-admitCancelled; err == nil {
		t.Fatal("expected Admit context to cancel on candidate disconnect")
	}
	if ctx.Err() != nil {
		t.Fatalf("outer test ctx expired before candidate disconnect cancelled Admit: %v", ctx.Err())
	}
	<-accDone
	<-dialDone

	// 2. Active Serve(MaxPeers: 1) also bounds explicit Stack.Dial for a 2nd distinct peer.
	c3 := newTestStack(t, transport.Interop(), Config{}, false)
	mustRegister(t, c3.st, 1)
	serveCtx, cancelServe := context.WithCancel(ctx)
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- Serve(serveCtx, srv.st, ServeOptions{MaxPeers: 1})
	}()
	if _, err := c2.st.Dial(ctx, srv.addr, srv.st.PeerID()); err != nil {
		t.Fatalf("first peer dial: %v", err)
	}
	waitUntil(t, ctx, func() bool { return len(srv.st.Peers()) == 1 })

	accC3 := make(chan error, 1)
	go func() { _, err := c3.st.Accept(ctx, nil); accC3 <- err }()
	if _, err := srv.st.Dial(ctx, c3.addr, c3.st.PeerID()); err == nil {
		t.Fatal("expected srv.st.Dial to refuse 2nd distinct peer while MaxPeers=1")
	}
	<-accC3
	if got := len(srv.st.Peers()); got != 1 {
		t.Fatalf("srv.st.Peers() = %d, want 1", got)
	}
	cancelServe()
	<-serveDone
}
