package transport

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"errors"
	"io"
	"math/big"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

type testNode struct {
	key *identity.PrivKey
	pc  net.PacketConn
	ep  *Endpoint
	lib *Libp2pTransport
	ln  Libp2pListener
}

func newTestNode(t *testing.T, cfg Config, dual bool) *testNode {
	t.Helper()
	key, err := identity.GenPrivKey()
	if err != nil {
		t.Fatal(err)
	}
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ep, err := NewEndpoint(key, pc, cfg)
	if err != nil {
		_ = pc.Close()
		t.Fatal(err)
	}
	n := &testNode{key: key, pc: pc, ep: ep}
	if dual {
		n.lib = ep.EnableLibp2p()
		ln, err := n.lib.Listen()
		if err != nil {
			_ = ep.Close()
			_ = pc.Close()
			t.Fatal(err)
		}
		n.ln = ln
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
	return n
}

// clientTLS builds a client TLS config mimicking stock go-libp2p's
// ConfigForPeer verifier and reports whether VerifyPeerCertificate ran.
func (n *testNode) clientTLS(expect identity.PeerID) (*tls.Config, *atomic.Bool) {
	var called atomic.Bool
	var slot remoteIdentitySlot
	cfg := n.ep.handshaker.connConfig(&slot, expect, []string{AlpnLibp2p}, true)
	orig := cfg.VerifyPeerCertificate
	cfg.VerifyPeerCertificate = func(rawCerts [][]byte, verified [][]*x509.Certificate) error {
		called.Store(true)
		return orig(rawCerts, verified)
	}
	return cfg, &called
}

func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func acceptAsync[T any](ctx context.Context, fn func(context.Context) (T, error)) <-chan struct {
	v   T
	err error
} {
	ch := make(chan struct {
		v   T
		err error
	}, 1)
	go func() {
		v, err := fn(ctx)
		ch <- struct {
			v   T
			err error
		}{v, err}
	}()
	return ch
}

func exchangeUni(t *testing.T, ctx context.Context, sender, receiver *Conn, payload []byte) {
	t.Helper()
	acceptCh := acceptAsync(ctx, receiver.AcceptUniStream)
	s, err := sender.OpenUniStream(ctx)
	if err != nil {
		t.Fatalf("OpenUniStream: %v", err)
	}
	if _, err := s.Write(payload); err != nil {
		t.Fatalf("uni write: %v", err)
	}
	if err := s.Close(); err != nil {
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
		t.Fatalf("uni payload = %q, want %q", got, payload)
	}
}

func exchangeBidi(t *testing.T, ctx context.Context, open func(context.Context) (*quic.Stream, error), accept func(context.Context) (*quic.Stream, error), req, resp []byte) {
	t.Helper()
	acceptCh := acceptAsync(ctx, accept)
	s, err := open(ctx)
	if err != nil {
		t.Fatalf("open bidi: %v", err)
	}
	if _, err := s.Write(req); err != nil {
		t.Fatalf("bidi write req: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("bidi close write: %v", err)
	}
	res := <-acceptCh
	if res.err != nil {
		t.Fatalf("accept bidi: %v", res.err)
	}
	gotReq, err := io.ReadAll(res.v)
	if err != nil {
		t.Fatalf("bidi read req: %v", err)
	}
	if !bytes.Equal(gotReq, req) {
		t.Fatalf("bidi req = %q, want %q", gotReq, req)
	}
	if _, err := res.v.Write(resp); err != nil {
		t.Fatalf("bidi write resp: %v", err)
	}
	if err := res.v.Close(); err != nil {
		t.Fatalf("bidi close resp: %v", err)
	}
	gotResp, err := io.ReadAll(s)
	if err != nil {
		t.Fatalf("bidi read resp: %v", err)
	}
	if !bytes.Equal(gotResp, resp) {
		t.Fatalf("bidi resp = %q, want %q", gotResp, resp)
	}
}

func TestPureDialAcceptAndDatagrams(t *testing.T) {
	ctx := testCtx(t)

	// Verify Config defaults, Shadow, and defensive Profiles copy.
	def := Interop()
	profs := def.Profiles()
	if len(profs) != 2 || profs[0] != ProfilePrefix || profs[1] != ProfileDirection {
		t.Fatalf("default profiles = %v, want [Prefix Direction]", profs)
	}
	profs[0] = ProfileDirection
	if def.Profiles()[0] != ProfilePrefix {
		t.Fatal("Profiles() returned non-defensive slice")
	}
	if sh := Shadow(); sh.quicConfig().DisablePathMTUDiscovery != true {
		t.Fatal("Shadow() must disable PMTUD")
	}

	server := newTestNode(t, Interop(), false)
	client := newTestNode(t, Interop(), false)

	// Wrong expected peer ID must fail TLS handshake.
	wrongKey, err := identity.GenPrivKey()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.ep.Dial(ctx, server.ep.Addr(), wrongKey.Public().PeerID()); err == nil {
		t.Fatal("Dial succeeded with wrong expected peer ID")
	}

	acceptCh := acceptAsync(ctx, server.ep.Accept)
	cliConn, err := client.ep.Dial(ctx, server.ep.Addr(), server.ep.PeerID())
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	srvRes := <-acceptCh
	if srvRes.err != nil {
		t.Fatalf("Accept: %v", srvRes.err)
	}
	srvConn := srvRes.v

	if cliConn.RemotePeer() != server.ep.PeerID() || srvConn.RemotePeer() != client.ep.PeerID() {
		t.Fatal("authenticated remote peer IDs mismatch")
	}
	if !cliConn.Outbound() || srvConn.Outbound() {
		t.Fatalf("Outbound mismatch: cli=%v srv=%v", cliConn.Outbound(), srvConn.Outbound())
	}
	if cliConn.Profile() != ProfilePrefix || srvConn.Profile() != ProfilePrefix {
		t.Fatalf("Profile mismatch: cli=%v srv=%v", cliConn.Profile(), srvConn.Profile())
	}
	if cliConn.dual != nil || srvConn.dual != nil {
		t.Fatal("pure endpoint allocated dualView")
	}
	if cliConn.LocalAddr().String() != srvConn.RemoteAddr().String() || cliConn.RemoteAddr().String() != srvConn.LocalAddr().String() {
		t.Fatal("local/remote addresses mismatch")
	}

	// Idempotent no-op on pure connections.
	cliConn.ReleaseLibp2p()
	srvConn.ReleaseLibp2p()

	// Unidirectional and bidirectional ethp2p streams.
	exchangeUni(t, ctx, cliConn, srvConn, append(wire.AppendHeader(nil, 1), []byte("hello-uni")...))
	exchangeBidi(t, ctx, cliConn.OpenStream, srvConn.AcceptStream,
		append(wire.AppendHeader(nil, 2), []byte("req")...),
		[]byte("resp"),
	)

	// RFC 9221 datagrams up to MaxDatagramSize and oversize rejection.
	maxDG := cliConn.MaxDatagramSize()
	if maxDG <= 0 || maxDG != srvConn.MaxDatagramSize() {
		t.Fatalf("unexpected MaxDatagramSize: cli=%d srv=%d", maxDG, srvConn.MaxDatagramSize())
	}
	dgRecv := acceptAsync(ctx, srvConn.ReceiveDatagram)
	wantDG := bytes.Repeat([]byte{0x42}, maxDG)
	if err := cliConn.SendDatagram(wantDG); err != nil {
		t.Fatalf("SendDatagram(max): %v", err)
	}
	dgRes := <-dgRecv
	if dgRes.err != nil {
		t.Fatalf("ReceiveDatagram: %v", dgRes.err)
	}
	if !bytes.Equal(dgRes.v, wantDG) {
		t.Fatalf("datagram mismatch: len=%d, want %d", len(dgRes.v), len(wantDG))
	}
	if err := cliConn.SendDatagram(make([]byte, 65536)); err == nil {
		t.Fatal("expected DatagramTooLargeError for 64KiB datagram")
	} else if _, ok := errors.AsType[*quic.DatagramTooLargeError](err); !ok {
		t.Fatalf("expected *quic.DatagramTooLargeError, got %T (%v)", err, err)
	}

	// Traffic counters must report non-zero sent and received bytes.
	sent, recv := cliConn.Traffic()
	if sent == 0 || recv == 0 {
		t.Fatalf("expected non-zero Traffic(), got sent=%d recv=%d", sent, recv)
	}

	// CloseWithCode propagates stack code to both local and remote Context().
	if err := cliConn.CloseWithCode(wire.Refused); err != nil {
		t.Fatalf("CloseWithCode: %v", err)
	}
	localCause := context.Cause(cliConn.Context())
	if ce, ok := errors.AsType[*ConnClosedError](localCause); !ok || ce.Code != wire.Refused || ce.Remote || !errors.Is(localCause, ErrConnClosed) {
		t.Fatalf("unexpected local close cause: %#v", localCause)
	}
	select {
	case <-srvConn.Context().Done():
	case <-ctx.Done():
		t.Fatal("server Conn.Context did not cancel after client CloseWithCode")
	}
	remoteCause := context.Cause(srvConn.Context())
	if ce, ok := errors.AsType[*ConnClosedError](remoteCause); !ok || ce.Code != wire.Refused || !ce.Remote || !errors.Is(remoteCause, ErrConnClosed) {
		t.Fatalf("unexpected remote close cause: %#v", remoteCause)
	}
	// Verify ConnError passes through non-stack codes and ConnectionClosed detects QUIC close errors.
	oddErr := &quic.ApplicationError{Remote: true, ErrorCode: 3}
	if ConnError(oddErr) != oddErr {
		t.Fatal("ConnError must not map odd protocol error codes")
	}
	if !ConnectionClosed(oddErr) {
		t.Fatal("ConnectionClosed must detect *quic.ApplicationError")
	}
}

func TestALPNProfileNegotiation(t *testing.T) {
	ctx := testCtx(t)

	t.Run("prefix_plus_prefix", func(t *testing.T) {
		srv := newTestNode(t, Interop().WithProfiles(ProfilePrefix), false)
		cli := newTestNode(t, Interop().WithProfiles(ProfilePrefix), false)
		accCh := acceptAsync(ctx, srv.ep.Accept)
		c, err := cli.ep.Dial(ctx, srv.ep.Addr(), srv.ep.PeerID())
		if err != nil {
			t.Fatal(err)
		}
		s := (<-accCh).v
		if c.Profile() != ProfilePrefix || s.Profile() != ProfilePrefix {
			t.Fatalf("got profiles cli=%v srv=%v, want Prefix", c.Profile(), s.Profile())
		}
		exchangeBidi(t, ctx, c.OpenStream, s.AcceptStream, wire.AppendHeader(nil, 1), []byte("ok"))
	})

	t.Run("dir_plus_dir", func(t *testing.T) {
		srv := newTestNode(t, Interop().WithProfiles(ProfileDirection), true)
		cli := newTestNode(t, Interop().WithProfiles(ProfileDirection), true)
		accCh := acceptAsync(ctx, srv.ep.Accept)
		c, err := cli.ep.Dial(ctx, srv.ep.Addr(), srv.ep.PeerID())
		if err != nil {
			t.Fatal(err)
		}
		s := (<-accCh).v
		if c.Profile() != ProfileDirection || s.Profile() != ProfileDirection {
			t.Fatalf("got profiles cli=%v srv=%v, want Direction", c.Profile(), s.Profile())
		}
		if c.dual.prefix != nil || s.dual.prefix != nil {
			t.Fatal("ProfileDirection must not allocate prefixRouter")
		}
		if _, err := c.OpenStream(ctx); !errors.Is(err, ErrBidiDisabled) {
			t.Fatalf("OpenStream = %v, want ErrBidiDisabled", err)
		}
		if _, err := s.AcceptStream(ctx); !errors.Is(err, ErrBidiDisabled) {
			t.Fatalf("AcceptStream = %v, want ErrBidiDisabled", err)
		}
		exchangeUni(t, ctx, c, s, wire.AppendHeader(nil, 1))

		// Bidi streams route directly to Libp2pConn with zero prefix classifier.
		c.ReleaseLibp2p()
		s.ReleaseLibp2p()
		libCli, err := cli.ln.Accept(ctx)
		if err != nil {
			t.Fatal(err)
		}
		libSrv, err := srv.ln.Accept(ctx)
		if err != nil {
			t.Fatal(err)
		}
		exchangeBidi(t, ctx, libCli.OpenStreamSync, libSrv.AcceptStream, []byte("any-bytes-no-0x13-needed"), []byte("pong"))
	})

	t.Run("mixed_default_plus_dir", func(t *testing.T) {
		srv := newTestNode(t, Interop().WithProfiles(ProfileDirection), true)
		cli := newTestNode(t, Interop(), true) // default [ProfilePrefix, ProfileDirection]
		accCh := acceptAsync(ctx, srv.ep.Accept)
		c, err := cli.ep.Dial(ctx, srv.ep.Addr(), srv.ep.PeerID())
		if err != nil {
			t.Fatal(err)
		}
		s := (<-accCh).v
		if c.Profile() != ProfileDirection || s.Profile() != ProfileDirection {
			t.Fatalf("got profiles cli=%v srv=%v, want Direction", c.Profile(), s.Profile())
		}
		if c.dual.prefix != nil || s.dual.prefix != nil {
			t.Fatal("negotiated ProfileDirection must not allocate prefixRouter")
		}
		if _, err := c.OpenStream(ctx); !errors.Is(err, ErrBidiDisabled) {
			t.Fatalf("OpenStream = %v, want ErrBidiDisabled", err)
		}
	})

	t.Run("incompatible_prefix_only_plus_dir_only", func(t *testing.T) {
		srv := newTestNode(t, Interop().WithProfiles(ProfileDirection), false)
		cli := newTestNode(t, Interop().WithProfiles(ProfilePrefix), false)
		if _, err := cli.ep.Dial(ctx, srv.ep.Addr(), srv.ep.PeerID()); err == nil {
			t.Fatal("expected ALPN negotiation failure between prefix-only and dir-only endpoints")
		}
		if len(srv.ep.ethQ) != 0 {
			t.Fatalf("server ethQ has %d connections after failed ALPN", len(srv.ep.ethQ))
		}
	})
}

func TestPostAdmissionLibp2pRelease(t *testing.T) {
	ctx := testCtx(t)

	t.Run("deny_hides_conn_and_release_shares_physical_conn", func(t *testing.T) {
		srv := newTestNode(t, Interop(), true)
		deniedCli := newTestNode(t, Interop(), true)
		allowedCli := newTestNode(t, Interop(), true)

		// 1. Denied peer connects; server denies before ReleaseLibp2p.
		srvAccCh := acceptAsync(ctx, srv.ep.Accept)
		deniedConn, err := deniedCli.ep.Dial(ctx, srv.ep.Addr(), srv.ep.PeerID())
		if err != nil {
			t.Fatalf("denied dial: %v", err)
		}
		srvDenied := (<-srvAccCh).v
		if srvDenied.RemotePeer() != deniedCli.ep.PeerID() {
			t.Fatal("unexpected remote peer on server")
		}
		if err := srvDenied.CloseWithCode(wire.Refused); err != nil {
			t.Fatal(err)
		}
		// Post-close ReleaseLibp2p must remain a no-op.
		srvDenied.ReleaseLibp2p()

		select {
		case <-deniedConn.Context().Done():
		case <-ctx.Done():
			t.Fatal("denied client did not observe Refused close")
		}
		if ce, ok := errors.AsType[*ConnClosedError](context.Cause(deniedConn.Context())); !ok || ce.Code != wire.Refused || !ce.Remote {
			t.Fatalf("expected remote Refused close, got %v", context.Cause(deniedConn.Context()))
		}

		// 2. Allowed peer connects and is released; MUST be the FIRST conn seen by srv.ln.
		srvAccCh2 := acceptAsync(ctx, srv.ep.Accept)
		allowedConn, err := allowedCli.ep.Dial(ctx, srv.ep.Addr(), srv.ep.PeerID())
		if err != nil {
			t.Fatalf("allowed dial: %v", err)
		}
		srvAllowed := (<-srvAccCh2).v
		srvAllowed.ReleaseLibp2p()
		srvAllowed.ReleaseLibp2p() // idempotent
		allowedConn.ReleaseLibp2p()

		srvLibConn, err := srv.ln.Accept(ctx)
		if err != nil {
			t.Fatalf("srv.ln.Accept: %v", err)
		}
		cliLibConn, err := allowedCli.ln.Accept(ctx)
		if err != nil {
			t.Fatalf("cli.ln.Accept: %v", err)
		}
		// Must be the allowed peer on the exact same physical *quic.Conn (G1).
		if srvLibConn.RemoteAddr().String() != srvAllowed.RemoteAddr().String() {
			t.Fatalf("server libp2p received wrong peer: got %v, want %v", srvLibConn.RemoteAddr(), srvAllowed.RemoteAddr())
		}
		if srvLibConn.(*libp2pConn).conn != srvAllowed.conn {
			t.Fatal("G1 violation: server Libp2pConn does not share physical *quic.Conn")
		}
		if cliLibConn.(*libp2pConn).conn != allowedConn.conn {
			t.Fatal("G1 violation: client Libp2pConn does not share physical *quic.Conn")
		}

		// Exchange both libp2p bidi stream and ethp2p uni stream over the single connection.
		exchangeUni(t, ctx, allowedConn, srvAllowed, wire.AppendHeader(nil, 1))
		exchangeBidi(t, ctx, cliLibConn.OpenStreamSync, srvLibConn.AcceptStream, []byte("\x13/multistream/1.0.0\n"), []byte("\x13/multistream/1.0.0\n"))
	})

	t.Run("outbound_libp2p_dial_waits_for_release_and_observes_deny", func(t *testing.T) {
		srv := newTestNode(t, Interop(), true)
		cli := newTestNode(t, Interop(), true)

		// Case A: local native denies outbound Libp2pTransport.Dial before ReleaseLibp2p.
		cliAccCh := acceptAsync(ctx, cli.ep.Accept)
		srvAccCh := acceptAsync(ctx, srv.ep.Accept)
		tlsCfg, verifyCalled := cli.clientTLS(srv.ep.PeerID())
		dialErrCh := make(chan error, 1)
		go func() {
			_, err := cli.lib.Dial(ctx, srv.ep.Addr(), tlsCfg)
			dialErrCh <- err
		}()
		cliNative := (<-cliAccCh).v
		srvNative := (<-srvAccCh).v
		if !cliNative.Outbound() {
			t.Fatal("Libp2pTransport.Dial conn must have Outbound() == true")
		}
		if !verifyCalled.Load() {
			t.Fatal("original tlsConf.VerifyPeerCertificate was not invoked")
		}
		if err := cliNative.CloseWithCode(wire.Refused); err != nil {
			t.Fatal(err)
		}
		_ = srvNative.CloseWithCode(wire.Refused)
		if err := <-dialErrCh; !errors.Is(err, ErrConnClosed) {
			t.Fatalf("expected ErrConnClosed on denied Libp2pTransport.Dial, got %v", err)
		}

		// Case B: native holds connection, then releases -> Libp2pTransport.Dial succeeds on same *quic.Conn.
		cliAccCh2 := acceptAsync(ctx, cli.ep.Accept)
		srvAccCh2 := acceptAsync(ctx, srv.ep.Accept)
		tlsCfg2, _ := cli.clientTLS(srv.ep.PeerID())
		dialResCh := make(chan struct {
			c   Libp2pConn
			err error
		}, 1)
		go func() {
			c, err := cli.lib.Dial(ctx, srv.ep.Addr(), tlsCfg2)
			dialResCh <- struct {
				c   Libp2pConn
				err error
			}{c, err}
		}()
		cliNative2 := (<-cliAccCh2).v
		srvNative2 := (<-srvAccCh2).v
		// Dial must still be waiting until ReleaseLibp2p is called.
		select {
		case res := <-dialResCh:
			t.Fatalf("Libp2pTransport.Dial returned before ReleaseLibp2p: %v, %v", res.c, res.err)
		default:
		}
		cliNative2.ReleaseLibp2p()
		srvNative2.ReleaseLibp2p()

		dialRes := <-dialResCh
		if dialRes.err != nil {
			t.Fatalf("Libp2pTransport.Dial after release: %v", dialRes.err)
		}
		srvLib2, err := srv.ln.Accept(ctx)
		if err != nil {
			t.Fatalf("srv.ln.Accept: %v", err)
		}
		if dialRes.c.(*libp2pConn).conn != cliNative2.conn {
			t.Fatal("G1 violation: outbound Libp2pTransport.Dial does not share physical *quic.Conn")
		}
		exchangeBidi(t, ctx, dialRes.c.OpenStreamSync, srvLib2.AcceptStream, []byte("\x13/multistream/1.0.0\n"), []byte("\x13ok"))
		exchangeUni(t, ctx, cliNative2, srvNative2, wire.AppendHeader(nil, 1))

		// Case C: caller cancels Libp2pTransport.Dial ctx while waiting on libReady.
		cliAccCh3 := acceptAsync(ctx, cli.ep.Accept)
		srvAccCh3 := acceptAsync(ctx, srv.ep.Accept)
		dialCtx3, cancelDial3 := context.WithCancel(ctx)
		tlsCfg3, _ := cli.clientTLS(srv.ep.PeerID())
		dialErrCh3 := make(chan error, 1)
		go func() {
			_, err := cli.lib.Dial(dialCtx3, srv.ep.Addr(), tlsCfg3)
			dialErrCh3 <- err
		}()
		cliNative3 := (<-cliAccCh3).v
		srvNative3 := (<-srvAccCh3).v
		cancelDial3()
		if err := <-dialErrCh3; !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled on canceled Libp2pTransport.Dial, got %v", err)
		}
		// Late ReleaseLibp2p after caller cancel must be a safe no-op and not break native ethp2p.
		cliNative3.ReleaseLibp2p()
		srvNative3.ReleaseLibp2p()
		exchangeUni(t, ctx, cliNative3, srvNative3, wire.AppendHeader(nil, 1))
	})
}

func TestCapacityDeclineToPlainLibp2p(t *testing.T) {
	ctx := testCtx(t)

	srv := newTestNode(t, Interop(), true)
	cli := newTestNode(t, Interop(), true)

	// 1. Server at native capacity -> inbound Libp2pTransport.Dial negotiates plain AlpnLibp2p.
	srv.ep.SetNativeAtCapacity(true)
	tlsCfg, _ := cli.clientTLS(srv.ep.PeerID())
	srvLibCh := acceptAsync(ctx, srv.ln.Accept)
	cliLib, err := cli.lib.Dial(ctx, srv.ep.Addr(), tlsCfg)
	if err != nil {
		t.Fatalf("Libp2pTransport.Dial to at-capacity server: %v", err)
	}
	srvLibRes := <-srvLibCh
	if srvLibRes.err != nil {
		t.Fatalf("srv.ln.Accept: %v", srvLibRes.err)
	}
	if alpn := cliLib.ConnectionState().TLS.NegotiatedProtocol; alpn != AlpnLibp2p {
		t.Fatalf("negotiated ALPN = %q, want %q", alpn, AlpnLibp2p)
	}
	if _, ok := cliLib.(*quic.Conn); !ok {
		t.Fatalf("expected raw *quic.Conn on plain AlpnLibp2p, got %T", cliLib)
	}
	if len(srv.ep.ethQ) != 0 || len(cli.ep.ethQ) != 0 {
		t.Fatalf("native accept queues must stay empty: srv=%d cli=%d", len(srv.ep.ethQ), len(cli.ep.ethQ))
	}
	exchangeBidi(t, ctx, cliLib.OpenStreamSync, srvLibRes.v.AcceptStream, []byte("\x13/multistream/1.0.0\n"), []byte("\x13ok"))

	// 2. Native Endpoint.Dial to at-capacity server negotiates AlpnLibp2p, offers to client libp2p, returns ErrDialLegacyPeer.
	srvLibCh2 := acceptAsync(ctx, srv.ln.Accept)
	cliLibCh2 := acceptAsync(ctx, cli.ln.Accept)
	if _, err := cli.ep.Dial(ctx, srv.ep.Addr(), srv.ep.PeerID()); !errors.Is(err, ErrDialLegacyPeer) {
		t.Fatalf("Endpoint.Dial to at-capacity dual server = %v, want ErrDialLegacyPeer", err)
	}
	if res := <-srvLibCh2; res.err != nil {
		t.Fatalf("srv.ln.Accept legacy fallback: %v", res.err)
	}
	if res := <-cliLibCh2; res.err != nil {
		t.Fatalf("cli.ln.Accept legacy fallback: %v", res.err)
	}
	if len(srv.ep.ethQ) != 0 || len(cli.ep.ethQ) != 0 {
		t.Fatal("native accept queues must remain empty during capacity decline")
	}

	// 3. Local client at capacity dialing normal server -> outbound Libp2pTransport.Dial offers [AlpnLibp2p] only.
	srv.ep.SetNativeAtCapacity(false)
	cli.ep.SetNativeAtCapacity(true)
	tlsCfg3, _ := cli.clientTLS(srv.ep.PeerID())
	srvLibCh3 := acceptAsync(ctx, srv.ln.Accept)
	cliLib3, err := cli.lib.Dial(ctx, srv.ep.Addr(), tlsCfg3)
	if err != nil {
		t.Fatalf("outbound Libp2pTransport.Dial while local at capacity: %v", err)
	}
	if res := <-srvLibCh3; res.err != nil {
		t.Fatalf("srv.ln.Accept: %v", res.err)
	}
	if alpn := cliLib3.ConnectionState().TLS.NegotiatedProtocol; alpn != AlpnLibp2p {
		t.Fatalf("negotiated ALPN = %q, want %q", alpn, AlpnLibp2p)
	}
	if len(srv.ep.ethQ) != 0 || len(cli.ep.ethQ) != 0 {
		t.Fatal("native accept queues must stay untouched when dialer is at capacity")
	}

	// 4. Clearing capacity restores dual ethp2p ALPN negotiation.
	cli.ep.SetNativeAtCapacity(false)
	srvAccCh := acceptAsync(ctx, srv.ep.Accept)
	ethConn, err := cli.ep.Dial(ctx, srv.ep.Addr(), srv.ep.PeerID())
	if err != nil {
		t.Fatalf("Dial after capacity cleared: %v", err)
	}
	srvEth := (<-srvAccCh).v
	if ethConn.Profile() != ProfilePrefix || srvEth.Profile() != ProfilePrefix {
		t.Fatal("expected dual ethp2p profile after capacity cleared")
	}
}

func TestAsymmetricClose(t *testing.T) {
	ctx := testCtx(t)

	for _, tc := range []struct {
		name    string
		profile Profile
	}{
		{"prefix", ProfilePrefix},
		{"direction", ProfileDirection},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Interop().WithProfiles(tc.profile)
			srv := newTestNode(t, cfg, true)
			cli := newTestNode(t, cfg, true)

			srvAccCh := acceptAsync(ctx, srv.ep.Accept)
			cliEth, err := cli.ep.Dial(ctx, srv.ep.Addr(), srv.ep.PeerID())
			if err != nil {
				t.Fatal(err)
			}
			srvEth := (<-srvAccCh).v
			cliEth.ReleaseLibp2p()
			srvEth.ReleaseLibp2p()

			cliLib, err := cli.ln.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}
			srvLib, err := srv.ln.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}

			// Open a long-lived ethp2p uni stream before libp2p trims its view.
			uniAccCh := acceptAsync(ctx, srvEth.AcceptUniStream)
			uniSend, err := cliEth.OpenUniStream(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := uniSend.Write([]byte("before-trim|")); err != nil {
				t.Fatal(err)
			}
			uniRecv := (<-uniAccCh).v

			// Libp2p closes its view (trim) -> MUST NOT close physical QUIC or disrupt ethp2p.
			if err := cliLib.CloseWithError(0, "trim"); err != nil {
				t.Fatal(err)
			}
			if !errors.Is(context.Cause(cliLib.Context()), ErrConnClosed) {
				t.Fatalf("cliLib.Context cause = %v, want ErrConnClosed", context.Cause(cliLib.Context()))
			}
			if _, err := cliLib.OpenStreamSync(ctx); !errors.Is(err, ErrConnClosed) {
				t.Fatalf("cliLib.OpenStreamSync after close = %v, want ErrConnClosed", err)
			}
			if cliEth.Context().Err() != nil || srvEth.Context().Err() != nil {
				t.Fatal("G2 violation: libp2p trim closed native ethp2p connection")
			}

			// Existing ethp2p stream continues cleanly + new ethp2p stream succeeds.
			if _, err := uniSend.Write([]byte("after-trim")); err != nil {
				t.Fatalf("ethp2p write after libp2p trim: %v", err)
			}
			if err := uniSend.Close(); err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(uniRecv)
			if err != nil {
				t.Fatalf("ethp2p read after libp2p trim: %v", err)
			}
			if string(got) != "before-trim|after-trim" {
				t.Fatalf("got %q, want %q", got, "before-trim|after-trim")
			}
			exchangeUni(t, ctx, srvEth, cliEth, []byte("reverse-after-trim"))

			// Libp2pListener is single-use, and Close detaches libp2p without stopping ethp2p.
			if _, err := cli.lib.Listen(); err == nil {
				t.Fatal("second Libp2pTransport.Listen must fail")
			}
			if err := cli.ln.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := cli.ln.Accept(ctx); !errors.Is(err, ErrClosed) {
				t.Fatalf("Accept on closed Libp2pListener = %v, want ErrClosed", err)
			}
			exchangeUni(t, ctx, cliEth, srvEth, []byte("after-listener-close"))

			// Closing native ethp2p terminates physical QUIC and remote libp2p view.
			if err := cliEth.CloseWithCode(wire.Closing); err != nil {
				t.Fatal(err)
			}
			select {
			case <-srvEth.Context().Done():
			case <-ctx.Done():
				t.Fatal("srvEth did not observe native close")
			}
			select {
			case <-srvLib.Context().Done():
			case <-ctx.Done():
				t.Fatal("srvLib did not observe native close")
			}
		})
	}
}

func TestPrefixStreamClassification(t *testing.T) {
	ctx := testCtx(t)
	cfg := Interop().WithProfiles(ProfilePrefix).WithClassifyTimeout(120 * time.Millisecond)

	srv := newTestNode(t, cfg, true)
	cli := newTestNode(t, cfg, true)

	srvAccCh := acceptAsync(ctx, srv.ep.Accept)
	cliEth, err := cli.ep.Dial(ctx, srv.ep.Addr(), srv.ep.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	srvEth := (<-srvAccCh).v
	cliEth.ReleaseLibp2p()
	srvEth.ReleaseLibp2p()
	cliLib, err := cli.ln.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	srvLib, err := srv.ln.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// 1. 0x13 prefix routes to Libp2pConn with header left unread.
	ms := []byte("\x13/multistream/1.0.0\n")
	exchangeBidi(t, ctx, cliLib.OpenStreamSync, srvLib.AcceptStream, ms, ms)

	// 2. Single-byte and multi-byte ethp2p protocol headers route to Conn with header unread.
	for _, proto := range []wire.Protocol{1, 300} {
		payload := append(wire.AppendHeader(nil, proto), []byte("eth-data")...)
		exchangeBidi(t, ctx, cliEth.OpenStream, srvEth.AcceptStream, payload, []byte("ack"))
	}

	// 3. Invalid non-minimal uvarint header is reset with wire.BadHeader.
	badStream, err := cliEth.OpenStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := badStream.Write([]byte{0x80, 0x00}); err != nil {
		t.Fatal(err)
	}
	var buf [1]byte
	_, err = badStream.Read(buf[:])
	if se, ok := errors.AsType[*quic.StreamError](err); !ok || !se.Remote || se.ErrorCode != quicCode(wire.BadHeader) {
		t.Fatalf("bad header reset = %v, want remote wire.BadHeader", err)
	}

	// 4. Slow/incomplete bidi stream (continuation byte 0x81 without completion)
	// hits ClassifyTimeout and is reset with wire.Timeout.
	slowStream, err := cliEth.OpenStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := slowStream.Write([]byte{0x81}); err != nil {
		t.Fatal(err)
	}
	if err := slowStream.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	_, err = slowStream.Read(buf[:])
	if se, ok := errors.AsType[*quic.StreamError](err); !ok || !se.Remote || se.ErrorCode != quicCode(wire.Timeout) {
		t.Fatalf("slow stream reset = %v, want remote wire.Timeout", err)
	}
}

func TestShutdownJoinsAllGoroutines(t *testing.T) {
	runtime.GC()
	baseline := runtime.NumGoroutine()

	ctx := testCtx(t)
	newManual := func(cfg Config) (*Endpoint, *Libp2pTransport, Libp2pListener, net.PacketConn) {
		key, err := identity.GenPrivKey()
		if err != nil {
			t.Fatal(err)
		}
		pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ep, err := NewEndpoint(key, pc, cfg)
		if err != nil {
			t.Fatal(err)
		}
		lib := ep.EnableLibp2p()
		ln, err := lib.Listen()
		if err != nil {
			t.Fatal(err)
		}
		if err := ep.Start(); err != nil {
			t.Fatal(err)
		}
		return ep, lib, ln, pc
	}

	srvEP, _, srvLN, srvPC := newManual(Interop().WithProfiles(ProfilePrefix))
	cliEP, cliLib, cliLN, cliPC := newManual(Interop().WithProfiles(ProfilePrefix))

	// Establish one active dual connection with a silent stream mid-classification.
	srvAccCh := acceptAsync(ctx, srvEP.Accept)
	cliConn, err := cliEP.Dial(ctx, srvEP.Addr(), srvEP.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	srvConn := (<-srvAccCh).v
	cliConn.ReleaseLibp2p()
	srvConn.ReleaseLibp2p()
	if _, err := srvLN.Accept(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := cliLN.Accept(ctx); err != nil {
		t.Fatal(err)
	}
	partial, err := cliConn.OpenStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := partial.Write([]byte{0x81}); err != nil {
		t.Fatal(err)
	}

	// Start blocked Accept loops and a blocked outbound Libp2pTransport.Dial waiting on libReady.
	var bg sync.WaitGroup
	bg.Go(func() { _, _ = srvEP.Accept(ctx) })
	bg.Go(func() { _, _ = srvLN.Accept(ctx) })
	bg.Go(func() { _, _ = cliLN.Accept(ctx) })
	bg.Go(func() {
		var slot remoteIdentitySlot
		tlsCfg := cliEP.handshaker.connConfig(&slot, srvEP.PeerID(), []string{AlpnLibp2p}, true)
		_, _ = cliLib.Dial(ctx, srvEP.Addr(), tlsCfg)
	})

	// Wait until the second dial actually hits cliEP.ethQ (ensuring Dial is parked on libReady).
	secondConn, err := cliEP.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_ = secondConn

	// Shut down both endpoints (calling Close twice to verify idempotency) and close sockets.
	if err := cliEP.Close(); err != nil {
		t.Fatalf("cliEP.Close: %v", err)
	}
	if err := cliEP.Close(); err != nil {
		t.Fatalf("cliEP.Close second call: %v", err)
	}
	if err := srvEP.Close(); err != nil {
		t.Fatalf("srvEP.Close: %v", err)
	}
	// Live Conn contexts MUST already be closed synchronously on Endpoint.Close return.
	select {
	case <-cliConn.Context().Done():
	default:
		t.Fatal("cliConn.Context().Done() not closed when cliEP.Close returned")
	}
	select {
	case <-srvConn.Context().Done():
	default:
		t.Fatal("srvConn.Context().Done() not closed when srvEP.Close returned")
	}
	_ = cliPC.Close()
	_ = srvPC.Close()

	// All blocked waiters must exit cleanly.
	bg.Wait()

	// Verify Endpoint operations after Close return ErrClosed.
	if err := srvEP.Start(); !errors.Is(err, errAlreadyStarted) && !errors.Is(err, ErrClosed) {
		t.Fatalf("Start after Close = %v", err)
	}
	if _, err := srvEP.Accept(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("Accept after Close = %v, want ErrClosed", err)
	}
	if _, err := cliEP.Dial(ctx, srvEP.Addr(), ""); !errors.Is(err, ErrClosed) {
		t.Fatalf("Dial after Close = %v, want ErrClosed", err)
	}

	// Goroutine count must return to baseline (no time.Sleep: yield with runtime.Gosched).
	deadline := time.Now().Add(3 * time.Second)
	for runtime.NumGoroutine() > baseline && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	if got := runtime.NumGoroutine(); got > baseline {
		t.Fatalf("goroutine leak: got %d, baseline %d", got, baseline)
	}
}

func TestDirectionTrimDrainsRemoteBidiStreams(t *testing.T) {
	ctx := testCtx(t)
	srv := newTestNode(t, Interop().WithProfiles(ProfileDirection), true)
	cli := newTestNode(t, Interop().WithProfiles(ProfileDirection), true)

	srvAccCh := acceptAsync(ctx, srv.ep.Accept)
	cliEth, err := cli.ep.Dial(ctx, srv.ep.Addr(), srv.ep.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	srvEth := (<-srvAccCh).v
	cliEth.ReleaseLibp2p()
	srvEth.ReleaseLibp2p()
	srvLib, err := srv.ln.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cliLib, err := cli.ln.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// Trim the server's libp2p view while the client still holds its libp2p view.
	if err := srvLib.CloseWithError(0, "trimmed"); err != nil {
		t.Fatal(err)
	}

	// Client opens several bidi streams and writes data; server's drainer must reset them
	// so native uni streams continue unimpeded.
	for range 8 {
		st, err := cliLib.OpenStreamSync(ctx)
		if err != nil {
			t.Fatalf("client open bidi after server trim: %v", err)
		}
		_, _ = st.Write([]byte("flood"))
		_ = st.Close()
		var b [1]byte
		_, err = st.Read(b[:])
		if se, ok := errors.AsType[*quic.StreamError](err); !ok || !se.Remote {
			t.Fatalf("expected remote reset on drained bidi stream, got %v", err)
		}
	}

	// Native uni stream still delivers cleanly.
	send, err := cliEth.OpenUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	recvCh := acceptAsync(ctx, srvEth.AcceptUniStream)
	if _, err := send.Write([]byte("native-ok")); err != nil {
		t.Fatal(err)
	}
	if err := send.Close(); err != nil {
		t.Fatal(err)
	}
	recv := (<-recvCh).v
	got, err := io.ReadAll(recv)
	if err != nil || string(got) != "native-ok" {
		t.Fatalf("native uni after trim = %q, %v", got, err)
	}
}

func TestPlainLibp2pEd25519PeerAccepted(t *testing.T) {
	ctx := testCtx(t)
	srv := newTestNode(t, Interop().WithProfiles(ProfilePrefix), true)

	// Build a stock Ed25519 libp2p-style TLS certificate offering plain AlpnLibp2p.
	edPub, edPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	certKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	certPubDER, err := x509.MarshalPKIXPublicKey(certKey.Public())
	if err != nil {
		t.Fatal(err)
	}
	protoPub := append(bytes.Clone(ed25519ProtoPrefix), edPub...)
	sig := ed25519.Sign(edPriv, append([]byte(certLibp2pPubkeyDst), certPubDER...))
	extVal, err := asn1.Marshal(signedKey{PubKey: protoPub, Signature: sig})
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:    big.NewInt(1),
		NotBefore:       time.Now().Add(-time.Hour),
		NotAfter:        time.Now().Add(time.Hour),
		ExtraExtensions: []pkix.Extension{{Id: certLibp2pPubkeyExt, Value: extVal}},
	}
	certDER, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, certKey.Public(), certKey)
	if err != nil {
		t.Fatal(err)
	}
	cliPC, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer cliPC.Close()
	cliTr := &quic.Transport{Conn: cliPC}
	defer cliTr.Close()

	tlsCfg := &tls.Config{
		MinVersion:             tls.VersionTLS13,
		InsecureSkipVerify:     true,
		SessionTicketsDisabled: true,
		Certificates:           []tls.Certificate{{Certificate: [][]byte{certDER}, PrivateKey: certKey}},
		NextProtos:             []string{AlpnLibp2p},
	}
	raw, err := cliTr.Dial(ctx, srv.ep.Addr(), tlsCfg, Interop().quicConfig())
	if err != nil {
		t.Fatalf("Ed25519 plain libp2p dial failed: %v", err)
	}
	defer raw.CloseWithError(0, "done")
	if alpn := raw.ConnectionState().TLS.NegotiatedProtocol; alpn != AlpnLibp2p {
		t.Fatalf("alpn = %q, want %q", alpn, AlpnLibp2p)
	}
	srvLib, err := srv.ln.Accept(ctx)
	if err != nil {
		t.Fatalf("srv.ln.Accept Ed25519 peer: %v", err)
	}
	defer srvLib.CloseWithError(0, "done")
}
