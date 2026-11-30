package ethp2p

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/transport/transporttest"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

func TestProtocolsSharedByCode(t *testing.T) {
	server := transporttest.NewEndpoint(t)
	s := newTestStack(t, server)
	shared := registerTestProtocol(t, s, 1)
	shared2 := registerTestProtocol(t, s, 2)
	unshared := registerTestProtocol(t, s, 7)
	startTestStack(t, s)
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()

	// A peer whose protocols are disjoint from ours shares nothing: the connection
	// closes and no peer is queued.
	disjoint := transporttest.NewEndpoint(t)
	disjointConn, err := disjoint.Eth.Dial(ctx, server.Endpoint.Addr(), server.Endpoint.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := transporttest.SendHello(ctx, disjointConn, transporttest.Hello{Protocols: []wire.Protocol{9}}); err != nil {
		t.Fatal(err)
	}
	releaseLibp2pConn(t, disjoint)
	releaseLibp2pConn(t, server)
	select {
	case <-disjointConn.Context().Done():
	case <-time.After(testTimeout):
		t.Fatal("unshared connection remained open")
	}
	closed, ok := errors.AsType[*transport.ConnClosedError](context.Cause(disjointConn.Context()))
	if !ok || closed.Code != wire.NoSharedProtocols {
		t.Fatalf("unshared close cause = %v, want %s", context.Cause(disjointConn.Context()), wire.NoSharedProtocols)
	}
	assertNoPeer(t, shared)

	// A peer listing protocols 1 and 2 and others we do not serve shares
	// protocols 1 and 2 only.
	peer := transporttest.NewEndpoint(t)
	raw, err := transporttest.DialHello(ctx, peer, server, transporttest.Hello{Protocols: []wire.Protocol{1, 2, 9}})
	if err != nil {
		t.Fatal(err)
	}
	conn := raw.Conn
	if awaitPeer(t, shared).ID() != peer.Endpoint.PeerID() {
		t.Fatal("wrong identity")
	}
	p2 := awaitPeer(t, shared2)
	assertNoPeer(t, unshared)
	// A protocol not shared with this peer, and a protocol we do not
	// register, are both unsupported.
	for _, sel := range []wire.Protocol{7, 9} {
		stream, err := transporttest.OpenUniStream(ctx, conn, sel)
		if err != nil {
			t.Fatal(err)
		}
		_ = stream.SetWriteDeadline(time.Now().Add(testTimeout))
		_, err = stream.Write(bytes.Repeat([]byte{0xa5}, 1<<20))
		reset, ok := errors.AsType[*quic.StreamError](err)
		if !ok || !reset.Remote || uint64(reset.ErrorCode) != wire.UnsupportedProtocol.Wire() {
			t.Fatalf("%v write = %v, want remote wire %d", sel, err, wire.UnsupportedProtocol.Wire())
		}
	}
	writeProtocolPayload(t, conn, 2, []byte("two"))
	if got, err := io.ReadAll(awaitUniStream(t, p2)); err != nil || string(got) != "two" {
		t.Fatalf("payload = %q, %v", got, err)
	}
}

func TestPeerCloseKeepsOtherProtocol(t *testing.T) {
	a, b := transporttest.NewEndpoint(t), transporttest.NewEndpoint(t)
	left, right := newTestStack(t, a), newTestStack(t, b)
	leftA := registerTestProtocol(t, left, 1)
	leftB := registerTestProtocol(t, left, 2)
	rightA := registerTestProtocol(t, right, 1)
	rightB := registerTestProtocol(t, right, 2)
	startTestStack(t, left)
	startTestStack(t, right)
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	if err := left.Dial(ctx, b.Record(t, 1)); err != nil {
		t.Fatal(err)
	}
	leftPeer := awaitPeer(t, leftA)
	leftPeerB := awaitPeer(t, leftB)
	rightPeerA := awaitPeer(t, rightA)
	rightPeerB := awaitPeer(t, rightB)

	leftPeer.Close(wire.Refused)
	awaitPeerDown(t, leftPeer, wire.Refused)
	assertNoPeer(t, leftA)

	// The other protocol still delivers streams from the same connection.
	out, err := rightPeerB.OpenUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = out.Write([]byte("still here"))
	_ = out.Close()
	got, err := io.ReadAll(awaitUniStream(t, leftPeerB))
	if err != nil || !bytes.Equal(got, []byte("still here")) {
		t.Fatalf("protocol B stream = %q, %v", got, err)
	}

	// The closed handle's streams are reset, not routed.
	closed, err := rightPeerA.OpenStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_ = closed.SetReadDeadline(time.Now().Add(testTimeout))
	_, err = closed.Read(make([]byte, 1))
	reset, ok := errors.AsType[*quic.StreamError](err)
	if !ok || uint64(reset.ErrorCode) != wire.UnsupportedProtocol.Wire() {
		t.Fatalf("closed handle read = %v, want wire %d", err, wire.UnsupportedProtocol.Wire())
	}

	// The remote handle does not end: no stack message announces local closure.
	if err := rightPeerA.Context().Err(); err != nil {
		t.Fatalf("remote handle ended: %v", err)
	}
	assertNoPeer(t, rightA)
}

func TestPeerCloseLastProtocolClosesConnection(t *testing.T) {
	a, b := transporttest.NewEndpoint(t), transporttest.NewEndpoint(t)
	left, right := newTestStack(t, a), newTestStack(t, b)
	leftProt := registerTestProtocol(t, left, 1)
	rightProt := registerTestProtocol(t, right, 1)
	startTestStack(t, left)
	startTestStack(t, right)
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	if err := left.Dial(ctx, b.Record(t, 1)); err != nil {
		t.Fatal(err)
	}
	leftPeer := awaitPeer(t, leftProt)
	rightPeer := awaitPeer(t, rightProt)

	leftPeer.Close(wire.Refused)
	// The local handle ends with its own code.
	awaitPeerDown(t, leftPeer, wire.Refused)
	// With no protocol holding the connection, it closes; the peer learns the reason.
	awaitPeerDown(t, rightPeer, wire.NoSharedProtocols)
	waitFor(t, func() bool { return len(left.Stats().Connections) == 0 })
}
