package transport

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

// A bidirectional stream goes to libp2p when its first byte is 0x13 and to
// ethp2p otherwise, with nothing consumed either way: each owner reads its own
// header.
func TestBidirectionalClassification(t *testing.T) {
	for _, head := range [][]byte{{0x13, '/'}, {0x13, 'x'}, {0x13}} {
		t.Run(fmt.Sprintf("libp2p-%x", head), func(t *testing.T) {
			ctx := testContext(t)
			pair := newViewPair(t, 32)
			out := rawBi(t, ctx, pair.clientEth, head)
			in, err := pair.serverLib.AcceptStream(ctx)
			if err != nil {
				t.Fatal(err)
			}
			got := make([]byte, len(head))
			if _, err := io.ReadFull(in, got); err != nil || !bytes.Equal(got, head) {
				t.Fatalf("libp2p head = %x, %v", got, err)
			}
			out.CancelRead(0)
		})
	}
	// Any other first byte is ethp2p, even an invalid stream header: the stack
	// reads and validates it.
	for _, head := range [][]byte{{0x01, 0x01, 0xaa}, {0x80, 0x00, 0x01}, {0x14}} {
		t.Run(fmt.Sprintf("ethp2p-%x", head), func(t *testing.T) {
			ctx := testContext(t)
			pair := newViewPair(t, 32)
			out := rawBi(t, ctx, pair.clientEth, head)
			in := nextStream(t, pair.serverEth)
			if _, ok := any(in).(*quic.Stream); !ok {
				t.Fatalf("stream %T is not bidirectional", in)
			}
			got := make([]byte, len(head))
			if _, err := io.ReadFull(in, got); err != nil || !bytes.Equal(got, head) {
				t.Fatalf("ethp2p head = %x, %v", got, err)
			}
			out.CancelRead(0)
		})
	}
}

func TestBidirectionalClassificationFailures(t *testing.T) {
	t.Run("no first byte", func(t *testing.T) {
		ctx := testContext(t)
		config := ConfigWithIncomingUniStreams(32)
		config.classifyTimeout = 50 * time.Millisecond
		pair := newViewPairWithConfig(t, config)
		// quic-go sends nothing for an unwritten stream, but data on a later
		// stream opens every earlier one (RFC 9000, section 2.1).
		empty, err := pair.clientEth.conn.OpenStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		rawBi(t, ctx, pair.clientEth, []byte{0x01, 0x01})
		assertBiReset(t, empty, wire.Timeout.Wire())
	})
	t.Run("FIN before any byte", func(t *testing.T) {
		ctx := testContext(t)
		pair := newViewPair(t, 32)
		out, err := pair.clientEth.conn.OpenStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		_ = out.Close()
		assertBiReset(t, out, wire.BadHeader.Wire())
	})
	t.Run("peer reset", func(t *testing.T) {
		ctx := testContext(t)
		pair := newViewPair(t, 32)
		out, err := pair.clientEth.conn.OpenStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		out.CancelWrite(quic.StreamErrorCode(42))
		assertBiReset(t, out, wire.Unspecified.Wire())
	})
}

// Unidirectional streams reach the queue unread and in stream ID order, even
// when a later stream's bytes arrive first: the stack takes the first one as
// the peer's control stream.
func TestUnidirectionalStreamsInIDOrder(t *testing.T) {
	ctx := testContext(t)
	pair := newViewPair(t, 32)
	first, err := pair.clientEth.conn.OpenUniStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	second, err := pair.clientEth.conn.OpenUniStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := second.Write([]byte{2}); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	for want := byte(1); want <= 2; want++ {
		in := nextUniStream(t, pair.serverEth)
		var b [1]byte
		if _, err := io.ReadFull(in, b[:]); err != nil || b[0] != want {
			t.Fatalf("stream %d first byte = %x, %v", want, b, err)
		}
	}
}

// At most maxStreamsPendingClassify bidirectional streams are classified at
// once; later ones wait in QUIC's accept queue. With four silent streams
// holding every slot, a fifth that already has its first byte cannot overtake
// the first when that one finally gets its byte.
func TestPendingClassifyBound(t *testing.T) {
	ctx := testContext(t)
	pair := newViewPair(t, 32)
	// Writing to a stream opens every lower-numbered one (RFC 9000, section 2.1),
	// so the server sees all of them although only the last carries data yet.
	streams := make([]*quic.Stream, maxStreamsPendingClassify+1)
	for i := range streams {
		var err error
		if streams[i], err = pair.clientEth.conn.OpenStreamSync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	last := len(streams) - 1
	for _, i := range []int{last, 0} {
		if _, err := streams[i].Write([]byte{0x14, byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	waitQueued(t, pair.serverEth.ethp2pBidi, 2)
	for _, want := range []byte{0, byte(last)} {
		in := nextStream(t, pair.serverEth)
		var head [2]byte
		if _, err := io.ReadFull(in, head[:]); err != nil || head[1] != want {
			t.Fatalf("delivered stream %d, want %d (%v)", head[1], want, err)
		}
	}
}

func TestClassifiedStreamsWaitWithoutOverload(t *testing.T) {
	ctx := testContext(t)
	pair := newViewPair(t, 64)
	server := pair.serverEth
	const count = 20
	// Protocol values skip 19: as a first byte it is libp2p's
	// multistream-select prefix, not an ethp2p header.
	protocolAt := func(i int) wire.Protocol {
		p := wire.Protocol(i + 1)
		if p >= 19 {
			p++
		}
		return p
	}
	for i := range count {
		bi, err := pair.clientEth.OpenStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		// A protocol header keeps payload 0x13 from being mistaken for libp2p's
		// multistream-select prefix during bidirectional classification.
		head := wire.AppendHeader(nil, protocolAt(i))
		if _, err := bi.Write(append(head, byte(i))); err != nil {
			t.Fatal(err)
		}
		if err := bi.Close(); err != nil {
			t.Fatal(err)
		}
		// Wait for each queue to retain the stream before opening the next
		// pair, so the reads below exercise transport's queued backpressure.
		waitQueued(t, server.ethp2pBidi, i+1)
		uni, err := pair.clientEth.OpenUniStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		head = wire.AppendHeader(nil, protocolAt(i))
		if _, err := uni.Write(append(head, byte(i))); err != nil {
			t.Fatal(err)
		}
		if err := uni.Close(); err != nil {
			t.Fatal(err)
		}
		waitQueued(t, server.ethp2pUni, i+1)
	}
	checkLibp2pRoundTrip(t, ctx, pair.clientLib, pair.serverLib)
	for i := range count {
		bi := nextStream(t, pair.serverEth)
		sel, err := wire.ReadHeader(bi)
		if err != nil || sel != protocolAt(i) {
			t.Fatalf("bidi protocol = %v, %v; want %v", sel, err, protocolAt(i))
		}
		data, err := io.ReadAll(bi)
		if err != nil || len(data) != 1 || data[0] != byte(i) {
			t.Fatalf("bidi payload = %x, %v", data, err)
		}
		_ = bi.Close()
		uni := nextUniStream(t, pair.serverEth)
		sel, err = wire.ReadHeader(uni)
		if err != nil || sel != protocolAt(i) {
			t.Fatalf("uni protocol = %v, %v; want %v", sel, err, protocolAt(i))
		}
		data, err = io.ReadAll(uni)
		if err != nil || len(data) != 1 || data[0] != byte(i) {
			t.Fatalf("uni payload = %x, %v", data, err)
		}
	}
}

func TestEthp2pViewCloseStopsPendingOperations(t *testing.T) {
	ctx := testContext(t)
	// The first stream takes the one available outbound uni stream credit.
	pair := newViewPair(t, 1)
	if _, err := pair.clientEth.OpenUniStream(ctx); err != nil {
		t.Fatal(err)
	}
	queued := make(chan error, 1)
	go func() { _, err := waitNextUniStream(ctx, pair.clientEth); queued <- err }()
	blocked := make(chan error, 1)
	go func() { _, err := pair.clientEth.OpenUniStream(ctx); blocked <- err }()
	select {
	case err := <-blocked:
		t.Fatalf("stream credit was not exhausted: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	pair.clientEth.Close()
	waitEthViewError(t, queued, wire.Closing, false)
	waitEthViewError(t, blocked, wire.Closing, false)
	checkLibp2pRoundTrip(t, ctx, pair.clientLib, pair.serverLib)
}

// An open waiting for stream credit ends with its own view's closure, for both
// the ethp2p and the libp2p view, and leaves the other view untouched.
func TestViewCloseStopsPendingOpenStream(t *testing.T) {
	config := Interop()
	config.maxIncomingStreams = 1
	t.Run("ethp2p", func(t *testing.T) {
		ctx := testContext(t)
		pair := newViewPairWithConfig(t, config)
		// The first stream takes the server's only bidirectional credit.
		if _, err := pair.clientEth.OpenStream(ctx); err != nil {
			t.Fatal(err)
		}
		blocked := make(chan error, 1)
		go func() { _, err := pair.clientEth.OpenStream(ctx); blocked <- err }()
		pair.clientEth.Close()
		waitEthViewError(t, blocked, wire.Closing, false)
	})
	t.Run("libp2p", func(t *testing.T) {
		ctx := testContext(t)
		pair := newViewPairWithConfig(t, config)
		if _, err := pair.clientLib.OpenStreamSync(ctx); err != nil {
			t.Fatal(err)
		}
		blocked := make(chan error, 1)
		go func() { _, err := pair.clientLib.OpenStreamSync(ctx); blocked <- err }()
		if err := pair.clientLib.CloseWithError(appNoError, "test close"); err != nil {
			t.Fatal(err)
		}
		waitViewError(t, blocked)
		if pair.clientEth.conn.Context().Err() != nil {
			t.Fatal("physical connection closed with the ethp2p view still live")
		}
	})
}

func TestClosedEthp2pViewResetsQueuedAndNewStreams(t *testing.T) {
	ctx := testContext(t)
	pair := newViewPair(t, 32)
	bi := openStream(t, ctx, pair.clientEth, 1)
	uni, err := pair.clientEth.OpenUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := uni.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	waitQueued(t, pair.serverEth.ethp2pBidi, 1)
	waitQueued(t, pair.serverEth.ethp2pUni, 1)
	pair.serverEth.Close()
	select {
	case <-pair.serverEth.Done():
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	assertEthViewCause(t, context.Cause(pair.serverEth.ethp2pCtx), wire.Closing, false)
	var one [1]byte
	_, err = bi.Read(one[:])
	reset, ok := errors.AsType[*quic.StreamError](err)
	if !ok || uint64(reset.ErrorCode) != wire.Closing.Wire() {
		t.Fatalf("bidi reset = %v", err)
	}
	for _, out := range []interface {
		Write([]byte) (int, error)
		SetWriteDeadline(time.Time) error
	}{bi, uni} {
		_ = out.SetWriteDeadline(time.Now().Add(time.Second))
		_, err := out.Write(make([]byte, 1<<20))
		reset, ok := errors.AsType[*quic.StreamError](err)
		if !ok || !reset.Remote || uint64(reset.ErrorCode) != wire.Closing.Wire() {
			t.Fatalf("write reset = %v", err)
		}
	}
	// The libp2p views keep the connection open, so the client's view stays
	// open: only the stack's GOAWAY would tell it about the closure. Its late
	// stream stands for a peer that ignores closure.
	stream, err := pair.clientEth.conn.OpenUniStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Write([]byte{1, 1, 0x42}); err != nil {
		reset, ok := errors.AsType[*quic.StreamError](err)
		if !ok || !reset.Remote || uint64(reset.ErrorCode) != wire.Closing.Wire() {
			t.Fatal(err)
		}
	}
	select {
	case <-stream.Context().Done():
		var reset *quic.StreamError
		if !errors.As(context.Cause(stream.Context()), &reset) || !reset.Remote || uint64(reset.ErrorCode) != wire.Closing.Wire() {
			t.Fatalf("peer stream cause = %v, want remote wire %d", context.Cause(stream.Context()), wire.Closing.Wire())
		}
	case <-time.After(time.Second):
		t.Fatal("peer did not observe unidirectional stream reset")
	}
	checkLibp2pRoundTrip(t, ctx, pair.clientLib, pair.serverLib)
}

// A view that ends because the peer closed the whole connection hands out no
// more streams, though nothing released its queues.
func TestNextStreamAfterPeerClosesConnection(t *testing.T) {
	ctx := testContext(t)
	pair := newViewPair(t, 32)
	_ = openStream(t, ctx, pair.clientEth, 1)
	uni, err := pair.clientEth.OpenUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := uni.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	waitQueued(t, pair.serverEth.ethp2pBidi, 1)
	waitQueued(t, pair.serverEth.ethp2pUni, 1)
	if err := pair.clientEth.conn.CloseWithError(99, "raw close"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-pair.serverEth.Done():
	case <-ctx.Done():
		t.Fatal("peer's connection close did not end the view")
	}
	if s, ok := pair.serverEth.NextStream(); ok {
		t.Fatalf("NextStream returned %T from a closed view", s)
	}
	if s, ok := pair.serverEth.NextUniStream(); ok {
		t.Fatalf("NextUniStream returned %T from a closed view", s)
	}
}

func TestBothViewsClosePhysicalConnection(t *testing.T) {
	ctx := testContext(t)
	clientEndpoint, _, client, _ := newEndpoint(t)
	serverEndpoint, _, server, serverPC := newEndpoint(t)
	clientConn, err := client.Dial(ctx, serverPC.LocalAddr(), server.endpoint.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	serverConn, err := server.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	clientRaw := clientConn.conn
	serverRaw := serverConn.conn
	clientConn.Close()
	serverConn.Close()
	// The physical connection stays open while either libp2p view is held;
	// releasing those too must close it.
	for _, ep := range []struct {
		endpoint *Endpoint
		eth      *Ethp2pTransport
	}{{clientEndpoint, client}, {serverEndpoint, server}} {
		listener := listen(t, ep.endpoint.Libp2p(), ep.eth)
		libConn, err := listener.Accept(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := libConn.CloseWithError(0, ""); err != nil {
			t.Fatal(err)
		}
	}
	for _, raw := range []*quic.Conn{clientRaw, serverRaw} {
		select {
		case <-raw.Context().Done():
		case <-ctx.Done():
			t.Fatal("physical connection remained open")
		}
	}
}

func rawBi(t *testing.T, ctx context.Context, conn *Conn, head []byte) *quic.Stream {
	t.Helper()
	s, err := conn.conn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(head); err != nil {
		t.Fatal(err)
	}
	return s
}

func assertBiReset(t *testing.T, s *quic.Stream, want uint64) {
	t.Helper()
	if err := s.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	_, err := s.Read(make([]byte, 1))
	reset, ok := errors.AsType[*quic.StreamError](err)
	if !ok || !reset.Remote || uint64(reset.ErrorCode) != want {
		t.Fatalf("peer reset = %v, want remote wire %d", err, want)
	}
}
