package transport

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

// A bidirectional stream goes to libp2p when its first byte is 0x13 and to
// ethp2p when it carries a valid ethp2p stream header, with nothing consumed
// either way: each owner reads its own header.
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
	for _, tc := range []struct {
		name  string
		proto wire.Protocol
		body  []byte
	}{
		{name: "proto-1", proto: 1, body: []byte{0x01, 0xaa}},
		{name: "proto-20", proto: 20},
		{name: "proto-300-multibyte", proto: 300, body: []byte{0xde, 0xad}},
	} {
		t.Run("ethp2p-"+tc.name, func(t *testing.T) {
			ctx := testContext(t)
			pair := newViewPair(t, 32)
			head := append(wire.AppendHeader(nil, tc.proto), tc.body...)
			out := rawBi(t, ctx, pair.clientEth, head)
			in := nextStream(t, pair.serverEth)
			gotProto, err := wire.ReadHeader(in)
			if err != nil || gotProto != tc.proto {
				t.Fatalf("ethp2p proto = %v, %v; want %v", gotProto, err, tc.proto)
			}
			if len(tc.body) > 0 {
				gotBody := make([]byte, len(tc.body))
				if _, err := io.ReadFull(in, gotBody); err != nil || !bytes.Equal(gotBody, tc.body) {
					t.Fatalf("ethp2p body = %x, %v; want %x", gotBody, err, tc.body)
				}
			}
			out.CancelRead(0)
		})
	}
}

func TestBidirectionalClassificationFailures(t *testing.T) {
	t.Run("no first byte", func(t *testing.T) {
		ctx := testContext(t)
		config := ConfigWithIncomingUniStreams(32).WithClassifyTimeout(50 * time.Millisecond)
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
	t.Run("non-minimal uvarint", func(t *testing.T) {
		ctx := testContext(t)
		pair := newViewPair(t, 32)
		out := rawBi(t, ctx, pair.clientEth, []byte{0x81, 0x00})
		assertBiReset(t, out, wire.BadHeader.Wire())
	})
	t.Run("truncated varint with FIN", func(t *testing.T) {
		ctx := testContext(t)
		pair := newViewPair(t, 32)
		out := rawBi(t, ctx, pair.clientEth, []byte{0x80})
		_ = out.Close()
		assertBiReset(t, out, wire.BadHeader.Wire())
	})
	t.Run("slowloris incomplete varint", func(t *testing.T) {
		ctx := testContext(t)
		const classifyTimeout = 100 * time.Millisecond
		config := ConfigWithIncomingUniStreams(32).WithClassifyTimeout(classifyTimeout)
		pair := newViewPairWithConfig(t, config)
		start := time.Now()
		out := rawBi(t, ctx, pair.clientEth, []byte{0x80})
		// A second continuation byte sent mid-window must not extend the
		// single header classification deadline.
		time.Sleep(50 * time.Millisecond)
		_, _ = out.Write([]byte{0x80})
		assertBiReset(t, out, wire.Timeout.Wire())
		if elapsed := time.Since(start); elapsed >= 2*classifyTimeout {
			t.Fatalf("slowloris reset took %s, want < %s (single classifyTimeout)", elapsed, 2*classifyTimeout)
		}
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
	t.Run("peer reset mid-header", func(t *testing.T) {
		ctx := testContext(t)
		pair := newViewPair(t, 32)
		out := rawBi(t, ctx, pair.clientEth, []byte{0x80})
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
// once; later ones wait in QUIC's accept queue. With four stalled multi-byte
// headers holding every slot, PendingBidiReads() == 4 and a fifth complete
// stream cannot overtake until a slot clears.
func TestPendingClassifyBound(t *testing.T) {
	ctx := testContext(t)
	pair := newViewPair(t, 32)
	streams := make([]*quic.Stream, maxStreamsPendingClassify+1)
	for i := range streams {
		var err error
		if streams[i], err = pair.clientEth.conn.OpenStreamSync(ctx); err != nil {
			t.Fatal(err)
		}
	}
	// Saturate all 4 classification slots with incomplete multi-byte headers.
	for i := range maxStreamsPendingClassify {
		if _, err := streams[i].Write([]byte{0x80}); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.After(2 * time.Second)
	for pair.serverEth.PendingBidiReads() != maxStreamsPendingClassify {
		select {
		case <-deadline:
			t.Fatalf("PendingBidiReads = %d, want %d", pair.serverEth.PendingBidiReads(), maxStreamsPendingClassify)
		default:
			time.Sleep(time.Millisecond)
		}
	}
	// Open a 5th stream with a complete header; it must wait behind the 4 slots.
	last := len(streams) - 1
	if _, err := streams[last].Write([]byte{0x14, byte(last)}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)
	if got := pair.serverEth.PendingBidiReads(); got != maxStreamsPendingClassify {
		t.Fatalf("PendingBidiReads with 5th stream = %d, want %d", got, maxStreamsPendingClassify)
	}
	if got := pair.serverEth.dual.ethp2pBidi.Len(); got != 0 {
		t.Fatalf("5th stream bypassed saturated classifier (%d queued)", got)
	}

	// Complete all 4 stalled headers (encoding protocol 128 + stream index byte).
	for i := range maxStreamsPendingClassify {
		if _, err := streams[i].Write([]byte{0x01, byte(i)}); err != nil {
			t.Fatal(err)
		}
	}
	waitQueued(t, pair.serverEth.dual.ethp2pBidi, len(streams))
	seen := make([]bool, len(streams))
	for range streams {
		in := nextStream(t, pair.serverEth)
		sel, err := wire.ReadHeader(in)
		if err != nil {
			t.Fatal(err)
		}
		var tag [1]byte
		if _, err := io.ReadFull(in, tag[:]); err != nil {
			t.Fatal(err)
		}
		if sel != 128 && sel != 20 {
			t.Fatalf("unexpected protocol %d", sel)
		}
		seen[tag[0]] = true
	}
	if slices.Contains(seen, false) {
		t.Fatalf("missing classified stream in %v", seen)
	}
	if got := pair.serverEth.PendingBidiReads(); got != 0 {
		t.Fatalf("PendingBidiReads after drain = %d, want 0", got)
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
		waitQueued(t, server.dual.ethp2pBidi, i+1)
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
	go func() { _, err := pair.clientEth.AcceptUniStream(ctx); queued <- err }()
	blocked := make(chan error, 1)
	go func() { _, err := pair.clientEth.OpenUniStream(ctx); blocked <- err }()
	select {
	case err := <-blocked:
		t.Fatalf("stream credit was not exhausted: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	pair.clientEth.CloseWithCode(wire.Duplicate)
	waitEthViewError(t, queued, wire.Duplicate, false)
	waitEthViewError(t, blocked, wire.Duplicate, false)

	// Asymmetric fate-sharing: closing ethp2p ends both local and peer libp2p
	// views and closes the peer's ethp2p view with Remote: true.
	for _, viewCtx := range []context.Context{pair.clientLib.Context(), pair.serverLib.Context(), pair.serverEth.Context()} {
		select {
		case <-viewCtx.Done():
		case <-ctx.Done():
			t.Fatal("sibling/peer view did not close after ethp2p close")
		}
	}
	assertEthViewCause(t, context.Cause(pair.serverEth.Context()), wire.Duplicate, true)
}

// An open waiting for stream credit ends with its own view's closure, for both
// the ethp2p and the libp2p view; closing libp2p leaves ethp2p untouched.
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
		select {
		case <-pair.clientLib.Context().Done():
		case <-ctx.Done():
			t.Fatal("libp2p view remained open after ethp2p close")
		}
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
		checkEthp2pUniRoundTrip(t, ctx, pair.clientEth, pair.serverEth)
	})
}

// A view that ends because the peer closed the whole connection hands out no
// more streams, though nothing released its queues.
func TestAcceptStreamAfterPeerClosesConnection(t *testing.T) {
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
	waitQueued(t, pair.serverEth.dual.ethp2pBidi, 1)
	if err := pair.clientEth.conn.CloseWithError(99, "raw close"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-pair.serverEth.Context().Done():
	case <-ctx.Done():
		t.Fatal("peer's connection close did not end the view")
	}
	if s, err := pair.serverEth.AcceptStream(ctx); err == nil {
		t.Fatalf("AcceptStream returned %T from a closed view", s)
	}
	if s, err := pair.serverEth.AcceptUniStream(ctx); err == nil {
		t.Fatalf("AcceptUniStream returned %T from a closed view", s)
	}
}

// Asymmetric fate-sharing: closing libp2p leaves the physical QUIC connection
// and ethp2p streams alive, while closing ethp2p ends the physical connection
// and all sibling views with its stack code.
func TestAsymmetricFateSharing(t *testing.T) {
	ctx := testContext(t)
	pair := newViewPair(t, 32)

	// Closing libp2p leaves physical connection and ethp2p uni+bidi alive.
	if err := pair.clientLib.CloseWithError(appNoError, "close client libp2p"); err != nil {
		t.Fatal(err)
	}
	if pair.clientEth.conn.Context().Err() != nil {
		t.Fatal("closing libp2p closed physical connection")
	}
	checkEthp2pUniRoundTrip(t, ctx, pair.clientEth, pair.serverEth)
	checkEthp2pBidiRoundTrip(t, ctx, pair.clientEth, pair.serverEth, 22, []byte("still-alive"))

	// An unread queued ethp2p bidi stream is terminated when ethp2p closes.
	queuedBi := openStream(t, ctx, pair.serverEth, 1)
	waitQueued(t, pair.clientEth.dual.ethp2pBidi, 1)

	// Closing ethp2p immediately closes physical conn and all local/remote views.
	pair.clientEth.CloseWithCode(wire.Duplicate)
	for _, doneCtx := range []context.Context{
		pair.clientEth.Context(),
		pair.clientEth.conn.Context(),
		pair.serverEth.conn.Context(),
		pair.serverEth.Context(),
		pair.serverLib.Context(),
	} {
		select {
		case <-doneCtx.Done():
		case <-ctx.Done():
			t.Fatal("closing ethp2p did not close physical connection / sibling views")
		}
	}
	assertEthViewCause(t, context.Cause(pair.clientEth.Context()), wire.Duplicate, false)
	assertEthViewCause(t, context.Cause(pair.serverEth.Context()), wire.Duplicate, true)
	var one [1]byte
	if _, err := queuedBi.Read(one[:]); !ConnectionClosed(err) {
		t.Fatalf("bidi read after close = %v, want connection closed", err)
	}
}

// Direction-partitioned dual mode (2a) disables ethp2p bidirectional streams,
// passes all bidirectional streams directly to libp2p regardless of prefix,
// and keeps ethp2p unidirectional streams active concurrently.
func TestDirectionPartitionedDualMode(t *testing.T) {
	ctx := testContext(t)
	cfg := Interop().WithStreamClassification(ClassifyByDirection)
	if cfg.StreamClassification() != ClassifyByDirection {
		t.Fatalf("StreamClassification = %v, want %v", cfg.StreamClassification(), ClassifyByDirection)
	}
	pair := newViewPairWithConfig(t, cfg)

	for _, c := range []*Conn{pair.clientEth, pair.serverEth} {
		if c.BidiEnabled() {
			t.Fatal("BidiEnabled() = true in ClassifyByDirection mode")
		}
		if c.PreclassifiedBidi() {
			t.Fatal("PreclassifiedBidi() = true in ClassifyByDirection mode")
		}
		if got := c.PendingBidiReads(); got != 0 {
			t.Fatalf("PendingBidiReads() = %d, want 0", got)
		}
		if _, err := c.OpenStream(ctx); !errors.Is(err, ErrBidiDisabled) {
			t.Fatalf("OpenStream = %v, want %v", err, ErrBidiDisabled)
		}
		if _, err := c.AcceptStream(ctx); !errors.Is(err, ErrBidiDisabled) {
			t.Fatalf("AcceptStream = %v, want %v", err, ErrBidiDisabled)
		}
	}

	// Non-0x13 and 0x13 bidi streams both go directly to libp2pConn.AcceptStream.
	var wg sync.WaitGroup
	wg.Go(func() {
		checkEthp2pUniRoundTrip(t, ctx, pair.clientEth, pair.serverEth)
	})
	for _, payload := range [][]byte{
		{0x01, 0xaa, 0xbb},
		{0xac, 0x02, 0xcc},
		append([]byte{0x13}, "/multistream/1.0.0\n"...),
	} {
		out, err := pair.clientLib.OpenStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := out.Write(payload); err != nil {
			t.Fatal(err)
		}
		if err := out.Close(); err != nil {
			t.Fatal(err)
		}
		in, err := pair.serverLib.AcceptStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(in)
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("direct bidi = %x, %v; want %x", got, err, payload)
		}
	}
	wg.Wait()

	// Closing libp2p stops libp2pConn.AcceptStream without closing ethp2p.
	pending := make(chan error, 1)
	go func() { _, err := pair.serverLib.AcceptStream(ctx); pending <- err }()
	if err := pair.serverLib.CloseWithError(appNoError, "close libp2p"); err != nil {
		t.Fatal(err)
	}
	waitViewError(t, pending)
	if pair.serverEth.Context().Err() != nil || pair.serverEth.conn.Context().Err() != nil {
		t.Fatal("closing libp2p in 2a mode closed ethp2p/physical connection")
	}
	checkEthp2pUniRoundTrip(t, ctx, pair.clientEth, pair.serverEth)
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
