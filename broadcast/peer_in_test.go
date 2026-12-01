package broadcast

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	ethp2p "github.com/ethp2p/ethp2p"
	bcastpb "github.com/ethp2p/ethp2p/broadcast/pb"
	"github.com/ethp2p/ethp2p/frame"
	"github.com/ethp2p/ethp2p/transport/transporttest"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

func TestOpeningViolationsEndBinding(t *testing.T) {
	for _, test := range []struct {
		name  string
		first bool // handshake before the bad stream
		frame func(*testing.T) []byte
	}{
		{name: "unknown frame type", frame: func(*testing.T) []byte { return frame.Append(nil, 9, nil) }},
		{name: "non-opening frame type", frame: func(t *testing.T) []byte {
			return testFrame(t, testSubscribeType, &bcastpb.Bcast_Subscribe{Channel: "c"})
		}},
		{name: "malformed OPEN", frame: func(*testing.T) []byte { return frame.Append(nil, testOpenType, []byte{0x0f}) }},
		{name: "second HANDSHAKE", first: true, frame: func(t *testing.T) []byte {
			return testFrame(t, testHandshakeType, &bcastpb.Bcast_Handshake{})
		}},
		{name: "OPEN over 16 KiB", first: true, frame: func(t *testing.T) []byte {
			return testFrame(t, testOpenType, &bcastpb.Sess_Open{Channel: "c", ObjectId: "m", InitialUpdate: make([]byte, 16<<10)})
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			r := newRawBroadcastPeer(t, nil)
			if test.first {
				r.handshake(t)
			}
			r.open(t, test.frame(t))
			requireViolation(t, r.awaitGone(t))
			r.awaitRelease(t)
		})
	}
}

func TestHandshakeOver16KiBIsAccepted(t *testing.T) {
	r := newRawBroadcastPeer(t, nil)
	channels := make([]string, 300)
	for i := range channels {
		channels[i] = strings.Repeat("c", 60) + string(rune('A'+i%26)) + string(rune('A'+i/26))
	}
	r.handshake(t, channels...)
}

// OPEN and HEADER streams that arrive before the peer's HANDSHAKE are parked,
// then processed once the handshake binds the peer to the channel. Before the
// binding, the channel lookup would refuse them.
func TestOpeningsBeforeHandshakeAreProcessedAfterIt(t *testing.T) {
	relay := make(chan []byte, 1)
	r := newRawBroadcastPeer(t, func(e *Engine) {
		if _, err := AttachChannel(e, "c", Scheme[*testChunk, *testRouting]{
			NewRelay: func(_ MessageID, p []byte) (Strategy[*testChunk, *testRouting], error) {
				relay <- append([]byte(nil), p...)
				return newMockStrategy(), nil
			},
			NewCI: func() *testChunk { return &testChunk{} },
			NewR:  func() *testRouting { return &testRouting{} },
		}); err != nil {
			t.Fatal(err)
		}
	})
	chunkID, err := testChunk{Data: []byte("id")}.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	r.open(t,
		testFrame(t, testOpenType, &bcastpb.Sess_Open{Channel: "c", ObjectId: "m"}),
		testFrame(t, testPreambleType, &bcastpb.Sess_Preamble{Data: []byte("preamble")}))
	chunk := r.open(t,
		testFrame(t, testHeaderType, &bcastpb.Chunk_Header{Channel: "c", ObjectId: "m", ChunkId: chunkID, DataLength: 4}),
		frame.Append(nil, testDataType, []byte("data")))
	if err := chunk.Close(); err != nil {
		t.Fatal(err)
	}
	awaitHeld(t, r, 2)
	r.handshake(t, "c")
	select {
	case got := <-relay:
		if string(got) != "preamble" {
			t.Fatalf("relay preamble = %q", got)
		}
	case <-r.ctx.Done():
		t.Fatal("held OPEN was not processed")
	}
	select {
	case v := <-r.obs.chunk:
		if v != VerdictAccepted {
			t.Fatalf("chunk verdict = %v", v)
		}
	case <-r.ctx.Done():
		t.Fatal("held HEADER was not processed")
	}
}

// An opening read that times out resets only its stream: a slow peer is not a
// violation.
func TestOpeningReadTimesOut(t *testing.T) {
	orig := openingTimeout
	openingTimeout = 50 * time.Millisecond
	t.Cleanup(func() { openingTimeout = orig })

	f := newOutcomeFixture(t)
	raw, s := f.incoming(t, nil)
	p := newPeerConn(&Engine{ctx: t.Context(), config: EngineConfig{Observer: NoOpObserver{}}}, t.Context(), "peer", nil)
	defer p.Close()
	p.openWithRelease(s, nil)
	requireCode(t, raw.CancelReadCodes(), wire.Timeout.Wire())
	if err := context.Cause(p.ctx); err != nil {
		t.Fatalf("binding ended: %v", err)
	}
}

// An excess session is refused at once rather than waited for: a waiting
// session would hold stream credit the chunk streams of admitted sessions need.
func TestAcceptSessionRejectsFullHandlerBudgetAsUnspecified(t *testing.T) {
	f := newOutcomeFixture(t)
	raw, stream := f.incoming(t, nil)
	p := newPeerConn(&Engine{ctx: f.ctx}, f.ctx, "peer", nil)
	defer p.Close()
	close(p.handshook)
	for range cap(p.sessionSem) {
		p.sessionSem <- struct{}{}
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		p.dispatchOpening(stream, &bcastpb.Sess_Open{}, nil)
	}()
	capacityTake(t, done)
	requireCode(t, raw.CancelReadCodes(), 0)
}

// Frames out of place after a stream's opening message refuse the stream. On
// the control stream they also end the binding as a violation; opening
// messages themselves are covered by TestOpeningViolationsEndBinding.
func TestFramesAfterOpeningMessage(t *testing.T) {
	ctrlReader := func(t *testing.T, in *quic.ReceiveStream) {
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		(&PeerConn{ctx: ctx, cancel: cancel}).runCtrlReader(in)
		if err := context.Cause(ctx); !errors.Is(err, ErrPeerViolation) {
			t.Fatalf("binding cause = %v, want ErrPeerViolation", err)
		}
	}
	session := func(t *testing.T, in *quic.ReceiveStream) {
		(&PeerConn{ctx: t.Context()}).runInboundSession(in, &bcastpb.Sess_Open{Channel: "c", ObjectId: "m"})
	}
	tests := []struct {
		name   string
		frame  []byte
		invoke func(*testing.T, *quic.ReceiveStream)
	}{
		{
			name:   "control/HANDSHAKE",
			frame:  testFrame(t, testHandshakeType, &bcastpb.Bcast_Handshake{}),
			invoke: ctrlReader,
		},
		{
			name:   "control/unknown",
			frame:  frame.Append(nil, 9, nil),
			invoke: ctrlReader,
		},
		{
			name:   "session/UPDATE before PREAMBLE",
			frame:  testFrame(t, testUpdateType, &bcastpb.Sess_Update{Data: []byte{5}}),
			invoke: session,
		},
		{
			name:   "session/unknown",
			frame:  frame.Append(nil, 9, nil),
			invoke: session,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			raw, in := newOutcomeFixture(t).incoming(t, bytes.NewReader(test.frame))
			test.invoke(t, in)
			requireCode(t, raw.CancelReadCodes(), wire.Refused.Wire())
		})
	}
}

// Chunk streams arriving on a live PeerConn have no unread count cap:
// AcceptUniStream + openSem route every concurrent stream without dropping any.
func TestUnreadStreamsHaveNoCountCap(t *testing.T) {
	f := newOutcomeFixture(t)
	obs := newOpeningObserver()
	e := NewEngine(EngineConfig{Observer: obs})
	defer e.Close()

	inbox := make(chan channelEvent, 100)
	done := make(chan struct{})
	defer close(done)
	if err := e.addChannel("channel", &channelHandle{inbox: inbox, ctx: f.ctx, done: done}, nil); err != nil {
		t.Fatal(err)
	}
	if p := e.bindPeer(f.peer); p == nil {
		t.Fatal("bindPeer returned nil")
	}

	_ = f.openIncoming(t, testFrame(t, handshakeFrame, &bcastpb.Bcast_Handshake{Channels: []string{"channel"}}))
	select {
	case <-obs.handshook:
	case err := <-obs.gone:
		t.Fatalf("peer exited before handshake: %v", err)
	case <-f.ctx.Done():
		t.Fatal("handshake timeout")
	}

	const count = 80
	for i := range count {
		var payload bytes.Buffer
		if err := writeFrame(&payload, headerFrame, &bcastpb.Chunk_Header{Channel: "channel", ObjectId: "m", DataLength: 1}); err != nil {
			t.Fatal(err)
		}
		payload.Write(frame.Append(nil, dataFrame, []byte{byte(i)}))
		_ = f.openIncoming(t, payload.Bytes())
	}

	seen := make(map[byte]bool, count)
	for len(seen) < count {
		ev, ok := capacityTake(t, inbox).(channelChunkStream)
		if !ok {
			continue
		}
		typ, data, err := frame.Read(ev.stream, 1)
		if err != nil || typ != dataFrame || len(data) != 1 || seen[data[0]] {
			t.Fatalf("payload = %d %x, %v", typ, data, err)
		}
		seen[data[0]] = true
		ethp2p.CancelRead(ev.stream, wire.Unspecified)
	}
}

func TestHandleSessionOpenReplacesExistingStream(t *testing.T) {
	f := newOutcomeFixture(t)
	ctx, cancel := context.WithCancelCause(f.ctx)
	defer cancel(nil)
	p := &PeerConn{handle: f.peer, ctx: ctx, cancel: cancel}
	sessions := make(map[sessionKey]*quic.SendStream)
	key := sessionKey{channelID: "channel", messageID: "message"}

	if !p.handleSessionOpen(peerOpenSession{channelID: key.channelID, messageID: key.messageID}, sessions) {
		t.Fatal("first handleSessionOpen failed")
	}
	first := sessions[key]
	if first == nil {
		t.Fatal("first stream missing")
	}
	in1, _, err := transporttest.NextUniStream(f.ctx, f.conn)
	if err != nil {
		t.Fatal(err)
	}

	if !p.handleSessionOpen(peerOpenSession{channelID: key.channelID, messageID: key.messageID}, sessions) {
		t.Fatal("second handleSessionOpen failed")
	}
	second := sessions[key]
	if second == nil || second == first {
		t.Fatalf("replacement stream = %v, want a fresh stream", second)
	}

	// Opening the replacement closed (FIN) the previous stream.
	var open bcastpb.Sess_Open
	if err := readFrame(in1, openFrame, &open); err != nil {
		t.Fatalf("read first OPEN: %v", err)
	}
	var pre bcastpb.Sess_Preamble
	if err := readFrame(in1, preambleFrame, &pre); err != nil {
		t.Fatalf("read first PREAMBLE: %v", err)
	}
	if err := readFrame(in1, updateFrame, &bcastpb.Sess_Update{}); !errors.Is(err, io.EOF) {
		t.Fatalf("after replacement read = %v, want io.EOF", err)
	}
	ethp2p.CancelWrite(second, wire.Unspecified)
}
