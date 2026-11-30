package broadcast

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	ethp2p "github.com/ethp2p/ethp2p"
	bcastpb "github.com/ethp2p/ethp2p/broadcast/pb"
	"github.com/ethp2p/ethp2p/frame"
	"github.com/ethp2p/ethp2p/wire"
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

// OPEN and HEADER streams that arrive before the peer's HANDSHAKE are held,
// then processed once the handshake binds the peer to the channel. Before the
// binding, the channel lookup would refuse them.
func TestOpeningsBeforeHandshakeAreProcessedAfterIt(t *testing.T) {
	relay := make(chan []byte, 1)
	r := newRawBroadcastPeer(t, func(e *Engine) {
		if _, err := AttachChannel(e, "c", Scheme[*testChunk, *testRouting, *testPreamble]{
			NewRelay: func(_ MessageID, p *testPreamble) (Strategy[*testChunk, *testRouting], error) {
				relay <- []byte(*p)
				return newMockStrategy(), nil
			},
			NewCI: func() *testChunk { return &testChunk{} },
			NewR:  func() *testRouting { return &testRouting{} },
			NewP:  func() *testPreamble { return &testPreamble{} },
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
// violation. open arms the real openingTimeout, so this runs on the synctest
// clock.
func TestOpeningReadTimesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		engine := &Engine{ctx: t.Context()}
		p := newPeerConn(engine, t.Context(), "peer", nil)
		defer p.Close()
		s := &codeStream{}
		p.open(s)
		if len(s.codes) != 1 || s.codes[0] != wire.Timeout {
			t.Fatalf("CancelRead codes = %v, want [Timeout]", s.codes)
		}
		if err := context.Cause(p.ctx); err != nil {
			t.Fatalf("binding ended: %v", err)
		}
	})
}

// An excess session is refused at once rather than waited for: a waiting
// session would hold stream credit the chunk streams of admitted sessions need.
func TestAcceptSessionRejectsFullHandlerBudgetAsUnspecified(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		p := newPeerConn(&Engine{ctx: ctx}, ctx, "peer", nil)
		st := newPeerLoopState(p.ctx)
		st.handshook = true
		st.activeSessions = streamQueueCap

		loopDone := make(chan struct{})
		go func() {
			defer close(loopDone)
			timer := time.NewTimer(time.Hour)
			defer timer.Stop()
			timer.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case evt := <-p.events:
					p.handleEvent(st, evt, func() {}, timer)
				}
			}
		}()

		stream := &recordingReceiveStream{}
		done := make(chan struct{})
		go func() {
			defer close(done)
			p.admitOpening(opening{stream: stream, open: &bcastpb.Sess_Open{}})
		}()
		// Wait returns once every goroutine in the bubble is blocked, so an
		// admitOpening that queues for a handler slot leaves done open.
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Error("admitOpening waited for a handler slot")
		}
		cancel()
		<-loopDone
		<-done
		requireCode(t, stream.CancelReadCodes(), 0)
	})
}

// Frames out of place after a stream's opening message refuse the stream. On
// the control stream they also end the binding as a violation; opening
// messages themselves are covered by TestOpeningViolationsEndBinding.
func TestFramesAfterOpeningMessage(t *testing.T) {
	ctrlReader := func(t *testing.T, in ethp2p.ReceiveStream) {
		ctx, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		(&PeerConn{ctx: ctx, cancel: cancel}).runCtrlReader(in)
		if err := context.Cause(ctx); !errors.Is(err, ErrPeerViolation) {
			t.Fatalf("binding cause = %v, want ErrPeerViolation", err)
		}
	}
	session := func(t *testing.T, in ethp2p.ReceiveStream) {
		(&PeerConn{ctx: t.Context(), events: make(chan peerEvent, 1)}).runInboundSession(in, &bcastpb.Sess_Open{Channel: "c", ObjectId: "m"})
	}
	tests := []struct {
		name   string
		frame  []byte
		invoke func(*testing.T, ethp2p.ReceiveStream)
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
