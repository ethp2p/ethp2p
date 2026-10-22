package broadcast

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	bcastpb "github.com/ethp2p/ethp2p/broadcast/pb"
	"github.com/ethp2p/ethp2p/frame"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/wire"
)

func TestChannelReceive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		engine := NewEngine(EngineConfig{})
		engine.Start()
		defer engine.Close()

		scheme := newMockSchemeWithFactories(nil, func(_ MessageID, _ *testPreamble) (Strategy[*testChunk, *testRouting], error) {
			return newDecodeOnTakeStrategy(), nil
		})
		channel := AttachChannel[*testChunk, *testRouting, *testPreamble](engine, "test-channel", scheme)
		defer channel.Stop()

		ch := make(chan FullMessage, 128)
		if err := channel.Subscribe(ch); err != nil {
			t.Fatalf("Subscribe failed: %v", err)
		}
		if err := channel.Subscribe(make(chan FullMessage, 1)); !errors.Is(err, ErrAlreadySubscribed) {
			t.Fatalf("second Subscribe = %v, want ErrAlreadySubscribed", err)
		}

		channel.inbox <- channelSessionOpen{peerID: "peer1", msg: &bcastpb.Sess_Open{ObjectId: "msg1"}, preamble: []byte("mock-header")}
		synctest.Wait()
		channel.inbox <- newFakeChunk("peer1", "msg1", []byte("hello"))
		synctest.Wait()

		select {
		case msg := <-ch:
			if msg.ChannelID != "test-channel" {
				t.Errorf("got channelID %q, want %q", msg.ChannelID, "test-channel")
			}
			if msg.MessageID != "msg1" {
				t.Errorf("got msgID %q, want %q", msg.MessageID, "msg1")
			}
			if string(msg.Data) != "hello" {
				t.Errorf("got data %q, want %q", string(msg.Data), "hello")
			}
		default:
			t.Fatal("no message on subscription channel")
		}

		channel.Stop()
		if _, open := <-ch; open {
			t.Fatal("subscription stayed open after Stop")
		}
	})
}

func TestChannelExpireDue(t *testing.T) {
	tests := []struct {
		name   string
		setup  func(*Channel[*testChunk, *testRouting, *testPreamble]) *recordingReceiveStream
		verify func(*testing.T, *Channel[*testChunk, *testRouting, *testPreamble], *recordingReceiveStream)
	}{
		{
			name: "backdated session is disposed",
			setup: func(channel *Channel[*testChunk, *testRouting, *testPreamble]) *recordingReceiveStream {
				sess := channel.newSession("msg1", []byte("mock-header"), false, newMockStrategy())
				sess.createdAt = time.Now().Add(-(activeSessionTTL + time.Second))
				channel.sessions["msg1"] = sess
				return nil
			},
			verify: func(t *testing.T, channel *Channel[*testChunk, *testRouting, *testPreamble], _ *recordingReceiveStream) {
				if _, ok := channel.sessions["msg1"]; ok {
					t.Fatal("stale session should have been disposed")
				}
			},
		},
		{
			name: "backdated parked group is dropped and streams cancelled",
			setup: func(channel *Channel[*testChunk, *testRouting, *testPreamble]) *recordingReceiveStream {
				stream := &recordingReceiveStream{}
				channel.parked["msg2"] = &parkedGroup{at: time.Now().Add(-(activeSessionTTL + time.Second)), streams: []channelChunkStream{{peerID: "peer1", stream: stream}}}
				return stream
			},
			verify: func(t *testing.T, channel *Channel[*testChunk, *testRouting, *testPreamble], stream *recordingReceiveStream) {
				if _, ok := channel.parked["msg2"]; ok {
					t.Fatal("parked chunk group should have been removed")
				}
				requireCode(t, stream.CancelReadCodes(), wire.Refused.Wire())
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			channel := newTestChannel(make(chan channelEvent, 1))
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			channel.ctx = ctx
			channel.sessions = make(map[MessageID]*session[*testChunk, *testRouting])
			channel.parked = make(map[MessageID]*parkedGroup)
			stream := test.setup(channel)
			channel.expireDue()
			test.verify(t, channel, stream)
		})
	}
}

func TestChannel_SessionExpiryTimerDisposesSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		observer := &sessionDisposedObserver{disposed: make(chan sessionDisposedEvent, 1)}
		engine := NewEngine(EngineConfig{Observer: observer})
		engine.Start()
		defer engine.Close()

		channel := AttachChannel[*testChunk, *testRouting, *testPreamble](engine, "test-channel", newMockScheme())
		defer channel.Stop()

		channel.inbox <- channelSessionOpen{peerID: "peer1", msg: &bcastpb.Sess_Open{ObjectId: "msg1"}, preamble: []byte("mock-header")}
		synctest.Wait()

		time.Sleep(activeSessionTTL + time.Second)
		synctest.Wait()

		select {
		case event := <-observer.disposed:
			if event.channelID != "test-channel" || event.messageID != "msg1" || event.reason != "ttl_expired" {
				t.Fatalf("session disposed = %+v, want test-channel/msg1/ttl_expired", event)
			}
		default:
			t.Fatal("session expiry timer did not dispose the session")
		}
	})
}

func TestLateSessionOpenAppliesInitialRouting(t *testing.T) {
	strategy := newMockStrategy()
	channel := newTestChannel(make(chan channelEvent, 8))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	channel.ctx = ctx
	channel.id = "channel"
	sess := channel.newSession("message", nil, false, strategy)
	defer sess.Close()
	channel.sessions = map[MessageID]*session[*testChunk, *testRouting]{"message": sess}
	bitmap := []byte{0b0000_0101} // The late peer advertises chunks 0 and 2.

	channel.handleSessionOpen(channelSessionOpen{
		peerID: "late",
		msg: &bcastpb.Sess_Open{
			Channel:       "channel",
			ObjectId:      "message",
			InitialUpdate: bitmap,
		},
	})

	if len(strategy.routingCalls) != 1 {
		t.Fatalf("strategy received %d routing updates, want one", len(strategy.routingCalls))
	}
	got := strategy.routingCalls[0]
	if got.peer != "late" || string(*got.update) != string(bitmap) {
		t.Fatalf("routing update = peer %q, data %v; want late/%v", got.peer, *got.update, bitmap)
	}
}

func TestPeerSessionEndDisposesIdleRelayWithoutTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		observer := &sessionDisposedObserver{disposed: make(chan sessionDisposedEvent, 1)}
		channel := newTestChannel(make(chan channelEvent, 8))
		channel.ctx = ctx
		channel.engine.config.Observer = observer
		channel.members = make(map[identity.PeerID]*PeerConn)
		channel.sessions = make(map[MessageID]*session[*testChunk, *testRouting])
		peer := testPeer("peer")
		defer peer.Close()

		sess := channel.newSession("message", nil, false, newMockStrategy())
		channel.sessions[sess.messageID] = sess
		channel.handlePeerBound(channelPeerChange{peerID: peer.id, peerRef: peer})
		createdAt := sess.createdAt
		channel.handle(channelPeerSessionEnded{messageID: sess.messageID, peerID: peer.id, peer: peer})

		if time.Since(createdAt) >= activeSessionTTL {
			t.Fatal("test advanced to the session TTL; stream end must be the disposal trigger")
		}
		select {
		case event := <-observer.disposed:
			if event.channelID != channel.id || event.messageID != "message" || event.reason != "all_peers_done" {
				t.Fatalf("session disposal = %+v, want test-channel/message/all_peers_done", event)
			}
		default:
			t.Fatal("last peer's stream end did not dispose the relay session")
		}
		if _, exists := channel.sessions[sess.messageID]; exists {
			t.Fatal("disposed session remains registered")
		}
	})
}

// A session open stalled in the control loop must not stop the channel actor
// routing an independent chunk for an existing session.
func TestChannelRoutesChunkWhileSessionOpenStalled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	p := testPeer("peer")
	defer p.cancel(nil)
	opener := &stalledSessionOpener{entered: make(chan struct{})}
	p.handle = opener
	ctrlDone := make(chan struct{})
	go func() { defer close(ctrlDone); p.runCtrlLoop(make(chan slotUpdate, 1)) }()
	inbox := make(chan channelEvent, 64)
	tr := newTestChannel(inbox)
	tr.ctx = ctx
	tr.members = make(map[identity.PeerID]*PeerConn)
	tr.sessions = make(map[MessageID]*session[*testChunk, *testRouting])
	for i := range streamQueueCap + 3 {
		id := MessageID(fmt.Sprintf("message-%d", i))
		tr.sessions[id] = tr.newSession(id, nil, false, newMockStrategy())
	}
	readInbox := make(chan channelEvent, 4)
	tr.sessions["message-0"].channelInbox = readInbox
	actorDone := make(chan struct{})
	go func() {
		defer close(actorDone)
		tr.handlePeerBound(channelPeerChange{peerID: p.id, peerRef: p})
		for {
			select {
			case event := <-inbox:
				tr.handle(event)
			case <-ctx.Done():
				return
			}
		}
	}()
	capacityTake(t, opener.entered)
	f := newOutcomeFixture(t)
	raw, stream := f.incoming(t, bytes.NewReader(frame.Append(nil, dataFrame, []byte("data"))))
	// The reader waits for FIN after DATA, since DATA must be the last frame.
	_ = raw.out.Close()
	// Observe the routing result through the read-completion event before
	// passing it back to the actor, without inspecting concurrent actor state.
	// This session is selected before the actor starts handling the chunk.
	// Other sessions never start readers in this test.
	inbox <- channelChunkStream{peerID: p.id, frame: &bcastpb.Chunk_Header{ObjectId: "message-0", ChunkId: []byte("id"), DataLength: 4}, stream: stream}
	event := capacityTake(t, readInbox)
	data, ok := event.(channelChunkData)
	if !ok || string(data.payload) != "data" {
		t.Fatalf("chunk = %#v", event)
	}
	cancel()
	p.cancel(nil)
	capacityTake(t, actorDone)
	capacityTake(t, ctrlDone)
	for _, s := range tr.sessions {
		s.Close()
	}
}

func TestChannelRejectsFullParkedChunkQueueAsUnspecified(t *testing.T) {
	const messageID MessageID = "msg-full"
	channel := &Channel[*testChunk, *testRouting, *testPreamble]{
		parked: map[MessageID]*parkedGroup{
			messageID: {streams: make([]channelChunkStream, maxParkedChunks)},
		},
	}
	raw, stream := newOutcomeFixture(t).incoming(t, nil)
	chunk := newFakeChunk("peer1", messageID, nil)
	chunk.stream = stream

	channel.handleChunk(chunk)

	requireCode(t, raw.CancelReadCodes(), 0)
}

// Post-header chunk streams parked or queued for a peer are cancelled once the
// channel processes that peer's unbind; the QUIC connection may stay up.
func TestChunkStreamsCancelledOnPeerUnbind(t *testing.T) {
	inbox := make(chan channelEvent, 8)
	tr := newTestChannel(inbox)
	tr.parked = make(map[MessageID]*parkedGroup)
	tr.sessions = make(map[MessageID]*session[*testChunk, *testRouting])
	sess := tr.newSession("queued", nil, false, newMockStrategy())
	sess.readSem = make(chan struct{}, 1)
	sess.readSem <- struct{}{}
	tr.sessions["queued"] = sess
	defer sess.Close()
	f := newOutcomeFixture(t)
	var probes []*wireReceiveProbe
	for _, id := range []MessageID{"parked", "queued"} {
		payload := bytes.NewReader(frame.Append(nil, dataFrame, []byte{7}))
		raw, in := f.incoming(t, payload)
		probes = append(probes, raw)
		tr.handleChunk(channelChunkStream{peerID: "peer", frame: &bcastpb.Chunk_Header{ObjectId: string(id), DataLength: 1}, stream: in})
	}
	if len(tr.parked["parked"].streams) != 1 || len(sess.readQueue) != 1 {
		t.Fatalf("parked=%d queued=%d", len(tr.parked["parked"].streams), len(sess.readQueue))
	}
	tr.handlePeerUnbound(channelPeerChange{peerID: "peer"})
	for _, raw := range probes {
		requireCode(t, raw.CancelReadCodes(), 0)
	}
	if len(tr.parked) != 0 || len(sess.readQueue) != 0 {
		t.Fatal("unbind retained post-header streams")
	}
}

// Stopping a channel cancels every chunk stream a peer routed to it, including
// one whose send to the inbox lands after the channel's final drain (the late
// send in routeChunk), without closing the peer. The schedule is not forced,
// but removing that late check failed this test in 30 of 30 runs.
func TestStoppedChannelReleasesInbox(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	p := newPeerConn(&Engine{ctx: t.Context(), config: EngineConfig{}}, t.Context(), "peer", nil)
	defer p.Close()
	p.handshook = true
	inbox := make(chan channelEvent, 4)
	tr := newTestChannel(inbox)
	tr.ctx = ctx
	p.BindChannel("channel", &channelHandle{inbox: inbox, ctx: ctx})
	f := newOutcomeFixture(t)
	for range 3 {
		var payload bytes.Buffer
		_ = writeFrame(&payload, headerFrame, &bcastpb.Chunk_Header{Channel: "channel", ObjectId: "m", DataLength: 1})
		raw, in := f.incoming(t, &payload)
		_ = raw.out.Close()
		p.open(in)
	}
	// Race unread payload producers with termination while earlier completed
	// headers remain buffered. The peer and QUIC connection stay alive.
	var producers sync.WaitGroup
	start := make(chan struct{})
	var probes []*wireReceiveProbe
	for range 32 {
		var payload bytes.Buffer
		_ = writeFrame(&payload, headerFrame, &bcastpb.Chunk_Header{Channel: "channel", ObjectId: "m", DataLength: 1})
		payload.Write(frame.Append(nil, dataFrame, []byte{7}))
		raw, in := f.incoming(t, &payload)
		probes = append(probes, raw)
		producers.Go(func() { <-start; p.open(in) })
	}
	close(start)
	cancel()
	tr.shutdown()
	producers.Wait()
	for _, raw := range probes {
		requireCode(t, raw.CancelReadCodes(), 0)
	}
	if p.ctx.Err() != nil {
		t.Fatal("channel stop closed peer")
	}
}
