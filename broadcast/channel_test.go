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
	f := newOutcomeFixture(t)
	engine := NewEngine(EngineConfig{})
	defer engine.Close()

	scheme := newMockSchemeWithFactories(nil, func(_ MessageID, _ []byte) (Strategy[*testChunk, *testRouting], error) {
		return newDecodeOnTakeStrategy(), nil
	})
	channel, err := AttachChannel[*testChunk, *testRouting](engine, "test-channel", scheme)
	if err != nil {
		t.Fatalf("AttachChannel failed: %v", err)
	}
	defer channel.Stop()

	ch := make(chan FullMessage, 128)
	if err := channel.Subscribe(ch); err != nil {
		t.Fatalf("Subscribe failed: %v", err)
	}
	if err := channel.Subscribe(make(chan FullMessage, 1)); !errors.Is(err, ErrAlreadySubscribed) {
		t.Fatalf("second Subscribe = %v, want ErrAlreadySubscribed", err)
	}

	channel.inbox <- channelSessionOpen{peerID: "peer1", msg: &bcastpb.Sess_Open{ObjectId: "msg1"}, preamble: []byte("mock-header")}
	raw, stream := f.incoming(t, bytes.NewReader(frame.Append(nil, dataFrame, []byte("hello"))))
	_ = raw.out.Close()
	channel.inbox <- channelChunkStream{
		peerID: "peer1",
		frame: &bcastpb.Chunk_Header{
			ObjectId:   "msg1",
			ChunkId:    []byte("hello"),
			DataLength: 5,
		},
		stream: stream,
	}

	select {
	case msg := <-ch:
		if msg.ChannelID != "test-channel" || msg.MessageID != "msg1" || string(msg.Data) != "hello" {
			t.Fatalf("got %+v, want test-channel/msg1/hello", msg)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for message on subscription channel")
	}

	channel.Stop()
	if _, open := <-ch; open {
		t.Fatal("subscription stayed open after Stop")
	}
}

func TestChannelExpireDue(t *testing.T) {
	t.Run("backdated session is disposed", func(t *testing.T) {
		channel := newTestChannel(make(chan channelEvent, 1))
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		channel.ctx = ctx
		channel.sessions = make(map[MessageID]*session[*testChunk, *testRouting])
		channel.parked = make(map[MessageID]*parkedGroup)
		sess := channel.newSession("msg1", []byte("mock-header"), false, newMockStrategy())
		sess.createdAt = time.Now().Add(-(activeSessionTTL + time.Second))
		channel.sessions["msg1"] = sess

		channel.expireDue()
		if _, ok := channel.sessions["msg1"]; ok {
			t.Fatal("stale session should have been disposed")
		}
	})

	t.Run("backdated parked group is dropped and streams cancelled", func(t *testing.T) {
		channel := newTestChannel(make(chan channelEvent, 1))
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		channel.ctx = ctx
		channel.sessions = make(map[MessageID]*session[*testChunk, *testRouting])
		channel.parked = make(map[MessageID]*parkedGroup)

		raw, stream := newOutcomeFixture(t).incoming(t, nil)
		channel.parked["msg2"] = &parkedGroup{
			at:      time.Now().Add(-(activeSessionTTL + time.Second)),
			streams: []channelChunkStream{{peerID: "peer1", stream: stream}},
		}
		channel.expireDue()
		if _, ok := channel.parked["msg2"]; ok {
			t.Fatal("parked chunk group should have been removed")
		}
		requireCode(t, raw.CancelReadCodes(), wire.Refused.Wire())
	})
}

func TestChannel_SessionExpiryTimerDisposesSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		observer := &sessionDisposedObserver{disposed: make(chan sessionDisposedEvent, 1)}
		engine := NewEngine(EngineConfig{Observer: observer})
		defer engine.Close()

		channel, err := AttachChannel[*testChunk, *testRouting](engine, "test-channel", newMockScheme())
		if err != nil {
			t.Fatalf("AttachChannel failed: %v", err)
		}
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
	bitmap := []byte{0b0000_0101}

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

// Even with control openings backed up in outState, the channel actor routes
// an independent chunk for an existing session without blocking.
func TestChannelRoutesChunkWhileSessionOpensQueued(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	p := testPeer("peer")
	defer p.Close()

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

	f := newOutcomeFixture(t)
	raw, stream := f.incoming(t, bytes.NewReader(frame.Append(nil, dataFrame, []byte("data"))))
	_ = raw.out.Close()
	inbox <- channelChunkStream{peerID: p.id, frame: &bcastpb.Chunk_Header{ObjectId: "message-0", ChunkId: []byte("id"), DataLength: 4}, stream: stream}
	event := capacityTake(t, readInbox)
	data, ok := event.(channelChunkReadDone[*testChunk])
	if !ok || !data.ok || string(data.payload) != "data" {
		t.Fatalf("chunk = %#v", event)
	}
	cancel()
	p.Close()
	capacityTake(t, actorDone)
	for _, s := range tr.sessions {
		s.Close()
	}
}

func TestChannelRejectsFullParkedChunkQueueAsUnspecified(t *testing.T) {
	const messageID MessageID = "msg-full"
	channel := &Channel[*testChunk, *testRouting]{
		parked: map[MessageID]*parkedGroup{
			messageID: {streams: make([]channelChunkStream, maxParkedChunks)},
		},
	}
	raw, stream := newOutcomeFixture(t).incoming(t, nil)
	chunk := channelChunkStream{
		peerID: "peer1",
		frame:  &bcastpb.Chunk_Header{ObjectId: string(messageID)},
		stream: stream,
	}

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
	sess.activeReads = maxConcurrentReads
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
// one whose send to the inbox lands after the channel's final drain, without
// closing the peer.
func TestStoppedChannelReleasesInbox(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	p := newPeerConn(&Engine{ctx: t.Context(), config: EngineConfig{}}, t.Context(), "peer", nil)
	defer p.Close()
	inbox := make(chan channelEvent, 4)
	tr := newTestChannel(inbox)
	tr.ctx = ctx
	ch := &channelHandle{inbox: inbox, ctx: ctx}
	f := newOutcomeFixture(t)
	for range 3 {
		var payload bytes.Buffer
		_ = writeFrame(&payload, headerFrame, &bcastpb.Chunk_Header{Channel: "channel", ObjectId: "m", DataLength: 1})
		raw, in := f.incoming(t, &payload)
		_ = raw.out.Close()
		p.routeChunk(ch, in, &bcastpb.Chunk_Header{Channel: "channel", ObjectId: "m", DataLength: 1})
	}
	var producers sync.WaitGroup
	start := make(chan struct{})
	var probes []*wireReceiveProbe
	for range 32 {
		payload := frame.Append(nil, dataFrame, []byte{7})
		raw, in := f.incoming(t, bytes.NewReader(payload))
		probes = append(probes, raw)
		hdr := &bcastpb.Chunk_Header{Channel: "channel", ObjectId: "m", DataLength: 1}
		producers.Go(func() { <-start; p.routeChunk(ch, in, hdr) })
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

type decodeControlStrategy struct {
	*mockStrategy
	decodeFn func() ([]byte, error)
}

func (s *decodeControlStrategy) TakeChunk(peer identity.PeerID, chunk *testChunk, data []byte, dedup *DedupCancel) (Verdict, bool, error) {
	v, _, err := s.mockStrategy.TakeChunk(peer, chunk, data, dedup)
	return v, v == VerdictAccepted, err
}

func (s *decodeControlStrategy) Decode() ([]byte, error) {
	if s.decodeFn != nil {
		return s.decodeFn()
	}
	return s.mockStrategy.Decode()
}

type decodeErrorObserver struct {
	sessionDisposedObserver
	chunkErr chan ChunkProcessError
}

func (o *decodeErrorObserver) OnChunkError(err ChunkProcessError) {
	o.chunkErr <- err
}

func startDecodingRelay(t *testing.T, observer Observer, decodeFn func() ([]byte, error)) (*Channel[*testChunk, *testRouting], *PeerConn, chan FullMessage) {
	t.Helper()
	engine := NewEngine(EngineConfig{Observer: observer})
	t.Cleanup(func() { _ = engine.Close() })

	strat := &decodeControlStrategy{mockStrategy: newMockStrategy(), decodeFn: decodeFn}
	scheme := newMockSchemeWithFactories(nil, func(_ MessageID, _ []byte) (Strategy[*testChunk, *testRouting], error) {
		return strat, nil
	})
	channel, err := AttachChannel[*testChunk, *testRouting](engine, "test-channel", scheme)
	if err != nil {
		t.Fatalf("AttachChannel failed: %v", err)
	}
	t.Cleanup(channel.Stop)

	subCh := make(chan FullMessage, 4)
	if err := channel.Subscribe(subCh); err != nil {
		t.Fatalf("Subscribe failed: %v", err)
	}

	peer := testPeer("peer1")
	t.Cleanup(peer.Close)
	channel.inbox <- channelPeerChange{peerID: peer.id, peerRef: peer}
	channel.inbox <- channelSessionOpen{peerID: peer.id, msg: &bcastpb.Sess_Open{ObjectId: "msg1"}, preamble: []byte("mock-header")}
	synctest.Wait()
	return channel, peer, subCh
}

func TestPeerSessionEndDuringDecodeDeliversAndDisposes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		observer := &sessionDisposedObserver{disposed: make(chan sessionDisposedEvent, 2)}
		decodeStarted := make(chan struct{})
		decodeRelease := make(chan struct{})
		releaseDecode := sync.OnceFunc(func() { close(decodeRelease) })
		defer releaseDecode()

		channel, peer, subCh := startDecodingRelay(t, observer, func() ([]byte, error) {
			close(decodeStarted)
			<-decodeRelease
			return []byte("decoded-payload"), nil
		})

		channel.inbox <- channelChunkReadDone[*testChunk]{
			messageID: "msg1",
			peerID:    peer.id,
			chunk:     &testChunk{ID: 0},
			payload:   []byte("chunk"),
			ok:        true,
		}
		<-decodeStarted

		channel.inbox <- channelPeerSessionEnded{messageID: "msg1", peerID: peer.id, peer: peer}
		synctest.Wait()

		select {
		case event := <-observer.disposed:
			t.Fatalf("session disposed prematurely while decoding: %+v", event)
		default:
		}

		releaseDecode()
		synctest.Wait()

		select {
		case msg := <-subCh:
			if msg.ChannelID != "test-channel" || msg.MessageID != "msg1" || string(msg.Data) != "decoded-payload" {
				t.Fatalf("got %+v, want test-channel/msg1/decoded-payload", msg)
			}
		default:
			t.Fatal("decoded payload not delivered after decode unblocked")
		}

		select {
		case event := <-observer.disposed:
			if event.channelID != "test-channel" || event.messageID != "msg1" || event.reason != "all_peers_done" {
				t.Fatalf("session disposal = %+v, want test-channel/msg1/all_peers_done", event)
			}
		default:
			t.Fatal("session was not disposed after decode completed")
		}
	})
}

func TestDecodeErrorDisposesSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		observer := &decodeErrorObserver{
			sessionDisposedObserver: sessionDisposedObserver{disposed: make(chan sessionDisposedEvent, 2)},
			chunkErr:                make(chan ChunkProcessError, 2),
		}
		decodeErr := errors.New("corrupt shards")
		channel, peer, _ := startDecodingRelay(t, observer, func() ([]byte, error) { return nil, decodeErr })

		start := time.Now()
		channel.inbox <- channelChunkReadDone[*testChunk]{
			messageID: "msg1",
			peerID:    peer.id,
			chunk:     &testChunk{ID: 0},
			payload:   []byte("chunk"),
			ok:        true,
		}
		synctest.Wait()

		if time.Since(start) >= activeSessionTTL {
			t.Fatal("test advanced to activeSessionTTL; decode error must dispose immediately")
		}
		select {
		case gotErr := <-observer.chunkErr:
			if gotErr.ChannelID != "test-channel" || gotErr.MessageID != "msg1" || !errors.Is(gotErr.Err, decodeErr) {
				t.Fatalf("OnChunkError = %+v, want test-channel/msg1 wrapping %v", gotErr, decodeErr)
			}
		default:
			t.Fatal("expected OnChunkError on decode failure")
		}
		select {
		case event := <-observer.disposed:
			if event.channelID != "test-channel" || event.messageID != "msg1" || event.reason != "decode_failed" {
				t.Fatalf("session disposal = %+v, want test-channel/msg1/decode_failed", event)
			}
		default:
			t.Fatal("session was not disposed on decode failure")
		}
	})
}
