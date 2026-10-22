package broadcast

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	ethp2p "github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport/transporttest"
	"github.com/ethp2p/ethp2p/wire"
)

var _ ethp2p.ReceiveStream = (*fakeReceiveStream)(nil)

func TestDuplicateChannelReportsError(t *testing.T) {
	observer := &recordingObserver{attached: make(chan error, 2)}
	engine := NewEngine(EngineConfig{Observer: observer})
	engine.Start()
	defer engine.Close()

	first := AttachChannel[*testChunk, *testRouting, *testPreamble](engine, "duplicate", newMockScheme())
	defer first.Stop()
	second := AttachChannel[*testChunk, *testRouting, *testPreamble](engine, "duplicate", newMockScheme())
	defer second.Stop()

	got := make([]error, 0, 2)
	for range 2 {
		select {
		case err := <-observer.attached:
			got = append(got, err)
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for channel attachment callbacks")
		}
	}
	if got[0] != nil || got[1] != ErrChannelExists {
		t.Fatalf("channel attachment errors = %v, want [nil, %v]", got, ErrChannelExists)
	}
}

func TestPeerHandshakeAnnouncesChannelChangesSinceHello(t *testing.T) {
	e := NewEngine(EngineConfig{})
	e.addChannel("gone", &channelHandle{}, func() {})

	p := &PeerConn{
		id:            identity.PeerID("peer"),
		ctx:           context.Background(),
		ctrlState:     newCtrlOutState(),
		handshakeDone: make(chan struct{}),
		announced:     []ChannelID{"gone"},
	}

	// The channel set changes after Hello's snapshot but before binding.
	e.removeChannel("gone")
	e.addChannel("late", &channelHandle{}, func() {})
	e.handlePeerHandshake(p, nil)

	var got []peerCtrlEvent
	for {
		event, ok := p.ctrlState.next()
		if !ok {
			break
		}
		got = append(got, event)
	}
	if len(got) != 2 {
		t.Fatalf("got %d control events, want unsubscribe and subscribe: %#v", len(got), got)
	}
	unsub, ok := got[0].(peerUnsubscribe)
	if !ok || unsub.channelID != "gone" {
		t.Fatalf("first event = %#v, want unsubscribe gone", got[0])
	}
	sub, ok := got[1].(peerSubscribe)
	if !ok || sub.channelID != "late" {
		t.Fatalf("second event = %#v, want subscribe late", got[1])
	}
}

func TestLifecycleDuplicateHandshakeAndBound(t *testing.T) {
	p := testPeer("peer")
	defer p.Close()
	inbox := make(chan channelEvent, 4)
	tr := newTestChannel(inbox)
	tr.members = make(map[identity.PeerID]*PeerConn)
	s := tr.newSession("message", nil, false, newMockStrategy())
	tr.sessions = map[MessageID]*session[*testChunk, *testRouting]{s.messageID: s}
	defer s.Close()
	e := &Engine{ctx: context.Background(), config: EngineConfig{Observer: NoOpObserver{}}, peers: make(map[identity.PeerID]*PeerConn), channels: map[ChannelID]*channelHandle{tr.id: {inbox: inbox, ctx: tr.ctx}}}
	p.announced = []ChannelID{tr.id} // as bindPeer records the Hello's channels
	e.handlePeerHandshake(p, []ChannelID{tr.id, tr.id, tr.id})
	if len(inbox) != 1 {
		t.Fatalf("duplicate handshake enrolled %d times", len(inbox))
	}
	tr.handle(<-inbox)
	for range 100 {
		tr.handlePeerBound(channelPeerChange{peerID: p.id, peerRef: p})
		s.handlePeerAttached(p)
	}
	_, retained := ctrlStateCounts(p.ctrlState)
	if retained != 1 {
		t.Fatalf("duplicate attachment retained %d session states, want 1", retained)
	}
	if _, ok := nextCtrlEvent(t, p).(peerOpenSession); !ok {
		t.Fatal("missing single open")
	}
	if _, ok := p.ctrlState.next(); ok {
		t.Fatal("duplicate attachment emitted another open")
	}
}

// With the control writer stalled (no control loop drains outbound state),
// local channel churn keeps one state entry per channel while preserving the
// final subscription view and any required retire/re-enrol pair.
func TestLifecycleAnnouncementBound(t *testing.T) {
	p := testPeer("peer")
	defer p.Close()
	ids := []ChannelID{"a", "b", "c"}
	e := &Engine{ctx: context.Background(), config: EngineConfig{Observer: NoOpObserver{}}, peers: make(map[identity.PeerID]*PeerConn), channels: make(map[ChannelID]*channelHandle)}
	create := func(id ChannelID) {
		e.addChannel(id, &channelHandle{inbox: make(chan channelEvent), ctx: context.Background(), done: make(chan struct{})}, nil)
	}
	remove := e.removeChannel
	// Our Hello listed a and b; b is dropped and c attached before the handshake.
	p.announced = []ChannelID{"a", "b"}
	create("a")
	create("c")
	e.handlePeerHandshake(p, nil)
	remote := map[ChannelID]bool{"a": true, "b": true}
	apply := func(event peerCtrlEvent) {
		switch event := event.(type) {
		case peerSubscribe:
			remote[event.channelID] = true
		case peerUnsubscribe:
			delete(remote, event.channelID)
		default:
			t.Fatalf("unexpected control event %T", event)
		}
	}
	for i := range 3000 {
		id := ids[i%len(ids)]
		if _, ok := e.channels[id]; ok {
			remove(id)
		} else {
			create(id)
		}
		channels, _ := ctrlStateCounts(p.ctrlState)
		if channels > len(ids) {
			t.Fatalf("step %d: %d channel states for %d IDs", i, channels, len(ids))
		}
	}
	for event, ok := p.ctrlState.next(); ok; event, ok = p.ctrlState.next() {
		apply(event)
	}
	for _, id := range ids {
		if _, local := e.channels[id]; local != remote[id] {
			t.Fatalf("channel %s: local=%v remote=%v after drain", id, local, remote[id])
		}
	}
	// The remote has now seen a subscribe for every live channel. Replacing one
	// must reach it as unsubscribe then subscribe, not as nothing.
	remove("a")
	create("a")
	first := nextCtrlEvent(t, p)
	second := nextCtrlEvent(t, p)
	if first != (peerUnsubscribe{channelID: "a"}) || second != (peerSubscribe{channelID: "a"}) {
		t.Fatalf("replacement emitted %v, %v", first, second)
	}
}

func TestLifecycleTopologyBound(t *testing.T) {
	for _, churn := range []bool{false, true} {
		t.Run(map[bool]string{false: "duplicate_subscribe", true: "unsubscribe_resubscribe"}[churn], func(t *testing.T) {
			p := testPeer("peer")
			defer p.Close()
			inbox := make(chan channelEvent, 4)
			tr := newTestChannel(inbox)
			tr.members = make(map[identity.PeerID]*PeerConn)
			tr.sessions = make(map[MessageID]*session[*testChunk, *testRouting])
			s := tr.newSession("one", nil, false, newMockStrategy())
			tr.sessions["one"] = s
			// Keep a second peer attached so unsubscribe doesn't dispose the session.
			other := testPeer("other")
			defer other.Close()
			s.handlePeerAttached(other)
			e := &Engine{ctx: context.Background(), config: EngineConfig{Observer: NoOpObserver{}}, peers: map[identity.PeerID]*PeerConn{p.id: p}, channels: map[ChannelID]*channelHandle{tr.id: {inbox: inbox, ctx: tr.ctx}}}
			p.subs = map[ChannelID]struct{}{}
			for range 500 {
				e.peerSubscribed(p, tr.id)
				if len(inbox) > 0 {
					tr.handle(<-inbox)
				}
				if churn {
					e.peerUnsubscribed(p, tr.id)
					if len(inbox) > 0 {
						tr.handle(<-inbox)
					}
				}
				live := 0
				if s.peers[p.id] != nil {
					live = 1
				}
				_, retained := ctrlStateCounts(p.ctrlState)
				if retained > live+1 {
					t.Fatal("outbound session state bound exceeded")
				}
			}
			_, retained := ctrlStateCounts(p.ctrlState)
			t.Logf("live sessions=%d attached peers=%d outbound session states=%d", len(tr.sessions), len(s.peers), retained)
			if retained > 1 {
				t.Errorf("one live session retained %d outbound states", retained)
			}
			s.Close()
			for event, ok := p.ctrlState.next(); ok; event, ok = p.ctrlState.next() {
				if _, ok := event.(peerCloseSession); ok {
					t.Fatal("unopened session emitted a close event")
				}
			}
			_, after := ctrlStateCounts(p.ctrlState)
			if after != 0 {
				t.Errorf("session disposal retained %d outbound states", after)
			}
		})
	}
}

// A topology event for a channel whose actor has stopped must not wait on its
// full inbox: the engine's loop would stall for every other channel.
func TestTopologyEventsSkipStoppedChannel(t *testing.T) {
	for _, which := range []string{"subscribe", "unsubscribe", "peer_down"} {
		t.Run(which, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				p := testPeer("peer")
				defer p.Close()
				inbox := make(chan channelEvent, 1)
				inbox <- channelReadDone{}
				stopped := make(chan struct{})
				close(stopped)
				id := ChannelID("channel")
				e := &Engine{ctx: ctx, config: EngineConfig{Observer: NoOpObserver{}}, peers: map[identity.PeerID]*PeerConn{p.id: p}, channels: map[ChannelID]*channelHandle{id: {inbox: inbox, done: stopped}}}
				p.subs = map[ChannelID]struct{}{id: {}}
				if which == "subscribe" {
					delete(p.subs, id)
				}
				done := make(chan struct{})
				go func() {
					defer close(done)
					switch which {
					case "subscribe":
						e.peerSubscribed(p, id)
					case "unsubscribe":
						e.peerUnsubscribed(p, id)
					case "peer_down":
						e.removePeer(p)
					}
				}()
				// Wait returns once every goroutine in the bubble is blocked, so a
				// handler stuck on the full inbox leaves done open.
				synctest.Wait()
				select {
				case <-done:
				default:
					t.Error("engine stalled on stopped channel inbox")
					cancel()
					<-done
				}
			})
		})
	}
}

func TestRegisteredDeliveryClosesBindingAndRefusesUnboundStream(t *testing.T) {
	// The test owns the event loop so it can inspect bindings without a
	// production inspection event or racing run(). Delivery still comes from
	// a real Stack and QUIC endpoints.
	ctx, cancel := context.WithCancel(t.Context())
	observer := &goneObserver{gone: make(chan identity.PeerID, 4)}
	e := &Engine{
		ctx: ctx, cancel: cancel, config: EngineConfig{Observer: observer},
		eventCh: make(chan func(), 128), deliveryWake: make(chan struct{}, 1),
		bindings: make(map[peerHandle]*PeerConn),
		peers:    make(map[identity.PeerID]*PeerConn),
	}
	// The test owns the event loop: claim Start so Register does not start it.
	e.started = true
	t.Cleanup(func() { cancel(); e.shutdown(); e.wg.Wait() })
	endpoint := transporttest.NewEndpoint(t)
	stack, err := ethp2p.NewStack(endpoint.Eth, ethp2p.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stack.Close() })
	if err := e.Register(stack); err != nil {
		t.Fatal(err)
	}
	if err := e.Register(stack); err == nil {
		t.Fatal("second Register succeeded")
	}
	if err := stack.Start(); err != nil {
		t.Fatal(err)
	}
	client := transporttest.NewEndpoint(t)
	if _, err := transporttest.DialHello(t.Context(), client, endpoint, transporttest.Hello{Protocols: []wire.Protocol{Protocol}}); err != nil {
		t.Fatal(err)
	}
	sub := e.proto
	up := nextOutcomeEvent(t, sub, e.deliveryWake)
	if up.Kind != ethp2p.PeerUp {
		t.Fatalf("first event = %v", up.Kind)
	}
	e.handleDelivery(up)
	binding := e.bindings[up.Peer]
	if binding == nil {
		t.Fatal("PeerUp did not bind peer")
	}
	if err := stack.Disconnect(client.Endpoint.PeerID()); err != nil {
		t.Fatal(err)
	}
	down := nextOutcomeEvent(t, sub, e.deliveryWake)
	if down.Kind != ethp2p.PeerDown || down.Code != wire.Closing {
		t.Fatalf("down = %+v", down)
	}
	e.handleDelivery(down)
	if e.bindings[up.Peer] != nil {
		t.Fatal("PeerDown left binding installed")
	}
	// The stack cancels the peer's context itself, so only the observer shows
	// that the engine ended the binding.
	select {
	case id := <-observer.gone:
		if id != up.Peer.ID() {
			t.Fatalf("OnPeerGone(%v), want %v", id, up.Peer.ID())
		}
	default:
		t.Fatal("PeerDown did not end the binding")
	}

	f := newOutcomeFixture(t)
	raw, stream := f.incoming(t, nil)
	e.handleDelivery(ethp2p.Event{Kind: ethp2p.StreamIn, Peer: f.peer, Stream: stream})
	requireCode(t, raw.CancelReadCodes(), 2)
	if e.bindings[f.peer] != nil {
		t.Fatal("stream created a binding without PeerUp")
	}
}

func TestEngineCloseReleasesConnections(t *testing.T) {
	r := newRawBroadcastPeer(t, nil)
	r.handshake(t)
	if err := r.engine.Close(); err != nil {
		t.Fatal(err)
	}
	r.awaitRelease(t)
}
