package broadcast

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	ethp2p "github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport/transporttest"
	"github.com/ethp2p/ethp2p/wire"
)

func newUnitEngine() *Engine {
	return &Engine{
		ctx:       context.Background(),
		config:    EngineConfig{Observer: NoOpObserver{}},
		peers:     make(map[identity.PeerID]*PeerConn),
		channels:  make(map[ChannelID]*channelHandle),
		livePeers: make(map[*PeerConn]struct{}),
	}
}

func TestDuplicateChannelReportsError(t *testing.T) {
	observer := &recordingObserver{attached: make(chan error, 2)}
	engine := NewEngine(EngineConfig{Observer: observer})
	defer engine.Close()

	first, err := AttachChannel[*testChunk, *testRouting](engine, "duplicate", newMockScheme())
	if err != nil {
		t.Fatalf("first AttachChannel: %v", err)
	}
	defer first.Stop()
	second, err := AttachChannel[*testChunk, *testRouting](engine, "duplicate", newMockScheme())
	if !errors.Is(err, ErrChannelExists) || second != nil {
		t.Fatalf("second AttachChannel = (%v, %v), want (nil, %v)", second, err, ErrChannelExists)
	}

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
	e := newUnitEngine()
	_ = e.addChannel("gone", &channelHandle{}, nil)

	p := testPeer("peer")
	defer p.Close()
	p.announced = []ChannelID{"gone"}
	e.livePeers[p] = struct{}{}

	// The channel set changes after Hello's snapshot but before readiness.
	e.DropChannel("gone")
	_ = e.addChannel("late", &channelHandle{}, nil)
	if !e.onPeerReady(p, nil) {
		t.Fatal("onPeerReady returned false")
	}

	var got []peerCtrlEvent
	for {
		event, ok := p.out.nextCtrl()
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

	e := newUnitEngine()
	e.channels[tr.id] = &channelHandle{inbox: inbox, ctx: tr.ctx, done: make(chan struct{})}
	e.livePeers[p] = struct{}{}
	p.announced = []ChannelID{tr.id}

	e.onPeerReady(p, []ChannelID{tr.id, tr.id, tr.id})
	if len(inbox) != 1 {
		t.Fatalf("duplicate handshake enrolled %d times", len(inbox))
	}
	tr.handle(<-inbox)
	for range 100 {
		tr.handlePeerBound(channelPeerChange{peerID: p.id, peerRef: p})
		s.handlePeerAttached(p)
	}
	_, retained := p.out.counts()
	if retained != 1 {
		t.Fatalf("duplicate attachment retained %d session states, want 1", retained)
	}
	if _, ok := nextCtrlEvent(t, &p.out).(peerOpenSession); !ok {
		t.Fatal("missing single open")
	}
	if _, ok := p.out.nextCtrl(); ok {
		t.Fatal("duplicate attachment emitted another open")
	}
}

// With the control writer stalled (nothing drains outState), local channel
// churn keeps one state entry per channel while preserving the final
// subscription view and any required retire/re-enrol pair.
func TestLifecycleAnnouncementBound(t *testing.T) {
	p := testPeer("peer")
	defer p.Close()
	ids := []ChannelID{"a", "b", "c"}
	e := newUnitEngine()
	e.livePeers[p] = struct{}{}
	create := func(id ChannelID) {
		_ = e.addChannel(id, &channelHandle{inbox: make(chan channelEvent), ctx: context.Background(), done: make(chan struct{})}, nil)
	}

	// Our Hello listed a and b; b is dropped and c attached before readiness.
	p.announced = []ChannelID{"a", "b"}
	create("a")
	create("c")
	e.onPeerReady(p, nil)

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
			e.DropChannel(id)
		} else {
			create(id)
		}
		channels, _ := p.out.counts()
		if channels > len(ids) {
			t.Fatalf("step %d: %d channel states for %d IDs", i, channels, len(ids))
		}
	}
	for event, ok := p.out.nextCtrl(); ok; event, ok = p.out.nextCtrl() {
		apply(event)
	}
	for _, id := range ids {
		if _, local := e.channels[id]; local != remote[id] {
			t.Fatalf("channel %s: local=%v remote=%v after drain", id, local, remote[id])
		}
	}
	// The remote has now seen a subscribe for every live channel. Replacing one
	// must reach it as unsubscribe then subscribe, not as nothing.
	e.DropChannel("a")
	create("a")
	first := nextCtrlEvent(t, &p.out)
	second := nextCtrlEvent(t, &p.out)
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

			e := newUnitEngine()
			e.peers[p.id] = p
			e.channels[tr.id] = &channelHandle{inbox: inbox, ctx: tr.ctx}
			p.subs = map[ChannelID]struct{}{}
			for range 500 {
				e.onPeerSub(p, tr.id)
				if len(inbox) > 0 {
					tr.handle(<-inbox)
				}
				if churn {
					e.onPeerUnsub(p, tr.id)
					if len(inbox) > 0 {
						tr.handle(<-inbox)
					}
				}
				live := 0
				if s.peers[p.id] != nil {
					live = 1
				}
				_, retained := p.out.counts()
				if retained > live+1 {
					t.Fatal("outbound session state bound exceeded")
				}
			}
			_, retained := p.out.counts()
			if retained > 1 {
				t.Errorf("one live session retained %d outbound states", retained)
			}
			s.Close()
			for event, ok := p.out.nextCtrl(); ok; event, ok = p.out.nextCtrl() {
				if _, ok := event.(peerCloseSession); ok {
					t.Fatal("unopened session emitted a close event")
				}
			}
			_, after := p.out.counts()
			if after != 0 {
				t.Errorf("session disposal retained %d outbound states", after)
			}
		})
	}
}

// A topology event for a channel whose actor has stopped must not wait on its
// full inbox.
func TestTopologyEventsSkipStoppedChannel(t *testing.T) {
	for _, which := range []string{"subscribe", "unsubscribe", "peer_down"} {
		t.Run(which, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				p := testPeer("peer")
				defer p.Close()
				inbox := make(chan channelEvent, 1)
				inbox <- channelChunkReadDone[*testChunk]{}
				stopped := make(chan struct{})
				close(stopped)
				id := ChannelID("channel")
				e := &Engine{
					ctx:       ctx,
					config:    EngineConfig{Observer: NoOpObserver{}},
					peers:     map[identity.PeerID]*PeerConn{p.id: p},
					channels:  map[ChannelID]*channelHandle{id: {inbox: inbox, done: stopped}},
					livePeers: map[*PeerConn]struct{}{p: {}},
				}
				p.subs = map[ChannelID]struct{}{id: {}}
				if which == "subscribe" {
					delete(p.subs, id)
				}
				done := make(chan struct{})
				go func() {
					defer close(done)
					switch which {
					case "subscribe":
						e.onPeerSub(p, id)
					case "unsubscribe":
						e.onPeerUnsub(p, id)
					case "peer_down":
						e.onPeerGone(p, nil)
					}
				}()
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

func TestServeBindsAndDisconnectsPeer(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	observer := &goneObserver{gone: make(chan identity.PeerID, 4)}
	e := NewEngine(EngineConfig{Observer: observer})
	defer e.Close()

	endpoint := transporttest.NewEndpoint(t)
	stack, err := ethp2p.NewStack(endpoint.Eth, ethp2p.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer stack.Close()

	reg, err := stack.Register(Protocol)
	if err != nil {
		t.Fatal(err)
	}
	if err := stack.Start(); err != nil {
		t.Fatal(err)
	}

	serveDone := make(chan struct{})
	engineDone := make(chan struct{})
	go func() { defer close(serveDone); _ = ethp2p.Serve(ctx, stack, nil) }()
	go func() { defer close(engineDone); _ = e.Serve(ctx, reg) }()
	t.Cleanup(func() {
		cancel()
		_ = stack.Close()
		_ = e.Close()
		<-serveDone
		<-engineDone
	})

	client := transporttest.NewEndpoint(t)
	if _, err := transporttest.DialHello(ctx, client, endpoint, transporttest.Hello{Protocols: []wire.Protocol{Protocol}}); err != nil {
		t.Fatal(err)
	}

	for {
		e.mu.Lock()
		n := len(e.livePeers)
		e.mu.Unlock()
		if n > 0 {
			break
		}
		select {
		case <-time.After(time.Millisecond):
		case <-ctx.Done():
			t.Fatal("timed out waiting for peer bind")
		}
	}

	if err := stack.Disconnect(client.Endpoint.PeerID()); err != nil {
		t.Fatal(err)
	}

	select {
	case id := <-observer.gone:
		if id != client.Endpoint.PeerID() {
			t.Fatalf("OnPeerGone(%v), want %v", id, client.Endpoint.PeerID())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Disconnect did not end broadcast binding")
	}

	e.mu.Lock()
	remaining := len(e.livePeers)
	e.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("livePeers after Disconnect = %d, want 0", remaining)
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
