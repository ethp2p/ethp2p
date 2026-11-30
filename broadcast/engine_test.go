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

var _ ethp2p.ReceiveStream = (*fakeReceiveStream)(nil)

func TestDuplicateChannelReportsError(t *testing.T) {
	observer := &recordingObserver{attached: make(chan error, 2)}
	engine := NewEngine(EngineConfig{Observer: observer})
	defer engine.Close()

	first, err := AttachChannel[*testChunk, *testRouting, *testPreamble](engine, "duplicate", newMockScheme())
	if err != nil {
		t.Fatalf("first AttachChannel: %v", err)
	}
	defer first.Stop()
	second, err := AttachChannel[*testChunk, *testRouting, *testPreamble](engine, "duplicate", newMockScheme())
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
	e := &Engine{
		ctx:      context.Background(),
		config:   EngineConfig{Observer: NoOpObserver{}},
		peers:    make(map[identity.PeerID]*PeerConn),
		channels: make(map[ChannelID]*channelHandle),
	}
	_ = e.addChannel("gone", &channelHandle{}, nil)

	p := testPeer("peer")
	p.announced = []ChannelID{"gone"}

	// The channel set changes after Hello's snapshot but before binding.
	e.removeChannel("gone")
	_ = e.addChannel("late", &channelHandle{}, nil)
	e.handlePeerHandshake(p, nil)

	st := newPeerLoopState(p.ctx)
	for {
		select {
		case cmd := <-p.cmds:
			if ack, ok := cmd.(cmdHandshakeAck); ok {
				st.ctrl.syncLocal(p.announced, ack.localChannels)
				goto check
			}
		default:
			t.Fatal("missing cmdHandshakeAck")
		}
	}
check:
	var got []peerCtrlEvent
	for {
		event, ok := st.ctrl.next()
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
	st := newPeerLoopState(p.ctx)
	inbox := make(chan channelEvent, 4)
	tr := newTestChannel(inbox)
	tr.members = make(map[identity.PeerID]*PeerConn)
	s := tr.newSession("message", nil, false, newMockStrategy())
	tr.sessions = map[MessageID]*session[*testChunk, *testRouting]{s.messageID: s}
	defer s.Close()
	e := &Engine{ctx: context.Background(), config: EngineConfig{Observer: NoOpObserver{}}, peers: make(map[identity.PeerID]*PeerConn), channels: map[ChannelID]*channelHandle{tr.id: {inbox: inbox, ctx: tr.ctx}}}
	p.announced = []ChannelID{tr.id}
	e.handlePeerHandshake(p, []ChannelID{tr.id, tr.id, tr.id})
	if len(inbox) != 1 {
		t.Fatalf("duplicate handshake enrolled %d times", len(inbox))
	}
	tr.handle(<-inbox)
	for range 100 {
		tr.handlePeerBound(channelPeerChange{peerID: p.id, peerRef: p})
		s.handlePeerAttached(p)
	}
	drainPeerCmdsIntoState(p, st)
	_, retained := ctrlStateCounts(st.ctrl)
	if retained != 1 {
		t.Fatalf("duplicate attachment retained %d session states, want 1", retained)
	}
	if _, ok := nextCtrlEvent(t, st.ctrl).(peerOpenSession); !ok {
		t.Fatal("missing single open")
	}
	if _, ok := st.ctrl.next(); ok {
		t.Fatal("duplicate attachment emitted another open")
	}
}

// With the control writer stalled (no control loop drains outbound state),
// local channel churn keeps one state entry per channel while preserving the
// final subscription view and any required retire/re-enrol pair.
func TestLifecycleAnnouncementBound(t *testing.T) {
	p := testPeer("peer")
	defer p.Close()
	st := newPeerLoopState(p.ctx)
	ids := []ChannelID{"a", "b", "c"}
	e := &Engine{ctx: context.Background(), config: EngineConfig{Observer: NoOpObserver{}}, peers: make(map[identity.PeerID]*PeerConn), channels: make(map[ChannelID]*channelHandle)}
	create := func(id ChannelID) {
		_ = e.addChannel(id, &channelHandle{inbox: make(chan channelEvent), ctx: context.Background(), done: make(chan struct{})}, nil)
	}
	remove := e.removeChannel
	// Our Hello listed a and b; b is dropped and c attached before the handshake.
	p.announced = []ChannelID{"a", "b"}
	create("a")
	create("c")
	e.handlePeerHandshake(p, nil)
	// Drain cmdHandshakeAck into st (like PeerConn.run would before subsequent cmds).
	for {
		select {
		case cmd := <-p.cmds:
			if ack, ok := cmd.(cmdHandshakeAck); ok {
				st.ctrl.syncLocal(p.announced, ack.localChannels)
				goto churn
			}
		default:
			t.Fatal("missing cmdHandshakeAck")
		}
	}
churn:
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
		for {
			select {
			case cmd := <-p.cmds:
				if ac, ok := cmd.(cmdAnnounceChannel); ok {
					st.ctrl.announce(ac.id, ac.present)
				}
			default:
				goto checked
			}
		}
	checked:
		channels, _ := ctrlStateCounts(st.ctrl)
		if channels > len(ids) {
			t.Fatalf("step %d: %d channel states for %d IDs", i, channels, len(ids))
		}
	}
	for event, ok := st.ctrl.next(); ok; event, ok = st.ctrl.next() {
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
	for {
		select {
		case cmd := <-p.cmds:
			if ac, ok := cmd.(cmdAnnounceChannel); ok {
				st.ctrl.announce(ac.id, ac.present)
			}
		default:
			goto done
		}
	}
done:
	first := nextCtrlEvent(t, st.ctrl)
	second := nextCtrlEvent(t, st.ctrl)
	if first != (peerUnsubscribe{channelID: "a"}) || second != (peerSubscribe{channelID: "a"}) {
		t.Fatalf("replacement emitted %v, %v", first, second)
	}
}

func TestLifecycleTopologyBound(t *testing.T) {
	for _, churn := range []bool{false, true} {
		t.Run(map[bool]string{false: "duplicate_subscribe", true: "unsubscribe_resubscribe"}[churn], func(t *testing.T) {
			p := testPeer("peer")
			defer p.Close()
			st := newPeerLoopState(p.ctx)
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
				drainPeerCmdsIntoState(p, st)
				if len(inbox) > 0 {
					tr.handle(<-inbox)
					drainPeerCmdsIntoState(p, st)
				}
				if churn {
					e.peerUnsubscribed(p, tr.id)
					drainPeerCmdsIntoState(p, st)
					if len(inbox) > 0 {
						tr.handle(<-inbox)
						drainPeerCmdsIntoState(p, st)
					}
				}
				live := 0
				if s.peers[p.id] != nil {
					live = 1
				}
				_, retained := ctrlStateCounts(st.ctrl)
				if retained > live+1 {
					t.Fatal("outbound session state bound exceeded")
				}
			}
			_, retained := ctrlStateCounts(st.ctrl)
			t.Logf("live sessions=%d attached peers=%d outbound session states=%d", len(tr.sessions), len(s.peers), retained)
			if retained > 1 {
				t.Errorf("one live session retained %d outbound states", retained)
			}
			s.Close()
			drainPeerCmdsIntoState(p, st)
			for event, ok := st.ctrl.next(); ok; event, ok = st.ctrl.next() {
				if _, ok := event.(peerCloseSession); ok {
					t.Fatal("unopened session emitted a close event")
				}
			}
			_, after := ctrlStateCounts(st.ctrl)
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

	// Peer appears in Engine once AcceptPeer delivers it to Serve.
	var peerCount int
	for peerCount == 0 {
		reply := make(chan []*PeerConn, 1)
		if !e.sendCmd(ctx.Done(), cmdInspectPeers{reply: reply}) {
			t.Fatal("engine stopped")
		}
		peers := <-reply
		peerCount = len(peers)
		if peerCount == 0 {
			time.Sleep(time.Millisecond)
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

	reply := make(chan []*PeerConn, 1)
	if !e.sendCmd(ctx.Done(), cmdInspectPeers{reply: reply}) {
		t.Fatal("engine stopped")
	}
	if peers := <-reply; len(peers) != 0 {
		t.Fatalf("livePeers after Disconnect = %d, want 0", len(peers))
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
