package broadcast

import (
	"bytes"
	"context"
	"sync"
	"testing"
	"testing/synctest"

	bcastpb "github.com/ethp2p/ethp2p/broadcast/pb"
	"github.com/ethp2p/ethp2p/frame"
	"github.com/ethp2p/ethp2p/identity"
)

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
