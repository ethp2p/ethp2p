package broadcast

import (
	"context"
	"testing"

	ethp2p "github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/wire"
)

func TestHandleSessionOpenReplacesExistingStream(t *testing.T) {
	p := testPeer("peer")
	defer p.Close()
	p.handle = newHighCapTransport(p.ctx)
	sessions := make(map[sessionKey]ethp2p.SendStream)
	key := sessionKey{channelID: "channel", messageID: "message"}

	if !p.handleSessionOpen(peerOpenSession{channelID: key.channelID, messageID: key.messageID}, sessions) {
		t.Fatal("first handleSessionOpen failed")
	}
	first, ok := sessions[key].(*testStream)
	if !ok {
		t.Fatalf("first stream = %T, want *testStream", sessions[key])
	}

	if !p.handleSessionOpen(peerOpenSession{channelID: key.channelID, messageID: key.messageID}, sessions) {
		t.Fatal("second handleSessionOpen failed")
	}
	second, ok := sessions[key].(*testStream)
	if !ok || second == first {
		t.Fatalf("replacement stream = %T, want a fresh *testStream", sessions[key])
	}
	if !first.closed {
		t.Fatal("replaced session stream was left open")
	}
	second.CancelWrite(wire.Unspecified)
}

func TestPeerDataLoopContinuesAfterOtherPeerDrops(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	inbox := make(chan channelEvent, 8)
	tr := newTestChannel(inbox)
	tr.ctx = ctx
	sess := tr.newSession("message", nil, false, newMockStrategy())
	defer sess.Close()

	stalled := testPeer("stalled")
	stalledOpener := &stalledSessionOpener{entered: make(chan struct{})}
	stalled.handle = stalledOpener
	live := testPeer("live")
	liveTransport := newHighCapTransport(live.ctx)
	live.handle = liveTransport

	stalledCtrlOut, _ := newTestBcastStreams(stalled.ctx)
	liveCtrlOut, _ := newTestBcastStreams(live.ctx)
	stalledDone := startActorWriters(t, stalled, stalledCtrlOut)
	liveDone := startActorWriters(t, live, liveCtrlOut)
	t.Cleanup(func() {
		stalled.Close()
		live.Close()
		<-stalledDone
		<-liveDone
	})

	sess.handlePeerAttached(stalled)
	sess.handlePeerAttached(live)

	capacityTake(t, stalledOpener.entered)
	// The live control writer opened its session stream (header + OPEN+PREAMBLE)
	// before stalled is dropped.
	capacityTake(t, liveTransport.streamSend)
	capacityTake(t, liveTransport.streamSend)

	stalled.Close()
	sess.handlePeerDropped(stalled.id)
	capacityTake(t, stalledDone)

	sess.sendChunk(live.id, &testChunk{ID: 7, Data: []byte("chunk-id")}, []byte("payload"))
	event := capacityTake(t, inbox)
	sent, ok := event.(channelChunkSent)
	if !ok || sent.peerID != live.id || sent.err != nil {
		t.Fatalf("live peer chunk result = %#v, want successful send", event)
	}
}
