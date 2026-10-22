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
	slotCh := make(chan slotUpdate, 3)
	sessions := make(map[sessionKey]ethp2p.SendStream)
	key := sessionKey{channelID: "channel", messageID: "message"}
	firstOutbox := make(chan peerSendChunk)
	secondOutbox := make(chan peerSendChunk)

	p.handleSessionOpen(peerOpenSession{channelID: key.channelID, messageID: key.messageID, chunkOutbox: firstOutbox}, sessions, slotCh)
	first, ok := sessions[key].(*testStream)
	if !ok {
		t.Fatalf("first stream = %T, want *testStream", sessions[key])
	}
	if update := <-slotCh; update.key != key || update.slot != firstOutbox {
		t.Fatalf("first slot update = %#v", update)
	}

	p.handleSessionOpen(peerOpenSession{channelID: key.channelID, messageID: key.messageID, chunkOutbox: secondOutbox}, sessions, slotCh)
	second, ok := sessions[key].(*testStream)
	if !ok || second == first {
		t.Fatalf("replacement stream = %T, want a fresh *testStream", sessions[key])
	}
	if !first.closed {
		t.Fatal("replaced session stream was left open")
	}
	if update := <-slotCh; update.key != key || update.slot != nil {
		t.Fatalf("old slot removal = %#v", update)
	}
	if update := <-slotCh; update.key != key || update.slot != secondOutbox {
		t.Fatalf("replacement slot update = %#v", update)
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
	stalled.engine = &Engine{config: EngineConfig{Observer: NoOpObserver{}}}
	stalledOpener := &stalledSessionOpener{entered: make(chan struct{})}
	stalled.handle = stalledOpener
	live := testPeer("live")
	live.engine = &Engine{config: EngineConfig{Observer: NoOpObserver{}}}
	liveTransport := newHighCapTransport(live.ctx)
	live.handle = liveTransport
	sess.handlePeerAttached(stalled)
	sess.handlePeerAttached(live)

	stalledSlots := make(chan slotUpdate, 2)
	liveSlots := make(chan slotUpdate, 2)
	stalledCtrlDone := make(chan struct{})
	stalledDataDone := make(chan struct{})
	liveCtrlDone := make(chan struct{})
	liveDataDone := make(chan struct{})
	go func() { defer close(stalledCtrlDone); stalled.runCtrlLoop(stalledSlots) }()
	go func() { defer close(stalledDataDone); stalled.runDataLoop(stalledSlots) }()
	go func() { defer close(liveCtrlDone); live.runCtrlLoop(liveSlots) }()
	go func() { defer close(liveDataDone); live.runDataLoop(liveSlots) }()
	t.Cleanup(func() {
		stalled.Close()
		live.Close()
		<-stalledCtrlDone
		<-stalledDataDone
		<-liveCtrlDone
		<-liveDataDone
	})

	capacityTake(t, stalledOpener.entered)
	// The live control loop has opened its session stream and registered the
	// chunk slot before the stalled peer is dropped.
	capacityTake(t, liveTransport.streamSend)
	capacityTake(t, liveTransport.streamSend)

	stalled.Close()
	sess.handlePeerDropped(stalled.id)
	capacityTake(t, stalledCtrlDone)
	capacityTake(t, stalledDataDone)

	sess.sendChunk(live.id, &testChunk{ID: 7, Data: []byte("chunk-id")}, []byte("payload"))
	event := capacityTake(t, inbox)
	sent, ok := event.(channelChunkSent)
	if !ok || sent.peerID != live.id || sent.err != nil {
		t.Fatalf("live peer chunk result = %#v, want successful send", event)
	}
}
