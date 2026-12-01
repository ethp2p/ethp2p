package broadcast

import (
	"fmt"
	"testing"
)

func openAndMarkReady(t *testing.T, out *outState, msgID MessageID) {
	t.Helper()
	ev := nextCtrlEvent(t, out)
	open, ok := ev.(peerOpenSession)
	if !ok || open.messageID != msgID {
		t.Fatalf("nextCtrl = %#v, want open %s", ev, msgID)
	}
	out.markOpened(sessionKey{channelID: open.channelID, messageID: open.messageID}, open.openGen, true)
}

func TestOutStatePhaseOrder(t *testing.T) {
	var out outState
	out.syncLocal([]ChannelID{"channel"}, []ChannelID{"channel"})

	out.openSession(peerOpenSession{channelID: "channel", messageID: "stream"})
	openAndMarkReady(t, &out, "stream")
	out.openSession(peerOpenSession{channelID: "channel", messageID: "closing"})
	openAndMarkReady(t, &out, "closing")

	out.closeSession(sessionKey{channelID: "channel", messageID: "closing"})
	out.announce("channel", false)
	out.announce("channel", true)
	out.openSession(peerOpenSession{channelID: "channel", messageID: "opening"})
	out.closeSessionStream(sessionKey{channelID: "channel", messageID: "stream"})
	if !out.setRouting(peerSendRouting{channelID: "channel", messageID: "stream", update: []byte{1}}) {
		t.Fatal("routing update ignored for open session")
	}

	if event := nextCtrlEvent(t, &out); event != (peerCloseSession{channelID: "channel", messageID: "closing"}) {
		t.Fatalf("phase 1 = %#v, want session close", event)
	}
	if event := nextCtrlEvent(t, &out); event != (peerUnsubscribe{channelID: "channel"}) {
		t.Fatalf("phase 2 = %#v, want channel unsubscribe", event)
	}
	if event := nextCtrlEvent(t, &out); event != (peerSubscribe{channelID: "channel"}) {
		t.Fatalf("phase 3 = %#v, want channel subscribe", event)
	}
	if event := nextCtrlEvent(t, &out); event.(peerOpenSession).messageID != "opening" {
		t.Fatalf("phase 4 = %#v, want session open", event)
	}
	if event := nextCtrlEvent(t, &out); event != (peerCloseStream{channelID: "channel", messageID: "stream"}) {
		t.Fatalf("phase 5 = %#v, want close-stream", event)
	}
	if event := nextCtrlEvent(t, &out); event.(peerSendRouting).update[0] != 1 {
		t.Fatalf("phase 6 = %#v, want routing update", event)
	}
	if _, ok := out.nextCtrl(); ok {
		t.Fatal("unexpected control event after all phases")
	}
}

func TestOutStateElisionAndCloseStreamRetention(t *testing.T) {
	var out outState
	// Closing a session whose open was never sent, or that was never opened
	// at all, sends nothing.
	out.openSession(peerOpenSession{messageID: "discard"})
	out.closeSession(sessionKey{messageID: "discard"})
	out.closeSession(sessionKey{messageID: "unknown"})
	out.openSession(peerOpenSession{messageID: "keep"})
	out.closeSessionStream(sessionKey{messageID: "keep"})
	first, ok := out.nextCtrl()
	if !ok || first.(peerOpenSession).messageID != "keep" {
		t.Fatalf("first = %#v", first)
	}
	second, ok := out.nextCtrl()
	if !ok || second.(peerCloseStream).messageID != "keep" {
		t.Fatalf("second = %#v", second)
	}
	out.closeSession(sessionKey{messageID: "keep"})
	if ev, ok := out.nextCtrl(); !ok || ev != (peerCloseSession{messageID: "keep"}) {
		t.Fatalf("close after open = %#v, %v", ev, ok)
	}
	if _, ok := out.nextCtrl(); ok {
		t.Fatal("outState retained closed session")
	}
}

func TestOutStateRetirementOrderAndBound(t *testing.T) {
	p := testPeer("peer")
	defer p.Close()
	tr := newTestChannel(make(chan channelEvent, 8))
	sessions := make([]*session[*testChunk, *testRouting], 100)
	for i := range sessions {
		s := tr.newSession(MessageID(fmt.Sprint(i)), nil, false, newMockStrategy())
		sessions[i] = s
		s.handlePeerAttached(p)
		openAndMarkReady(t, &p.out, s.messageID)
	}
	for _, s := range sessions {
		s.handlePeerDropped(p.id)
	}
	_, retained := p.out.counts()
	if retained > len(sessions) {
		t.Fatalf("retained %d session states for %d attachments", retained, len(sessions))
	}
	var closes []peerCtrlEvent
	for event, ok := p.out.nextCtrl(); ok; event, ok = p.out.nextCtrl() {
		closes = append(closes, event)
	}
	if len(closes) != len(sessions) {
		t.Fatalf("retirement events = %d, want %d", len(closes), len(sessions))
	}
	for i, event := range closes {
		closeEvent, ok := event.(peerCloseSession)
		if !ok || closeEvent.messageID != MessageID(fmt.Sprint(i)) {
			t.Fatalf("retirement %d = %#v, want close for %d", i, event, i)
		}
	}

	s := sessions[0]
	s.handlePeerAttached(p)
	first := nextCtrlEvent(t, &p.out)
	s.handlePeerDropped(p.id)
	s.handlePeerAttached(p)
	second := nextCtrlEvent(t, &p.out)
	if first.(peerOpenSession).messageID != s.messageID || second.(peerOpenSession).messageID != s.messageID {
		t.Fatal("reopen did not replace the closed generation")
	}
	if _, ok := p.out.nextCtrl(); ok {
		t.Fatal("reopen retained the superseded close")
	}
	for _, s := range sessions {
		s.Close()
	}
}

func TestOutStateRoutingCoalescing(t *testing.T) {
	var out outState
	if out.setRouting(peerSendRouting{channelID: "ch", messageID: "missing", update: []byte{0}}) {
		t.Fatal("routing update created a missing session")
	}
	out.syncLocal([]ChannelID{"ch"}, []ChannelID{"ch"})
	out.openSession(peerOpenSession{channelID: "ch", messageID: "m"})
	out.openSession(peerOpenSession{channelID: "ch", messageID: "n"})
	openAndMarkReady(t, &out, "m")
	openAndMarkReady(t, &out, "n")

	for _, data := range []byte{1, 2, 3} {
		if !out.setRouting(peerSendRouting{channelID: "ch", messageID: "m", update: []byte{data}}) {
			t.Fatal("routing update ignored for open session")
		}
	}
	out.setRouting(peerSendRouting{channelID: "ch", messageID: "n", update: []byte{8}})
	out.announce("ch", false)
	out.announce("ch", true)
	if !out.setRouting(peerSendRouting{channelID: "ch", messageID: "m", update: []byte{4}}) {
		t.Fatal("routing update ignored after re-enrolment")
	}

	if ev := nextCtrlEvent(t, &out); ev != (peerUnsubscribe{channelID: "ch"}) {
		t.Fatalf("first = %T, want peerUnsubscribe", ev)
	}
	if ev := nextCtrlEvent(t, &out); ev != (peerSubscribe{channelID: "ch"}) {
		t.Fatalf("second = %T, want peerSubscribe", ev)
	}
	ev := nextCtrlEvent(t, &out)
	if routing, ok := ev.(peerSendRouting); !ok || len(routing.update) != 1 || routing.update[0] != 4 {
		t.Fatalf("third = %#v, want routing update 4", ev)
	}
	if _, ok := out.nextCtrl(); ok {
		t.Fatal("state retained superseded or unsubscribed routing updates")
	}

	out.setRouting(peerSendRouting{channelID: "ch", messageID: "m", update: []byte{5}})
	out.setRouting(peerSendRouting{channelID: "ch", messageID: "m", update: []byte{6}})
	out.setRouting(peerSendRouting{channelID: "ch", messageID: "n", update: []byte{7}})
	for _, want := range []byte{6, 7} {
		ev := nextCtrlEvent(t, &out)
		if routing, ok := ev.(peerSendRouting); !ok || len(routing.update) != 1 || routing.update[0] != want {
			t.Fatalf("next = %#v, want routing update %d", ev, want)
		}
	}
}

func TestOutStateOpenInFlightCloseAndReopen(t *testing.T) {
	var out outState
	key := sessionKey{channelID: "ch", messageID: "m"}

	// Open pops generation 1 (opening=true), then close + reopen arrive before markOpened.
	out.openSession(peerOpenSession{channelID: "ch", messageID: "m"})
	open1 := nextCtrlEvent(t, &out).(peerOpenSession)
	out.enqueueChunk(peerSendChunk{channelID: "ch", messageID: "m", handle: 1})
	if _, ok := out.nextChunk(); ok {
		t.Fatal("chunk dispatched while session open still in flight")
	}

	// Close clears chunks and marks close=true; reopen clears close and schedules open2.
	if removed := out.closeSession(key); len(removed) != 1 || removed[0] != 1 {
		t.Fatalf("closeSession removed = %v, want [1]", removed)
	}
	out.openSession(peerOpenSession{channelID: "ch", messageID: "m"})
	out.enqueueChunk(peerSendChunk{channelID: "ch", messageID: "m", handle: 2})

	// Completing open1 while open2 is pending must NOT mark streamReady.
	out.markOpened(key, open1.openGen, true)
	if _, ok := out.nextChunk(); ok {
		t.Fatal("chunk dispatched before replacement open completed")
	}

	open2 := nextCtrlEvent(t, &out).(peerOpenSession)
	out.markOpened(key, open2.openGen, true)
	got, ok := out.nextChunk()
	if !ok || got.handle != 2 {
		t.Fatalf("nextChunk = (%#v, %v), want handle 2", got, ok)
	}

	// Closing after open1 leaves open=true/opening=false -> close IS emitted when no reopen.
	out.closeSession(key)
	if ev := nextCtrlEvent(t, &out); ev != (peerCloseSession)(key) {
		t.Fatalf("close = %#v, want peerCloseSession", ev)
	}
}

func TestOutStateChunkRoundRobinAndCancel(t *testing.T) {
	var out outState
	out.openSession(peerOpenSession{channelID: "ch", messageID: "m1"})
	out.openSession(peerOpenSession{channelID: "ch", messageID: "m2"})
	openAndMarkReady(t, &out, "m1")
	openAndMarkReady(t, &out, "m2")

	for h := range ChunkHandle(3) {
		out.enqueueChunk(peerSendChunk{channelID: "ch", messageID: "m1", handle: 10 + h})
		out.enqueueChunk(peerSendChunk{channelID: "ch", messageID: "m2", handle: 20 + h})
	}
	// Cancel handle 11 from m1 before dequeuing.
	removed := out.cancelChunks(sessionKey{channelID: "ch", messageID: "m1"}, []ChunkHandle{11})
	if len(removed) != 1 || removed[0] != 11 {
		t.Fatalf("cancelChunks = %v, want [11]", removed)
	}

	var got []ChunkHandle
	for c, ok := out.nextChunk(); ok; c, ok = out.nextChunk() {
		got = append(got, c.handle)
	}
	// Round-robin alternates m1 and m2: 10, 20, 12, 21, 22.
	want := []ChunkHandle{10, 20, 12, 21, 22}
	if len(got) != len(want) {
		t.Fatalf("order = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("order = %v, want %v", got, want)
		}
	}

	// dropSessionChunks drops remaining queued chunks without closing the session.
	out.enqueueChunk(peerSendChunk{channelID: "ch", messageID: "m1", handle: 99})
	if dropped := out.dropSessionChunks(sessionKey{channelID: "ch", messageID: "m1"}); len(dropped) != 1 || dropped[0] != 99 {
		t.Fatalf("dropSessionChunks = %v, want [99]", dropped)
	}
	if _, ok := out.nextChunk(); ok {
		t.Fatal("chunk remained after dropSessionChunks")
	}
}
