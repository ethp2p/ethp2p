package broadcast

import (
	"fmt"
	"testing"
)

func TestCtrlOutPhaseOrder(t *testing.T) {
	p := testPeer("peer")
	defer p.Close()
	p.ctrlState.announceInitial([]ChannelID{"channel"})

	p.ctrlState.openSession(peerOpenSession{channelID: "channel", messageID: "stream"})
	if _, ok := nextCtrlEvent(t, p).(peerOpenSession); !ok {
		t.Fatal("missing stream open")
	}
	p.ctrlState.openSession(peerOpenSession{channelID: "channel", messageID: "closing"})
	if _, ok := nextCtrlEvent(t, p).(peerOpenSession); !ok {
		t.Fatal("missing closing-session open")
	}

	p.ctrlState.closeSession(sessionKey{channelID: "channel", messageID: "closing"})
	p.ctrlState.announce("channel", false)
	p.ctrlState.announce("channel", true)
	p.ctrlState.openSession(peerOpenSession{channelID: "channel", messageID: "opening"})
	p.ctrlState.closeSessionStream(sessionKey{channelID: "channel", messageID: "stream"})
	if !p.ctrlState.setRouting(peerSendRouting{channelID: "channel", messageID: "stream", update: []byte{1}}) {
		t.Fatal("routing update ignored for open session")
	}

	if event := nextCtrlEvent(t, p); event != (peerCloseSession{channelID: "channel", messageID: "closing"}) {
		t.Fatalf("phase 1 = %#v, want session close", event)
	}
	if event := nextCtrlEvent(t, p); event != (peerUnsubscribe{channelID: "channel"}) {
		t.Fatalf("phase 2 = %#v, want channel unsubscribe", event)
	}
	if event := nextCtrlEvent(t, p); event != (peerSubscribe{channelID: "channel"}) {
		t.Fatalf("phase 3 = %#v, want channel subscribe", event)
	}
	if event := nextCtrlEvent(t, p); event.(peerOpenSession).messageID != "opening" {
		t.Fatalf("phase 4 = %#v, want session open", event)
	}
	if event := nextCtrlEvent(t, p); event != (peerCloseStream{channelID: "channel", messageID: "stream"}) {
		t.Fatalf("phase 5 = %#v, want close-stream", event)
	}
	if event := nextCtrlEvent(t, p); event.(peerSendRouting).update[0] != 1 {
		t.Fatalf("phase 6 = %#v, want routing update", event)
	}
	if _, ok := p.ctrlState.next(); ok {
		t.Fatal("unexpected control event after all phases")
	}
}

func TestLifecycleElisionAndCloseStreamRetention(t *testing.T) {
	p := testPeer("peer")
	defer p.cancel(nil)
	// Closing a session whose open was never sent, or that was never opened
	// at all, sends nothing.
	p.ctrlState.openSession(peerOpenSession{messageID: "discard"})
	p.ctrlState.closeSession(sessionKey{messageID: "discard"})
	p.ctrlState.closeSession(sessionKey{messageID: "unknown"})
	p.ctrlState.openSession(peerOpenSession{messageID: "keep"})
	p.ctrlState.closeSessionStream(sessionKey{messageID: "keep"})
	first, ok := p.ctrlState.next()
	if !ok || first.(peerOpenSession).messageID != "keep" {
		t.Fatalf("first = %#v", first)
	}
	second, ok := p.ctrlState.next()
	if !ok || second.(peerCloseStream).messageID != "keep" {
		t.Fatalf("second = %#v", second)
	}
	p.ctrlState.closeSession(sessionKey{messageID: "keep"})
	p.Close()
	p.ctrlState.openSession(peerOpenSession{messageID: "late"})
	if _, ok := p.ctrlState.next(); ok {
		t.Fatal("closed peer retained outbound control state")
	}
}

func TestLifecycleRetirementOrderAndBound(t *testing.T) {
	p := testPeer("peer")
	defer p.Close()
	tr := newTestChannel(make(chan channelEvent, 8))
	sessions := make([]*session[*testChunk, *testRouting], 100)
	for i := range sessions {
		s := tr.newSession(MessageID(fmt.Sprint(i)), nil, false, newMockStrategy())
		sessions[i] = s
		s.handlePeerAttached(p)
		if _, ok := nextCtrlEvent(t, p).(peerOpenSession); !ok {
			t.Fatal("missing open")
		}
	}
	// Live outbound state remains one entry per attached session, regardless
	// of whether its close transition has reached the control loop yet.
	for _, s := range sessions {
		s.handlePeerDropped(p.id)
	}
	_, retained := ctrlStateCounts(p.ctrlState)
	if retained > len(sessions) {
		t.Fatalf("retained %d session states for %d attachments", retained, len(sessions))
	}
	var closes []peerCtrlEvent
	for event, ok := p.ctrlState.next(); ok; event, ok = p.ctrlState.next() {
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
	first := nextCtrlEvent(t, p)
	s.handlePeerDropped(p.id)
	s.handlePeerAttached(p)
	second := nextCtrlEvent(t, p)
	if first.(peerOpenSession).messageID != s.messageID || second.(peerOpenSession).messageID != s.messageID {
		t.Fatal("reopen did not replace the closed generation")
	}
	if _, ok := p.ctrlState.next(); ok {
		t.Fatal("reopen retained the superseded close")
	}
	for _, s := range sessions {
		s.Close()
	}
	p.Close()
	_, retained = ctrlStateCounts(p.ctrlState)
	if retained != 0 {
		t.Fatalf("peer disposal retained %d session states", retained)
	}
}

// Routing updates are snapshots: enqueuing one drops its queued predecessors
// for the same session, and an unsubscribe purges the channel's queued
// updates while the retire/re-enrol pair and the post-subscribe snapshot are
// retained.
func TestLifecycleRoutingCoalescing(t *testing.T) {
	p := testPeer("peer")
	defer p.cancel(nil)
	if p.ctrlState.setRouting(peerSendRouting{channelID: "ch", messageID: "missing", update: []byte{0}}) {
		t.Fatal("routing update created a missing session")
	}
	p.ctrlState.announceInitial([]ChannelID{"ch"})
	p.ctrlState.openSession(peerOpenSession{channelID: "ch", messageID: "m"})
	p.ctrlState.openSession(peerOpenSession{channelID: "ch", messageID: "n"})
	if _, ok := nextCtrlEvent(t, p).(peerOpenSession); !ok {
		t.Fatal("missing first session open")
	}
	if _, ok := nextCtrlEvent(t, p).(peerOpenSession); !ok {
		t.Fatal("missing second session open")
	}
	for _, data := range []byte{1, 2, 3} {
		if !p.ctrlState.setRouting(peerSendRouting{channelID: "ch", messageID: "m", update: []byte{data}}) {
			t.Fatal("routing update ignored for open session")
		}
	}
	p.ctrlState.setRouting(peerSendRouting{channelID: "ch", messageID: "n", update: []byte{8}})
	p.ctrlState.announce("ch", false)
	p.ctrlState.announce("ch", true)
	if !p.ctrlState.setRouting(peerSendRouting{channelID: "ch", messageID: "m", update: []byte{4}}) {
		t.Fatal("routing update ignored after re-enrolment")
	}

	if ev := nextCtrlEvent(t, p); ev != (peerUnsubscribe{channelID: "ch"}) {
		t.Fatalf("first = %T, want peerUnsubscribe", ev)
	}
	if ev := nextCtrlEvent(t, p); ev != (peerSubscribe{channelID: "ch"}) {
		t.Fatalf("second = %T, want peerSubscribe", ev)
	}
	ev := nextCtrlEvent(t, p)
	if routing, ok := ev.(peerSendRouting); !ok || len(routing.update) != 1 || routing.update[0] != 4 {
		t.Fatalf("third = %#v, want routing update 4", ev)
	}
	if _, ok := p.ctrlState.next(); ok {
		t.Fatal("state retained superseded or unsubscribed routing updates")
	}

	// Latest-only is per session: a second message keeps its own snapshot.
	p.ctrlState.setRouting(peerSendRouting{channelID: "ch", messageID: "m", update: []byte{5}})
	p.ctrlState.setRouting(peerSendRouting{channelID: "ch", messageID: "m", update: []byte{6}})
	p.ctrlState.setRouting(peerSendRouting{channelID: "ch", messageID: "n", update: []byte{7}})
	for _, want := range []byte{6, 7} {
		ev := nextCtrlEvent(t, p)
		if routing, ok := ev.(peerSendRouting); !ok || len(routing.update) != 1 || routing.update[0] != want {
			t.Fatalf("next = %#v, want routing update %d", ev, want)
		}
	}
}
