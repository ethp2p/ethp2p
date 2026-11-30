package broadcast

import (
	"fmt"
	"testing"
)

func drainPeerCmdsIntoState(p *PeerConn, st *peerLoopState) {
	for {
		select {
		case cmd := <-p.cmds:
			switch c := cmd.(type) {
			case cmdHandshakeAck:
				st.ctrl.syncLocal(p.announced, c.localChannels)
			default:
				p.handleCmd(st, cmd)
			}
		default:
			return
		}
	}
}

func TestCtrlOutPhaseOrder(t *testing.T) {
	ctrl := newCtrlOutState()
	ctrl.announceInitial([]ChannelID{"channel"})

	ctrl.openSession(peerOpenSession{channelID: "channel", messageID: "stream"})
	if _, ok := nextCtrlEvent(t, ctrl).(peerOpenSession); !ok {
		t.Fatal("missing stream open")
	}
	ctrl.openSession(peerOpenSession{channelID: "channel", messageID: "closing"})
	if _, ok := nextCtrlEvent(t, ctrl).(peerOpenSession); !ok {
		t.Fatal("missing closing-session open")
	}

	ctrl.closeSession(sessionKey{channelID: "channel", messageID: "closing"})
	ctrl.announce("channel", false)
	ctrl.announce("channel", true)
	ctrl.openSession(peerOpenSession{channelID: "channel", messageID: "opening"})
	ctrl.closeSessionStream(sessionKey{channelID: "channel", messageID: "stream"})
	if !ctrl.setRouting(peerSendRouting{channelID: "channel", messageID: "stream", update: []byte{1}}) {
		t.Fatal("routing update ignored for open session")
	}

	if event := nextCtrlEvent(t, ctrl); event != (peerCloseSession{channelID: "channel", messageID: "closing"}) {
		t.Fatalf("phase 1 = %#v, want session close", event)
	}
	if event := nextCtrlEvent(t, ctrl); event != (peerUnsubscribe{channelID: "channel"}) {
		t.Fatalf("phase 2 = %#v, want channel unsubscribe", event)
	}
	if event := nextCtrlEvent(t, ctrl); event != (peerSubscribe{channelID: "channel"}) {
		t.Fatalf("phase 3 = %#v, want channel subscribe", event)
	}
	if event := nextCtrlEvent(t, ctrl); event.(peerOpenSession).messageID != "opening" {
		t.Fatalf("phase 4 = %#v, want session open", event)
	}
	if event := nextCtrlEvent(t, ctrl); event != (peerCloseStream{channelID: "channel", messageID: "stream"}) {
		t.Fatalf("phase 5 = %#v, want close-stream", event)
	}
	if event := nextCtrlEvent(t, ctrl); event.(peerSendRouting).update[0] != 1 {
		t.Fatalf("phase 6 = %#v, want routing update", event)
	}
	if _, ok := ctrl.next(); ok {
		t.Fatal("unexpected control event after all phases")
	}
}

func TestLifecycleElisionAndCloseStreamRetention(t *testing.T) {
	ctrl := newCtrlOutState()
	// Closing a session whose open was never sent, or that was never opened
	// at all, sends nothing.
	ctrl.openSession(peerOpenSession{messageID: "discard"})
	ctrl.closeSession(sessionKey{messageID: "discard"})
	ctrl.closeSession(sessionKey{messageID: "unknown"})
	ctrl.openSession(peerOpenSession{messageID: "keep"})
	ctrl.closeSessionStream(sessionKey{messageID: "keep"})
	first, ok := ctrl.next()
	if !ok || first.(peerOpenSession).messageID != "keep" {
		t.Fatalf("first = %#v", first)
	}
	second, ok := ctrl.next()
	if !ok || second.(peerCloseStream).messageID != "keep" {
		t.Fatalf("second = %#v", second)
	}
	ctrl.closeSession(sessionKey{messageID: "keep"})
	if ev, ok := ctrl.next(); !ok || ev != (peerCloseSession{messageID: "keep"}) {
		t.Fatalf("close after open = %#v, %v", ev, ok)
	}
	if _, ok := ctrl.next(); ok {
		t.Fatal("ctrl state retained closed session")
	}
}

func TestLifecycleRetirementOrderAndBound(t *testing.T) {
	p := testPeer("peer")
	defer p.Close()
	st := newPeerLoopState(p.ctx)
	tr := newTestChannel(make(chan channelEvent, 8))
	sessions := make([]*session[*testChunk, *testRouting], 100)
	for i := range sessions {
		s := tr.newSession(MessageID(fmt.Sprint(i)), nil, false, newMockStrategy())
		sessions[i] = s
		s.handlePeerAttached(p)
		drainPeerCmdsIntoState(p, st)
		if _, ok := nextCtrlEvent(t, st.ctrl).(peerOpenSession); !ok {
			t.Fatal("missing open")
		}
	}
	// Live outbound state remains one entry per attached session, regardless
	// of whether its close transition has reached the control loop yet.
	for _, s := range sessions {
		s.handlePeerDropped(p.id)
		drainPeerCmdsIntoState(p, st)
	}
	_, retained := ctrlStateCounts(st.ctrl)
	if retained > len(sessions) {
		t.Fatalf("retained %d session states for %d attachments", retained, len(sessions))
	}
	if len(st.chunkSessions) != 0 || len(st.chunkOrder) != 0 {
		t.Fatalf("dropped sessions retained chunk queues: map=%d order=%d", len(st.chunkSessions), len(st.chunkOrder))
	}
	var closes []peerCtrlEvent
	for event, ok := st.ctrl.next(); ok; event, ok = st.ctrl.next() {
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
	drainPeerCmdsIntoState(p, st)
	first := nextCtrlEvent(t, st.ctrl)
	s.handlePeerDropped(p.id)
	s.handlePeerAttached(p)
	drainPeerCmdsIntoState(p, st)
	second := nextCtrlEvent(t, st.ctrl)
	if first.(peerOpenSession).messageID != s.messageID || second.(peerOpenSession).messageID != s.messageID {
		t.Fatal("reopen did not replace the closed generation")
	}
	if _, ok := st.ctrl.next(); ok {
		t.Fatal("reopen retained the superseded close")
	}
	for _, s := range sessions {
		s.Close()
	}
}

// Routing updates are snapshots: enqueuing one drops its queued predecessors
// for the same session, and an unsubscribe purges the channel's queued
// updates while the retire/re-enrol pair and the post-subscribe snapshot are
// retained.
func TestLifecycleRoutingCoalescing(t *testing.T) {
	ctrl := newCtrlOutState()
	if ctrl.setRouting(peerSendRouting{channelID: "ch", messageID: "missing", update: []byte{0}}) {
		t.Fatal("routing update created a missing session")
	}
	ctrl.announceInitial([]ChannelID{"ch"})
	ctrl.openSession(peerOpenSession{channelID: "ch", messageID: "m"})
	ctrl.openSession(peerOpenSession{channelID: "ch", messageID: "n"})
	if _, ok := nextCtrlEvent(t, ctrl).(peerOpenSession); !ok {
		t.Fatal("missing first session open")
	}
	if _, ok := nextCtrlEvent(t, ctrl).(peerOpenSession); !ok {
		t.Fatal("missing second session open")
	}
	for _, data := range []byte{1, 2, 3} {
		if !ctrl.setRouting(peerSendRouting{channelID: "ch", messageID: "m", update: []byte{data}}) {
			t.Fatal("routing update ignored for open session")
		}
	}
	ctrl.setRouting(peerSendRouting{channelID: "ch", messageID: "n", update: []byte{8}})
	ctrl.announce("ch", false)
	ctrl.announce("ch", true)
	if !ctrl.setRouting(peerSendRouting{channelID: "ch", messageID: "m", update: []byte{4}}) {
		t.Fatal("routing update ignored after re-enrolment")
	}

	if ev := nextCtrlEvent(t, ctrl); ev != (peerUnsubscribe{channelID: "ch"}) {
		t.Fatalf("first = %T, want peerUnsubscribe", ev)
	}
	if ev := nextCtrlEvent(t, ctrl); ev != (peerSubscribe{channelID: "ch"}) {
		t.Fatalf("second = %T, want peerSubscribe", ev)
	}
	ev := nextCtrlEvent(t, ctrl)
	if routing, ok := ev.(peerSendRouting); !ok || len(routing.update) != 1 || routing.update[0] != 4 {
		t.Fatalf("third = %#v, want routing update 4", ev)
	}
	if _, ok := ctrl.next(); ok {
		t.Fatal("state retained superseded or unsubscribed routing updates")
	}

	// Latest-only is per session: a second message keeps its own snapshot.
	ctrl.setRouting(peerSendRouting{channelID: "ch", messageID: "m", update: []byte{5}})
	ctrl.setRouting(peerSendRouting{channelID: "ch", messageID: "m", update: []byte{6}})
	ctrl.setRouting(peerSendRouting{channelID: "ch", messageID: "n", update: []byte{7}})
	for _, want := range []byte{6, 7} {
		ev := nextCtrlEvent(t, ctrl)
		if routing, ok := ev.(peerSendRouting); !ok || len(routing.update) != 1 || routing.update[0] != want {
			t.Fatalf("next = %#v, want routing update %d", ev, want)
		}
	}
}
