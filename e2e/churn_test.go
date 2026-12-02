package e2e_test

import (
	"bytes"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/broadcast/whole"
)

func TestPeerChurnReconnectDuringServingWindow(t *testing.T) {
	ctx := testCtx(t)

	origin := newNode(t)
	reconnector := newNode(t)
	latePeer := newNode(t)

	const (
		rsTopic    broadcast.TopicID = "churn-rs"
		wholeTopic broadcast.TopicID = "churn-whole"
	)

	joinTopics := func(n *e2eNode) (*broadcast.Topic, *broadcast.Topic) {
		tRS, err := n.eng.Join(rsTopic, broadcast.TopicConfig{Scheme: mustRSScheme(t, 4, 4)})
		if err != nil {
			t.Fatal(err)
		}
		tW, err := n.eng.Join(wholeTopic, broadcast.TopicConfig{Scheme: whole.NewScheme()})
		if err != nil {
			t.Fatal(err)
		}
		return tRS, tW
	}

	rsOrigin, wOrigin := joinTopics(origin)
	rsRecon, wRecon := joinTopics(reconnector)
	rsLate, wLate := joinTopics(latePeer)

	// Generation 1: establish connection between origin and reconnector and exchange baseline object.
	gen1 := connect(t, ctx, origin, reconnector)
	waitTopicPeers(t, ctx, rsOrigin, reconnector.id)
	waitTopicPeers(t, ctx, rsRecon, origin.id)
	waitTopicPeers(t, ctx, wOrigin, reconnector.id)
	waitTopicPeers(t, ctx, wRecon, origin.id)

	baseID, baseData := makeObject(401, 8<<10)
	if err := rsOrigin.Publish(ctx, broadcast.Object{ID: baseID, Data: baseData}, broadcast.PublishOptions{}); err != nil {
		t.Fatalf("Publish baseline: %v", err)
	}
	if err := receiveExact(t, ctx, rsRecon, baseID, baseData).Accept(); err != nil {
		t.Fatalf("Accept baseline: %v", err)
	}

	// Disconnect reconnector cleanly and wait for both sides to drop the peer.
	if !origin.stack.Disconnect(reconnector.id, gen1.Conn) {
		t.Fatalf("Disconnect(gen1=%d) returned false", gen1.Conn)
	}
	waitTopicPeers(t, ctx, rsOrigin)
	waitTopicPeers(t, ctx, rsRecon)
	waitTopicPeers(t, ctx, wOrigin)
	waitTopicPeers(t, ctx, wRecon)
	waitUntil(t, ctx, "origin stack peers empty after disconnect", func() bool {
		return len(origin.stack.Peers()) == 0
	})

	// Publish active objects with ample serving window while reconnector is offline
	// and latePeer has never connected yet.
	serveUntil := time.Now().Add(30 * time.Second)
	rsID, rsData := makeObject(402, 32<<10)
	if err := rsOrigin.Publish(ctx, broadcast.Object{ID: rsID, Data: rsData}, broadcast.PublishOptions{ServeUntil: serveUntil}); err != nil {
		t.Fatalf("Publish RS while disconnected: %v", err)
	}
	wID, wData := makeObject(403, 6<<10)
	if err := wOrigin.Publish(ctx, broadcast.Object{ID: wID, Data: wData}, broadcast.PublishOptions{ServeUntil: serveUntil}); err != nil {
		t.Fatalf("Publish whole while disconnected: %v", err)
	}

	// Generation 2: reconnector dials back in; latePeer connects for the first time.
	gen2 := connect(t, ctx, origin, reconnector)
	if gen2.Conn == gen1.Conn {
		t.Fatalf("expected fresh ConnID after reconnect, still got %d", gen2.Conn)
	}
	_ = connect(t, ctx, latePeer, origin)

	waitTopicPeers(t, ctx, rsOrigin, reconnector.id, latePeer.id)
	waitTopicPeers(t, ctx, wOrigin, reconnector.id, latePeer.id)
	waitTopicPeers(t, ctx, rsRecon, origin.id)
	waitTopicPeers(t, ctx, rsLate, origin.id)

	// Reconnected peer already holds baseID from generation 1 (so it must not be
	// redelivered) and receives the newly published rsID and wID over generation 2.
	if err := receiveExact(t, ctx, rsRecon, rsID, rsData).Accept(); err != nil {
		t.Fatalf("reconnector RS Accept: %v", err)
	}
	if err := receiveExact(t, ctx, wRecon, wID, wData).Accept(); err != nil {
		t.Fatalf("reconnector Whole Accept: %v", err)
	}

	// Late-dialing peer receives all currently active serving-window RS objects
	// (baseID and rsID, in any order) plus the active whole object (wID).
	wantRS := map[broadcast.ObjectID][]byte{
		baseID: baseData,
		rsID:   rsData,
	}
	gotLateRS := make(map[broadcast.ObjectID]bool, 2)
	for range 2 {
		d, err := rsLate.Receive(ctx)
		if err != nil {
			t.Fatalf("latePeer RS Receive: %v", err)
		}
		exp, ok := wantRS[d.ID]
		if !ok {
			t.Fatalf("latePeer received unexpected RS object %x", d.ID[:4])
		}
		if !bytes.Equal(d.Data, exp) {
			t.Fatalf("latePeer RS payload mismatch for %x", d.ID[:4])
		}
		if err := d.Accept(); err != nil {
			t.Fatalf("latePeer RS Accept: %v", err)
		}
		gotLateRS[d.ID] = true
	}
	if len(gotLateRS) != 2 {
		t.Fatalf("latePeer received %d distinct RS objects, want 2", len(gotLateRS))
	}
	if err := receiveExact(t, ctx, wLate, wID, wData).Accept(); err != nil {
		t.Fatalf("latePeer Whole Accept: %v", err)
	}

	// Stale generation handle must be ignored without disrupting generation 2,
	// and peer counts must reflect exactly 2 active peers (no stale handle leaks).
	if origin.stack.Disconnect(reconnector.id, gen1.Conn) {
		t.Fatalf("stale Disconnect(gen1=%d) unexpectedly succeeded", gen1.Conn)
	}
	if got := len(origin.stack.Peers()); got != 2 {
		t.Fatalf("origin stack peer count = %d, want 2", got)
	}
	if got := rsOrigin.Stats().Peers; got != 2 {
		t.Fatalf("origin topic peer count = %d, want 2", got)
	}

	// Post-stale-disconnect object still flows over generation 2.
	postID, postData := makeObject(404, 4<<10)
	if err := rsOrigin.Publish(ctx, broadcast.Object{ID: postID, Data: postData}, broadcast.PublishOptions{}); err != nil {
		t.Fatalf("Publish post-stale-disconnect: %v", err)
	}
	if err := receiveExact(t, ctx, rsRecon, postID, postData).Accept(); err != nil {
		t.Fatalf("reconnector post Accept: %v", err)
	}
	if err := receiveExact(t, ctx, rsLate, postID, postData).Accept(); err != nil {
		t.Fatalf("latePeer post Accept: %v", err)
	}
}

func TestPeerDisconnectMidSessionDoesNotDisruptPeers(t *testing.T) {
	ctx := testCtx(t)

	origin := newNode(t)
	leaving := newNode(t, withManualClose())
	staying := newNode(t)

	const topicID broadcast.TopicID = "churn-mid-session"
	tOrigin, err := origin.eng.Join(topicID, broadcast.TopicConfig{Scheme: mustRSScheme(t, 4, 4)})
	if err != nil {
		t.Fatal(err)
	}
	tLeaving, err := leaving.eng.Join(topicID, broadcast.TopicConfig{Scheme: mustRSScheme(t, 4, 4)})
	if err != nil {
		t.Fatal(err)
	}
	tStaying, err := staying.eng.Join(topicID, broadcast.TopicConfig{Scheme: mustRSScheme(t, 4, 4)})
	if err != nil {
		t.Fatal(err)
	}

	_ = connect(t, ctx, origin, leaving)
	_ = connect(t, ctx, origin, staying)
	waitTopicPeers(t, ctx, tOrigin, leaving.id, staying.id)
	waitTopicPeers(t, ctx, tLeaving, origin.id)
	waitTopicPeers(t, ctx, tStaying, origin.id)

	// Shut down one peer completely; origin must remove it cleanly and still serve staying peer.
	leaving.close(false)
	waitTopicPeers(t, ctx, tOrigin, staying.id)
	waitUntil(t, ctx, "origin stack sees only staying peer", func() bool {
		peers := origin.stack.Peers()
		return len(peers) == 1 && peers[0].ID == staying.id
	})

	objID, objData := makeObject(410, 16<<10)
	if err := tOrigin.Publish(ctx, broadcast.Object{ID: objID, Data: objData}, broadcast.PublishOptions{}); err != nil {
		t.Fatalf("Publish after peer departure: %v", err)
	}
	if err := receiveExact(t, ctx, tStaying, objID, objData).Accept(); err != nil {
		t.Fatalf("staying Accept: %v", err)
	}
	if _, err := ethp2p.DialRecord(ctx, origin.stack, staying.rec); err != nil {
		t.Fatalf("DialRecord existing peer failed: %v", err)
	}
}
