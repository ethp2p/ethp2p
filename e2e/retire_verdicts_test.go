package e2e_test

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/broadcast/whole"
)

func TestRetireStopsServingCancelsOutboundAndLateAccept(t *testing.T) {
	t.Run("CancelsInFlightOutbound", func(t *testing.T) {
		ctx := testCtx(t)

		// Sender with 1 outbound slot and a 1 MiB whole object (> 512 KiB QUIC stream
		// initial window) so the outbound write blocks while receiver is parked in Admit.
		sender := newNode(t, withLimits(broadcast.Limits{MaxOutboundPerPeer: 1}))
		receiver := newNode(t)

		const topicID broadcast.TopicID = "retire-cancel-outbound"
		bigID, bigData := makeObject(501, 1<<20)

		admitEntered := make(chan struct{}, 1)
		admitRelease := make(chan struct{})
		releaseAdmit := sync.OnceFunc(func() { close(admitRelease) })
		t.Cleanup(releaseAdmit)

		tSend, err := sender.eng.Join(topicID, broadcast.TopicConfig{Scheme: whole.NewScheme()})
		if err != nil {
			t.Fatal(err)
		}
		tRecv, err := receiver.eng.Join(topicID, broadcast.TopicConfig{
			Scheme: whole.NewScheme(),
			Admit: func(admitCtx context.Context, offer broadcast.Offer) (time.Time, error) {
				if offer.ID == bigID {
					select {
					case admitEntered <- struct{}{}:
					default:
					}
					select {
					case <-admitRelease:
					case <-admitCtx.Done():
						return time.Time{}, admitCtx.Err()
					}
				}
				return time.Now().Add(30 * time.Second), nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}

		connect(t, ctx, sender, receiver)
		waitTopicPeers(t, ctx, tSend, receiver.id)
		waitTopicPeers(t, ctx, tRecv, sender.id)

		if err := tSend.Publish(ctx, broadcast.Object{ID: bigID, Data: bigData}, broadcast.PublishOptions{}); err != nil {
			t.Fatalf("Publish bigID: %v", err)
		}

		select {
		case <-admitEntered:
		case <-ctx.Done():
			t.Fatal("timed out waiting for receiver Admit to intercept bigID")
		}

		// Retire while the outbound stream is blocked mid-flight.
		tSend.Retire(bigID)

		waitUntil(t, ctx, "sender reports SendCancelled for retired in-flight object", func() bool {
			return sender.obs.sentWithOutcome(topicID, bigID, broadcast.SendCancelled) >= 1
		})
		releaseAdmit()

		if st := tSend.Stats(); st.ActiveSessions != 0 {
			t.Fatalf("ActiveSessions after Retire = %d, want 0", st.ActiveSessions)
		}
		if err := tSend.Publish(ctx, broadcast.Object{ID: bigID, Data: bigData}, broadcast.PublishOptions{}); !errors.Is(err, broadcast.ErrRetired) {
			t.Fatalf("re-Publish after Retire = %v, want ErrRetired", err)
		}

		// Subsequent object delivers cleanly while retired bigID was never decoded.
		okID, okData := makeObject(502, 2048)
		if err := tSend.Publish(ctx, broadcast.Object{ID: okID, Data: okData}, broadcast.PublishOptions{}); err != nil {
			t.Fatalf("Publish okID: %v", err)
		}
		if err := receiveExact(t, ctx, tRecv, okID, okData).Accept(); err != nil {
			t.Fatalf("Accept okID: %v", err)
		}
		if got := receiver.obs.decodedCount(topicID, bigID); got != 0 {
			t.Fatalf("receiver decoded retired object %d times, want 0", got)
		}
	})

	t.Run("LateAcceptReturnsErrRetiredDataIntactAndStopsServing", func(t *testing.T) {
		ctx := testCtx(t)

		origin := newNode(t)
		relay := newNode(t)
		leaf := newNode(t)
		late := newNode(t)

		const topicID broadcast.TopicID = "retire-late-accept"
		join := func(n *e2eNode) *broadcast.Topic {
			tp, err := n.eng.Join(topicID, broadcast.TopicConfig{
				Scheme: mustRSScheme(t, 4, 4),
				Relay:  broadcast.AfterValidation,
			})
			if err != nil {
				t.Fatal(err)
			}
			return tp
		}

		tOrigin := join(origin)
		tRelay := join(relay)
		tLeaf := join(leaf)
		tLate := join(late)

		connect(t, ctx, origin, relay)
		connect(t, ctx, relay, leaf)
		waitTopicPeers(t, ctx, tOrigin, relay.id)
		waitTopicPeers(t, ctx, tRelay, origin.id, leaf.id)
		waitTopicPeers(t, ctx, tLeaf, relay.id)

		objID, objData := makeObject(510, 16<<10)
		if err := tOrigin.Publish(ctx, broadcast.Object{ID: objID, Data: objData}, broadcast.PublishOptions{}); err != nil {
			t.Fatalf("Publish objID: %v", err)
		}

		d := receiveExact(t, ctx, tRelay, objID, objData)

		// Retire on relay before calling Accept().
		tRelay.Retire(objID)

		if err := d.Accept(); !errors.Is(err, broadcast.ErrRetired) {
			t.Fatalf("late Accept() after Retire = %v, want ErrRetired", err)
		}
		// Delivery.Data must remain intact for local import even after ErrRetired.
		if !bytes.Equal(d.Data, objData) {
			t.Fatal("Delivery.Data corrupted after Retire/ErrRetired")
		}

		// Causal barrier on relay -> leaf proves relay did not resurrect serving for objID.
		barID, barData := makeObject(511, 2048)
		if err := tRelay.Publish(ctx, broadcast.Object{ID: barID, Data: barData}, broadcast.PublishOptions{}); err != nil {
			t.Fatalf("relay Publish barrier: %v", err)
		}
		if err := receiveExact(t, ctx, tLeaf, barID, barData).Accept(); err != nil {
			t.Fatalf("leaf Accept barrier: %v", err)
		}
		if got := leaf.obs.recvCount(topicID, objID); got != 0 {
			t.Fatalf("leaf received %d pieces of retired object, want 0", got)
		}

		// Retire on origin also stops serving to peers that connect afterward.
		tOrigin.Retire(objID)
		connect(t, ctx, origin, late)
		waitTopicPeers(t, ctx, tOrigin, relay.id, late.id)
		waitTopicPeers(t, ctx, tLate, origin.id)

		bar2ID, bar2Data := makeObject(512, 2048)
		if err := tOrigin.Publish(ctx, broadcast.Object{ID: bar2ID, Data: bar2Data}, broadcast.PublishOptions{}); err != nil {
			t.Fatalf("origin Publish barrier2: %v", err)
		}
		if err := receiveExact(t, ctx, tLate, bar2ID, bar2Data).Accept(); err != nil {
			t.Fatalf("late Accept barrier2: %v", err)
		}
		if got := late.obs.recvCount(topicID, objID); got != 0 {
			t.Fatalf("late peer received %d pieces of retired object, want 0", got)
		}
	})
}

func TestDeliveryVerdictsRejectEmitsFaultAndIgnoreSuppresses(t *testing.T) {
	ctx := testCtx(t)

	origin := newNode(t)
	relay := newNode(t)
	leaf := newNode(t)

	const topicID broadcast.TopicID = "verdicts-faults"

	badObjID, badObjData := makeObject(520, 8<<10)
	ignoredObjID, ignoredObjData := makeObject(521, 8<<10)
	notWantedID, notWantedData := makeObject(522, 4<<10)
	badOfferID, badOfferData := makeObject(523, 4<<10)
	goodObjID, goodObjData := makeObject(524, 8<<10)

	rejectErr := errors.New("application state transition invalid")
	badOfferErr := errors.New("forged offer evidence")

	faultCh := make(chan broadcast.Fault, 16)
	notWantedSeen := make(chan struct{}, 1)

	tOrigin, err := origin.eng.Join(topicID, broadcast.TopicConfig{
		Scheme: mustRSScheme(t, 4, 4),
		Relay:  broadcast.AfterValidation,
	})
	if err != nil {
		t.Fatal(err)
	}
	tRelay, err := relay.eng.Join(topicID, broadcast.TopicConfig{
		Scheme: mustRSScheme(t, 4, 4),
		Relay:  broadcast.AfterValidation,
		Admit: func(_ context.Context, offer broadcast.Offer) (time.Time, error) {
			switch offer.ID {
			case notWantedID:
				select {
				case notWantedSeen <- struct{}{}:
				default:
				}
				return time.Time{}, broadcast.ErrNotWanted
			case badOfferID:
				return time.Time{}, broadcast.Invalid(badOfferErr)
			default:
				return time.Now().Add(30 * time.Second), nil
			}
		},
		OnFault: func(f broadcast.Fault) { faultCh <- f },
	})
	if err != nil {
		t.Fatal(err)
	}
	tLeaf, err := leaf.eng.Join(topicID, broadcast.TopicConfig{
		Scheme: mustRSScheme(t, 4, 4),
		Relay:  broadcast.AfterValidation,
	})
	if err != nil {
		t.Fatal(err)
	}

	connect(t, ctx, origin, relay)
	connect(t, ctx, relay, leaf)
	waitTopicPeers(t, ctx, tOrigin, relay.id)
	waitTopicPeers(t, ctx, tRelay, origin.id, leaf.id)
	waitTopicPeers(t, ctx, tLeaf, relay.id)

	// 1. Delivery.Reject emits attributable FaultInvalidObject and suppresses forwarding.
	if err := tOrigin.Publish(ctx, broadcast.Object{ID: badObjID, Data: badObjData}, broadcast.PublishOptions{}); err != nil {
		t.Fatal(err)
	}
	dBad := receiveExact(t, ctx, tRelay, badObjID, badObjData)
	dBad.Reject(rejectErr)

	select {
	case f := <-faultCh:
		if f.Peer != origin.id || f.Topic != topicID || f.Object != badObjID || f.Kind != broadcast.FaultInvalidObject || !errors.Is(f.Err, rejectErr) {
			t.Fatalf("unexpected Reject fault: %+v", f)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for FaultInvalidObject from Reject")
	}

	// 2. Delivery.Ignore suppresses forwarding with zero fault.
	if err := tOrigin.Publish(ctx, broadcast.Object{ID: ignoredObjID, Data: ignoredObjData}, broadcast.PublishOptions{}); err != nil {
		t.Fatal(err)
	}
	dIgnored := receiveExact(t, ctx, tRelay, ignoredObjID, ignoredObjData)
	dIgnored.Ignore()

	// 3. Admit ErrNotWanted refuses without fault; Admit Invalid emits FaultBadOffer.
	if err := tOrigin.Publish(ctx, broadcast.Object{ID: notWantedID, Data: notWantedData}, broadcast.PublishOptions{}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-notWantedSeen:
	case <-ctx.Done():
		t.Fatal("timed out waiting for Admit to see notWantedID")
	}
	if err := tOrigin.Publish(ctx, broadcast.Object{ID: badOfferID, Data: badOfferData}, broadcast.PublishOptions{}); err != nil {
		t.Fatal(err)
	}

	// Because OnFault is ordered, the very next fault MUST be badOfferID (proving
	// neither Ignore nor ErrNotWanted emitted any fault).
	select {
	case f := <-faultCh:
		if f.Peer != origin.id || f.Topic != topicID || f.Object != badOfferID || f.Kind != broadcast.FaultBadOffer || !errors.Is(f.Err, badOfferErr) {
			t.Fatalf("unexpected fault after Ignore/ErrNotWanted: %+v", f)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for FaultBadOffer")
	}

	// 4. Accepted object forwards to leaf; none of the rejected/ignored/refused objects reached leaf.
	if err := tOrigin.Publish(ctx, broadcast.Object{ID: goodObjID, Data: goodObjData}, broadcast.PublishOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := receiveExact(t, ctx, tRelay, goodObjID, goodObjData).Accept(); err != nil {
		t.Fatal(err)
	}
	if err := receiveExact(t, ctx, tLeaf, goodObjID, goodObjData).Accept(); err != nil {
		t.Fatal(err)
	}

	for name, id := range map[string]broadcast.ObjectID{
		"rejected":  badObjID,
		"ignored":   ignoredObjID,
		"notWanted": notWantedID,
		"badOffer":  badOfferID,
	} {
		if got := leaf.obs.recvCount(topicID, id); got != 0 {
			t.Fatalf("leaf received %d pieces for %s object, want 0", got, name)
		}
	}
}
