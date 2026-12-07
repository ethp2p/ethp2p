package e2e_test

import (
	"bytes"
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/broadcast/whole"
)

func TestMultiHopRelayAfterValidationBlocksUntilAccept(t *testing.T) {
	schemes := []struct {
		name  string
		makeS func(*testing.T) broadcast.Scheme
	}{
		{"RS", func(t *testing.T) broadcast.Scheme { return mustRSScheme(t, 4, 4) }},
		{"Whole", func(*testing.T) broadcast.Scheme { return whole.NewScheme() }},
	}

	for _, sc := range schemes {
		t.Run(sc.name, func(t *testing.T) {
			ctx := testCtx(t)

			// 4-node linear chain: origin -> relay1 -> relay2 -> leaf.
			origin := newNode(t)
			relay1 := newNode(t)
			relay2 := newNode(t)
			leaf := newNode(t)

			const mainTopic broadcast.TopicID = "relay-after-validation"
			const barrierTopic broadcast.TopicID = "relay-barrier"

			joinPair := func(n *e2eNode) (mainT, barrierT *broadcast.Topic) {
				var err error
				mainT, err = n.eng.Join(mainTopic, broadcast.TopicConfig{
					Scheme:   sc.makeS(t),
					Relay:    broadcast.AfterValidation,
					Priority: 10,
				})
				if err != nil {
					t.Fatal(err)
				}
				barrierT, err = n.eng.Join(barrierTopic, broadcast.TopicConfig{
					Scheme:   whole.NewScheme(),
					Relay:    broadcast.AfterValidation,
					Priority: 1,
				})
				if err != nil {
					t.Fatal(err)
				}
				return mainT, barrierT
			}

			tOrigin, _ := joinPair(origin)
			tRelay1, bRelay1 := joinPair(relay1)
			tRelay2, bRelay2 := joinPair(relay2)
			tLeaf, bLeaf := joinPair(leaf)

			connect(t, ctx, origin, relay1)
			connect(t, ctx, relay1, relay2)
			connect(t, ctx, relay2, leaf)

			waitTopicPeers(t, ctx, tOrigin, relay1.id)
			waitTopicPeers(t, ctx, tRelay1, origin.id, relay2.id)
			waitTopicPeers(t, ctx, tRelay2, relay1.id, leaf.id)
			waitTopicPeers(t, ctx, tLeaf, relay2.id)
			waitTopicPeers(t, ctx, bRelay1, origin.id, relay2.id)
			waitTopicPeers(t, ctx, bRelay2, relay1.id, leaf.id)
			waitTopicPeers(t, ctx, bLeaf, relay2.id)

			objID, objData := makeObject(201, 24<<10)
			if err := tOrigin.Publish(ctx, broadcast.Object{ID: objID, Data: objData}, broadcast.PublishOptions{}); err != nil {
				t.Fatalf("origin Publish: %v", err)
			}

			// Hold delivery unresolved on relay1.
			d1 := receiveExact(t, ctx, tRelay1, objID, objData)

			// Causal barrier: publish a lower-priority barrier from relay1 -> relay2.
			// Because mainTopic has strictly higher priority (10 > 1), any leaked
			// forwarding from relay1 would have been scheduled before/alongside the barrier.
			bar1ID, bar1Data := makeObject(202, 256)
			if err := bRelay1.Publish(ctx, broadcast.Object{ID: bar1ID, Data: bar1Data}, broadcast.PublishOptions{}); err != nil {
				t.Fatalf("bRelay1 Publish: %v", err)
			}
			_ = receiveExact(t, ctx, bRelay2, bar1ID, bar1Data)

			if got := relay1.obs.sentCount(mainTopic, objID); got != 0 {
				t.Fatalf("relay1 sent %d pieces before Delivery.Accept(), want 0", got)
			}
			if got := tRelay1.Stats().PayloadBytesSent; got != 0 {
				t.Fatalf("relay1 PayloadBytesSent = %d before Accept(), want 0", got)
			}
			if got := relay2.obs.recvCount(mainTopic, objID); got != 0 {
				t.Fatalf("relay2 received %d pieces before relay1 Accept(), want 0", got)
			}

			// Accepting on relay1 unblocks forwarding to relay2, which then holds it before leaf.
			if err := d1.Accept(); err != nil {
				t.Fatalf("relay1 Accept: %v", err)
			}
			d2 := receiveExact(t, ctx, tRelay2, objID, objData)

			bar2ID, bar2Data := makeObject(203, 256)
			if err := bRelay2.Publish(ctx, broadcast.Object{ID: bar2ID, Data: bar2Data}, broadcast.PublishOptions{}); err != nil {
				t.Fatalf("bRelay2 Publish: %v", err)
			}
			_ = receiveExact(t, ctx, bLeaf, bar2ID, bar2Data)

			if got := relay2.obs.sentCount(mainTopic, objID); got != 0 {
				t.Fatalf("relay2 sent %d pieces before Delivery.Accept(), want 0", got)
			}
			if got := leaf.obs.recvCount(mainTopic, objID); got != 0 {
				t.Fatalf("leaf received %d pieces before relay2 Accept(), want 0", got)
			}

			// Accepting on relay2 delivers to leaf.
			if err := d2.Accept(); err != nil {
				t.Fatalf("relay2 Accept: %v", err)
			}
			d3 := receiveExact(t, ctx, tLeaf, objID, objData)
			if err := d3.Accept(); err != nil {
				t.Fatalf("leaf Accept: %v", err)
			}
		})
	}
}

// cappedSenderScheme wraps a real broadcast.Scheme on the origin only so Next
// yields at most initialCap pieces for targetID until allowAll is toggled true.
// Downstream relays and leaves run unmodified rs.NewScheme.
type cappedSenderScheme struct {
	base       broadcast.Scheme
	targetID   broadcast.ObjectID
	initialCap int
	allowAll   *atomic.Bool
}

func (s cappedSenderScheme) ID() uint8 { return s.base.ID() }

func (s cappedSenderScheme) Open(m broadcast.Manifest) (broadcast.Session, error) {
	return s.base.Open(m)
}

func (s cappedSenderScheme) Encode(id broadcast.ObjectID, data []byte) (broadcast.Manifest, broadcast.Session, error) {
	m, sess, err := s.base.Encode(id, data)
	if err != nil || id != s.targetID {
		return m, sess, err
	}
	return m, &cappedSenderSession{Session: sess, limit: s.initialCap, allowAll: s.allowAll}, nil
}

type cappedSenderSession struct {
	broadcast.Session
	limit    int
	yielded  int
	allowAll *atomic.Bool
}

func (s *cappedSenderSession) Next(to broadcast.PeerKey) ([]byte, []byte, bool) {
	if !s.allowAll.Load() && s.yielded >= s.limit {
		return nil, nil, false
	}
	hdr, body, ok := s.Session.Next(to)
	if ok {
		s.yielded++
	}
	return hdr, body, ok
}

func TestMultiHopRelayVerifiedCutThrough(t *testing.T) {
	ctx := testCtx(t)

	// 4-node linear chain: origin -> relay1 -> relay2 -> leaf.
	origin := newNode(t)
	relay1 := newNode(t)
	relay2 := newNode(t)
	leaf := newNode(t)

	const (
		topicID      broadcast.TopicID = "relay-cut-through"
		dataShards   int               = 4
		parityShards int               = 4
	)

	obj1ID, obj1Data := makeObject(210, 32<<10)
	var allowAll atomic.Bool

	originScheme := cappedSenderScheme{
		base:       mustRSScheme(t, dataShards, parityShards),
		targetID:   obj1ID,
		initialCap: dataShards - 1, // 3 shards: strictly fewer than k=4 so no hop can decode yet
		allowAll:   &allowAll,
	}

	var admitR1, admitR2, admitLeaf atomic.Int32
	makeAdmit := func(cnt *atomic.Int32) func(context.Context, broadcast.Offer) (time.Time, error) {
		verify := verifyAdmit(origin.key.Public(), 30*time.Second)
		return func(ctx context.Context, offer broadcast.Offer) (time.Time, error) {
			cnt.Add(1)
			return verify(ctx, offer)
		}
	}

	tOrigin, err := origin.eng.Join(topicID, broadcast.TopicConfig{
		Scheme: originScheme,
		Relay:  broadcast.VerifiedCutThrough,
		Admit:  verifyAdmit(origin.key.Public(), 30*time.Second),
	})
	if err != nil {
		t.Fatal(err)
	}
	tRelay1, err := relay1.eng.Join(topicID, broadcast.TopicConfig{
		Scheme: mustRSScheme(t, dataShards, parityShards),
		Relay:  broadcast.VerifiedCutThrough,
		Admit:  makeAdmit(&admitR1),
	})
	if err != nil {
		t.Fatal(err)
	}
	tRelay2, err := relay2.eng.Join(topicID, broadcast.TopicConfig{
		Scheme: mustRSScheme(t, dataShards, parityShards),
		Relay:  broadcast.VerifiedCutThrough,
		Admit:  makeAdmit(&admitR2),
	})
	if err != nil {
		t.Fatal(err)
	}
	tLeaf, err := leaf.eng.Join(topicID, broadcast.TopicConfig{
		Scheme: mustRSScheme(t, dataShards, parityShards),
		Relay:  broadcast.VerifiedCutThrough,
		Admit:  makeAdmit(&admitLeaf),
	})
	if err != nil {
		t.Fatal(err)
	}

	connect(t, ctx, origin, relay1)
	connect(t, ctx, relay1, relay2)
	connect(t, ctx, relay2, leaf)

	waitTopicPeers(t, ctx, tOrigin, relay1.id)
	waitTopicPeers(t, ctx, tRelay1, origin.id, relay2.id)
	waitTopicPeers(t, ctx, tRelay2, relay1.id, leaf.id)
	waitTopicPeers(t, ctx, tLeaf, relay2.id)

	// Publish obj1 with cryptographic commitment attestation; origin initially
	// emits only k-1 (3) verified RS shards.
	if err := tOrigin.Publish(ctx, broadcast.Object{ID: obj1ID, Data: obj1Data}, broadcast.PublishOptions{
		ServeUntil: time.Now().Add(30 * time.Second),
		Attest:     signedAttest(origin.key),
	}); err != nil {
		t.Fatalf("origin Publish obj1: %v", err)
	}

	// VerifiedCutThrough MUST relay those k-1 verified shards across BOTH relay
	// hops all the way to leaf BEFORE any hop has k shards or decodes.
	waitUntil(t, ctx, "leaf receives k-1 cut-through shards across 2 relay hops", func() bool {
		return leaf.obs.recvAccepted(topicID, obj1ID) >= dataShards-1
	})

	for name, n := range map[string]*e2eNode{"relay1": relay1, "relay2": relay2, "leaf": leaf} {
		if got := n.obs.decodedCount(topicID, obj1ID); got != 0 {
			t.Fatalf("%s decoded %d times with only %d/%d shards sent", name, got, dataShards-1, dataShards)
		}
	}
	if tRelay1.Stats().PendingDeliveries != 0 || tRelay2.Stats().PendingDeliveries != 0 || tLeaf.Stats().PendingDeliveries != 0 {
		t.Fatalf("unexpected pending deliveries before k shards: r1=%d r2=%d leaf=%d",
			tRelay1.Stats().PendingDeliveries, tRelay2.Stats().PendingDeliveries, tLeaf.Stats().PendingDeliveries)
	}
	if admitR1.Load() == 0 || admitR2.Load() == 0 || admitLeaf.Load() == 0 {
		t.Fatalf("expected non-nil Admit invoked on all downstream hops: r1=%d r2=%d leaf=%d",
			admitR1.Load(), admitR2.Load(), admitLeaf.Load())
	}

	// Release remaining shards on origin and publish obj2 (waking topic workers
	// on origin so remaining shards of obj1 and all of obj2 propagate end-to-end).
	allowAll.Store(true)
	obj2ID, obj2Data := makeObject(211, 8<<10)
	if err := tOrigin.Publish(ctx, broadcast.Object{ID: obj2ID, Data: obj2Data}, broadcast.PublishOptions{
		ServeUntil: time.Now().Add(30 * time.Second),
		Attest:     signedAttest(origin.key),
	}); err != nil {
		t.Fatalf("origin Publish obj2: %v", err)
	}

	want := map[broadcast.ObjectID][]byte{
		obj1ID: obj1Data,
		obj2ID: obj2Data,
	}
	for name, topic := range map[string]*broadcast.Topic{"relay1": tRelay1, "relay2": tRelay2, "leaf": tLeaf} {
		seen := make(map[broadcast.ObjectID]bool, 2)
		for range 2 {
			d, err := topic.Receive(ctx)
			if err != nil {
				t.Fatalf("%s Receive: %v", name, err)
			}
			exp, ok := want[d.ID]
			if !ok {
				t.Fatalf("%s received unexpected object %x", name, d.ID[:4])
			}
			if !bytes.Equal(d.Data, exp) {
				t.Fatalf("%s payload mismatch for %x", name, d.ID[:4])
			}
			if err := d.Accept(); err != nil {
				t.Fatalf("%s Accept: %v", name, err)
			}
			seen[d.ID] = true
		}
		if len(seen) != 2 {
			t.Fatalf("%s received %d distinct objects, want 2", name, len(seen))
		}
	}
}

// corruptShardScheme wraps a real RS scheme on a rogue sender to flip one byte
// in every outbound shard body while keeping the valid Merkle header and manifest.
type corruptShardScheme struct{ base broadcast.Scheme }

func (s corruptShardScheme) ID() uint8 { return s.base.ID() }
func (s corruptShardScheme) Open(m broadcast.Manifest) (broadcast.Session, error) {
	return s.base.Open(m)
}
func (s corruptShardScheme) Encode(id broadcast.ObjectID, data []byte) (broadcast.Manifest, broadcast.Session, error) {
	m, sess, err := s.base.Encode(id, data)
	if err != nil {
		return m, nil, err
	}
	return m, corruptShardSession{sess}, nil
}

type corruptShardSession struct{ broadcast.Session }

func (s corruptShardSession) Next(to broadcast.PeerKey) ([]byte, []byte, bool) {
	hdr, body, ok := s.Session.Next(to)
	if !ok {
		return nil, nil, false
	}
	bad := bytes.Clone(body)
	bad[0] ^= 0xff
	return hdr, bad, true
}

func TestVerifiedCutThroughTamperedShardNeverForwarded(t *testing.T) {
	ctx := testCtx(t)

	attacker := newNode(t)
	relay := newNode(t)
	leaf := newNode(t)

	const (
		topicID   broadcast.TopicID = "cut-through-tamper"
		barrierID broadcast.TopicID = "cut-through-tamper-barrier"
	)

	faultCh := make(chan broadcast.Fault, 16)
	tAttacker, err := attacker.eng.Join(topicID, broadcast.TopicConfig{
		Scheme: corruptShardScheme{mustRSScheme(t, 4, 4)},
		Relay:  broadcast.VerifiedCutThrough,
		Admit:  verifyAdmit(attacker.key.Public(), 30*time.Second),
	})
	if err != nil {
		t.Fatal(err)
	}
	tRelay, err := relay.eng.Join(topicID, broadcast.TopicConfig{
		Scheme:   mustRSScheme(t, 4, 4),
		Relay:    broadcast.VerifiedCutThrough,
		Admit:    verifyAdmit(attacker.key.Public(), 30*time.Second),
		Priority: 10,
		OnFault:  func(f broadcast.Fault) { faultCh <- f },
	})
	if err != nil {
		t.Fatal(err)
	}
	tLeaf, err := leaf.eng.Join(topicID, broadcast.TopicConfig{
		Scheme: mustRSScheme(t, 4, 4),
		Relay:  broadcast.VerifiedCutThrough,
		Admit:  verifyAdmit(attacker.key.Public(), 30*time.Second),
	})
	if err != nil {
		t.Fatal(err)
	}

	bRelay, err := relay.eng.Join(barrierID, broadcast.TopicConfig{Scheme: whole.NewScheme(), Priority: 1})
	if err != nil {
		t.Fatal(err)
	}
	bLeaf, err := leaf.eng.Join(barrierID, broadcast.TopicConfig{Scheme: whole.NewScheme(), Priority: 1})
	if err != nil {
		t.Fatal(err)
	}

	connect(t, ctx, attacker, relay)
	connect(t, ctx, relay, leaf)

	waitTopicPeers(t, ctx, tAttacker, relay.id)
	waitTopicPeers(t, ctx, tRelay, attacker.id, leaf.id)
	waitTopicPeers(t, ctx, tLeaf, relay.id)
	waitTopicPeers(t, ctx, bRelay, leaf.id)
	waitTopicPeers(t, ctx, bLeaf, relay.id)

	badID, badData := makeObject(220, 8<<10)
	if err := tAttacker.Publish(ctx, broadcast.Object{ID: badID, Data: badData}, broadcast.PublishOptions{
		Attest: signedAttest(attacker.key),
	}); err != nil {
		t.Fatalf("attacker Publish: %v", err)
	}

	select {
	case f := <-faultCh:
		if f.Peer != attacker.id || f.Topic != topicID || f.Object != badID || f.Kind != broadcast.FaultBadPieceProof {
			t.Fatalf("unexpected fault: %+v", f)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for FaultBadPieceProof on tampered shard")
	}

	barID, barData := makeObject(221, 128)
	if err := bRelay.Publish(ctx, broadcast.Object{ID: barID, Data: barData}, broadcast.PublishOptions{}); err != nil {
		t.Fatalf("bRelay Publish: %v", err)
	}
	_ = receiveExact(t, ctx, bLeaf, barID, barData)

	if got := leaf.obs.recvCount(topicID, badID); got != 0 {
		t.Fatalf("leaf received %d pieces of tampered object, want 0", got)
	}
}
