package broadcast_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/broadcast/rs"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

func TestRSProgressingReaderKeepsReservation(t *testing.T) {
	testContendedRSReader(t, false)
}

func TestRSTricklingReaderYieldsWithinSlot(t *testing.T) {
	testContendedRSReader(t, true)
}

func testContendedRSReader(t *testing.T, trickle bool) {
	t.Helper()
	ctx := testCtx(t)
	node := newTestNode(t, broadcast.Limits{})
	_, first := newRawBroadcastPeer(t, ctx, node)
	_, second := newRawBroadcastPeer(t, ctx, node)
	scheme := singleShardScheme(t)
	const topic = "slow-shard"
	receiver, err := node.eng.Join(topic, broadcast.TopicConfig{
		Scheme: scheme,
		Admit: func(context.Context, broadcast.Offer) (time.Time, error) {
			return time.Now().Add(4 * time.Second), nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	subscribeRawPeer(t, ctx, first, topic)
	subscribeRawPeer(t, ctx, second, topic)
	waitPeers(t, ctx, receiver, 2)

	id, data := makePayload(56, 2<<20)
	manifest, source, err := scheme.Encode(id, data)
	if err != nil {
		t.Fatal(err)
	}
	header, body, _ := source.Next(1)
	firstStream := openShardHead(t, ctx, first, topic, manifest, header)
	if _, err := second.ReceiveDatagram(ctx); err != nil {
		t.Fatal(err)
	}
	secondStream := openShardHead(t, ctx, second, topic, manifest, header)
	firstDone, secondDone := make(chan error, 1), make(chan error, 1)
	go func() {
		if !trickle {
			firstDone <- writePacedShard(ctx, firstStream, body)
			return
		}
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				firstDone <- ctx.Err()
				return
			case <-ticker.C:
				if _, err := firstStream.Write(body[:1]); err != nil {
					firstDone <- err
					return
				}
			}
		}
	}()
	go func() { secondDone <- writePacedShard(ctx, secondStream, body) }()
	slot, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	delivery, err := receiver.Receive(slot)
	if err != nil || !bytes.Equal(delivery.Data, data) {
		t.Fatalf("contended delivery failed: %v", err)
	}
	if err := <-firstDone; err != nil && !trickle {
		t.Fatalf("progressing owner was displaced: %v", err)
	}
	if err := <-secondDone; err != nil && trickle {
		t.Fatalf("healthy alternate did not complete: %v", err)
	}
}

func writePacedShard(ctx context.Context, stream *quic.SendStream, body []byte) error {
	const interval = 10 * time.Millisecond
	const chunkSize = 12_500 // 10 Mbit/s per stream.
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for len(body) > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
		n := min(len(body), chunkSize)
		if _, err := stream.Write(body[:n]); err != nil {
			return err
		}
		body = body[n:]
	}
	return stream.Close()
}

func TestRSRefusedSmallWriteRetriesWithoutInventory(t *testing.T) {
	t.Run("origin", func(t *testing.T) { testRSRefusedSmallWrite(t, false) })
	t.Run("sole relay", func(t *testing.T) { testRSRefusedSmallWrite(t, true) })
}

func testRSRefusedSmallWrite(t *testing.T, relay bool) {
	t.Helper()
	ctx := testCtx(t)
	receiverNode := newTestNode(t, broadcast.Limits{})
	originNode := newTestNode(t, broadcast.Limits{})
	_, raw := newRawBroadcastPeer(t, ctx, receiverNode)
	scheme, err := rs.NewScheme(rs.Config{DataShards: 1, ForwardMultiplier: 1})
	if err != nil {
		t.Fatal(err)
	}
	const topic = "buffered-refusal"
	indexed := make(chan struct{}, 10)
	receiver, err := receiverNode.eng.Join(topic, broadcast.TopicConfig{Scheme: noSnapshotScheme{scheme, indexed}})
	if err != nil {
		t.Fatal(err)
	}
	origin, err := originNode.eng.Join(topic, broadcast.TopicConfig{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	id, body := makePayload(57, 64)
	manifest, source, err := scheme.Encode(id, body)
	if err != nil {
		t.Fatal(err)
	}
	header, _, _ := source.Next(1)
	var held *broadcast.Delivery
	if relay {
		st, supplying := newRawBroadcastPeer(t, ctx, originNode)
		sendRawShard(t, ctx, supplying, topic, manifest, nil, header, body)
		held, err = origin.Receive(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := st.Close(); err != nil {
			t.Fatal(err)
		}
		waitUntil(t, ctx, "sole relay to lose its supplier", func() bool {
			return len(originNode.stack.Peers()) == 0
		})
	}
	subscribeRawPeer(t, ctx, raw, topic)
	connectNodes(t, ctx, originNode, receiverNode)
	waitPeers(t, ctx, receiver, 2)
	waitPeers(t, ctx, origin, 1)

	holds := []*quic.SendStream{
		openShardHead(t, ctx, raw, topic, manifest, header),
		openShardHead(t, ctx, raw, topic, manifest, header),
		openShardHead(t, ctx, raw, topic, manifest, header),
	}
	refused := make(chan struct{}, len(holds))
	for _, hold := range holds {
		go func() {
			<-hold.Context().Done()
			refused <- struct{}{}
		}()
	}
	select {
	case <-refused:
	case <-ctx.Done():
		t.Fatal("third reader was never refused")
	}
	if relay {
		if err := held.Accept(); err != nil {
			t.Fatal(err)
		}
	} else {
		if err := origin.Publish(ctx, broadcast.Object{ID: id, Data: body}, broadcast.PublishOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case sent := <-originNode.obs.sentCh:
		if sent.id != id || sent.outcome != broadcast.SendWritten {
			t.Fatalf("buffered write outcome = %+v", sent)
		}
	case <-ctx.Done():
		t.Fatal("origin never finished its first write")
	}
	for range 4 {
		select {
		case <-indexed:
		case <-ctx.Done():
			t.Fatal("receiver never saw the buffered write")
		}
	}
	receiver.Stats() // Let the actor finish classifying the fourth header.
	for _, hold := range holds {
		hold.CancelWrite(quic.StreamErrorCode(wire.Closing.Wire()))
	}
	receiveCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	delivery, err := receiver.Receive(receiveCtx)
	if err != nil || !bytes.Equal(delivery.Data, body) {
		t.Fatalf("small buffered write was never recovered: %v", err)
	}
	if event := awaitRecoverySend(t, ctx, originNode, id); event.outcome != broadcast.SendWritten {
		t.Fatalf("recovery did not complete locally: %v", event.outcome)
	}
	if got := originNode.obs.sentCount(topic, id); got != 2 {
		t.Fatalf("want exactly two attempts to the receiver, got %d", got)
	}
}

func TestRSReceiverExpiryRestoresPreviouslyVerifiedShard(t *testing.T) {
	ctx := testCtx(t)
	node := newTestNode(t, broadcast.Limits{})
	_, raw := newRawBroadcastPeer(t, ctx, node)
	scheme, err := rs.NewScheme(rs.Config{DataShards: 2, ForwardMultiplier: 4})
	if err != nil {
		t.Fatal(err)
	}
	const topic = "inventory-epoch"
	var admits atomic.Int32
	receiver, err := node.eng.Join(topic, broadcast.TopicConfig{
		Scheme: scheme,
		Admit: func(context.Context, broadcast.Offer) (time.Time, error) {
			if admits.Add(1) == 1 {
				return time.Now().Add(500 * time.Millisecond), nil
			}
			return time.Time{}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	subscribeRawPeer(t, ctx, raw, topic)
	waitPeers(t, ctx, receiver, 1)

	id, data := makePayload(59, 256)
	manifest, holder, err := scheme.Encode(id, data)
	if err != nil {
		t.Fatal(err)
	}
	type shard struct{ header, body []byte }
	var shards [2]shard
	for range shards {
		header, body, ok := holder.Next(1)
		if !ok {
			t.Fatal("holder has too few shards")
		}
		shards[binary.BigEndian.Uint16(header)] = shard{header, body}
	}
	readInventory := func(verified uint64) []byte {
		t.Helper()
		prefix := binary.AppendUvarint([]byte{4}, uint64(len(topic)))
		prefix = append(prefix, topic...)
		prefix = append(prefix, id[:]...)
		for {
			rawDatagram, err := raw.ReceiveDatagram(ctx)
			if err != nil {
				t.Fatal(err)
			}
			snapshot, ok := bytes.CutPrefix(rawDatagram, prefix)
			if ok && len(snapshot) == 32 && binary.LittleEndian.Uint64(snapshot[16:24]) == verified {
				return snapshot
			}
		}
	}

	sendRawShard(t, ctx, raw, topic, manifest, nil, shards[0].header, shards[0].body)
	old := readInventory(1)
	waitUntil(t, ctx, "partial receiver session to expire", func() bool {
		return receiver.Stats().ActiveSessions == 0
	})
	sendRawShard(t, ctx, raw, topic, manifest, nil, shards[1].header, shards[1].body)
	reopened := readInventory(2)
	const peer = 2
	routing := holder.(broadcast.Routing)
	for _, snapshot := range [][]byte{old, reopened, old} {
		if _, err := routing.Observe(peer, snapshot); err != nil {
			t.Fatal(err)
		}
	}
	header, body, ok := holder.Next(peer)
	if !ok || binary.BigEndian.Uint16(header) != 0 {
		t.Fatalf("holder omitted shard 0 after receiver expiry: %x", header)
	}
	sendRawShard(t, ctx, raw, topic, manifest, nil, header, body)
	delivery, err := receiver.Receive(ctx)
	if err != nil || !bytes.Equal(delivery.Data, data) {
		t.Fatalf("replacement receiver did not recover: %v", err)
	}
}

func TestRSParkedAlternateIsResetOnShutdown(t *testing.T) {
	for _, scope := range []string{"topic", "engine"} {
		t.Run(scope, func(t *testing.T) {
			ctx := testCtx(t)
			node := newTestNode(t, broadcast.Limits{})
			_, raw := newRawBroadcastPeer(t, ctx, node)
			const topic = "parked-close"
			scheme := singleShardScheme(t)
			indexed := make(chan struct{}, 4)
			receiver, err := node.eng.Join(topic, broadcast.TopicConfig{Scheme: noSnapshotScheme{scheme, indexed}})
			if err != nil {
				t.Fatal(err)
			}
			subscribeRawPeer(t, ctx, raw, topic)
			waitPeers(t, ctx, receiver, 1)

			id, data := makePayload(61, 64)
			manifest, source, err := scheme.Encode(id, data)
			if err != nil {
				t.Fatal(err)
			}
			header, body, _ := source.Next(1)
			primary := openShardHead(t, ctx, raw, topic, manifest, header)
			alternate := openShardHead(t, ctx, raw, topic, manifest, header)
			for range 2 {
				select {
				case <-indexed:
				case <-ctx.Done():
					t.Fatal("alternate did not reach admission")
				}
			}
			receiver.Stats()
			closeRoute := receiver.Close
			if scope == "engine" {
				closeRoute = node.eng.Close
			}
			if err := closeRoute(); err != nil {
				t.Fatal(err)
			}
			for _, stream := range []*quic.SendStream{primary, alternate} {
				select {
				case <-stream.Context().Done():
					streamErr, ok := errors.AsType[*quic.StreamError](context.Cause(stream.Context()))
					if !ok || !streamErr.Remote {
						t.Fatalf("want a remote reset, got %v", context.Cause(stream.Context()))
					}
					code := wire.ParseCode(uint64(streamErr.ErrorCode))
					if code != broadcast.NotInterested && code != wire.Closing {
						t.Fatalf("unexpected parked stream reset: %v", code)
					}
				case <-ctx.Done():
					t.Fatal("shutdown left a parked stream open")
				}
			}
			if scope == "topic" {
				reopened, err := node.eng.Join(topic, broadcast.TopicConfig{Scheme: scheme})
				if err != nil {
					t.Fatal(err)
				}
				waitPeers(t, ctx, reopened, 1)
				sendRawShard(t, ctx, raw, topic, manifest, nil, header, body)
				delivery, err := reopened.Receive(ctx)
				if err != nil || !bytes.Equal(delivery.Data, data) {
					t.Fatalf("stream credit was not reusable after shutdown: %v", err)
				}
			}
		})
	}
}

type noSnapshotScheme struct {
	broadcast.Scheme
	indexed chan struct{}
}

func (s noSnapshotScheme) Open(manifest broadcast.Manifest) (broadcast.Session, error) {
	session, err := s.Scheme.Open(manifest)
	if err != nil {
		return nil, err
	}
	return noSnapshotSession{session, session.(broadcast.PieceRouting), s.indexed}, nil
}

type noSnapshotSession struct {
	broadcast.Session
	broadcast.PieceRouting
	indexed chan struct{}
}

func (noSnapshotSession) Snapshot() []byte { return nil }
func (s noSnapshotSession) PieceIndex(header []byte) (int, bool) {
	select {
	case s.indexed <- struct{}{}:
	default:
	}
	return s.PieceRouting.PieceIndex(header)
}

func singleShardScheme(t *testing.T) broadcast.Scheme {
	t.Helper()
	scheme, err := rs.NewScheme(rs.Config{DataShards: 1, ForwardMultiplier: 4})
	if err != nil {
		t.Fatal(err)
	}
	return scheme
}

func openShardHead(t *testing.T, ctx context.Context, p *ethp2p.Peer, topic broadcast.TopicID, manifest broadcast.Manifest, header []byte) *quic.SendStream {
	t.Helper()
	stream, err := p.OpenUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	head := encodeRawShardHead(topic, manifest.ObjectID, manifest.Commitment, manifest.SchemeID, uint64(manifest.ObjectLength), manifest.Params, nil, header)
	if _, err := stream.Write(head); err != nil {
		t.Fatal(err)
	}
	return stream
}

func TestRSBlackholedReaderYieldsToAlternate(t *testing.T) {
	runtime.GC()
	base := runtime.NumGoroutine()
	t.Run("transfer", testRSBlackholedTransfer)
	waitUntil(t, testCtx(t), "goroutines to exit after closing the reservation topic and peers", func() bool {
		return runtime.NumGoroutine() <= base
	})
}

func testRSBlackholedTransfer(t *testing.T) {
	ctx := testCtx(t)
	node := newTestNode(t, broadcast.Limits{})
	stalledStack, stalled := newRawBroadcastPeer(t, ctx, node)
	alternateStack, alternate := newRawBroadcastPeer(t, ctx, node)
	scheme, err := rs.NewScheme(rs.Config{DataShards: 1, ForwardMultiplier: 4})
	if err != nil {
		t.Fatal(err)
	}
	const topic = "reservation"
	receiver, err := node.eng.Join(topic, broadcast.TopicConfig{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	subscribeRawPeer(t, ctx, stalled, topic)
	subscribeRawPeer(t, ctx, alternate, topic)
	waitPeers(t, ctx, receiver, 2)

	id, data := makePayload(55, 4096)
	manifest, source, err := scheme.Encode(id, data)
	if err != nil {
		t.Fatal(err)
	}
	header, body, ok := source.Next(1)
	if !ok {
		t.Fatal("source has no shard")
	}
	stream, err := stalled.OpenUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Keep the first stream open without sending any body bytes.
	head := encodeRawShardHead(topic, id, manifest.Commitment, manifest.SchemeID, uint64(len(data)), manifest.Params, nil, header)
	if _, err := stream.Write(head); err != nil {
		t.Fatal(err)
	}
	if _, err := alternate.ReceiveDatagram(ctx); err != nil {
		t.Fatalf("wait for the reservation hint: %v", err)
	}
	sendRawShard(t, ctx, alternate, topic, manifest, nil, header, body)
	select {
	case <-stream.Context().Done():
		cause := context.Cause(stream.Context())
		streamErr, ok := errors.AsType[*quic.StreamError](cause)
		if !ok || wire.ParseCode(uint64(streamErr.ErrorCode)) != wire.Closing {
			t.Fatalf("stalled reader ended with %v, want Closing", cause)
		}
	case <-ctx.Done():
		t.Fatal("the stalled stream retained its reservation")
	}
	delivery, err := receiver.Receive(ctx)
	if err != nil || !bytes.Equal(delivery.Data, data) {
		t.Fatalf("alternate failed to deliver the object: %v", err)
	}
	if err := receiver.Close(); err != nil {
		t.Fatal(err)
	}
	if err := stalledStack.Close(); err != nil {
		t.Fatal(err)
	}
	if err := alternateStack.Close(); err != nil {
		t.Fatal(err)
	}
	node.close(false)
}
