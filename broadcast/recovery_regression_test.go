package broadcast_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/frame"
	"github.com/ethp2p/ethp2p/schedule"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

func TestRSWriteRecoveryStopsAfterOneBufferedDuplicate(t *testing.T) {
	ctx := testCtx(t)
	node := newTestNode(t, broadcast.Limits{})
	_, raw := newRawBroadcastPeer(t, ctx, node)
	const topic = "bounded-recovery"
	origin, err := node.eng.Join(topic, broadcast.TopicConfig{Scheme: singleShardScheme(t)})
	if err != nil {
		t.Fatal(err)
	}
	subscribeRawPeer(t, ctx, raw, topic)
	waitPeers(t, ctx, origin, 1)

	budget := schedule.NewBudget(1<<20, 1<<20)
	span := schedule.New(ctx, schedule.Options{Budget: budget})
	defer span.Cancel()
	id, data := makePayload(59, 64)
	if err := origin.Publish(span.Context(), broadcast.Object{ID: id, Data: data}, broadcast.PublishOptions{}); err != nil {
		t.Fatal(err)
	}
	for attempt := range 2 {
		stream := acceptRecoveryShard(t, ctx, raw)
		event := awaitRecoverySend(t, ctx, node, id)
		if event.outcome != broadcast.SendWritten {
			t.Fatalf("attempt %d finished with %v, want buffered local success", attempt, event.outcome)
		}
		if attempt == 0 {
			got, err := io.ReadAll(stream)
			if err != nil || !bytes.Equal(got, data) {
				t.Fatalf("receiver failed to acquire the first copy: %x, %v", got, err)
			}
		} else {
			stream.CancelRead(quic.StreamErrorCode(broadcast.Redundant.Wire()))
		}
	}

	reserved := budget.Stats().ReservedBytes
	observation, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	select {
	case third := <-node.obs.sentCh:
		t.Fatalf("unexpected third payload attempt with feedback withheld: %+v", third)
	case <-observation.Done():
	}
	if got := budget.Stats().ReservedBytes; got != reserved || origin.Stats().ActiveSessions != 1 {
		t.Fatalf("budget or serving state changed after the bounded retry: budget %d → %d", reserved, got)
	}
}

func TestRSBudgetlessSpanCancelsPendingRecoveryWithoutFailure(t *testing.T) {
	ctx := testCtx(t)
	node := newTestNode(t, broadcast.Limits{})
	_, raw := newRawBroadcastPeer(t, ctx, node)
	const topic = "cancel-recovery"
	origin, err := node.eng.Join(topic, broadcast.TopicConfig{Scheme: singleShardScheme(t)})
	if err != nil {
		t.Fatal(err)
	}
	subscribeRawPeer(t, ctx, raw, topic)
	waitPeers(t, ctx, origin, 1)
	span := schedule.New(ctx, schedule.Options{})
	defer span.Cancel()
	id, data := makePayload(60, 64)
	if err := origin.Publish(span.Context(), broadcast.Object{ID: id, Data: data}, broadcast.PublishOptions{
		ServeUntil: time.Now().Add(10 * time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	stream := acceptRecoveryShard(t, ctx, raw)
	if event := awaitRecoverySend(t, ctx, node, id); event.outcome != broadcast.SendWritten {
		t.Fatalf("initial outcome = %v, want buffered local success", event.outcome)
	}
	stream.CancelRead(quic.StreamErrorCode(broadcast.Redundant.Wire()))
	span.Cancel()
	if event := awaitRecoverySend(t, ctx, node, id); event.outcome != broadcast.SendCancelled {
		t.Fatalf("budgetless span recovery classified as %v, want SendCancelled", event.outcome)
	}
}

func TestRSUnchangedReplacementLeavesIdleSchedulerIdle(t *testing.T) {
	ctx := testCtx(t)
	node := newTestNode(t, broadcast.Limits{MaxOutboundPerPeer: 1})
	_, raw := newRawBroadcastPeer(t, ctx, node)
	underlying := singleShardScheme(t)
	counted := &countedRoutingScheme{Scheme: underlying, exhausted: make(chan int32, 16), observed: make(chan bool, 4)}
	const topic = "epoch-wakes"
	origin, err := node.eng.Join(topic, broadcast.TopicConfig{Scheme: counted})
	if err != nil {
		t.Fatal(err)
	}
	subscribeRawPeer(t, ctx, raw, topic)
	waitPeers(t, ctx, origin, 1)
	id, data := makePayload(62, 64)
	if err := origin.Publish(ctx, broadcast.Object{ID: id, Data: data}, broadcast.PublishOptions{}); err != nil {
		t.Fatal(err)
	}
	acceptRecoveryShard(t, ctx, raw)
	if event := awaitRecoverySend(t, ctx, node, id); event.outcome != broadcast.SendWritten {
		t.Fatalf("initial outcome = %v", event.outcome)
	}
	manifest, first, err := underlying.Encode(id, data)
	if err != nil {
		t.Fatal(err)
	}
	_, replacement, err := underlying.Encode(id, data)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-counted.exhausted:
	case <-ctx.Done():
		t.Fatal("scheduler did not idle after the initial send")
	}
	reopened, err := underlying.Open(manifest)
	if err != nil {
		t.Fatal(err)
	}
	sendInventory := func(session broadcast.Session, wantChanged bool) {
		t.Helper()
		prefix := binary.AppendUvarint([]byte{4}, uint64(len(topic)))
		prefix = append(prefix, topic...)
		prefix = append(prefix, id[:]...)
		rawDatagram := append(prefix, session.(broadcast.Routing).Snapshot()...)
		if err := raw.SendDatagram(rawDatagram); err != nil {
			t.Fatal(err)
		}
		select {
		case changed := <-counted.observed:
			if changed != wantChanged {
				t.Fatalf("receiver snapshot changed = %t, want %t", changed, wantChanged)
			}
		case <-ctx.Done():
			t.Fatal("snapshot was not observed")
		}
	}
	baseline := counted.calls.Load()
	sendInventory(first, true)
	for observed := int32(0); observed <= baseline; {
		select {
		case observed = <-counted.exhausted:
		case <-ctx.Done():
			t.Fatal("scheduler did not idle after the first inventory")
		}
	}
	baseline = counted.calls.Load()
	sendInventory(replacement, false)
	observation, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	<-observation.Done()
	if got := counted.calls.Load(); got != baseline {
		t.Fatalf("equivalent replacement woke Next %d extra times", got-baseline)
	}
	sendInventory(reopened, true)
	acceptRecoveryShard(t, ctx, raw)
}

type countedRoutingScheme struct {
	broadcast.Scheme
	calls     atomic.Int32
	exhausted chan int32
	observed  chan bool
}

func (s *countedRoutingScheme) Encode(id broadcast.ObjectID, data []byte) (broadcast.Manifest, broadcast.Session, error) {
	manifest, session, err := s.Scheme.Encode(id, data)
	if err != nil {
		return manifest, nil, err
	}
	return manifest, &countedRoutingSession{session, session.(broadcast.WriteRecovery), session.(broadcast.EpochRouting), s}, nil
}

type countedRoutingSession struct {
	broadcast.Session
	broadcast.WriteRecovery
	broadcast.EpochRouting
	counted *countedRoutingScheme
}

func (s *countedRoutingSession) Next(peer broadcast.PeerKey) ([]byte, []byte, bool) {
	n := s.counted.calls.Add(1)
	header, body, ok := s.Session.Next(peer)
	if !ok {
		s.counted.exhausted <- n
	}
	return header, body, ok
}

func (s *countedRoutingSession) Observe(peer broadcast.PeerKey, snapshot []byte) (bool, error) {
	changed, err := s.WriteRecovery.Observe(peer, snapshot)
	s.counted.observed <- changed
	return changed, err
}

func acceptRecoveryShard(t *testing.T, ctx context.Context, raw *ethp2p.Peer) *quic.ReceiveStream {
	t.Helper()
	for {
		stream, err := raw.AcceptUniStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		deadline, _ := ctx.Deadline()
		if err := stream.SetReadDeadline(deadline); err != nil {
			t.Fatal(err)
		}
		kind, err := wire.ReadHeader(stream)
		if err != nil {
			t.Fatal(err)
		}
		if kind == 0 {
			continue
		}
		if _, _, err := frame.Read(stream, 32<<10); err != nil {
			t.Fatal(err)
		}
		return stream
	}
}

func awaitRecoverySend(t *testing.T, ctx context.Context, node *testNode, id broadcast.ObjectID) sentEvent {
	t.Helper()
	select {
	case event := <-node.obs.sentCh:
		if event.id != id {
			t.Fatalf("unexpected object for send outcome: %x", event.id)
		}
		return event
	case <-ctx.Done():
		t.Fatal("send outcome did not arrive")
		return sentEvent{}
	}
}
