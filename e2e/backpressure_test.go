package e2e_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/broadcast/whole"
)

func TestDeliveryQueueBackpressure(t *testing.T) {
	t.Run("MaxPending", func(t *testing.T) {
		ctx := testCtx(t)
		sender := newNode(t)
		receiver := newNode(t)

		const topicID broadcast.TopicID = "bp-max-pending"
		tSend, err := sender.eng.Join(topicID, broadcast.TopicConfig{Scheme: whole.NewScheme()})
		if err != nil {
			t.Fatal(err)
		}
		tRecv, err := receiver.eng.Join(topicID, broadcast.TopicConfig{
			Scheme:     whole.NewScheme(),
			MaxPending: 2,
		})
		if err != nil {
			t.Fatal(err)
		}

		connect(t, ctx, sender, receiver)
		waitTopicPeers(t, ctx, tSend, receiver.id)
		waitTopicPeers(t, ctx, tRecv, sender.id)

		// Fill receiver's MaxPending=2 queue without calling Receive.
		id1, data1 := makeObject(301, 1024)
		if err := tSend.Publish(ctx, broadcast.Object{ID: id1, Data: data1}, broadcast.PublishOptions{}); err != nil {
			t.Fatal(err)
		}
		waitUntil(t, ctx, "receiver queues first delivery", func() bool {
			return tRecv.Stats().PendingDeliveries == 1
		})

		id2, data2 := makeObject(302, 1024)
		if err := tSend.Publish(ctx, broadcast.Object{ID: id2, Data: data2}, broadcast.PublishOptions{}); err != nil {
			t.Fatal(err)
		}
		waitUntil(t, ctx, "receiver fills MaxPending queue", func() bool {
			return tRecv.Stats().PendingDeliveries == 2
		})

		// Publish excess objects while queue is full; receiver must refuse cleanly.
		id3, data3 := makeObject(303, 1024)
		if err := tSend.Publish(ctx, broadcast.Object{ID: id3, Data: data3}, broadcast.PublishOptions{}); err != nil {
			t.Fatal(err)
		}
		waitUntil(t, ctx, "receiver RefusedOverloaded > 0", func() bool {
			return tRecv.Stats().RefusedOverloaded > 0
		})

		st := tRecv.Stats()
		if st.PendingDeliveries != 2 || st.Delivered != 0 {
			t.Fatalf("stats while full = %+v, want PendingDeliveries=2 Delivered=0", st)
		}

		// A canceled Receive must not drop queued deliveries.
		canceledCtx, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := tRecv.Receive(canceledCtx); !errors.Is(err, context.Canceled) {
			t.Fatalf("Receive(canceled) = %v, want context.Canceled", err)
		}

		// Drain both queued objects intact (zero silent drops).
		d1 := receiveExact(t, ctx, tRecv, id1, data1)
		if err := d1.Accept(); err != nil {
			t.Fatalf("d1.Accept: %v", err)
		}
		d2 := receiveExact(t, ctx, tRecv, id2, data2)
		if err := d2.Accept(); err != nil {
			t.Fatalf("d2.Accept: %v", err)
		}

		if st := tRecv.Stats(); st.PendingDeliveries != 0 || st.PendingBytes != 0 {
			t.Fatalf("stats after drain = %+v, want 0 pending", st)
		}

		// Delivery resumes cleanly without deadlock once queue is drained.
		id4, data4 := makeObject(304, 1024)
		if err := tSend.Publish(ctx, broadcast.Object{ID: id4, Data: data4}, broadcast.PublishOptions{}); err != nil {
			t.Fatal(err)
		}
		d4 := receiveExact(t, ctx, tRecv, id4, data4)
		if err := d4.Accept(); err != nil {
			t.Fatalf("d4.Accept: %v", err)
		}
	})

	t.Run("MaxBytes", func(t *testing.T) {
		ctx := testCtx(t)
		sender := newNode(t)
		receiver := newNode(t)

		const topicID broadcast.TopicID = "bp-max-bytes"
		tSend, err := sender.eng.Join(topicID, broadcast.TopicConfig{Scheme: mustRSScheme(t, 4, 4)})
		if err != nil {
			t.Fatal(err)
		}
		tRecv, err := receiver.eng.Join(topicID, broadcast.TopicConfig{
			Scheme:     mustRSScheme(t, 4, 4),
			MaxPending: 16,
			MaxBytes:   5000, // fits two 2048-byte objects (4096 B), rejects a third (6144 B > 5000 B)
		})
		if err != nil {
			t.Fatal(err)
		}

		connect(t, ctx, sender, receiver)
		waitTopicPeers(t, ctx, tSend, receiver.id)
		waitTopicPeers(t, ctx, tRecv, sender.id)

		id1, data1 := makeObject(311, 2048)
		if err := tSend.Publish(ctx, broadcast.Object{ID: id1, Data: data1}, broadcast.PublishOptions{}); err != nil {
			t.Fatal(err)
		}
		waitUntil(t, ctx, "receiver queues 2048 bytes", func() bool {
			return tRecv.Stats().PendingBytes == 2048
		})

		id2, data2 := makeObject(312, 2048)
		if err := tSend.Publish(ctx, broadcast.Object{ID: id2, Data: data2}, broadcast.PublishOptions{}); err != nil {
			t.Fatal(err)
		}
		waitUntil(t, ctx, "receiver queues 4096 bytes", func() bool {
			return tRecv.Stats().PendingBytes == 4096
		})

		id3, data3 := makeObject(313, 2048)
		if err := tSend.Publish(ctx, broadcast.Object{ID: id3, Data: data3}, broadcast.PublishOptions{}); err != nil {
			t.Fatal(err)
		}
		waitUntil(t, ctx, "receiver RefusedOverloaded > 0 on MaxBytes", func() bool {
			return tRecv.Stats().RefusedOverloaded > 0
		})

		if st := tRecv.Stats(); st.PendingDeliveries != 2 || st.PendingBytes != 4096 {
			t.Fatalf("stats while byte-full = %+v, want PendingDeliveries=2 PendingBytes=4096", st)
		}

		d1 := receiveExact(t, ctx, tRecv, id1, data1)
		if err := d1.Accept(); err != nil {
			t.Fatalf("d1.Accept: %v", err)
		}
		d2 := receiveExact(t, ctx, tRecv, id2, data2)
		if err := d2.Accept(); err != nil {
			t.Fatalf("d2.Accept: %v", err)
		}

		id4, data4 := makeObject(314, 2048)
		if err := tSend.Publish(ctx, broadcast.Object{ID: id4, Data: data4}, broadcast.PublishOptions{}); err != nil {
			t.Fatal(err)
		}
		d4 := receiveExact(t, ctx, tRecv, id4, data4)
		if err := d4.Accept(); err != nil {
			t.Fatalf("d4.Accept: %v", err)
		}
	})
}
