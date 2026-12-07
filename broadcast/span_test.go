package broadcast_test

import (
	"bytes"
	"runtime"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/schedule"
)

// TestSpanUrgencyDrivesOutboundBudgetPriority proves the send path reserves
// budget at the span's live urgency instead of the topic's static priority: an
// object queued SECOND at urgency 0 is granted before an object already queued
// at the Background urgency 7.
func TestSpanUrgencyDrivesOutboundBudgetPriority(t *testing.T) {
	ctx := testCtx(t)
	const (
		objSize  = 256
		rateBps  = 8 * 2 * objSize // 512 B/s
		burstB   = objSize
		spanSlot = 9
	)
	budget := schedule.NewBudget(rateBps, burstB)
	// Drain the initial burst so both objects must queue on the budget and are
	// therefore ordered strictly by urgency, never by pull or map order.
	if !budget.TryReserve(schedule.MaxUrgency, objSize) {
		t.Fatal("drain burst failed")
	}

	a := newTestNode(t, broadcast.Limits{})
	b := newTestNode(t, broadcast.Limits{})
	scheme := testWholeScheme{hashCommitment: true}
	tA, err := a.eng.Join("span-prio", broadcast.TopicConfig{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	tB, err := b.eng.Join("span-prio", broadcast.TopicConfig{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	connectNodes(t, ctx, a, b)
	waitPeers(t, ctx, tA, 1)
	waitPeers(t, ctx, tB, 1)

	// 1. Park the Background urgent object (class 7) in the budget queue first.
	bgID, bgData := makePayload(11, objSize)
	bgSpan := schedule.New(ctx, schedule.Options{
		Slot: spanSlot, Phase: "backfill", Class: schedule.ClassBackground, Budget: budget,
	})
	defer bgSpan.Cancel()
	if got := bgSpan.Urgency(); got != uint8(schedule.ClassBackground) {
		t.Fatalf("background span urgency = %d, want %d", got, uint8(schedule.ClassBackground))
	}
	if err := tA.Publish(bgSpan.Context(), broadcast.Object{ID: bgID, Data: bgData}, broadcast.PublishOptions{}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, ctx, "background object parked in budget", func() bool {
		return budget.Stats().Queued == 1
	})

	// 2. Queue the consensus object second, at a live urgency its Background
	// class does not imply; only span urgency can grant it first.
	blkID, blkData := makePayload(12, objSize)
	blkSpan := schedule.New(ctx, schedule.Options{
		Slot: spanSlot, Phase: "block", Class: schedule.ClassBackground,
		HasUrgency: true, Urgency: uint8(schedule.ClassProof), Budget: budget,
	})
	defer blkSpan.Cancel()
	if err := tA.Publish(blkSpan.Context(), broadcast.Object{ID: blkID, Data: blkData}, broadcast.PublishOptions{}); err != nil {
		t.Fatal(err)
	}
	// Live promotion after Publish: 1 -> 0 stays ahead of Background 7 either
	// way, so the ordering assertion never depends on pull timing.
	blkSpan.SetUrgency(uint8(schedule.ClassBlock))

	first, err := tB.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if first.ID != blkID || !bytes.Equal(first.Data, blkData) {
		t.Fatalf("first delivery = %x, want live high-urgency object %x", first.ID[:4], blkID[:4])
	}
	_ = first.Accept()

	second, err := tB.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if second.ID != bgID || !bytes.Equal(second.Data, bgData) {
		t.Fatalf("second delivery = %x, want background object %x", second.ID[:4], bgID[:4])
	}
	_ = second.Accept()

	// Two budget-gated Reserves completed (the drain TryReserve is not a wait).
	waitUntil(t, ctx, "budget reports both span sends", func() bool {
		st := budget.Stats()
		return st.Waits == 2 && st.ReservedBytes >= 3*objSize && st.Queued == 0
	})
}

// TestSpanCancelReleasesBlockedBudgetReserve proves that cancelling a span
// unblocks an in-flight budget reservation immediately, leaks no goroutine, and
// does not hot-loop retries for an object whose consensus window closed.
func TestSpanCancelReleasesBlockedBudgetReserve(t *testing.T) {
	runtime.GC()
	base := runtime.NumGoroutine()

	ctx := testCtx(t)
	// 8 bits/s == 1 B/s: a 512-byte object can never be sent before the test
	// deadline, so the send is guaranteed to park inside Budget.Reserve.
	budget := schedule.NewBudget(8, 1024)
	if !budget.TryReserve(schedule.MaxUrgency, 1024) {
		t.Fatal("drain burst failed")
	}

	a := newTestNode(t, broadcast.Limits{})
	b := newTestNode(t, broadcast.Limits{})
	scheme := testWholeScheme{hashCommitment: true}
	tA, err := a.eng.Join("span-cancel", broadcast.TopicConfig{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	tB, err := b.eng.Join("span-cancel", broadcast.TopicConfig{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}

	span := schedule.New(ctx, schedule.Options{
		Slot: 10, Phase: "das-custody", Class: schedule.ClassDAS, Budget: budget,
	})
	id, data := makePayload(13, 512)
	if err := tA.Publish(span.Context(), broadcast.Object{ID: id, Data: data}, broadcast.PublishOptions{}); err != nil {
		t.Fatal(err)
	}

	connectNodes(t, ctx, a, b)
	waitPeers(t, ctx, tA, 1)
	waitUntil(t, ctx, "send parked in budget reserve", func() bool {
		return budget.Stats().Queued == 1
	})

	span.Cancel()
	waitUntil(t, ctx, "cancelled reserve released", func() bool {
		st := budget.Stats()
		return st.Queued == 0 && st.Cancelled == 1
	})
	waitUntil(t, ctx, "aborted send recorded", func() bool {
		return a.obs.sentCount(tA.ID(), id) == 1
	})

	// The peer route must keep working for objects that carry no span.
	nextID, nextData := makePayload(14, 512)
	if err := tA.Publish(ctx, broadcast.Object{ID: nextID, Data: nextData}, broadcast.PublishOptions{}); err != nil {
		t.Fatal(err)
	}
	got, err := tB.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != nextID || !bytes.Equal(got.Data, nextData) {
		t.Fatalf("post-cancel delivery = %x, want %x", got.ID[:4], nextID[:4])
	}
	_ = got.Accept()

	// Exactly one attempt for the aborted object: the closed window retired it
	// for this peer instead of retrying forever.
	if c := a.obs.sentCount(tA.ID(), id); c != 1 {
		t.Fatalf("aborted object send attempts = %d, want 1", c)
	}

	a.close(false)
	b.close(false)
	waitUntil(t, ctx, "goroutines return to baseline", func() bool {
		runtime.GC()
		return runtime.NumGoroutine() <= base+2
	})
}

// TestSpanDeadlineBoundsServingWindow proves a span WITHOUT an explicit
// PublishOptions.ServeUntil bounds the serving window to the span deadline
// (300ms) instead of the 30s default TTL.
func TestSpanDeadlineBoundsServingWindow(t *testing.T) {
	ctx := testCtx(t)
	a := newTestNode(t, broadcast.Limits{})
	tA, err := a.eng.Join("span-window", broadcast.TopicConfig{Scheme: testWholeScheme{hashCommitment: true}})
	if err != nil {
		t.Fatal(err)
	}

	span := schedule.New(ctx, schedule.Options{
		Slot: 11, Class: schedule.ClassBlock, Deadline: time.Now().Add(300 * time.Millisecond),
	})
	defer span.Cancel()

	id, data := makePayload(15, 4096)
	if err := tA.Publish(span.Context(), broadcast.Object{ID: id, Data: data}, broadcast.PublishOptions{}); err != nil {
		t.Fatal(err)
	}
	if st := tA.Stats(); st.ActiveSessions != 1 {
		t.Fatalf("active sessions after publish = %d, want 1", st.ActiveSessions)
	}
	waitUntil(t, ctx, "span deadline evicts served object", func() bool {
		return tA.Stats().ActiveSessions == 0
	})
}
