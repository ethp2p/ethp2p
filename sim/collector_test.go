package sim

import (
	"context"
	"reflect"
	"testing"
	"time"
)

func TestNodeEventDoesNotCarryPayloadData(t *testing.T) {
	if _, ok := reflect.TypeFor[NodeEvent]().FieldByName("Data"); ok {
		t.Fatal("NodeEvent must remain metadata-only; payload data is retained by buffered event channels")
	}
}

func TestCollectorStatsLatency(t *testing.T) {
	pub := make(chan NodeEvent)
	recv := make(chan NodeEvent)
	c := &StatsCollector{published: pub, received: recv}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan ScenarioStats, 1)
	go func() { done <- c.Run(ctx) }()

	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	pub <- NodeEvent{MessageID: "msg-0", NodeNum: 0, At: t0}
	recv <- NodeEvent{MessageID: "msg-0", NodeNum: 1, At: t0.Add(125 * time.Millisecond)}
	// Unbuffered send completes only after the previous select iteration finishes.
	pub <- NodeEvent{MessageID: "msg-1", NodeNum: 0, At: t0.Add(time.Second)}
	cancel()
	stats := <-done

	if _, ok := stats.PublishedMessages["msg-0"]; !ok {
		t.Fatal("missing published msg-0")
	}
	if got := stats.ReceivedLatency[1]["msg-0"]; got != 125*time.Millisecond {
		t.Fatalf("latency = %v, want 125ms", got)
	}
}
