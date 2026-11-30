package queue

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"
)

func TestQueueFIFOAndClose(t *testing.T) {
	q := New[int]()
	for i := range 5 {
		if !q.Push(i) {
			t.Fatalf("Push(%d) returned false", i)
		}
	}
	if got := q.Len(); got != 5 {
		t.Fatalf("Len() = %d, want 5", got)
	}

	for i := range 3 {
		v, ok, err := q.Pop(t.Context())
		if err != nil || !ok || v != i {
			t.Fatalf("Pop() = (%d, %v, %v), want (%d, true, nil)", v, ok, err, i)
		}
	}

	rem := q.Close()
	if !slices.Equal(rem, []int{3, 4}) {
		t.Fatalf("Close() = %v, want [3 4]", rem)
	}
	if q.Push(5) {
		t.Fatal("Push after Close returned true")
	}
	if again := q.Close(); again != nil {
		t.Fatalf("second Close() = %v, want nil", again)
	}

	v, ok, err := q.Pop(t.Context())
	if err != nil || ok || v != 0 {
		t.Fatalf("Pop on closed empty queue = (%d, %v, %v), want (0, false, nil)", v, ok, err)
	}
}

func TestQueuePopCancel(t *testing.T) {
	q := New[string]()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, ok, err := q.Pop(ctx)
		if ok {
			done <- errors.New("unexpected ok=true")
			return
		}
		done <- err
	}()

	time.Sleep(10 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Pop err = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Pop did not unblock on ctx cancel")
	}

	// Pre-cancelled ctx must not consume a queued item and must keep notifying live waiters.
	if !q.Push("keep") {
		t.Fatal("Push failed")
	}
	v, ok, err := q.Pop(ctx)
	if ok || !errors.Is(err, context.Canceled) || v != "" {
		t.Fatalf("Pop(cancelled) = (%q, %v, %v), want empty + Canceled", v, ok, err)
	}
	v, ok, err = q.Pop(t.Context())
	if err != nil || !ok || v != "keep" {
		t.Fatalf("live Pop after cancelled Pop = (%q, %v, %v), want (%q, true, nil)", v, ok, err, "keep")
	}
}

func TestQueueMultipleWaitersUnblockOnClose(t *testing.T) {
	q := New[int]()
	const waiters = 8
	results := make(chan error, waiters)
	for range waiters {
		go func() {
			v, ok, err := q.Pop(t.Context())
			if err != nil || ok || v != 0 {
				results <- errors.New("expected (0, false, nil)")
				return
			}
			results <- nil
		}()
	}

	time.Sleep(10 * time.Millisecond)
	if rem := q.Close(); len(rem) != 0 {
		t.Fatalf("Close() = %v, want empty", rem)
	}

	for range waiters {
		select {
		case err := <-results:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(time.Second):
			t.Fatal("Pop waiter did not unblock on Close")
		}
	}
}

func TestQueueConcurrentStress(t *testing.T) {
	q := New[int]()
	const (
		producers = 4
		consumers = 4
		perProd   = 200
	)
	var prodWg sync.WaitGroup
	for p := range producers {
		prodWg.Go(func() {
			base := p * perProd
			for i := range perProd {
				q.Push(base + i)
			}
		})
	}

	seen := make([]bool, producers*perProd)
	var seenMu sync.Mutex
	var consWg sync.WaitGroup
	for range consumers {
		consWg.Go(func() {
			for {
				v, ok, err := q.Pop(t.Context())
				if err != nil {
					t.Errorf("Pop err: %v", err)
					return
				}
				if !ok {
					return
				}
				seenMu.Lock()
				if seen[v] {
					t.Errorf("duplicate item %d", v)
				}
				seen[v] = true
				seenMu.Unlock()
			}
		})
	}

	prodWg.Wait()
	for q.Len() > 0 {
		time.Sleep(time.Millisecond)
	}
	rem := q.Close()
	consWg.Wait()
	for _, v := range rem {
		seen[v] = true
	}
	for i, ok := range seen {
		if !ok {
			t.Fatalf("missing item %d", i)
		}
	}
}
