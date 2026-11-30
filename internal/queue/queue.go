// Package queue provides a blocking, unbounded FIFO whose items carry
// external backpressure (such as QUIC stream credit).
package queue

import (
	"context"
	"sync"
)

// Queue is a thread-safe FIFO for items whose backpressure lives outside the
// queue (for example, unread QUIC streams holding stream credit). Safe for
// concurrent Push, Pop, Close, and Len calls.
type Queue[T any] struct {
	mu     sync.Mutex
	items  []T
	closed bool
	notify chan struct{} // cap 1; signaled whenever items is non-empty
	done   chan struct{} // closed once in Close to wake all Pop waiters
}

// New returns an empty, open Queue.
func New[T any]() *Queue[T] {
	return &Queue[T]{
		notify: make(chan struct{}, 1),
		done:   make(chan struct{}),
	}
}

func (q *Queue[T]) signal() {
	select {
	case q.notify <- struct{}{}:
	default:
	}
}

// Push appends item and wakes one Pop waiter. Reports false if closed.
func (q *Queue[T]) Push(item T) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return false
	}
	q.items = append(q.items, item)
	q.signal()
	return true
}

// Pop blocks until an item is available, the queue is closed and empty, or ctx
// ends. Returns (item, true, nil) on delivery; (zero, false, nil) when closed
// and drained; (zero, false, ctx.Err()) on context cancellation.
func (q *Queue[T]) Pop(ctx context.Context) (T, bool, error) {
	var zero T
	for {
		q.mu.Lock()
		if len(q.items) == 0 && q.closed {
			q.mu.Unlock()
			return zero, false, nil
		}
		if err := ctx.Err(); err != nil {
			// Preserve wakefulness for any other waiter if we consumed a notify.
			if len(q.items) > 0 {
				q.signal()
			}
			q.mu.Unlock()
			return zero, false, err
		}
		if len(q.items) > 0 {
			item := q.items[0]
			q.items[0] = zero
			q.items = q.items[1:]
			if len(q.items) > 0 {
				q.signal()
			} else {
				q.items = nil
			}
			q.mu.Unlock()
			return item, true, nil
		}
		q.mu.Unlock()

		select {
		case <-q.notify:
		case <-q.done:
		case <-ctx.Done():
			return zero, false, ctx.Err()
		}
	}
}

// Close marks the queue closed, wakes all Pop waiters, and returns all
// remaining undelivered items so the caller can dispose of them outside the
// queue mutex. Idempotent: subsequent Close calls return nil.
func (q *Queue[T]) Close() []T {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return nil
	}
	q.closed = true
	items := q.items
	q.items = nil
	close(q.done)
	return items
}

// Len returns the number of currently queued items.
func (q *Queue[T]) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}
