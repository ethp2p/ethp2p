package ethp2p

import (
	"context"
	"errors"
	"sync"

	"github.com/ethp2p/ethp2p/enr"
	"github.com/ethp2p/ethp2p/identity"
)

// Dialer coalesces concurrent outbound dials to the same peer over a [Stack].
// Waiters share a single in-flight [Stack.Dial] attempt; an attempt is
// cancelled only when all active waiters cancel or the stack closes.
type Dialer struct {
	stack *Stack
	mu    sync.Mutex
	calls map[identity.PeerID]*dialCall
}

type dialCall struct {
	done    chan struct{}
	err     error
	waiters int
	cancel  context.CancelFunc
}

// NewDialer returns a Dialer bound to s.
func NewDialer(s *Stack) *Dialer {
	return &Dialer{
		stack: s,
		calls: make(map[identity.PeerID]*dialCall),
	}
}

// Dial connects to target, joining an in-flight dial to the same peer ID if
// one is active. Cancelling ctx abandons only this caller's wait; the
// underlying dial continues while at least one waiter remains.
func (d *Dialer) Dial(ctx context.Context, target *enr.Record) error {
	if target == nil {
		return errors.New("nil target record")
	}
	if err := d.stack.ensureStarted(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	id := target.PeerID()

	d.mu.Lock()
	call := d.calls[id]
	if call != nil {
		call.waiters++
		d.mu.Unlock()
	} else {
		callCtx, callCancel := context.WithCancel(d.stack.ctx)
		call = &dialCall{
			done:    make(chan struct{}),
			waiters: 1,
			cancel:  callCancel,
		}
		d.calls[id] = call
		d.mu.Unlock()

		go func() {
			err := d.stack.Dial(callCtx, target)
			callCancel()
			d.mu.Lock()
			call.err = err
			if d.calls[id] == call {
				delete(d.calls, id)
			}
			close(call.done)
			d.mu.Unlock()
		}()
	}

	select {
	case <-call.done:
		if call.err == nil {
			d.stack.updatePeerRecord(id, target)
		}
		return call.err
	case <-ctx.Done():
		d.mu.Lock()
		call.waiters--
		if call.waiters == 0 {
			if d.calls[id] == call {
				delete(d.calls, id)
			}
			call.cancel()
		}
		d.mu.Unlock()
		return ctx.Err()
	}
}
