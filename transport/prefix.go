package transport

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

const (
	maxStreamsPendingClassify = 4
	multistreamFirstByte      = 0x13
)

// prefixRouter isolates 0x13 bidirectional stream classification and queues.
// It is allocated only on dual-mode connections negotiating [ProfilePrefix].
type prefixRouter struct {
	sem        chan struct{}
	libStreams *streamQueue
	ethBidi    *streamQueue
}

func newPrefixRouter() *prefixRouter {
	return &prefixRouter{
		sem:        make(chan struct{}, maxStreamsPendingClassify),
		libStreams: &streamQueue{wake: make(chan struct{}, 1)},
		ethBidi:    &streamQueue{wake: make(chan struct{}, 1)},
	}
}

func (r *prefixRouter) closeLibp2p() {
	for _, s := range r.libStreams.close() {
		resetBi(s, wire.Closing)
	}
}

func (r *prefixRouter) closeAll() {
	r.closeLibp2p()
	for _, s := range r.ethBidi.close() {
		resetBi(s, wire.Closing)
	}
}

func (r *prefixRouter) drainBidi(c *Conn) {
	defer r.closeAll()
	ctx := c.conn.Context()
	for {
		select {
		case r.sem <- struct{}{}:
		case <-ctx.Done():
			return
		}
		accepted, err := c.conn.AcceptStream(ctx)
		if err != nil {
			<-r.sem
			return
		}
		c.ep.wg.Go(func() {
			defer func() { <-r.sem }()
			isLibp2p, err := classifyBi(accepted, c.ep.classifyTimeout)
			if err != nil {
				if ctx.Err() == nil {
					if reset, ok := errors.AsType[*quic.StreamError](err); ok && reset.Remote {
						resetBi(accepted, wire.Unspecified)
					} else {
						resetBi(accepted, wire.TimeoutOr(err, wire.BadHeader))
					}
				}
				return
			}
			targetCtx, targetQ := c.ctx, r.ethBidi
			if isLibp2p {
				targetCtx, targetQ = c.dual.libp2pCtx, r.libStreams
			}
			if targetCtx.Err() != nil || !targetQ.push(accepted) {
				resetBi(accepted, wire.Closing)
			}
		})
	}
}

func classifyBi(stream *quic.Stream, timeout time.Duration) (bool, error) {
	if err := stream.SetReadDeadline(time.Now().Add(timeout)); err != nil {
		return false, err
	}
	defer func() { _ = stream.SetReadDeadline(time.Time{}) }()

	var head [wire.MaxHeaderLen]byte
	for i := range wire.MaxHeaderLen {
		n, err := stream.Peek(head[:i+1])
		if i == 0 && n >= 1 && head[0] == multistreamFirstByte {
			return true, nil
		}
		if err != nil {
			return false, err
		}
		if _, hlen, parseErr := wire.ParseHeader(head[:i+1]); parseErr != nil {
			return false, parseErr
		} else if hlen > 0 {
			return false, nil
		}
	}
	return false, errors.New("unreachable")
}

// streamQueue is a mutex-guarded FIFO for classified *quic.Stream handles
// whose backpressure is enforced externally by QUIC MaxIncomingStreams.
type streamQueue struct {
	mu     sync.Mutex
	items  []*quic.Stream
	closed bool
	wake   chan struct{}
}

func (q *streamQueue) signalLocked() {
	if !q.closed && len(q.items) > 0 {
		select {
		case q.wake <- struct{}{}:
		default:
		}
	}
}

func (q *streamQueue) push(s *quic.Stream) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return false
	}
	q.items = append(q.items, s)
	q.signalLocked()
	return true
}

func (q *streamQueue) pop(ctx context.Context) (*quic.Stream, error) {
	for {
		q.mu.Lock()
		if err := ctx.Err(); err != nil {
			q.signalLocked()
			q.mu.Unlock()
			return nil, err
		}
		if len(q.items) > 0 {
			s := q.items[0]
			q.items[0] = nil
			q.items = q.items[1:]
			if len(q.items) == 0 {
				q.items = nil
			} else {
				q.signalLocked()
			}
			q.mu.Unlock()
			return s, nil
		}
		closed := q.closed
		q.mu.Unlock()
		if closed {
			return nil, ErrConnClosed
		}
		select {
		case <-q.wake:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (q *streamQueue) close() []*quic.Stream {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return nil
	}
	q.closed = true
	items := q.items
	q.items = nil
	close(q.wake)
	return items
}
