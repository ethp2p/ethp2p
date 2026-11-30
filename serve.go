package ethp2p

import (
	"context"
	"sync"

	"github.com/ethp2p/ethp2p/wire"
)

// Serve accepts inbound connections on s and runs each control handshake
// concurrently until ctx is cancelled or s closes, then waits for all in-flight
// handshakes to finish. If admit is non-nil and returns a code other than
// [wire.Unspecified], the pending connection is rejected with that code before
// any protocol sees it; otherwise it is admitted.
func Serve(ctx context.Context, s *Stack, admit func(*PendingConn) wire.Code) error {
	if err := s.ensureStarted(); err != nil {
		return err
	}
	bound, cleanup := joinContext(ctx, s.ctx)
	defer cleanup()

	var wg sync.WaitGroup
	for {
		conn, err := s.transport.Accept(bound)
		if err != nil {
			wg.Wait()
			if s.ctx.Err() != nil {
				return ErrStackClosed
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		wg.Go(func() {
			pending, err := s.handshakeInbound(bound, conn)
			if err != nil {
				return
			}
			if admit != nil {
				if code := admit(pending); code != wire.Unspecified {
					pending.Reject(code)
					return
				}
			}
			_ = pending.Admit()
		})
	}
}
