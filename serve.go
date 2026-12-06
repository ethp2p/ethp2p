package ethp2p

import (
	"context"
	"errors"
	"sync"

	"github.com/ethp2p/ethp2p/internal/ctxjoin"
	"github.com/ethp2p/ethp2p/transport"
)

const defaultMaxInFlight = 32

// ServeOptions configures [Serve].
type ServeOptions struct {
	MaxPeers    int         // > 0 enforces capacity & toggles ep.SetNativeAtCapacity
	MaxInFlight int         // default 32 bounded concurrent handshakes
	Admit       Admission   // nil admits all valid peers
	OnError     func(error) // optional non-fatal attempt reporter
}

// Serve runs a bounded concurrent accept loop over s until ctx cancels, s closes,
// or the underlying endpoint closes, joining all in-flight handshakes on exit.
func Serve(ctx context.Context, s *Stack, opts ServeOptions) error {
	if s == nil {
		return errors.New("ethp2p: nil stack")
	}
	protos, err := s.activate()
	if err != nil {
		return err
	}
	maxInFlight := opts.MaxInFlight
	if maxInFlight <= 0 {
		maxInFlight = defaultMaxInFlight
	}
	enforceCap := opts.MaxPeers > 0
	if enforceCap {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return ErrStackClosed
		}
		s.maxPeers = opts.MaxPeers
		s.updateCapacityLocked()
		s.mu.Unlock()
		defer func() {
			s.mu.Lock()
			s.maxPeers = 0
			s.updateCapacityLocked()
			s.mu.Unlock()
		}()
	}

	loopCtx, cancelLoop := context.WithCancel(ctx)
	serveCtx, cleanup := ctxjoin.Join(loopCtx, s.ctx)
	sem := make(chan struct{}, maxInFlight)
	var wg sync.WaitGroup
	defer func() {
		cancelLoop()
		wg.Wait()
		cleanup()
	}()

	for {
		select {
		case sem <- struct{}{}:
		case <-serveCtx.Done():
			return s.opErr(serveCtx, serveCtx.Err())
		}
		conn, err := s.ep.Accept(serveCtx)
		if err != nil {
			<-sem
			if serveCtx.Err() != nil || errors.Is(err, transport.ErrClosed) {
				return s.opErr(serveCtx, err)
			}
			if opts.OnError != nil {
				opts.OnError(err)
			}
			continue
		}
		wg.Go(func() {
			defer func() { <-sem }()
			if _, err := s.handshakeAndCommit(serveCtx, conn, protos, opts.Admit, enforceCap); err != nil {
				if opts.OnError != nil && serveCtx.Err() == nil {
					opts.OnError(err)
				}
			}
		})
	}
}
