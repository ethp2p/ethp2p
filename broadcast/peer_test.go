package broadcast

import (
	"context"
	"testing"
	"testing/synctest"

	bcastpb "github.com/ethp2p/ethp2p/broadcast/pb"
)

// An excess session is refused at once rather than waited for: a waiting
// session would hold stream credit the chunk streams of admitted sessions need.
func TestAcceptSessionRejectsFullHandlerBudgetAsUnspecified(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		peer := &PeerConn{ctx: ctx, sessionSem: make(chan struct{}, 1)}
		peer.sessionSem <- struct{}{}

		stream := &recordingReceiveStream{}
		done := make(chan struct{})
		go func() {
			defer close(done)
			peer.acceptSession(stream, &bcastpb.Sess_Open{})
		}()
		// Wait returns once every goroutine in the bubble is blocked, so an
		// acceptSession that queues for a slot leaves done open.
		synctest.Wait()
		select {
		case <-done:
		default:
			t.Error("acceptSession waited for a handler slot")
			cancel()
			<-done
		}
		requireCode(t, stream.CancelReadCodes(), 0)
	})
}
