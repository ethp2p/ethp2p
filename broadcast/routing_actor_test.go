package broadcast

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestUnchangedRoutingDoesNotWakeOutboundScheduler(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		engine := &Engine{ctx: ctx, limits: Limits{MaxOutboundPerPeer: 8}}
		topic := newTopic(engine, "routing", TopicConfig{})
		p := &peer{
			engine: engine, key: 1, ctx: ctx,
			remoteSubs: map[TopicID]struct{}{topic.id: {}},
			ready:      make(map[TopicID]*Topic),
			readySeq:   make(map[TopicID]uint64),
			rrCursor:   make(map[int]int),
			outWake:    make(chan struct{}, 1),
			inflight:   make(map[uint64]inflightEntry),
		}
		topic.members[p.key] = p
		var calls atomic.Int32
		for i := range defaultMaxActivePerTopic {
			id := ObjectID{byte(i)}
			topic.sessions[id] = &objSession{
				id: uint64(i + 1), objID: id, serveable: true, serveUntil: time.Now().Add(time.Minute),
				schemeSess: &exhaustedRoutingSession{calls: &calls},
			}
		}
		const verifiedIndex = 0
		id := ObjectID{}
		sendCtx, stopSend := context.WithCancelCause(ctx)
		p.inflight[1] = inflightEntry{topic: topic.id, obj: id, sessID: 1, index: verifiedIndex, cancel: stopSend}
		var workers sync.WaitGroup
		workers.Go(topic.run)
		workers.Go(p.outboundLoop)
		defer func() {
			cancel()
			close(topic.stopCh)
			workers.Wait()
		}()

		topic.call(ctx, func() { topic.observeRouting(p, id, []byte{1}) })
		synctest.Wait()
		if cause, ok := errors.AsType[abortCause](context.Cause(sendCtx)); !ok || cause.code != Redundant {
			t.Fatalf("fresh verified bit failed to cancel its send: %v", context.Cause(sendCtx))
		}
		first := calls.Load()
		if first == 0 {
			t.Fatal("fresh inventory never reached the scheduler")
		}
		topic.call(ctx, func() { topic.observeRouting(p, id, []byte{1}) })
		synctest.Wait()
		if got := calls.Load(); got != first {
			t.Fatalf("replayed hint called Next %d extra times", got-first)
		}
	})
}

type exhaustedRoutingSession struct {
	Session
	calls    *atomic.Int32
	verified bool
}

func (s *exhaustedRoutingSession) Next(PeerKey) ([]byte, []byte, bool) {
	s.calls.Add(1)
	return nil, nil, false
}

func (*exhaustedRoutingSession) Snapshot() []byte              { return nil }
func (*exhaustedRoutingSession) PieceIndex([]byte) (int, bool) { return 0, true }
func (*exhaustedRoutingSession) SetPieceBusy(int, bool)        {}
func (s *exhaustedRoutingSession) PeerVerified(_ PeerKey, index int) bool {
	return index == 0 && s.verified
}

func (s *exhaustedRoutingSession) Observe(_ PeerKey, data []byte) (bool, error) {
	verified := data[0] == 1
	changed := verified != s.verified
	s.verified = verified
	return changed, nil
}
