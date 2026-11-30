package broadcast

import (
	"context"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	ethp2p "github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/wire"
)

// BenchmarkSessionDispatchFanout measures the throughput of the session
// dispatch path: drainPolls -> sendChunk -> PeerConn slot enqueue.
func BenchmarkSessionDispatchFanout(b *testing.B) {
	for _, numPeers := range []int{1, 10, 50} {
		b.Run(fmt.Sprintf("peers=%d", numPeers), func(b *testing.B) {
			benchmarkSessionDispatchFanout(b, numPeers)
		})
	}
}

// BenchmarkOutboundLoopChunkThroughput measures the throughput of PeerConn's
// actor loop scheduling and writing chunks via runChunkWriter.
func BenchmarkOutboundLoopChunkThroughput(b *testing.B) {
	ctx, cancel := context.WithCancelCause(b.Context())
	defer cancel(nil)

	streams := &blackholeOpener{}
	bcastOut := &blackholeStream{}
	p := &PeerConn{
		engine: &Engine{},
		id:     "bench-peer",
		handle: streams,
		cmds:   make(chan peerCmd, peerInboxCap),
		events: make(chan peerEvent, peerInboxCap),
		ctx:    ctx,
		cancel: cancel,
		done:   make(chan struct{}),
	}

	var processed atomic.Int64
	resultCh := make(chan channelEvent, 1024)
	go func() {
		for range resultCh {
			processed.Add(1)
		}
	}()

	st := newPeerLoopState(ctx)
	st.handshook = true
	st.loopsStarted = true
	st.ctrlOut = bcastOut
	p.wg.Go(func() { p.runCtrlWriter(bcastOut, st.ctrlTx) })
	p.wg.Go(func() { p.runChunkWriter(st.chunkTx) })
	done := make(chan struct{})
	go func() {
		defer close(done)
		timer := time.NewTimer(time.Hour)
		defer timer.Stop()
		timer.Stop()
		for {
			select {
			case <-ctx.Done():
				p.wg.Wait()
				return
			case cmd := <-p.cmds:
				p.handleCmd(st, cmd)
			case evt := <-p.events:
				p.handleEvent(st, evt, func() {}, timer)
			}
		}
	}()

	p.openSession(ctx.Done(), peerOpenSession{
		channelID: "bench-channel",
		messageID: "bench-msg",
	})

	b.ResetTimer()
	b.ReportAllocs()

	sessionDone := make(chan struct{})
	for i := range b.N {
		p.sendChunk(ctx.Done(), peerSendChunk{
			ctx:         ctx,
			peerID:      "bench-peer",
			channelID:   "bench-channel",
			messageID:   "bench-msg",
			handle:      ChunkHandle(i),
			payload:     []byte("bench-payload"),
			resultCh:    resultCh,
			sessionDone: sessionDone,
		})
	}

	spinUntil(func() bool {
		return processed.Load() >= int64(b.N)
	})

	b.StopTimer()
	cancel(nil)
	<-done
	close(resultCh)
}

type dispatchStrategy struct {
	pollQueue []ChunkDispatch[*testChunk]
}

func (cs *dispatchStrategy) HaveChunk(_ *testChunk) bool { return false }

func (cs *dispatchStrategy) VerifyChunk(_ identity.PeerID, _ *testChunk, _ []byte) Verdict {
	return VerdictAccepted
}

func (cs *dispatchStrategy) Verified() <-chan VerifyResult[*testChunk] { return nil }

func (cs *dispatchStrategy) DedupKey(_ *testChunk) []byte { return nil }

func (cs *dispatchStrategy) AttachPeer(identity.PeerID) {}

func (cs *dispatchStrategy) DetachPeer(identity.PeerID, bool) {}

func (cs *dispatchStrategy) TakeChunk(_ identity.PeerID, _ *testChunk, _ []byte, _ *DedupCancel) (Verdict, bool, error) {
	return VerdictAccepted, false, nil
}

func (cs *dispatchStrategy) Decode() ([]byte, error) { return nil, nil }

func (cs *dispatchStrategy) RoutingUpdate(_ identity.PeerID, _ *testRouting) ([]ChunkHandle, error) {
	return nil, nil
}

func (cs *dispatchStrategy) PollChunks() []ChunkDispatch[*testChunk] {
	if len(cs.pollQueue) == 0 {
		return nil
	}
	chunks := cs.pollQueue
	cs.pollQueue = nil
	return chunks
}

func (cs *dispatchStrategy) PollRouting(force bool) (*testRouting, bool) {
	return nil, false
}

func (cs *dispatchStrategy) ChunkSent(_ identity.PeerID, _ ChunkHandle, _ error) {}

func (cs *dispatchStrategy) Progress() (have, need int) { return 0, 0 }

func (cs *dispatchStrategy) Close() error { return nil }

// blackholeOpener discards stream writes to benchmark outbound loop overhead.
type blackholeOpener struct{}

func (*blackholeOpener) OpenUniStream(context.Context) (ethp2p.SendStream, error) {
	return &blackholeStream{}, nil
}

func (*blackholeOpener) AcceptUniStream(ctx context.Context) (ethp2p.ReceiveStream, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (*blackholeOpener) Close(wire.Code) {}

func (*blackholeOpener) Context() context.Context { return context.Background() }

type blackholeStream struct{}

func (s *blackholeStream) Write(p []byte) (int, error) { return len(p), nil }

func (s *blackholeStream) Close() error { return nil }

func (s *blackholeStream) CancelWrite(_ wire.Code) {}

func (s *blackholeStream) SetWriteDeadline(_ time.Time) error { return nil }

func benchmarkSessionDispatchFanout(b *testing.B, numPeers int) {
	strat := &dispatchStrategy{}

	channelInbox := make(chan channelEvent, 4096)

	tr := &Channel[*testChunk, *testRouting, *testPreamble]{
		engine: &Engine{config: EngineConfig{Observer: NoOpObserver{}}},
		id:     "bench-channel",
		scheme: Scheme[*testChunk, *testRouting, *testPreamble]{
			NewCI: func() *testChunk { return &testChunk{} },
			NewR:  func() *testRouting { return &testRouting{} },
		},
		inbox: channelInbox,
		ctx:   b.Context(),
	}
	s := tr.newSession("bench-msg", []byte("preamble"), false, strat)
	defer s.Close()

	ctx, cancel := context.WithCancel(b.Context())
	defer cancel()

	peerIDs := make([]identity.PeerID, numPeers)
	for i := range numPeers {
		pid := identity.PeerID(fmt.Sprintf("p%d", i))
		peerIDs[i] = pid
		peer := testPeer(pid)
		s.handlePeerAttached(peer)
		go func(p *PeerConn) {
			for {
				select {
				case cmd := <-p.cmds:
					sc, ok := cmd.(cmdSendChunk)
					if !ok {
						continue
					}
					select {
					case sc.chunk.resultCh <- channelChunkSent{
						messageID: sc.chunk.messageID,
						peerID:    sc.chunk.peerID,
						handle:    sc.chunk.handle,
						size:      len(sc.chunk.payload),
					}:
					case <-ctx.Done():
						return
					}
				case <-ctx.Done():
					return
				}
			}
		}(peer)
	}

	b.ReportAllocs()

	for i := 0; b.Loop(); i++ {
		for _, pid := range peerIDs {
			strat.pollQueue = append(strat.pollQueue, ChunkDispatch[*testChunk]{
				Peer:    pid,
				ChunkID: &testChunk{ID: i, Data: []byte("bench")},
				Data:    []byte("bench"),
			})
		}
		s.drainPolls()
		for range numPeers {
			event := <-channelInbox
			completion, ok := event.(channelChunkSent)
			if !ok {
				b.Fatalf("unexpected completion event %T", event)
			}
			s.handleSendComplete(completion.peerID, completion.handle, completion.err, completion.size)
		}
	}
}

func spinUntil(cond func() bool) {
	for !cond() {
		runtime.Gosched()
	}
}
