package broadcast

import (
	"context"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"

	"github.com/ethp2p/ethp2p/identity"
)

// BenchmarkSessionDispatchFanout measures the throughput of the session
// dispatch path: drainPolls -> sendChunk -> outState enqueue.
func BenchmarkSessionDispatchFanout(b *testing.B) {
	for _, numPeers := range []int{1, 10, 50} {
		b.Run(fmt.Sprintf("peers=%d", numPeers), func(b *testing.B) {
			benchmarkSessionDispatchFanout(b, numPeers)
		})
	}
}

// BenchmarkOutboundLoopChunkThroughput measures the throughput of outState
// scheduling, head encoding, and completion posting via the chunk writer path.
func BenchmarkOutboundLoopChunkThroughput(b *testing.B) {
	p := testPeer("bench-peer")
	defer p.Close()

	p.out.openSession(peerOpenSession{
		channelID: "bench-channel",
		messageID: "bench-msg",
	})
	open, ok := p.out.nextCtrl()
	if !ok {
		b.Fatal("missing peerOpenSession")
	}
	o := open.(peerOpenSession)
	p.out.markOpened(sessionKey{channelID: o.channelID, messageID: o.messageID}, o.openGen, true)

	var processed atomic.Int64
	resultCh := make(chan channelEvent, 1024)
	ctx, cancel := context.WithCancel(b.Context())
	defer cancel()

	doneResult := make(chan struct{})
	go func() {
		defer close(doneResult)
		for {
			select {
			case <-resultCh:
				processed.Add(1)
			case <-ctx.Done():
				return
			}
		}
	}()

	doneWriter := make(chan struct{})
	go func() {
		defer close(doneWriter)
		for {
			chunk, ok := p.out.nextChunk()
			if !ok {
				select {
				case <-p.out.chunkWake:
					continue
				case <-ctx.Done():
					return
				}
			}
			_, _ = encodeChunkHead(chunk)
			select {
			case resultCh <- channelChunkSent{
				messageID: chunk.messageID,
				peerID:    chunk.peerID,
				handle:    chunk.handle,
				size:      len(chunk.payload),
			}:
			case <-ctx.Done():
				return
			}
		}
	}()

	b.ReportAllocs()
	sessionDone := make(chan struct{})
	var sent int64
	for i := 0; b.Loop(); i++ {
		p.out.enqueueChunk(peerSendChunk{
			peerID:      "bench-peer",
			channelID:   "bench-channel",
			messageID:   "bench-msg",
			handle:      ChunkHandle(i),
			payload:     []byte("bench-payload"),
			resultCh:    resultCh,
			sessionDone: sessionDone,
		})
		sent++
	}

	spinUntil(func() bool {
		return processed.Load() >= sent
	})

	b.StopTimer()
	cancel()
	<-doneWriter
	<-doneResult
}

type dispatchStrategy struct {
	pollQueue []ChunkDispatch[*testChunk]
}

func (cs *dispatchStrategy) HaveChunk(_ *testChunk) bool { return false }
func (cs *dispatchStrategy) VerifyChunk(_ identity.PeerID, _ *testChunk, _ []byte) Verdict {
	return VerdictAccepted
}
func (cs *dispatchStrategy) Verified() <-chan VerifyResult[*testChunk] { return nil }
func (cs *dispatchStrategy) DedupKey(_ *testChunk) []byte              { return nil }
func (cs *dispatchStrategy) AttachPeer(identity.PeerID)                {}
func (cs *dispatchStrategy) DetachPeer(identity.PeerID, bool)          {}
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
func (cs *dispatchStrategy) PollRouting(bool) (*testRouting, bool)               { return nil, false }
func (cs *dispatchStrategy) ChunkSent(_ identity.PeerID, _ ChunkHandle, _ error) {}
func (cs *dispatchStrategy) Progress() (have, need int)                          { return 0, 0 }
func (cs *dispatchStrategy) Close() error                                        { return nil }

func benchmarkSessionDispatchFanout(b *testing.B, numPeers int) {
	strat := &dispatchStrategy{}
	channelInbox := make(chan channelEvent, 4096)

	tr := &Channel[*testChunk, *testRouting]{
		engine: &Engine{config: EngineConfig{Observer: NoOpObserver{}}},
		id:     "bench-channel",
		scheme: Scheme[*testChunk, *testRouting]{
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
		open, ok := peer.out.nextCtrl()
		if !ok {
			b.Fatal("missing peerOpenSession")
		}
		o := open.(peerOpenSession)
		peer.out.markOpened(sessionKey{channelID: o.channelID, messageID: o.messageID}, o.openGen, true)

		go func(p *PeerConn) {
			for {
				sc, ok := p.out.nextChunk()
				if !ok {
					select {
					case <-p.out.chunkWake:
						continue
					case <-ctx.Done():
						return
					}
				}
				select {
				case sc.resultCh <- channelChunkSent{
					messageID: sc.messageID,
					peerID:    sc.peerID,
					handle:    sc.handle,
					size:      len(sc.payload),
				}:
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
