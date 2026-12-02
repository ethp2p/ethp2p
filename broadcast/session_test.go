package broadcast

import (
	"bytes"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/ethp2p/ethp2p/frame"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/wire"
)

var _ Strategy[*testChunk, *testRouting] = (*mockStrategy)(nil)

func TestSession_ChunkIntake(t *testing.T) {
	for _, test := range []struct {
		name      string
		origin    bool
		haveChunk bool
		peers     []identity.PeerID
		wantTakes []identity.PeerID
	}{
		{name: "accepted in order", peers: []identity.PeerID{"p1", "p2", "p3"}, wantTakes: []identity.PeerID{"p1", "p2", "p3"}},
		{name: "already have chunk", haveChunk: true, peers: []identity.PeerID{"p1"}},
		{name: "origin", origin: true, haveChunk: true, peers: []identity.PeerID{"p1", "p2"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				strat := newMockStrategy()
				strat.haveChunk = test.haveChunk
				s := newTestSessionWithRole(strat, nil, test.origin)
				defer s.Close()

				for _, peer := range test.peers {
					s.handleChunkData(peer, &testChunk{Data: []byte("chunk-data")}, []byte("chunk-data"))
				}
				if len(strat.takeCalls) != len(test.wantTakes) {
					t.Fatalf("TakeChunk calls = %d, want %d", len(strat.takeCalls), len(test.wantTakes))
				}
				for i, call := range strat.takeCalls {
					if call.peer != test.wantTakes[i] || call.verdict != VerdictAccepted {
						t.Fatalf("take %d = {%q, %v}, want {%q, VerdictAccepted}", i, call.peer, call.verdict, test.wantTakes[i])
					}
				}
			})
		})
	}
}

func TestSession_DispatchTriggers(t *testing.T) {
	dispatch := ChunkDispatch[*testChunk]{Peer: "p1", ChunkID: &testChunk{Data: []byte("chunk-0")}, Data: []byte("chunk-0")}

	t.Run("peer attached", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			strat := newMockStrategy()
			strat.pollResults = []ChunkDispatch[*testChunk]{dispatch}
			s := newTestSession(strat, nil)
			defer s.Close()

			s.handlePeerAttached(testPeer("p1"))
			synctest.Wait()
			if strat.pollIdx != 1 || len(strat.attachCalls) != 1 || strat.attachCalls[0].peer != "p1" {
				t.Fatalf("pollIdx=%d attachCalls=%v", strat.pollIdx, strat.attachCalls)
			}
		})
	})

	t.Run("send complete", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			strat := newMockStrategy()
			strat.pollResults = []ChunkDispatch[*testChunk]{dispatch}
			s := newTestSession(strat, nil)
			defer s.Close()

			p := testPeer("p1")
			s.handlePeerAttached(p)
			synctest.Wait()
			openAndMarkReady(t, &p.out, s.messageID)
			chunk, ok := p.out.nextChunk()
			if !ok {
				t.Fatal("missing queued chunk")
			}
			strat.pollResults = append(strat.pollResults, ChunkDispatch[*testChunk]{Peer: "p1", ChunkID: &testChunk{Data: []byte("chunk-1")}, Data: []byte("chunk-1")})
			s.handleSendComplete(chunk.peerID, chunk.handle, nil, len(chunk.payload))
			if strat.pollIdx != 2 {
				t.Fatalf("pollIdx = %d, want 2", strat.pollIdx)
			}
			if len(strat.sentCalls) != 1 || strat.sentCalls[0].peer != "p1" || !strat.sentCalls[0].ok {
				t.Fatalf("sentCalls = %+v", strat.sentCalls)
			}
		})
	})

	t.Run("routing update", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			strat := newMockStrategy()
			strat.pollResults = []ChunkDispatch[*testChunk]{dispatch}
			s := newTestSession(strat, nil)
			defer s.Close()

			p := testPeer("p1")
			s.handlePeerAttached(p)
			synctest.Wait()
			openAndMarkReady(t, &p.out, s.messageID)
			if _, ok := p.out.nextChunk(); !ok {
				t.Fatal("missing initial chunk")
			}
			pollBefore := strat.pollCalled
			s.handleRoutingUpdate("p1", []byte{0xff})
			if len(strat.routingCalls) != 1 || strat.routingCalls[0].peer != "p1" {
				t.Fatalf("routingCalls = %+v", strat.routingCalls)
			}
			if strat.pollCalled <= pollBefore {
				t.Fatalf("Poll not called after routing update: before=%d after=%d", pollBefore, strat.pollCalled)
			}
		})
	})
}

func TestSession_AutoDispose(t *testing.T) {
	for _, test := range []struct {
		name string
		want bool
		run  func(t *testing.T, s *session[*testChunk, *testRouting]) bool
	}{
		{"relay peers completed", false, func(t *testing.T, s *session[*testChunk, *testRouting]) bool {
			s.handlePeerCompleted("p1")
			s.handlePeerCompleted("p2")
			return s.idle()
		}},
		{"origin peers completed", true, func(t *testing.T, s *session[*testChunk, *testRouting]) bool {
			s.stage = stageOrigin
			s.handlePeerCompleted("p1")
			s.handlePeerCompleted("p2")
			return s.idle()
		}},
		{"reconstructed peers completed", true, func(t *testing.T, s *session[*testChunk, *testRouting]) bool {
			s.stage = stageReconstructed
			s.handlePeerCompleted("p1")
			s.handlePeerCompleted("p2")
			return s.idle()
		}},
		{"reconstruction after peers completed", true, func(t *testing.T, s *session[*testChunk, *testRouting]) bool {
			s.handlePeerCompleted("p1")
			s.handlePeerCompleted("p2")
			if s.idle() {
				t.Fatal("relay disposed before reconstruction")
			}
			s.stage = stageReconstructed
			return s.idle()
		}},
		{"mixed completed and dropped", false, func(t *testing.T, s *session[*testChunk, *testRouting]) bool {
			s.handlePeerCompleted("p1")
			s.handlePeerDropped("p2")
			return s.idle()
		}},
		{"all peers dropped", true, func(t *testing.T, s *session[*testChunk, *testRouting]) bool {
			s.handlePeerDropped("p1")
			if s.idle() {
				t.Fatal("disposed with one peer remaining")
			}
			s.handlePeerDropped("p2")
			return s.idle()
		}},
		{"decoding peers dropped", true, func(t *testing.T, s *session[*testChunk, *testRouting]) bool {
			s.stage = stageDecoding
			s.handlePeerDropped("p1")
			s.handlePeerDropped("p2")
			if s.idle() {
				t.Fatal("disposed while decoding after peers dropped")
			}
			s.stage = stageReconstructed
			return s.idle()
		}},
		{"decoding peers completed", true, func(t *testing.T, s *session[*testChunk, *testRouting]) bool {
			s.stage = stageDecoding
			s.handlePeerCompleted("p1")
			s.handlePeerCompleted("p2")
			if s.idle() {
				t.Fatal("disposed while decoding after peers completed")
			}
			s.stage = stageReconstructed
			return s.idle()
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := newTestSession(newMockStrategy(), nil)
				defer s.Close()
				s.handlePeerAttached(testPeer("p1"))
				synctest.Wait()
				s.handlePeerAttached(testPeer("p2"))
				synctest.Wait()
				if got := test.run(t, s); got != test.want {
					t.Fatalf("idle = %v, want %v", got, test.want)
				}
			})
		})
	}

	t.Run("no peers", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			s := newTestSession(newMockStrategy(), nil)
			defer s.Close()
			if s.idle() {
				t.Fatal("disposed with no peers ever attached")
			}
		})
	})
}

// DetachPeer promises that queued sends of the peer are cancelled first,
// whether the peer completed or was dropped.
func TestSession_DroppedPeerSendsCancelledBeforeDetach(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		strat := newMockStrategy()
		s := newTestSession(strat, nil)
		defer s.Close()

		p := testPeer("p1")
		s.handlePeerAttached(p)
		synctest.Wait()
		openAndMarkReady(t, &p.out, s.messageID)

		s.sendChunk("p1", &testChunk{ID: 7, Data: []byte("id")}, []byte("payload"))
		if s.peers["p1"].inflight != 1 {
			t.Fatalf("inflight = %d, want 1", s.peers["p1"].inflight)
		}

		s.handlePeerDropped("p1")

		if len(strat.sentCalls) != 1 || strat.sentCalls[0].peer != "p1" || strat.sentCalls[0].ok {
			t.Fatalf("sentCalls = %+v, want {p1, false}", strat.sentCalls)
		}
		if len(strat.detachCalls) != 1 || strat.detachCalls[0].peer != "p1" || strat.detachCalls[0].completed {
			t.Fatalf("detachCalls = %+v", strat.detachCalls)
		}
		if _, ok := p.out.nextChunk(); ok {
			t.Fatal("handlePeerDropped left queued chunk in outState")
		}
	})
}

func TestSession_HandleInboundStream_OriginRejects(t *testing.T) {
	strat := newMockStrategy()
	inbox := make(chan channelEvent, 16)
	s := newTestSessionWithRole(strat, inbox, true)
	defer s.Close()

	raw, stream := newOutcomeFixture(t).incoming(t, nil)
	s.handleChunkStream("p1", []byte("data"), 4, stream)

	requireCode(t, raw.CancelReadCodes(), Redundant.Wire())
	if len(inbox) != 0 {
		t.Fatal("origin should reject inbound streams")
	}
}

func TestSession_HandleChunkData_DedupCancellation(t *testing.T) {
	strat := newMockStrategy()
	strat.dedupKeyFn = func(id *testChunk) []byte { return id.Data }
	inbox := make(chan channelEvent, 16)
	s := newTestSession(strat, inbox)
	defer s.Close()

	chunkID := []byte("data")
	payload := []byte("data")
	raw, stream := newOutcomeFixture(t).incoming(t, bytes.NewReader(frame.Append(nil, dataFrame, payload)))
	_ = raw.out.Close()
	s.handleChunkStream("p1", chunkID, uint32(len(payload)), stream)

	if _, ok := s.dedupGroups[string(chunkID)]; !ok {
		t.Fatal("expected dedup group to exist after handleChunkStream")
	}

	cr := capacityTake(t, inbox).(channelChunkReadDone[*testChunk])
	s.handleReadDone(cr)

	if _, ok := s.dedupGroups[string(chunkID)]; ok {
		t.Fatal("dedup group should be removed after VerdictAccepted")
	}
	if len(strat.takeCalls) != 1 {
		t.Fatalf("expected 1 TakeChunk call, got %d", len(strat.takeCalls))
	}
}

func TestSessionReadQueueDeliversBurst(t *testing.T) {
	f := newOutcomeFixture(t)
	inbox := make(chan channelEvent, 256)
	s := newTestSession(newMockStrategy(), inbox)
	defer s.Close()
	s.activeReads = maxConcurrentReads
	const count = 80
	for i := range count {
		raw, in := f.incoming(t, bytes.NewReader(frame.Append(nil, dataFrame, []byte{byte(i)})))
		_ = raw.out.Close()
		s.handleChunkStream("peer", []byte{byte(i)}, 1, in)
	}
	if len(s.readQueue) != count || len(inbox) != 0 {
		t.Fatal("a read started while activeReads was at cap")
	}
	s.activeReads = maxConcurrentReads - 1
	s.drainReads()
	for received := 0; received < count; {
		event := capacityTake(t, inbox).(channelChunkReadDone[*testChunk])
		if !event.ok || len(event.payload) != 1 || event.payload[0] != byte(received) {
			t.Fatalf("payload %d = ok:%v %x", received, event.ok, event.payload)
		}
		received++
		s.handleReadDone(event)
	}
}

func TestChunkDataFrame(t *testing.T) {
	data := frame.Append(nil, testDataType, []byte("abc"))
	for _, test := range []struct {
		name    string
		frames  [][]byte
		fin     bool
		deliver bool
	}{
		{name: "one DATA of data_length", frames: [][]byte{data}, fin: true, deliver: true},
		{name: "no DATA", fin: true},
		{name: "truncated DATA", frames: [][]byte{data[:3]}, fin: true},
		{name: "wrong type", frames: [][]byte{frame.Append(nil, testHeaderType, []byte("abc"))}},
		{name: "shorter than data_length", frames: [][]byte{frame.Append(nil, testDataType, []byte("ab"))}},
		{name: "longer than data_length", frames: [][]byte{frame.Append(nil, testDataType, []byte("abcd"))}},
		{name: "second DATA", frames: [][]byte{data, data}},
	} {
		t.Run(test.name, func(t *testing.T) {
			raw, in := newOutcomeFixture(t).incoming(t, bytes.NewReader(bytes.Join(test.frames, nil)))
			if test.fin {
				if err := raw.out.Close(); err != nil {
					t.Fatal(err)
				}
			}
			inbox := make(chan channelEvent, 4)
			sess := newTestSession(newMockStrategy(), inbox)
			defer sess.Close()
			sess.handleChunkStream("p1", []byte("chunk-id"), 3, in)
			ev := capacityTake(t, inbox).(channelChunkReadDone[*testChunk])
			if test.deliver {
				if !ev.ok || string(ev.payload) != "abc" {
					t.Fatalf("payload = ok:%v %q, want abc", ev.ok, ev.payload)
				}
				return
			}
			if ev.ok || ev.payload != nil {
				t.Fatalf("delivered ok:%v %q from an invalid DATA frame", ev.ok, ev.payload)
			}
			if !test.fin {
				requireCode(t, raw.CancelReadCodes(), wire.Refused.Wire())
			}
		})
	}
}

type countingChunk struct {
	data       []byte
	unmarshals *atomic.Int32
	marshals   *atomic.Int32
}

func (c *countingChunk) Marshal() ([]byte, error) {
	c.marshals.Add(1)
	return append([]byte(nil), c.data...), nil
}

func (c *countingChunk) Unmarshal(b []byte) error {
	c.unmarshals.Add(1)
	c.data = append([]byte(nil), b...)
	return nil
}

func (c *countingChunk) Handle() ChunkHandle { return 0 }

type countingStrategy struct {
	unmarshals *atomic.Int32
	verifyMode Verdict
	verifiedCh chan VerifyResult[*countingChunk]
	takes      int
}

func (s *countingStrategy) HaveChunk(_ *countingChunk) bool  { return false }
func (s *countingStrategy) DedupKey(_ *countingChunk) []byte { return nil }
func (s *countingStrategy) AttachPeer(identity.PeerID)       {}
func (s *countingStrategy) DetachPeer(identity.PeerID, bool) {}
func (s *countingStrategy) VerifyChunk(_ identity.PeerID, _ *countingChunk, _ []byte) Verdict {
	return s.verifyMode
}
func (s *countingStrategy) Verified() <-chan VerifyResult[*countingChunk] { return s.verifiedCh }
func (s *countingStrategy) TakeChunk(_ identity.PeerID, _ *countingChunk, _ []byte, _ *DedupCancel) (Verdict, bool, error) {
	s.takes++
	return VerdictAccepted, false, nil
}
func (s *countingStrategy) RoutingUpdate(_ identity.PeerID, _ *testRouting) ([]ChunkHandle, error) {
	return nil, nil
}
func (s *countingStrategy) PollChunks() []ChunkDispatch[*countingChunk]   { return nil }
func (s *countingStrategy) PollRouting(bool) (*testRouting, bool)         { return nil, false }
func (s *countingStrategy) ChunkSent(identity.PeerID, ChunkHandle, error) {}
func (s *countingStrategy) Progress() (have, need int)                    { return s.takes, 10 }
func (s *countingStrategy) Decode() ([]byte, error)                       { return nil, nil }
func (s *countingStrategy) Close() error                                  { return nil }

func TestSessionDecodesChunkIdentOnceAcrossAllPaths(t *testing.T) {
	newCountingSession := func(t *testing.T, mode Verdict, unmarshals, marshals *atomic.Int32) (*Channel[*countingChunk, *testRouting], *countingStrategy, *session[*countingChunk, *testRouting]) {
		t.Helper()
		strat := &countingStrategy{
			unmarshals: unmarshals,
			verifyMode: mode,
			verifiedCh: make(chan VerifyResult[*countingChunk], 4),
		}
		tr := &Channel[*countingChunk, *testRouting]{
			engine: &Engine{config: EngineConfig{Observer: NoOpObserver{}}},
			id:     "count-ch",
			scheme: Scheme[*countingChunk, *testRouting]{
				NewCI: func() *countingChunk { return &countingChunk{unmarshals: unmarshals, marshals: marshals} },
				NewR:  func() *testRouting { r := testRouting{}; return &r },
			},
			inbox:    make(chan channelEvent, 32),
			ctx:      t.Context(),
			sessions: make(map[MessageID]*session[*countingChunk, *testRouting]),
			members:  make(map[identity.PeerID]*PeerConn),
			parked:   make(map[MessageID]*parkedGroup),
		}
		sess := tr.newSession("m", []byte("preamble"), false, strat)
		tr.sessions["m"] = sess
		tr.maybeWatchVerified(sess)
		t.Cleanup(func() {
			sess.Close()
			tr.watchWg.Wait()
		})
		return tr, strat, sess
	}

	t.Run("sync verify", func(t *testing.T) {
		var unmarshals, marshals atomic.Int32
		tr, strat, sess := newCountingSession(t, VerdictAccepted, &unmarshals, &marshals)
		raw, stream := newOutcomeFixture(t).incoming(t, bytes.NewReader(frame.Append(nil, dataFrame, []byte("ok"))))
		_ = raw.out.Close()
		sess.handleChunkStream("p1", []byte("cid"), 2, stream)
		ev := capacityTake(t, tr.inbox).(channelChunkReadDone[*countingChunk])
		sess.handleReadDone(ev)
		if strat.takes != 1 {
			t.Fatalf("takes = %d, want 1", strat.takes)
		}
		if got := unmarshals.Load(); got != 1 {
			t.Fatalf("Unmarshal calls = %d, want 1", got)
		}
		if got := marshals.Load(); got != 0 {
			t.Fatalf("Marshal calls = %d, want 0", got)
		}
	})

	t.Run("async verified", func(t *testing.T) {
		var unmarshals, marshals atomic.Int32
		tr, strat, sess := newCountingSession(t, VerdictPending, &unmarshals, &marshals)
		raw, stream := newOutcomeFixture(t).incoming(t, bytes.NewReader(frame.Append(nil, dataFrame, []byte("ok"))))
		_ = raw.out.Close()
		sess.handleChunkStream("p1", []byte("cid"), 2, stream)
		ev := capacityTake(t, tr.inbox).(channelChunkReadDone[*countingChunk])
		sess.handleReadDone(ev)
		if strat.takes != 0 {
			t.Fatalf("sync takes = %d while pending", strat.takes)
		}
		strat.verifiedCh <- VerifyResult[*countingChunk]{
			Peer:    "p1",
			ChunkID: ev.chunk,
			Data:    ev.payload,
			Verdict: VerdictAccepted,
		}
		vEv := capacityTake(t, tr.inbox).(channelVerifyResult[*countingChunk])
		tr.handle(vEv)
		if strat.takes != 1 {
			t.Fatalf("takes after Verified = %d, want 1", strat.takes)
		}
		if got := unmarshals.Load(); got != 1 {
			t.Fatalf("Unmarshal calls = %d, want 1", got)
		}
		if got := marshals.Load(); got != 0 {
			t.Fatalf("Marshal calls = %d, want 0", got)
		}
	})

	t.Run("queued read drained after failed read", func(t *testing.T) {
		var unmarshals, marshals atomic.Int32
		tr, strat, sess := newCountingSession(t, VerdictAccepted, &unmarshals, &marshals)
		f := newOutcomeFixture(t)
		sess.activeReads = maxConcurrentReads - 1
		badRaw, badStream := f.incoming(t, nil)
		_ = badRaw.out.Close() // immediate EOF before DATA -> ok:false
		sess.handleChunkStream("p1", []byte("bad"), 2, badStream)
		if sess.activeReads != maxConcurrentReads {
			t.Fatalf("activeReads = %d, want %d", sess.activeReads, maxConcurrentReads)
		}

		goodRaw, goodStream := f.incoming(t, bytes.NewReader(frame.Append(nil, dataFrame, []byte("ok"))))
		_ = goodRaw.out.Close()
		sess.handleChunkStream("p1", []byte("good"), 2, goodStream)
		if len(sess.readQueue) != 1 {
			t.Fatalf("readQueue = %d, want 1", len(sess.readQueue))
		}

		badDone := capacityTake(t, tr.inbox).(channelChunkReadDone[*countingChunk])
		if badDone.ok || badDone.payload != nil {
			t.Fatalf("badDone = ok:%v payload:%v, want failed read", badDone.ok, badDone.payload)
		}
		sess.handleReadDone(badDone)

		goodDone := capacityTake(t, tr.inbox).(channelChunkReadDone[*countingChunk])
		sess.handleReadDone(goodDone)
		if strat.takes != 1 {
			t.Fatalf("takes = %d, want 1", strat.takes)
		}
		if got := unmarshals.Load(); got != 2 {
			t.Fatalf("Unmarshal calls across 2 chunks = %d, want 2 (1 per chunk, no re-unmarshal on drain)", got)
		}
	})
}
