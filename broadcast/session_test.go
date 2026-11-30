package broadcast

import (
	"bytes"
	"context"
	"testing"
	"testing/synctest"
	"time"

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
					s.handleChunkData(peer, []byte("chunk-data"), []byte("chunk-data"))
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
			if cmd := <-p.cmds; cmd == nil {
				t.Fatal("missing open command")
			}
			chunk := (<-p.cmds).(cmdSendChunk).chunk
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
			<-p.cmds // cmdOpenSession
			<-p.cmds // cmdSendChunk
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

// DetachPeer promises that in-flight sends of the peer are cancelled first,
// whether the peer completed or was dropped.
func TestSession_DroppedPeerSendsCancelledBeforeDetach(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		strat := newMockStrategy()
		s := newTestSession(strat, nil)
		defer s.Close()

		s.handlePeerAttached(testPeer("p1"))
		synctest.Wait()
		ctx, cancel := context.WithCancel(context.Background())
		s.outboundCancels[outboundKey{peer: "p1", handle: 7}] = cancel

		s.handlePeerDropped("p1")

		if ctx.Err() == nil {
			t.Fatal("handlePeerDropped left an in-flight send of the dropped peer running")
		}
		if len(s.outboundCancels) != 0 {
			t.Fatalf("outboundCancels = %d entries, want 0", len(s.outboundCancels))
		}
	})
}

func TestSession_HandleInboundStream_OriginRejects(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		strat := newMockStrategy()
		inbox := make(chan channelEvent, 16)
		s := newTestSessionWithRole(strat, inbox, true)

		stream := &fakeReceiveStream{bytes.NewReader(frame.Append(nil, dataFrame, []byte("data")))}
		s.handleChunkStream("p1", []byte("data"), 4, stream)
		synctest.Wait()

		select {
		case <-inbox:
			t.Fatal("origin should reject inbound streams")
		default:
		}

		s.Close()
	})
}

func TestSession_HandleChunkData_DedupCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		strat := newMockStrategy()
		strat.dedupKeyFn = func(id *testChunk) []byte { return id.Data }
		inbox := make(chan channelEvent, 16)
		s := newTestSession(strat, inbox)

		chunkID := []byte("data")

		payload := []byte("data")
		s.handleChunkStream("p1", chunkID, uint32(len(payload)), &fakeReceiveStream{bytes.NewReader(frame.Append(nil, dataFrame, payload))})
		synctest.Wait()

		if _, ok := s.dedupGroups[string(chunkID)]; !ok {
			t.Fatal("expected dedup group to exist after handleChunkStream")
		}

		evt := <-inbox
		cr := evt.(channelChunkData)

		s.handleChunkData(cr.peerID, cr.chunkID, cr.payload)

		if _, ok := s.dedupGroups[string(chunkID)]; ok {
			t.Fatal("dedup group should be removed after VerdictAccepted")
		}

		if len(strat.takeCalls) != 1 {
			t.Fatalf("expected 1 TakeChunk call, got %d", len(strat.takeCalls))
		}

		s.Close()
	})
}

func TestSessionReadQueueDeliversBurst(t *testing.T) {
	f := newOutcomeFixture(t)
	inbox := make(chan channelEvent, 256)
	s := newTestSession(newMockStrategy(), inbox)
	defer s.Close()
	s.readSem = make(chan struct{}, 1)
	s.readSem <- struct{}{}
	const count = 80
	for i := range count {
		raw, in := f.incoming(t, bytes.NewReader(frame.Append(nil, dataFrame, []byte{byte(i)})))
		// The reader waits for FIN after DATA, since DATA must be the last frame.
		_ = raw.out.Close()
		s.handleChunkStream("peer", []byte{byte(i)}, 1, in)
	}
	if len(s.readQueue) != count || len(inbox) != 0 {
		t.Fatal("a read started while the payload slot was held")
	}
	<-s.readSem
	s.drainReads()
	for received := 0; received < count; {
		switch event := capacityTake(t, inbox).(type) {
		case channelChunkData:
			if len(event.payload) != 1 || event.payload[0] != byte(received) {
				t.Fatalf("payload %d = %x", received, event.payload)
			}
			received++
		case channelReadDone:
			s.drainReads()
		default:
			t.Fatalf("unexpected event %T", event)
		}
	}
}

// TestChunkDataFrame feeds the bytes after a HEADER announcing 3 bytes. A
// stream the sender finished with FIN shows no reset code on the wire: once a
// read has returned EOF, quic-go sends no STOP_SENDING. Those cases check only
// that nothing is delivered.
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
			var delivered []byte
			for done := false; !done; {
				select {
				case ev := <-inbox:
					switch ev := ev.(type) {
					case channelChunkData:
						delivered = ev.payload
					case channelReadDone:
						done = true
					}
				case <-time.After(5 * time.Second):
					t.Fatal("chunk read did not finish")
				}
			}
			if test.deliver {
				if string(delivered) != "abc" {
					t.Fatalf("payload = %q, want abc", delivered)
				}
				return
			}
			if delivered != nil {
				t.Fatalf("delivered %q from an invalid DATA frame", delivered)
			}
			if !test.fin {
				requireCode(t, raw.CancelReadCodes(), wire.Refused.Wire())
			}
		})
	}
}
