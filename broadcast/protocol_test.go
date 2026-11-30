package broadcast

import (
	"bytes"
	"testing"
	"time"

	ethp2p "github.com/ethp2p/ethp2p"
	bcastpb "github.com/ethp2p/ethp2p/broadcast/pb"
	"github.com/ethp2p/ethp2p/frame"
	"github.com/ethp2p/ethp2p/transport/transporttest"
)

func TestStreamEndPolicyUsesWireCodes(t *testing.T) {
	tests := []struct {
		name string
		want uint64
		run  func(*testing.T) []uint64
	}{
		{
			name: "malformed opening message",
			want: 2,
			run: func(t *testing.T) []uint64 {
				payload := frame.Append(nil, headerFrame, []byte{0x0f})
				stream := &recordingReceiveStream{Reader: bytes.NewReader(payload)}
				newPeerConn(&Engine{ctx: t.Context()}, t.Context(), "peer", nil).open(stream)
				return stream.CancelReadCodes()
			},
		},
		{
			name: "second HANDSHAKE is refused",
			want: 2,
			run: func(t *testing.T) []uint64 {
				stream := &recordingReceiveStream{}
				peer := newPeerConn(&Engine{ctx: t.Context()}, t.Context(), "peer", nil)
				st := newPeerLoopState(peer.ctx)
				timer := time.NewTimer(time.Hour)
				defer timer.Stop()
				timer.Stop()
				peer.handleEvent(st, evInboundHandshake{
					stream: &recordingReceiveStream{},
					msg:    &bcastpb.Bcast_Handshake{},
				}, func() {}, timer)
				peer.handleEvent(st, evInboundHandshake{
					stream: stream,
					msg:    &bcastpb.Bcast_Handshake{},
				}, func() {}, timer)
				return stream.CancelReadCodes()
			},
		},
		{
			name: "local shutdown",
			want: 0,
			run: func(t *testing.T) []uint64 {
				f := newOutcomeFixture(t)
				engine := NewEngine(EngineConfig{})
				defer engine.Close()
				raw := f.openIncoming(t, testFrame(t, testOpenType, &bcastpb.Sess_Open{Channel: "c", ObjectId: "m"}))
				engine.sendCmd(f.ctx.Done(), cmdPeerUp{peer: f.peer})
				// Wait until PeerConn has read and parked the opening stream before shutting down.
				for {
					reply := make(chan []*PeerConn, 1)
					engine.sendCmd(f.ctx.Done(), cmdInspectPeers{reply: reply})
					peers := <-reply
					if len(peers) == 1 {
						heldReply := make(chan int, 1)
						peers[0].sendCmd(f.ctx.Done(), cmdInspectHeldCount{reply: heldReply})
						if <-heldReply == 1 {
							break
						}
					}
					time.Sleep(time.Millisecond)
				}
				_ = engine.Close()
				return raw.CancelReadCodes()
			},
		},
		{
			name: "sender reconstructed the message",
			want: 3,
			run: func(t *testing.T) []uint64 {
				f := newOutcomeFixture(t)
				stream, err := f.peer.OpenUniStream(f.ctx)
				if err != nil {
					t.Fatal(err)
				}
				in, _, err := transporttest.NextUniStream(f.ctx, f.conn)
				if err != nil {
					t.Fatal(err)
				}
				raw := &wireSendProbe{in: in}
				key := sessionKey{channelID: "c", messageID: "m"}
				(&PeerConn{}).handleCtrl(peerCloseStream(key), nil, map[sessionKey]ethp2p.SendStream{
					key: stream,
				})
				return raw.CancelWriteCodes()
			},
		},
		{
			name: "receiver no longer needs the chunk",
			want: 5, // Redundant is protocol value 2, wire code 0x05.
			run: func(t *testing.T) []uint64 {
				strat := newMockStrategy()
				strat.haveChunk = true
				inbox := make(chan channelEvent, 1)
				sess := newTestSession(strat, inbox)
				defer sess.Close()
				stream := &recordingReceiveStream{}
				sess.handleChunkStream("p1", []byte("chunk-id"), 0, stream)
				if len(inbox) != 0 {
					t.Fatal("rejected chunk reached the channel")
				}
				return stream.CancelReadCodes()
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			requireCode(t, test.run(t), test.want)
		})
	}
}
