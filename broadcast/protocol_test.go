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
				payload := testFrame(t, testHandshakeType, &bcastpb.Bcast_Handshake{})
				stream := &recordingReceiveStream{Reader: bytes.NewReader(payload)}
				peer := newPeerConn(&Engine{ctx: t.Context()}, t.Context(), "peer", nil)
				peer.bcastTaken.Store(true)
				peer.open(stream)
				return stream.CancelReadCodes()
			},
		},
		{
			name: "local shutdown",
			want: 0,
			run: func(t *testing.T) []uint64 {
				f := newOutcomeFixture(t)
				raw := f.openIncoming(t, nil)
				select {
				case <-f.wake:
				case <-time.After(time.Second):
					t.Fatal("stream not queued")
				}
				engine := &Engine{eventCh: make(chan func(), 1)}
				engine.proto = f.proto
				engine.shutdown()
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
				(&PeerConn{}).handleCtrl(peerCloseStream(key), map[sessionKey]ethp2p.SendStream{
					key: stream,
				}, make(chan slotUpdate, 1))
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
