package broadcast

import (
	"bytes"
	"testing"

	bcastpb "github.com/ethp2p/ethp2p/broadcast/pb"
	"github.com/ethp2p/ethp2p/frame"
	"github.com/ethp2p/ethp2p/transport/transporttest"
	"github.com/quic-go/quic-go"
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
				raw, stream := newOutcomeFixture(t).incoming(t, bytes.NewReader(payload))
				newPeerConn(&Engine{ctx: t.Context()}, t.Context(), "peer", nil).openWithRelease(stream, nil)
				return raw.CancelReadCodes()
			},
		},
		{
			name: "second HANDSHAKE is refused",
			want: 2,
			run: func(t *testing.T) []uint64 {
				f := newOutcomeFixture(t)
				peer := newPeerConn(&Engine{ctx: t.Context()}, t.Context(), "peer", nil)
				peer.hsReceived.Store(true)
				raw, stream := f.incoming(t, bytes.NewReader(testFrame(t, handshakeFrame, &bcastpb.Bcast_Handshake{})))
				peer.openWithRelease(stream, nil)
				return raw.CancelReadCodes()
			},
		},
		{
			name: "local shutdown",
			want: 0,
			run: func(t *testing.T) []uint64 {
				r := newRawBroadcastPeerWith(t, nil, 17)
				defer r.engine.Close()
				raw := &wireReceiveProbe{out: r.open(t, testFrame(t, testOpenType, &bcastpb.Sess_Open{Channel: "c", ObjectId: "m"}))}
				awaitHeld(t, r, 1)
				_ = r.engine.Close()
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
				(&PeerConn{}).handleCtrl(peerCloseStream(key), nil, map[sessionKey]*quic.SendStream{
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
				raw, stream := newOutcomeFixture(t).incoming(t, nil)
				sess.handleChunkStream("p1", []byte("chunk-id"), 0, stream)
				if len(inbox) != 0 {
					t.Fatal("rejected chunk reached the channel")
				}
				return raw.CancelReadCodes()
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			requireCode(t, test.run(t), test.want)
		})
	}
}
