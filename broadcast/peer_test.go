package broadcast

import (
	"bytes"
	"context"
	"testing"

	bcastpb "github.com/ethp2p/ethp2p/broadcast/pb"
	"github.com/ethp2p/ethp2p/frame"
	"github.com/ethp2p/ethp2p/wire"
)

// Chunk streams arriving on a live PeerConn have no unread count cap:
// AcceptUniStream + openSem route every concurrent stream without dropping any.
func TestUnreadStreamsHaveNoCountCap(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	f := newOutcomeFixture(t)
	engine := &Engine{ctx: ctx, config: EngineConfig{Observer: NoOpObserver{}}, cmds: make(chan engineCmd, 16)}
	p := newPeerConn(engine, ctx, f.peer.ID(), f.peer)
	inbox := make(chan channelEvent, 100)
	p.startOn(&engine.wg)
	defer func() {
		p.Close()
		engine.wg.Wait()
	}()

	// Complete handshake on both directions before sending cmdHandshakeAck so
	// ctrlIn and ctrlOut are guaranteed non-nil when control loops start.
	hsBytes := testFrame(t, handshakeFrame, &bcastpb.Bcast_Handshake{})
	f.openIncoming(t, hsBytes)
	capacityTake(t, engine.cmds)
	p.cmds <- cmdHandshakeAck{
		channels: map[ChannelID]*channelHandle{
			"channel": {inbox: inbox, ctx: ctx},
		},
	}

	const count = 80
	for i := range count {
		var payload bytes.Buffer
		if err := writeFrame(&payload, headerFrame, &bcastpb.Chunk_Header{Channel: "channel", ObjectId: "m", DataLength: 1}); err != nil {
			t.Fatal(err)
		}
		payload.Write(frame.Append(nil, dataFrame, []byte{byte(i)}))
		f.openIncoming(t, payload.Bytes())
	}

	seen := make(map[byte]bool, count)
	for range count {
		e := capacityTake(t, inbox).(channelChunkStream)
		typ, data, err := frame.Read(e.stream, 1)
		if err != nil || typ != dataFrame || len(data) != 1 || seen[data[0]] {
			t.Fatalf("payload = %d %x, %v", typ, data, err)
		}
		seen[data[0]] = true
		e.stream.CancelRead(wire.Unspecified)
	}
}
