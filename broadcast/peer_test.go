package broadcast

import (
	"bytes"
	"context"
	"testing"

	bcastpb "github.com/ethp2p/ethp2p/broadcast/pb"
	"github.com/ethp2p/ethp2p/frame"
	"github.com/ethp2p/ethp2p/wire"
)

// Chunk streams waiting for an opener have no count cap: QUIC stream credit
// bounds them, so every one of them is routed once the openers run.
func TestUnreadStreamsHaveNoCountCap(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	engine := &Engine{ctx: ctx}
	p := newPeerConn(engine, ctx, "peer", nil)
	p.handshook = true
	inbox := make(chan channelEvent, 100)
	p.BindChannel("channel", &channelHandle{inbox: inbox, ctx: ctx})
	f := newOutcomeFixture(t)
	const count = 80
	for i := range count {
		var payload bytes.Buffer
		if err := writeFrame(&payload, headerFrame, &bcastpb.Chunk_Header{Channel: "channel", ObjectId: "m", DataLength: 1}); err != nil {
			t.Fatal(err)
		}
		payload.Write(frame.Append(nil, dataFrame, []byte{byte(i)}))
		_, stream := f.incoming(t, &payload)
		p.enqueueStream(stream)
	}
	for range maxOpeningReads {
		p.wg.Go(p.runOpener)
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
	p.Close()
}
