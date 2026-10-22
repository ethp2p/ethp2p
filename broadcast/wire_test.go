package broadcast

import (
	"bytes"
	"errors"
	"testing"

	bcastpb "github.com/ethp2p/ethp2p/broadcast/pb"
	"github.com/ethp2p/ethp2p/frame"
)

func TestFrameReadUsesProtocolOversizeSentinel(t *testing.T) {
	head := frame.AppendHead(nil, headerFrame, maxBroadcastFrame+1)
	if err := readFrame(bytes.NewReader(head), headerFrame, &bcastpb.Chunk_Header{}); !errors.Is(err, frame.ErrTooLarge) {
		t.Fatalf("readFrame oversized payload error = %v, want frame.ErrTooLarge", err)
	}
}
