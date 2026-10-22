package broadcast

import (
	"bytes"
	"errors"
	"testing"

	bcastpb "github.com/ethp2p/ethp2p/broadcast/pb"
)

func TestFrameReadUsesProtocolOversizeSentinel(t *testing.T) {
	head := appendRawFrameHead(nil, headerFrame, maxBroadcastFrame+1)
	if err := readFrame(bytes.NewReader(head), headerFrame, &bcastpb.Chunk_Header{}); !errors.Is(err, errFrameTooLarge) {
		t.Fatalf("readFrame oversized payload error = %v, want errFrameTooLarge", err)
	}
}
