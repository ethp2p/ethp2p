package transport

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/quic-go/quic-go"
)

// The libp2p listener is single-use: closing it detaches libp2p for good.
func TestLibp2pListenerIsSingleUse(t *testing.T) {
	ctx := testContext(t)
	_, serverLib, serverEth, _ := newEndpoint(t)
	listener := listen(t, serverLib, serverEth)
	if _, err := serverLib.Listen(nil, nil); !errors.Is(err, errAlreadyListening) {
		t.Fatalf("second Listen error = %v, want %v", err, errAlreadyListening)
	}
	for range 2 {
		if err := listener.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := listener.Accept(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("Accept after Close = %v, want %v", err, ErrClosed)
	}
	if _, err := serverLib.Listen(nil, nil); !errors.Is(err, errAlreadyListening) {
		t.Fatalf("Listen after detach = %v, want %v", err, errAlreadyListening)
	}
}

func TestLibp2pViewCloseStopsAccept(t *testing.T) {
	ctx := testContext(t)
	pair := newViewPair(t, 32)
	pending := make(chan error, 1)
	go func() { _, err := pair.serverLib.AcceptStream(ctx); pending <- err }()
	if err := pair.serverLib.CloseWithError(appNoError, "test close"); err != nil {
		t.Fatal(err)
	}
	waitViewError(t, pending)
	select {
	case <-pair.serverLib.Context().Done():
	default:
		t.Fatal("libp2p view context is still live")
	}
	if pair.serverEth.conn.Context().Err() != nil {
		t.Fatal("physical connection closed with one view still live")
	}
	out := openStream(t, ctx, pair.clientEth, 1)
	want := []byte{1}
	if _, err := out.Write(want); err != nil {
		t.Fatal(err)
	}
	received, protocol := nextSelected(t, pair.serverEth)
	if protocol != 1 {
		t.Fatalf("protocol = %d, want 1", protocol)
	}
	in, ok := any(received).(*quic.Stream)
	if !ok {
		t.Fatal("bidirectional stream is not a *quic.Stream")
	}
	got := make([]byte, len(want))
	if _, err := io.ReadFull(in, got); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("ethp2p received %x, %v; want %x", got, err, want)
	}
	if _, err := in.Write(got); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(out, got); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("ethp2p reply %x, %v; want %x", got, err, want)
	}
}
