package transport_test

import (
	"context"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p/transport/transporttest"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

func connContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestCloseCodeFromConnectionClose(t *testing.T) {
	client, server := transporttest.NewEndpoint(t), transporttest.NewEndpoint(t)
	dialed, accepted := transporttest.Connect(t, client, server)
	ctx := connContext(t)
	// Release both libp2p views too: an ethp2p_0 connection has both views,
	// and the physical connection closes only once every view is released.
	for _, ep := range []*transporttest.Endpoint{client, server} {
		listener, err := ep.Endpoint.Libp2p().Listen(nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		libConn, err := listener.Accept(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := libConn.CloseWithError(quic.ApplicationErrorCode(wire.Duplicate.Wire()), ""); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = listener.Close() })
	}
	dialed.CloseWithCode(wire.Duplicate)
	select {
	case <-accepted.Done():
	case <-ctx.Done():
		t.Fatalf("acceptor Done did not close: %v", ctx.Err())
	}
	if got := accepted.CloseCode(); got != wire.Duplicate {
		t.Fatalf("CloseCode = %s, want %s", got, wire.Duplicate)
	}
}
