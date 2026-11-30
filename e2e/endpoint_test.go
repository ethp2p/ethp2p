package e2e

import (
	"bytes"
	"context"
	"io"
	"testing"

	"github.com/ethp2p/ethp2p/internal/harness"
)

func TestEndpointBroadcastRoundTrip(t *testing.T) {
	harness.Run(t, func(t *testing.T, n *harness.Net) {
		a, b := n.Node("a", harness.WithLibp2p()), n.Node("b", harness.WithLibp2p())
		la, lb := a.Libp2pListener(t), b.Libp2pListener(t)
		ca, cb := a.Channel("endpoint-channel"), b.Channel("endpoint-channel")
		n.Connect(a, b)
		if got := n.ConnInfo(t, a, b).Peer; got != b.ID {
			t.Fatalf("dialed ID=%s, want %s", got, b.ID)
		}
		if got := n.ConnInfo(t, b, a).Peer; got != a.ID {
			t.Fatalf("accepted ID=%s, want %s", got, a.ID)
		}
		ctx, cancel := context.WithTimeout(t.Context(), harness.DefaultTimeout)
		defer cancel()
		connA, err := la.Accept(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer connA.CloseWithError(0, "done")
		connB, err := lb.Accept(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer connB.CloseWithError(0, "done")
		// A multistream-select stream routes to the libp2p side while
		// broadcast's ethp2p side remains live on the same QUIC connection.
		out, err := connA.OpenStreamSync(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer out.Close()
		// A multistream-select header: varint length 19, then the protocol line.
		// No ethp2p stream header begins with 0x13, because protocol 19 is
		// reserved, so the endpoint routes the stream to the libp2p side.
		frame := append([]byte{19}, "/multistream/1.0.0\n"...)
		if _, err := out.Write(frame); err != nil {
			t.Fatal(err)
		}
		in, err := connB.AcceptStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer in.Close()
		buf := make([]byte, len(frame))
		if _, err := io.ReadFull(in, buf); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(buf, frame) {
			t.Fatalf("libp2p frame=%q", buf)
		}
		n.AwaitPeers(t, a, "endpoint-channel", b)
		n.AwaitPeers(t, b, "endpoint-channel", a)
		p := payload(4096)
		ca.Publish(t, "endpoint-message", p)
		n.AwaitDecoded(t, b, "endpoint-channel", "endpoint-message")
		cb.AwaitReceived(t, "endpoint-message", p)
	})
}
