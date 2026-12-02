package e2e

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	ethp2p "github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/internal/harness"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
)

func acceptLibp2pPair(t *testing.T, ctx context.Context, la, lb transport.Libp2pListener) (transport.Libp2pConn, transport.Libp2pConn) {
	t.Helper()
	connA, err := la.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	connB, err := lb.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return connA, connB
}

func checkLibp2pStream(t *testing.T, ctx context.Context, from, to transport.Libp2pConn, frame []byte, withReply bool) {
	t.Helper()
	out, err := from.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	if _, err := out.Write(frame); err != nil {
		t.Fatal(err)
	}
	in, err := to.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	buf := make([]byte, len(frame))
	if _, err := io.ReadFull(in, buf); err != nil || !bytes.Equal(buf, frame) {
		t.Fatalf("libp2p frame=%q, %v; want %q", buf, err, frame)
	}
	if withReply {
		if _, err := in.Write([]byte("ack")); err != nil {
			t.Fatal(err)
		}
		ack := make([]byte, 3)
		if _, err := io.ReadFull(out, ack); err != nil || string(ack) != "ack" {
			t.Fatalf("bidi reply=%q, %v", ack, err)
		}
	}
}

func publishAndExpect(t *testing.T, n *harness.Net, ca, cb *harness.Channel, b *harness.Node, id broadcast.MessageID, size int) {
	t.Helper()
	p := payload(size)
	ca.Publish(t, id, p)
	n.AwaitDecoded(t, b, "endpoint-channel", id)
	cb.AwaitReceived(t, id, p)
}

func TestEndpointBroadcastRoundTrip(t *testing.T) {
	t.Run("ClassifyByPrefix", func(t *testing.T) {
		harness.Run(t, func(t *testing.T, n *harness.Net) {
			a, b := n.Node("a", harness.WithLibp2p()), n.Node("b", harness.WithLibp2p())
			la, lb := a.Libp2pListener(t), b.Libp2pListener(t)
			ca, cb := a.Channel("endpoint-channel"), b.Channel("endpoint-channel")
			n.Connect(a, b)
			if n.ConnInfo(t, a, b).Peer != b.ID || n.ConnInfo(t, b, a).Peer != a.ID {
				t.Fatal("unexpected peer IDs")
			}

			ctx, cancel := context.WithTimeout(t.Context(), harness.DefaultTimeout)
			defer cancel()
			connA, connB := acceptLibp2pPair(t, ctx, la, lb)
			defer connA.CloseWithError(0, "done")
			defer connB.CloseWithError(0, "done")

			// A multistream-select header (0x13) routes to libp2p while ethp2p stays live.
			checkLibp2pStream(t, ctx, connA, connB, append([]byte{19}, "/multistream/1.0.0\n"...), false)

			n.AwaitPeers(t, a, "endpoint-channel", b)
			n.AwaitPeers(t, b, "endpoint-channel", a)
			publishAndExpect(t, n, ca, cb, b, "endpoint-message", 4096)
		})
	})

	t.Run("ClassifyByDirection", func(t *testing.T) {
		harness.Run(t, func(t *testing.T, n *harness.Net) {
			const probeProtocol wire.Protocol = 17
			var probeA, probeB *ethp2p.Registration
			regOpt := func(dst **ethp2p.Registration) harness.NodeOption {
				return harness.BeforeStart(func(s *ethp2p.Stack) {
					var err error
					if *dst, err = s.Register(probeProtocol); err != nil {
						t.Fatal(err)
					}
				})
			}
			a := n.Node("a", harness.WithLibp2p(), harness.WithStreamClassification(transport.ClassifyByDirection), regOpt(&probeA))
			b := n.Node("b", harness.WithLibp2p(), harness.WithStreamClassification(transport.ClassifyByDirection), regOpt(&probeB))
			la, lb := a.Libp2pListener(t), b.Libp2pListener(t)
			ca, cb := a.Channel("endpoint-channel"), b.Channel("endpoint-channel")
			n.Connect(a, b)

			ctx, cancel := context.WithTimeout(t.Context(), harness.DefaultTimeout)
			defer cancel()
			peerA, err := probeA.AcceptPeer(ctx)
			if err != nil {
				t.Fatal(err)
			}
			peerB, err := probeB.AcceptPeer(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for _, peer := range []*ethp2p.Peer{peerA, peerB} {
				if _, err := peer.OpenStream(ctx); !errors.Is(err, transport.ErrBidiDisabled) {
					t.Fatalf("OpenStream = %v, want ErrBidiDisabled", err)
				}
				if _, err := peer.AcceptStream(ctx); !errors.Is(err, transport.ErrBidiDisabled) {
					t.Fatalf("AcceptStream = %v, want ErrBidiDisabled", err)
				}
			}

			connA, connB := acceptLibp2pPair(t, ctx, la, lb)
			// In ClassifyByDirection, non-0x13 bidi streams go straight to libp2p.
			checkLibp2pStream(t, ctx, connA, connB, []byte("/custom-non-0x13/1.0.0\n"), true)

			n.AwaitPeers(t, a, "endpoint-channel", b)
			n.AwaitPeers(t, b, "endpoint-channel", a)
			publishAndExpect(t, n, ca, cb, b, "dir-msg-1", 4096)

			// Asymmetric fate-sharing: dropping libp2p keeps ethp2p uni + broadcast live.
			if err := connA.CloseWithError(0, "drop"); err != nil {
				t.Fatal(err)
			}
			if connA.Context().Err() == nil || connB.Context().Err() != nil {
				t.Fatalf("unexpected libp2p contexts after drop: A=%v B=%v", connA.Context().Err(), connB.Context().Err())
			}
			uniOut, err := peerA.OpenUniStream(ctx)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = uniOut.Write([]byte("uni-alive"))
			_ = uniOut.Close()
			uniIn, err := peerB.AcceptUniStream(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := io.ReadAll(uniIn); err != nil || string(got) != "uni-alive" {
				t.Fatalf("uni payload=%q, %v", got, err)
			}
			publishAndExpect(t, n, ca, cb, b, "dir-msg-2", 2048)

			// Stack.Disconnect tears down the physical QUIC conn and remote libp2p view.
			if err := a.Stack.Disconnect(b.ID); err != nil {
				t.Fatal(err)
			}
			n.Within(t, harness.DefaultTimeout, func(ctx context.Context) error {
				for _, done := range []<-chan struct{}{connB.Context().Done(), peerA.Context().Done(), peerB.Context().Done()} {
					select {
					case <-done:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				return nil
			})
			n.AwaitPeers(t, b, "endpoint-channel")
		})
	})
}
