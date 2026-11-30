package ethp2p

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport/transporttest"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

// Observe queue admission without transferring stream ownership to the test.
func waitPending(t *testing.T, s *Stack, id identity.PeerID, count int) {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		pc := s.peers[id]
		s.mu.Unlock()
		if pc != nil {
			n := 0
			for _, p := range pc.handles {
				n += p.uniQ.Len() + p.bidiQ.Len()
			}
			if n == count {
				return
			}
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("stack did not queue %d streams", count)
}

func TestDeliveryQueuedStreamsResetOnDown(t *testing.T) {
	for _, test := range []struct {
		name               string
		takeUp, closeStack bool
	}{
		{"disconnect before accept", false, false},
		{"disconnect after accept", true, false},
		{"close before accept", false, true},
		{"close after accept", true, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			pair := newTestPair(t)
			stack := newTestStack(t, pair.server)
			prot := registerTestProtocol(t, stack, protocolAlpha)
			pair.connect(t, nil, stack)
			var accepted *Peer
			if test.takeUp {
				accepted = awaitPeer(t, prot)
			}
			ctx, stop := context.WithTimeout(t.Context(), testTimeout)
			defer stop()
			uni, err := transporttest.OpenUniStream(ctx, pair.clientConn, protocolAlpha)
			if err != nil {
				t.Fatal(err)
			}
			bi, err := transporttest.OpenStream(ctx, pair.clientConn, protocolAlpha)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = uni.Write([]byte{1})
			_, _ = bi.Write([]byte{2})
			waitPending(t, stack, pair.client.Endpoint.PeerID(), 2)
			if test.closeStack {
				if err := stack.Close(); err != nil {
					t.Fatal(err)
				}
			} else {
				disconnectTest(t, stack, pair.client.Endpoint.PeerID())
			}
			if test.takeUp {
				awaitPeerDown(t, accepted, wire.Closing)
				if _, err := accepted.AcceptUniStream(ctx); err == nil {
					t.Fatal("AcceptUniStream returned stream after peer closed")
				}
				if _, err := accepted.AcceptStream(ctx); err == nil {
					t.Fatal("AcceptStream returned stream after peer closed")
				}
			} else {
				short, cancelShort := context.WithTimeout(ctx, 20*time.Millisecond)
				defer cancelShort()
				_, err := prot.AcceptPeer(short)
				if test.closeStack {
					if !errors.Is(err, ErrStackClosed) {
						t.Fatalf("AcceptPeer after Stack.Close = %v, want ErrStackClosed", err)
					}
				} else if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("AcceptPeer after Disconnect = %v, want DeadlineExceeded (skipped closed peer)", err)
				}
			}
			for _, out := range []interface {
				Write([]byte) (int, error)
				SetWriteDeadline(time.Time) error
			}{uni, bi} {
				_ = out.SetWriteDeadline(time.Now().Add(testTimeout))
				_, err := out.Write(make([]byte, 2<<20))
				reset, ok := errors.AsType[*quic.StreamError](err)
				if !ok || !reset.Remote || uint64(reset.ErrorCode) != 20 {
					t.Fatalf("queued stream write = %v, want remote wire 20", err)
				}
			}
			_ = bi.SetReadDeadline(time.Now().Add(testTimeout))
			_, err = bi.Read(make([]byte, 1))
			reset, ok := errors.AsType[*quic.StreamError](err)
			if !ok || uint64(reset.ErrorCode) != 20 {
				t.Fatalf("bidi read = %v, want wire 20", err)
			}
			// libp2p keeps the connection open, so GOAWAY is what tells the
			// raw client.
			_ = pair.raw.PeerControl.SetReadDeadline(time.Now().Add(testTimeout))
			if code, err := pair.raw.ReadGoAway(); err != nil || code != wire.Closing {
				t.Fatalf("GOAWAY = %s, %v; want %s", code, err, wire.Closing)
			}
			lib, err := pair.clientLib.OpenStreamSync(ctx)
			if err != nil {
				t.Fatal(err)
			}
			payload := append([]byte{0x13}, "/still-live"...)
			_, _ = lib.Write(payload)
			_ = lib.Close()
			in, err := pair.serverLib.AcceptStream(ctx)
			if err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(in)
			if err != nil || !bytes.Equal(got, payload) {
				t.Fatalf("libp2p = %x, %v", got, err)
			}
		})
	}
}
