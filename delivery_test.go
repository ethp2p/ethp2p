package ethp2p

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/transport/transporttest"
	"github.com/ethp2p/ethp2p/wire"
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
				assertRemoteWireOrConnClose(t, err, wire.Closing, "queued stream write")
			}
			_ = bi.SetReadDeadline(time.Now().Add(testTimeout))
			_, err = bi.Read(make([]byte, 1))
			assertRemoteWireOrConnClose(t, err, wire.Closing, "bidi read")

			// Under asymmetric fate-sharing, Disconnect/Close closes the physical
			// QUIC connection with wire.Closing, dropping clientConn and clientLib.
			awaitConnClosed(t, pair.clientConn, wire.Closing, true)
			for _, lib := range []struct {
				name string
				conn transport.Libp2pConn
			}{
				{"clientLib", pair.clientLib},
				{"serverLib", pair.serverLib},
			} {
				select {
				case <-lib.conn.Context().Done():
				case <-time.After(testTimeout):
					t.Fatalf("%s did not close after stack down", lib.name)
				}
			}
			if _, err := pair.clientLib.OpenStreamSync(ctx); err == nil {
				t.Fatal("clientLib.OpenStreamSync succeeded after stack down")
			}
		})
	}
}

func TestLibp2pDropKeepsEthp2pAlive(t *testing.T) {
	pair := newTestPair(t)
	stack := newTestStack(t, pair.server)
	prot := registerTestProtocol(t, stack, protocolAlpha)
	pair.connect(t, nil, stack)
	accepted := awaitPeer(t, prot)

	// Dropping serverLib closes only its libp2p view while the physical QUIC
	// connection and ethp2p *Peer streams remain live.
	if err := pair.serverLib.CloseWithError(0, "drop"); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(context.Cause(pair.serverLib.Context()), transport.ErrConnClosed) {
		t.Fatalf("serverLib cause = %v, want ErrConnClosed", context.Cause(pair.serverLib.Context()))
	}
	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	if _, err := pair.serverLib.OpenStreamSync(ctx); !errors.Is(err, transport.ErrConnClosed) {
		t.Fatalf("serverLib.OpenStreamSync after drop = %v, want ErrConnClosed", err)
	}
	if _, err := pair.serverLib.AcceptStream(ctx); !errors.Is(err, transport.ErrConnClosed) {
		t.Fatalf("serverLib.AcceptStream after drop = %v, want ErrConnClosed", err)
	}
	if pair.clientConn.Context().Err() != nil {
		t.Fatalf("clientConn closed after serverLib drop: %v", pair.clientConn.Context().Err())
	}
	if accepted.Context().Err() != nil {
		t.Fatalf("accepted *Peer closed after serverLib drop: %v", accepted.Context().Err())
	}

	checkUni := func(payload string) {
		writeProtocolPayload(t, pair.clientConn, protocolAlpha, []byte(payload))
		if got, err := io.ReadAll(awaitUniStream(t, accepted)); err != nil || string(got) != payload {
			t.Fatalf("uni = %q, %v; want %q", got, err, payload)
		}
	}
	checkUni("uni-after-lib-drop")

	biOut, err := transporttest.OpenStream(ctx, pair.clientConn, protocolAlpha)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = biOut.Write([]byte("bi-ping"))
	_ = biOut.Close()
	biIn := awaitBidiStream(t, accepted)
	if got, err := io.ReadAll(biIn); err != nil || string(got) != "bi-ping" {
		t.Fatalf("bi = %q, %v", got, err)
	}
	_, _ = biIn.Write([]byte("bi-pong"))
	_ = biIn.Close()
	if got, err := io.ReadAll(biOut); err != nil || string(got) != "bi-pong" {
		t.Fatalf("bi reply = %q, %v", got, err)
	}

	// Dropping clientLib as well still leaves active ethp2p streams alive.
	if err := pair.clientLib.CloseWithError(0, "drop"); err != nil {
		t.Fatal(err)
	}
	checkUni("uni-both-libs-dropped")
}
