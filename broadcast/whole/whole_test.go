package whole_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/broadcast/whole"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
)

func TestWholeEncodeOpenVerifyAndSessionState(t *testing.T) {
	sc := whole.NewScheme()
	if sc.ID() != whole.SchemeID || whole.SchemeID != 1 {
		t.Fatalf("unexpected scheme ID: %d", sc.ID())
	}

	if _, _, err := sc.Encode(broadcast.ObjectID{}, nil); err == nil {
		t.Fatal("Encode accepted empty payload")
	}

	raw := bytes.Repeat([]byte("ethp2p-whole-"), 128)
	input := bytes.Clone(raw)
	id := sha256.Sum256(raw)

	m, origin, err := sc.Encode(id, input)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	// Mutating caller slice must not affect the encoded session.
	input[0] ^= 0xff

	if m.SchemeID != whole.SchemeID || m.ObjectID != id || m.Commitment != id ||
		m.ObjectLength != uint32(len(raw)) || len(m.Params) != 0 {
		t.Fatalf("unexpected manifest: %+v", m)
	}

	// PieceSizer validates empty header and returns exact ObjectLength.
	sizer, ok := sc.(broadcast.PieceSizer)
	if !ok {
		t.Fatal("whole scheme must implement broadcast.PieceSizer")
	}
	if sz, err := sizer.PieceSize(m, nil); err != nil || sz != len(raw) {
		t.Fatalf("PieceSize = (%d, %v), want (%d, nil)", sz, err, len(raw))
	}
	if _, err := sizer.PieceSize(m, []byte{1}); err == nil {
		t.Fatal("PieceSize accepted non-empty header")
	}

	// Open rejects invalid manifests before allocating.
	for name, bad := range map[string]broadcast.Manifest{
		"wrong scheme":    {ObjectID: id, Commitment: id, SchemeID: 2, ObjectLength: 10},
		"non-empty param": {ObjectID: id, Commitment: id, SchemeID: whole.SchemeID, ObjectLength: 10, Params: []byte{1}},
		"zero length":     {ObjectID: id, Commitment: id, SchemeID: whole.SchemeID, ObjectLength: 0},
	} {
		if _, err := sc.Open(bad); err == nil {
			t.Errorf("Open(%s): expected error, got nil", name)
		}
	}

	relay, err := sc.Open(m)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	// Wants must accept malformed headers while unreceived so Verify can report FaultBadPieceProof.
	if !relay.Wants(nil) || !relay.Wants([]byte("bad-header")) {
		t.Fatal("Wants should return true before payload is received")
	}

	// Pull piece from origin and verify concurrent Verify safety.
	hdr, body, ok := origin.Next(1)
	if !ok || len(hdr) != 0 || !bytes.Equal(body, raw) {
		t.Fatalf("origin.Next(1): ok=%v len(hdr)=%d len(body)=%d", ok, len(hdr), len(body))
	}
	if _, _, ok := origin.Next(1); ok {
		t.Fatal("origin.Next(1) must not re-offer while inflight")
	}

	// Verify rejects non-empty header, bad length, and mutated body.
	if _, err := relay.Verify([]byte{1}, body); err == nil {
		t.Fatal("Verify accepted non-empty header")
	}
	if _, err := relay.Verify(nil, body[:len(body)-1]); err == nil {
		t.Fatal("Verify accepted truncated body")
	}
	tampered := bytes.Clone(body)
	tampered[7] ^= 0x55
	if _, err := relay.Verify(nil, tampered); err == nil {
		t.Fatal("Verify accepted tampered body")
	}

	var wg sync.WaitGroup
	verifyErrs := make(chan error, 8)
	for range 8 {
		wg.Go(func() {
			p, err := relay.Verify(nil, body)
			if err != nil {
				verifyErrs <- err
				return
			}
			if !bytes.Equal(p.Body, raw) {
				verifyErrs <- errors.New("body mismatch")
			}
		})
	}
	wg.Wait()
	close(verifyErrs)
	for err := range verifyErrs {
		t.Fatalf("concurrent Verify failed: %v", err)
	}

	piece, err := relay.Verify(nil, body)
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}

	// Add marks supplier done and triggers decodable once.
	if v, dec := relay.Add(10, piece); v != broadcast.VerdictAccepted || !dec {
		t.Fatalf("first Add = (%v, %v), want (Accepted, true)", v, dec)
	}
	if relay.Wants(nil) {
		t.Fatal("Wants should be false after Add")
	}
	if v, dec := relay.Add(11, piece); v != broadcast.VerdictRedundant || dec {
		t.Fatalf("second Add = (%v, %v), want (Redundant, false)", v, dec)
	}
	// Supplier 10 must not be offered the object back.
	if _, _, ok := relay.Next(10); ok {
		t.Fatal("Next offered object back to supplier")
	}

	// SendFailed clears inflight so peer can be retried; SendWritten/SendRemoteRedundant mark peer done;
	// SendCancelled never unsets peerDone.
	if _, _, ok := relay.Next(20); !ok {
		t.Fatal("expected Next(20)")
	}
	relay.Sent(20, nil, broadcast.SendResult{Outcome: broadcast.SendFailed})
	if _, _, ok := relay.Next(20); !ok {
		t.Fatal("expected retry after SendFailed")
	}
	relay.Sent(20, nil, broadcast.SendResult{Outcome: broadcast.SendWritten, PayloadBytes: len(raw)})
	if _, _, ok := relay.Next(20); ok {
		t.Fatal("peer 20 must not be re-offered after SendWritten")
	}
	relay.Sent(20, nil, broadcast.SendResult{Outcome: broadcast.SendCancelled})
	if _, _, ok := relay.Next(20); ok {
		t.Fatal("SendCancelled must not clear peerDone")
	}

	if _, _, ok := relay.Next(21); !ok {
		t.Fatal("expected Next(21)")
	}
	relay.Sent(21, nil, broadcast.SendResult{Outcome: broadcast.SendRemoteRedundant})
	if _, _, ok := relay.Next(21); ok {
		t.Fatal("peer 21 must not be re-offered after SendRemoteRedundant")
	}

	// Next -> Add from same peer -> SendCancelled must clear inflight while preserving peerDone.
	if _, _, ok := relay.Next(22); !ok {
		t.Fatal("expected Next(22)")
	}
	if v, dec := relay.Add(22, piece); v != broadcast.VerdictRedundant || dec {
		t.Fatalf("duplicate Add(22) = (%v, %v), want (Redundant, false)", v, dec)
	}
	relay.Sent(22, nil, broadcast.SendResult{Outcome: broadcast.SendCancelled})
	if _, _, ok := relay.Next(22); ok {
		t.Fatal("SendCancelled after concurrent Add(22) cleared peerDone")
	}

	relay.Detach(21)
	if _, _, ok := relay.Next(21); !ok {
		t.Fatal("peer 21 should be clean after Detach")
	}

	// Decode honours context cancellation and returns exact payload.
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := relay.Decode(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("Decode(canceled) = %v, want context.Canceled", err)
	}
	got, err := relay.Decode(t.Context())
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if !bytes.Equal(got, raw) {
		t.Fatal("decoded payload mismatch")
	}
}

type liveNode struct {
	pc        net.PacketConn
	ep        *transport.Endpoint
	stack     *ethp2p.Stack
	eng       *broadcast.Engine
	addr      netip.AddrPort
	serveStop context.CancelFunc
	serveDone chan struct{}
	closeOnce sync.Once
}

func newLiveNode(t *testing.T) *liveNode {
	t.Helper()
	key, err := identity.GenPrivKey()
	if err != nil {
		t.Fatal(err)
	}
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ep, err := transport.NewEndpoint(key, pc, transport.Interop())
	if err != nil {
		_ = pc.Close()
		t.Fatal(err)
	}
	if err := ep.Start(); err != nil {
		_ = ep.Close()
		_ = pc.Close()
		t.Fatal(err)
	}
	st, err := ethp2p.NewStack(ep, ethp2p.Config{PrivKey: key})
	if err != nil {
		_ = ep.Close()
		_ = pc.Close()
		t.Fatal(err)
	}
	eng, err := broadcast.New(st, broadcast.Limits{})
	if err != nil {
		_ = st.Close()
		_ = ep.Close()
		_ = pc.Close()
		t.Fatal(err)
	}
	serveCtx, serveCancel := context.WithCancel(context.Background())
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = ethp2p.Serve(serveCtx, st, ethp2p.ServeOptions{})
	}()
	n := &liveNode{
		pc:        pc,
		ep:        ep,
		stack:     st,
		eng:       eng,
		addr:      pc.LocalAddr().(*net.UDPAddr).AddrPort(),
		serveStop: serveCancel,
		serveDone: serveDone,
	}
	t.Cleanup(func() {
		n.closeOnce.Do(func() {
			n.serveStop()
			_ = n.eng.Close()
			_ = n.stack.Close()
			<-n.serveDone
			_ = n.ep.Close()
			_ = n.pc.Close()
		})
	})
	return n
}

func waitPeers(t *testing.T, ctx context.Context, topic *broadcast.Topic, want int) {
	t.Helper()
	if len(topic.Peers()) >= want {
		return
	}
	tk := time.NewTicker(2 * time.Millisecond)
	defer tk.Stop()
	for {
		select {
		case <-tk.C:
			if len(topic.Peers()) >= want {
				return
			}
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %d peers on topic %q (have %d)", want, topic.ID(), len(topic.Peers()))
		}
	}
}

func TestWholeLiveMultiHopCompactAndFallbackWire(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	a, b, c := newLiveNode(t), newLiveNode(t), newLiveNode(t)
	sc := whole.NewScheme()

	tA, err := a.eng.Join("whole-topic", broadcast.TopicConfig{Scheme: sc, Relay: broadcast.AfterValidation})
	if err != nil {
		t.Fatal(err)
	}
	tB, err := b.eng.Join("whole-topic", broadcast.TopicConfig{Scheme: sc, Relay: broadcast.AfterValidation})
	if err != nil {
		t.Fatal(err)
	}
	tC, err := c.eng.Join("whole-topic", broadcast.TopicConfig{Scheme: sc, Relay: broadcast.AfterValidation})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := a.stack.Dial(ctx, b.addr, b.stack.PeerID()); err != nil {
		t.Fatalf("dial A->B: %v", err)
	}
	if _, err := b.stack.Dial(ctx, c.addr, c.stack.PeerID()); err != nil {
		t.Fatalf("dial B->C: %v", err)
	}
	waitPeers(t, ctx, tA, 1)
	waitPeers(t, ctx, tB, 2)
	waitPeers(t, ctx, tC, 1)

	cases := []struct {
		name      string
		contentID bool
		size      int
	}{
		{name: "compact_kind1_wire", contentID: true, size: 16 << 10},
		{name: "fallback_kind2_wire", contentID: false, size: 8 << 10},
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			payload := make([]byte, tc.size)
			for j := range payload {
				payload[j] = byte(j*29 + i + 1)
			}
			var id broadcast.ObjectID
			if tc.contentID {
				id = sha256.Sum256(payload)
			} else {
				id = sha256.Sum256([]byte(fmt.Sprintf("app-id-%d", i)))
			}

			if err := tA.Publish(ctx, broadcast.Object{ID: id, Data: payload}, broadcast.PublishOptions{}); err != nil {
				t.Fatalf("Publish: %v", err)
			}
			dB, err := tB.Receive(ctx)
			if err != nil {
				t.Fatalf("B Receive: %v", err)
			}
			if dB.ID != id || !bytes.Equal(dB.Data, payload) {
				t.Fatal("B received payload mismatch")
			}
			if err := dB.Accept(); err != nil {
				t.Fatalf("B Accept: %v", err)
			}

			dC, err := tC.Receive(ctx)
			if err != nil {
				t.Fatalf("C Receive: %v", err)
			}
			if dC.ID != id || !bytes.Equal(dC.Data, payload) {
				t.Fatal("C received payload mismatch")
			}
			if err := dC.Accept(); err != nil {
				t.Fatalf("C Accept: %v", err)
			}
		})
	}
}
