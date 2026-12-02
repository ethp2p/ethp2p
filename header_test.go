package ethp2p

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/transport/transporttest"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

func shortenClassifyTimeout(t *testing.T, timeout time.Duration) {
	t.Helper()
	pendingHeaderTimeout = timeout
}

// headerReads reports the header reads in progress in direction d of id's
// connection.
func headerReads(t *testing.T, s *Stack, id identity.PeerID, d int) int {
	t.Helper()
	s.mu.Lock()
	pc := s.peers[id]
	s.mu.Unlock()
	if pc == nil {
		t.Fatal("no peerConn for peer")
	}
	if d == bidiDir && pc.conn.PreclassifiedBidi() {
		return pc.conn.PendingBidiReads()
	}
	return int(pc.reading[d].Load())
}

func waitHeaderReads(t *testing.T, s *Stack, id identity.PeerID, d, n int) {
	t.Helper()
	waitFor(t, func() bool { return headerReads(t, s, id, d) == n })
}

func (p rawControlPeer) rawBi(t *testing.T, head []byte) *quic.Stream {
	t.Helper()
	s, err := p.raw.OpenStreamSync(transporttest.Context(t))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(head); err != nil {
		t.Fatal(err)
	}
	return s
}

func (p rawControlPeer) rawUni(t *testing.T, head []byte) *quic.SendStream {
	t.Helper()
	s, err := p.raw.OpenUniStreamSync(transporttest.Context(t))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(head); err != nil {
		t.Fatal(err)
	}
	return s
}

func assertBiReset(t *testing.T, s *quic.Stream, want wire.Code) {
	t.Helper()
	if err := s.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	_, err := s.Read(make([]byte, 1))
	reset, ok := errors.AsType[*quic.StreamError](err)
	if !ok || !reset.Remote || uint64(reset.ErrorCode) != want.Wire() {
		t.Fatalf("peer reset = %v, want remote wire %d", err, want.Wire())
	}
}

func assertUniReset(t *testing.T, s *quic.SendStream, want wire.Code) {
	t.Helper()
	select {
	case <-s.Context().Done():
		reset, ok := errors.AsType[*quic.StreamError](context.Cause(s.Context()))
		if !ok || !reset.Remote || uint64(reset.ErrorCode) != want.Wire() {
			t.Fatalf("peer reset = %v, want remote wire %d", context.Cause(s.Context()), want.Wire())
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("peer did not reset uni stream with wire %d", want.Wire())
	}
}

// The header read consumes exactly the header: the payload after it reaches
// the protocol intact, in both directions.
func TestHeaderReadLeavesPayload(t *testing.T) {
	p := newHelloedRawControlPeer(t)
	head := wire.AppendHeader(nil, 1)
	_ = p.rawUni(t, append(slices.Clone(head), "uni payload"...)).Close()
	_ = p.rawBi(t, append(slices.Clone(head), "bi payload"...)).Close()
	uniPayload, err := io.ReadAll(awaitUniStream(t, p.peer))
	if err != nil {
		t.Fatal(err)
	}
	biPayload, err := io.ReadAll(awaitBidiStream(t, p.peer))
	if err != nil {
		t.Fatal(err)
	}
	if string(uniPayload) != "uni payload" || string(biPayload) != "bi payload" {
		t.Fatalf("payloads = uni %q, bi %q", uniPayload, biPayload)
	}
}

func TestHeaderErrors(t *testing.T) {
	for _, tc := range []struct {
		name       string
		head       []byte
		fin        bool
		noUniReset bool
		recover    bool
		want       wire.Code
		timeout    time.Duration
	}{
		{"nonminimal-protocol", []byte{0x81, 0x00}, false, false, false, wire.BadHeader, 0},
		{"protocol-above-32-bits", []byte{0xff, 0xff, 0xff, 0xff, 0x1f}, false, false, false, wire.BadHeader, 0},
		{"truncated-by-fin", []byte{0x80}, true, true, true, wire.BadHeader, 0},
		{"slowloris", []byte{0x80}, false, false, true, wire.Timeout, 50 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.timeout != 0 {
				shortenClassifyTimeout(t, tc.timeout)
			}
			p := newHelloedRawControlPeer(t)
			uni := p.rawUni(t, tc.head)
			bi := p.rawBi(t, tc.head)
			if tc.fin {
				_ = uni.Close()
				_ = bi.Close()
			}
			// Closing the uni sender cancels its context locally, and once the
			// receiver reads FIN, quic-go sends no STOP_SENDING for it.
			if !tc.noUniReset {
				assertUniReset(t, uni, tc.want)
			}
			assertBiReset(t, bi, tc.want)
			if p.peer.uniQ.Len() != 0 || p.peer.bidiQ.Len() != 0 {
				t.Fatal("invalid header delivered stream")
			}
			if !tc.recover {
				return
			}

			// Header rejection must leave this admitted connection usable in both
			// directions, including after a timeout or a truncated FIN.
			head := wire.AppendHeader(nil, 1)
			if err := p.rawUni(t, append(slices.Clone(head), "uni recovery payload"...)).Close(); err != nil {
				t.Fatal(err)
			}
			if err := p.rawBi(t, append(slices.Clone(head), "bi recovery payload"...)).Close(); err != nil {
				t.Fatal(err)
			}
			uniPayload, err := io.ReadAll(awaitUniStream(t, p.peer))
			if err != nil {
				t.Fatal(err)
			}
			biPayload, err := io.ReadAll(awaitBidiStream(t, p.peer))
			if err != nil {
				t.Fatal(err)
			}
			if string(uniPayload) != "uni recovery payload" || string(biPayload) != "bi recovery payload" {
				t.Fatalf("recovery payloads = uni %q, bi %q", uniPayload, biPayload)
			}
			if p.peer.uniQ.Len() != 0 || p.peer.bidiQ.Len() != 0 {
				t.Fatal("unexpected queued stream after recovery")
			}
		})
	}
	// libp2p opens no unidirectional streams, so protocol 19 there is just an
	// invalid header.
	t.Run("multistream-head", func(t *testing.T) {
		p := newHelloedRawControlPeer(t)
		assertUniReset(t, p.rawUni(t, []byte{0x13, '/'}), wire.BadHeader)
	})
}

// A peer that resets a bidirectional stream before its header gets the write
// side reset with Unspecified.
func TestHeaderPeerResetOnBidirectionalStream(t *testing.T) {
	p := newHelloedRawControlPeer(t)
	out := p.rawBi(t, []byte{0x80})
	out.CancelWrite(quic.StreamErrorCode(42))
	assertBiReset(t, out, wire.Unspecified)
}

func TestLaterCompletedHeaderCanBeDeliveredFirst(t *testing.T) {
	p := newHelloedRawControlPeer(t)
	first := p.rawUni(t, nil)
	second := p.rawUni(t, append(wire.AppendHeader(nil, 1), "second"...))
	_ = second.Close()
	if payload, err := io.ReadAll(awaitUniStream(t, p.peer)); err != nil || string(payload) != "second" {
		t.Fatalf("completed payload = %q, %v; want second", payload, err)
	}
	if _, err := first.Write(append(wire.AppendHeader(nil, 1), "first"...)); err != nil {
		t.Fatal(err)
	}
	_ = first.Close()
	if payload, err := io.ReadAll(awaitUniStream(t, p.peer)); err != nil || string(payload) != "first" {
		t.Fatalf("first payload = %q, %v; want first", payload, err)
	}
}

// Stalled header reads in one direction do not hold up the other: each
// direction has its own MAX_STREAMS_PENDING_CLASSIFY reads.
func TestHeaderDirectionsAreIndependent(t *testing.T) {
	for _, stalled := range []int{uniDir, bidiDir} {
		name := map[int]string{uniDir: "unidirectional", bidiDir: "bidirectional"}[stalled]
		t.Run(name, func(t *testing.T) {
			shortenClassifyTimeout(t, 2*time.Second)
			p := newHelloedRawControlPeer(t)
			id := p.peer.ID()
			for range maxHeaderReads {
				if stalled == uniDir {
					p.rawUni(t, []byte{0x80})
				} else {
					p.rawBi(t, []byte{0x80})
				}
			}
			waitHeaderReads(t, p.stack, id, stalled, maxHeaderReads)
			if stalled == bidiDir {
				p.stack.mu.Lock()
				pc := p.stack.peers[id]
				p.stack.mu.Unlock()
				if pc == nil {
					t.Fatal("no peerConn for peer")
				}
				if pc.bidiSem != nil {
					t.Fatalf("preclassified peerConn bidiSem = %v, want nil", pc.bidiSem)
				}
			}
			head := append(wire.AppendHeader(nil, 1), 0xaa)
			if stalled == uniDir {
				_ = p.rawBi(t, head).Close()
				payload, err := io.ReadAll(awaitBidiStream(t, p.peer))
				if err != nil || !bytes.Equal(payload, []byte{0xaa}) {
					t.Fatalf("payload = %x, %v", payload, err)
				}
			} else {
				_ = p.rawUni(t, head).Close()
				payload, err := io.ReadAll(awaitUniStream(t, p.peer))
				if err != nil || !bytes.Equal(payload, []byte{0xaa}) {
					t.Fatalf("payload = %x, %v", payload, err)
				}
			}
		})
	}
}

func TestSingleStageBidiSlowlorisTimeout(t *testing.T) {
	const classifyTimeout = 100 * time.Millisecond
	shortenClassifyTimeout(t, classifyTimeout)
	p := newHelloedRawControlPeer(t)

	p.stack.mu.Lock()
	pc := p.stack.peers[p.peer.ID()]
	p.stack.mu.Unlock()
	if pc == nil || !pc.conn.PreclassifiedBidi() || pc.bidiSem != nil {
		t.Fatalf("unexpected preclassified peerConn state: pc=%v", pc)
	}

	start := time.Now()
	out := p.rawBi(t, []byte{0x80})
	time.Sleep(classifyTimeout / 2)
	_, _ = out.Write([]byte{0x80})
	assertBiReset(t, out, wire.Timeout)
	if elapsed := time.Since(start); elapsed >= 2*classifyTimeout {
		t.Fatalf("slowloris bidi reset took %s, want < %s (single classify timeout)", elapsed, 2*classifyTimeout)
	}
}

func TestDirectionPartitionedDualModeBidiDisabled(t *testing.T) {
	cfg := transport.Interop().WithStreamClassification(transport.ClassifyByDirection)
	a := transporttest.NewEndpointWithConfig(t, cfg)
	b := transporttest.NewEndpointWithConfig(t, cfg)
	la, err := a.Endpoint.Libp2p().Listen()
	if err != nil {
		t.Fatal(err)
	}
	lb, err := b.Endpoint.Libp2p().Listen()
	if err != nil {
		t.Fatal(err)
	}
	left, right := newTestStack(t, a), newTestStack(t, b)
	lProt := registerTestProtocol(t, left, protocolAlpha)
	rProt := registerTestProtocol(t, right, protocolAlpha)
	startTestStack(t, left)
	startTestStack(t, right)

	ctx, cancel := context.WithTimeout(t.Context(), testTimeout)
	defer cancel()
	if err := left.Dial(ctx, b.Record(t, 1)); err != nil {
		t.Fatal(err)
	}
	lp := awaitPeer(t, lProt)
	rp := awaitPeer(t, rProt)

	for _, s := range []*Stack{left, right} {
		s.mu.Lock()
		for _, pc := range s.peers {
			if pc.conn.BidiEnabled() || pc.conn.PreclassifiedBidi() || pc.bidiSem != nil {
				s.mu.Unlock()
				t.Fatalf("unexpected bidi state in ClassifyByDirection: BidiEnabled=%t Preclassified=%t bidiSem=%v",
					pc.conn.BidiEnabled(), pc.conn.PreclassifiedBidi(), pc.bidiSem)
			}
		}
		s.mu.Unlock()
	}

	for _, peer := range []*Peer{lp, rp} {
		if _, err := peer.OpenStream(ctx); !errors.Is(err, transport.ErrBidiDisabled) {
			t.Fatalf("OpenStream = %v, want ErrBidiDisabled", err)
		}
		if _, err := peer.AcceptStream(ctx); !errors.Is(err, transport.ErrBidiDisabled) {
			t.Fatalf("AcceptStream = %v, want ErrBidiDisabled", err)
		}
	}

	// Unidirectional ethp2p and non-0x13 bidirectional libp2p streams work side by side.
	uOut, err := lp.OpenUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = uOut.Write([]byte("uni-ok"))
	_ = uOut.Close()
	if got, err := io.ReadAll(awaitUniStream(t, rp)); err != nil || string(got) != "uni-ok" {
		t.Fatalf("uni = %q, %v", got, err)
	}

	libA, err := la.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	libB, err := lb.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	biOut, err := libA.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = biOut.Write([]byte("non-0x13-bidi"))
	_ = biOut.Close()
	biIn, err := libB.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := io.ReadAll(biIn); err != nil || string(got) != "non-0x13-bidi" {
		t.Fatalf("libp2p bidi = %q, %v", got, err)
	}
	_ = biIn.Close()
}
