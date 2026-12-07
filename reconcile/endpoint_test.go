package reconcile_test

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/reconcile"
	"github.com/ethp2p/ethp2p/schedule"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

const testEdgeProto wire.Protocol = 12

type edgeNode struct {
	ep   *transport.Endpoint
	pc   net.PacketConn
	st   *ethp2p.Stack
	reg  *ethp2p.Registration
	rec  *reconcile.Endpoint
	once sync.Once
}

func (n *edgeNode) Close() {
	n.once.Do(func() {
		_ = n.st.Close()
		_ = n.ep.Close()
		_ = n.pc.Close()
	})
}

func newEdgeNode(t *testing.T, limits reconcile.Limits) *edgeNode {
	t.Helper()
	key, err := identity.GenPrivKey()
	if err != nil {
		t.Fatalf("GenPrivKey: %v", err)
	}
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenPacket: %v", err)
	}
	ep, err := transport.NewEndpoint(key, pc, transport.Interop())
	if err != nil {
		t.Fatalf("NewEndpoint: %v", err)
	}
	st, err := ethp2p.NewStack(ep, ethp2p.Config{PrivKey: key})
	if err != nil {
		t.Fatalf("NewStack: %v", err)
	}
	reg, err := st.Register(testEdgeProto)
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	rec, err := reconcile.New(reg, limits)
	if err != nil {
		t.Fatalf("reconcile.New: %v", err)
	}
	if err := ep.Start(); err != nil {
		t.Fatalf("ep.Start: %v", err)
	}
	n := &edgeNode{ep: ep, pc: pc, st: st, reg: reg, rec: rec}
	// Admit inbound peers; Serve returns as soon as the stack closes.
	go func() { _ = ethp2p.Serve(t.Context(), st, ethp2p.ServeOptions{MaxPeers: 16}) }()
	t.Cleanup(n.Close)
	return n
}

// connect links client to server and returns the protocol-scoped peer handle on
// each side.
func connect(t *testing.T, ctx context.Context, client, server *edgeNode) (*ethp2p.Peer, *ethp2p.Peer) {
	t.Helper()
	addr := server.ep.Addr().(*net.UDPAddr).AddrPort()
	if _, err := client.st.Dial(ctx, addr, server.ep.PeerID()); err != nil {
		t.Fatalf("Dial: %v", err)
	}
	pClient, err := client.reg.AcceptPeer(ctx)
	if err != nil {
		t.Fatalf("client AcceptPeer: %v", err)
	}
	pServer, err := server.reg.AcceptPeer(ctx)
	if err != nil {
		t.Fatalf("server AcceptPeer: %v", err)
	}
	return pClient, pServer
}

func sendOnly(t *testing.T, ctx context.Context, provider reconcile.SketchProvider) (client, server *edgeNode, pClient, pServer *ethp2p.Peer) {
	t.Helper()
	client = newEdgeNode(t, reconcile.Limits{MaxCapacity: 64})
	server = newEdgeNode(t, reconcile.Limits{MaxCapacity: 8})
	pClient, pServer = connect(t, ctx, client, server)
	return client, server, pClient, pServer
}

func TestReconcileWireRejectionsAndSketchImmutability(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	salt := [32]byte{'w', 'i', 'r', 'e'}
	serve := func(t *testing.T, server *edgeNode, pServer *ethp2p.Peer, provider reconcile.SketchProvider) {
		t.Helper()
		serveCtx, stopServe := context.WithCancel(ctx)
		var wg sync.WaitGroup
		wg.Go(func() { _ = server.rec.ServePeer(serveCtx, pServer, provider) })
		t.Cleanup(func() { stopServe(); wg.Wait() })
	}

	t.Run("CapacityAboveServerLimitIsRefused", func(t *testing.T) {
		client, server, pClient, pServer := sendOnly(t, ctx, nil)
		serve(t, server, pServer, func(context.Context, uint64, int) (*reconcile.Sketch, error) {
			t.Error("provider must not run for an out-of-range capacity")
			return nil, reconcile.ErrInvalidCapacity
		})
		sketch, _ := reconcile.NewSketch(16)
		sketch.Add(reconcile.HashElement(salt, []byte("a")))
		before := slices.Clone(sketch.MarshalBinary())
		res, err := client.rec.Reconcile(ctx, pClient, 1, sketch, map[reconcile.Element]struct{}{})
		if err == nil {
			t.Fatalf("Reconcile succeeded with an out-of-range capacity: %+v", res)
		}
		if len(res.Diff) != 0 || len(res.LocalMissing) != 0 || len(res.RemoteMissing) != 0 {
			t.Fatalf("failed Reconcile returned %+v", res)
		}
		if !slices.Equal(before, sketch.MarshalBinary()) {
			t.Fatal("Reconcile mutated the caller's sketch")
		}
	})

	t.Run("LocalCapacityAboveEndpointLimitIsRejectedBeforeWire", func(t *testing.T) {
		client := newEdgeNode(t, reconcile.Limits{MaxCapacity: 8})
		server := newEdgeNode(t, reconcile.Limits{MaxCapacity: 8})
		pClient, pServer := connect(t, ctx, client, server)
		serve(t, server, pServer, func(context.Context, uint64, int) (*reconcile.Sketch, error) {
			t.Error("provider must not run")
			return nil, reconcile.ErrInvalidCapacity
		})
		sketch, _ := reconcile.NewSketch(16)
		if _, err := client.rec.Reconcile(ctx, pClient, 1, sketch, nil); !errors.Is(err, reconcile.ErrInvalidCapacity) {
			t.Fatalf("Reconcile err = %v, want ErrInvalidCapacity", err)
		}
	})

	t.Run("HostileRemoteSketchNeverYieldsBogusElements", func(t *testing.T) {
		// The provider returns algebraically inconsistent syndromes: the merged
		// sketch must fail Decode (or alias consistently), and the caller's own
		// sketch must be untouched either way.
		hostileBytes := make([]byte, 8*8)
		for i := range hostileBytes {
			hostileBytes[i] = byte(0x11 * (i + 1))
		}
		remote, err := reconcile.UnmarshalSketch(hostileBytes)
		if err != nil {
			t.Fatalf("UnmarshalSketch: %v", err)
		}
		client, server, pClient, pServer := sendOnly(t, ctx, nil)
		serve(t, server, pServer, func(context.Context, uint64, int) (*reconcile.Sketch, error) { return remote, nil })

		local, _ := reconcile.NewSketch(8)
		set := map[reconcile.Element]struct{}{}
		for i := range 4 {
			e := reconcile.HashElement(salt, []byte{byte(i)})
			local.Add(e)
			set[e] = struct{}{}
		}
		before := slices.Clone(local.MarshalBinary())
		res, err := client.rec.Reconcile(ctx, pClient, 9, local, set)
		if !slices.Equal(before, local.MarshalBinary()) {
			t.Fatal("Reconcile mutated the caller's sketch")
		}
		if err == nil {
			seen := map[reconcile.Element]bool{}
			for _, e := range res.Diff {
				seen[e] = true
			}
			for _, e := range res.LocalMissing {
				if !seen[e] {
					t.Fatalf("LocalMissing element %x is not in Diff", e)
				}
				if _, ok := set[e]; ok {
					t.Fatalf("LocalMissing element %x is present locally", e)
				}
			}
			for _, e := range res.RemoteMissing {
				if !seen[e] {
					t.Fatalf("RemoteMissing element %x is not in Diff", e)
				}
				if _, ok := set[e]; !ok {
					t.Fatalf("RemoteMissing element %x is absent locally", e)
				}
			}
			return
		}
		if !errors.Is(err, reconcile.ErrCapacityExceeded) {
			t.Fatalf("Reconcile err = %v, want ErrCapacityExceeded", err)
		}
	})

	t.Run("NilArguments", func(t *testing.T) {
		if _, err := reconcile.New(nil, reconcile.Limits{}); err == nil {
			t.Fatal("New(nil) succeeded")
		}
		if _, err := reconcile.New(&ethp2p.Registration{}, reconcile.Limits{MaxCapacity: -1}); !errors.Is(err, reconcile.ErrInvalidCapacity) {
			t.Fatalf("New(negative capacity) err = %v", err)
		}
		client, server, pClient, pServer := sendOnly(t, ctx, nil)
		serve(t, server, pServer, func(context.Context, uint64, int) (*reconcile.Sketch, error) {
			return nil, reconcile.ErrInvalidCapacity
		})
		if err := client.rec.ServePeer(ctx, nil, func(context.Context, uint64, int) (*reconcile.Sketch, error) { return nil, nil }); err == nil {
			t.Fatal("ServePeer(nil peer) succeeded")
		}
		if err := client.rec.ServePeer(ctx, pClient, nil); err == nil {
			t.Fatal("ServePeer(nil provider) succeeded")
		}
		if _, err := client.rec.Reconcile(ctx, pClient, 0, nil, nil); !errors.Is(err, reconcile.ErrInvalidCapacity) {
			t.Fatalf("Reconcile(nil sketch) err = %v", err)
		}
		if _, err := client.rec.Reconcile(ctx, nil, 0, nil, nil); err == nil {
			t.Fatal("Reconcile(nil peer) succeeded")
		}
	})
}

// TestReconcileSpanCancellationInterruptsExchange proves that a cancelled span
// aborts an in-flight exchange instead of waiting for the wire timeout. The
// provider signals when the request has arrived, so no sleeping is involved.
func TestReconcileSpanCancellationInterruptsExchange(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	reached := make(chan struct{})
	client := newEdgeNode(t, reconcile.Limits{})
	server := newEdgeNode(t, reconcile.Limits{})
	pClient, pServer := connect(t, ctx, client, server)
	var wg sync.WaitGroup
	wg.Go(func() {
		_ = server.rec.ServePeer(ctx, pServer, func(providerCtx context.Context, _ uint64, _ int) (*reconcile.Sketch, error) {
			close(reached)
			<-providerCtx.Done() // hold the exchange open until ServePeer stops
			return nil, providerCtx.Err()
		})
	})
	defer func() { cancel(); wg.Wait() }()

	span := schedule.New(ctx, schedule.Options{Slot: 5, Class: schedule.ClassMempool})
	defer span.Cancel()
	sketch, _ := reconcile.NewSketch(8)
	go func() {
		<-reached
		span.Cancel()
	}()
	if _, err := client.rec.Reconcile(span.Context(), pClient, 5, sketch, nil); err == nil {
		t.Fatal("Reconcile succeeded after the span was cancelled")
	}

	// An already-expired span must fail without opening a stream at all.
	dead, deadCancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer deadCancel()
	expired := schedule.New(dead, schedule.Options{Slot: 6})
	defer expired.Cancel()
	if _, err := client.rec.Reconcile(expired.Context(), pClient, 6, sketch, nil); err == nil {
		t.Fatal("Reconcile succeeded on an expired span")
	}
}

// TestReconcileConcurrentExchangesAndNoLeaks runs several exchanges against one
// peer (bounded inbound concurrency) and checks the goroutine count returns to
// its baseline once everything is closed.
func TestReconcileConcurrentExchangesAndNoLeaks(t *testing.T) {
	runtime.GC()
	baseline := runtime.NumGoroutine()

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	salt := [32]byte{'c', 'o', 'n', 'c'}

	client := newEdgeNode(t, reconcile.Limits{MaxCapacity: 32, MaxConcurrentPerPeer: 4})
	server := newEdgeNode(t, reconcile.Limits{MaxCapacity: 32, MaxConcurrentPerPeer: 4})

	local, _ := reconcile.NewSketch(16)
	remote, _ := reconcile.NewSketch(16)
	set := map[reconcile.Element]struct{}{}
	for i := range 40 {
		e := reconcile.HashElement(salt, []byte{byte(i)})
		local.Add(e)
		remote.Add(e)
		set[e] = struct{}{}
	}
	var onlyRemote []reconcile.Element
	for i := range 5 {
		e := reconcile.HashElement(salt, []byte{0xf0, byte(i)})
		remote.Add(e)
		onlyRemote = append(onlyRemote, e)
	}
	slices.Sort(onlyRemote)

	pClient, pServer := connect(t, ctx, client, server)
	var wg sync.WaitGroup
	wg.Go(func() {
		_ = server.rec.ServePeer(ctx, pServer, func(_ context.Context, scope uint64, capacity int) (*reconcile.Sketch, error) {
			if scope != 77 || capacity != 16 {
				return nil, reconcile.ErrInvalidCapacity
			}
			return remote, nil
		})
	})

	const rounds = 8
	var exchanges sync.WaitGroup
	errs := make([]error, rounds)
	for i := range rounds {
		exchanges.Go(func() {
			res, err := client.rec.Reconcile(ctx, pClient, 77, local, set)
			if err == nil && !slices.Equal(res.LocalMissing, onlyRemote) {
				err = errors.New("LocalMissing mismatch")
			}
			errs[i] = err
		})
	}
	exchanges.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("reconcile %d: %v", i, err)
		}
	}

	cancel()
	wg.Wait()
	client.Close()
	server.Close()

	// Wait for the goroutine count to settle without sleeping: poll with a
	// bounded deadline and Gosched.
	deadline := time.After(20 * time.Second)
	for {
		runtime.GC()
		if runtime.NumGoroutine() <= baseline {
			return
		}
		select {
		case <-deadline:
			t.Fatalf("goroutines leaked: %d > baseline %d", runtime.NumGoroutine(), baseline)
		default:
			runtime.Gosched()
		}
	}
}

// TestReconcileStreamCreditAndTrailingGarbage verifies Astra #04: single-frame
// requests/responses with trailing bytes are rejected, and 300+ exchanges
// (mixed success and error) on one shared connection never leak QUIC stream credit.
func TestReconcileStreamCreditAndTrailingGarbage(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	client := newEdgeNode(t, reconcile.Limits{MaxCapacity: 16})
	server := newEdgeNode(t, reconcile.Limits{MaxCapacity: 16})
	pClient, pServer := connect(t, ctx, client, server)

	var providerCalls atomic.Int32
	empty, _ := reconcile.NewSketch(8)
	var wg sync.WaitGroup
	wg.Go(func() {
		_ = server.rec.ServePeer(ctx, pServer, func(_ context.Context, scope uint64, capacity int) (*reconcile.Sketch, error) {
			providerCalls.Add(1)
			if scope == 999 {
				return nil, errors.New("refuse scope 999")
			}
			return empty, nil
		})
	})
	defer func() { cancel(); wg.Wait() }()

	// Trailing garbage byte after (scope, capacity) must be rejected before provider runs.
	s, err := pClient.OpenStream(ctx)
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	req := binary.AppendUvarint(binary.AppendUvarint(nil, 1), 8)
	req = append(req, 0xff) // trailing garbage
	if _, err := s.Write(req); err != nil {
		t.Fatalf("write trailing request: %v", err)
	}
	_ = s.Close()
	_ = s.SetReadDeadline(time.Now().Add(2 * time.Second))
	var b [1]byte
	_, err = s.Read(b[:])
	if se, ok := errors.AsType[*quic.StreamError](err); !ok || !se.Remote || wire.ParseCode(uint64(se.ErrorCode)) != wire.Refused {
		t.Fatalf("trailing request garbage err = %v, want remote wire.Refused", err)
	}
	if providerCalls.Load() != 0 {
		t.Fatalf("provider ran %d times on request with trailing garbage", providerCalls.Load())
	}

	// Trailing garbage on server response must be rejected by Reconcile.
	rawClient := newEdgeNode(t, reconcile.Limits{MaxCapacity: 16})
	rawServer := newEdgeNode(t, reconcile.Limits{MaxCapacity: 16})
	pRawC, pRawS := connect(t, ctx, rawClient, rawServer)
	go func() {
		in, err := pRawS.AcceptStream(ctx)
		if err != nil {
			return
		}
		_, _ = io.ReadAll(in)
		raw := empty.MarshalBinary()
		frame := binary.AppendUvarint(nil, uint64(len(raw)))
		frame = append(frame, raw...)
		frame = append(frame, 0xaa) // trailing garbage byte
		_, _ = in.Write(frame)
		_ = in.Close()
	}()
	if _, err := rawClient.rec.Reconcile(ctx, pRawC, 1, empty, nil); !errors.Is(err, reconcile.ErrMalformedSketch) {
		t.Fatalf("response with trailing garbage err = %v, want ErrMalformedSketch", err)
	}

	// Exceed default QUIC stream window (>256) with mixed success & error rounds.
	for i := range 300 {
		if i%3 == 0 {
			if _, err := client.rec.Reconcile(ctx, pClient, 999, empty, nil); !errors.Is(err, reconcile.ErrRefused) {
				t.Fatalf("round %d refused err = %v, want ErrRefused", i, err)
			}
			continue
		}
		if _, err := client.rec.Reconcile(ctx, pClient, 1, empty, nil); err != nil {
			t.Fatalf("round %d Reconcile: %v", i, err)
		}
	}
}

// TestReconcileDecodeCancellationAndConcurrentUrgency verifies Astra #08
// (decode respects context cancellation and never returns success after cancel)
// and Astra #18 (concurrent urgency flips under -race).
func TestReconcileDecodeCancellationAndConcurrentUrgency(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	client := newEdgeNode(t, reconcile.Limits{MaxCapacity: reconcile.MaxCapacity})
	server := newEdgeNode(t, reconcile.Limits{MaxCapacity: reconcile.MaxCapacity})
	pClient, pServer := connect(t, ctx, client, server)

	salt := [32]byte{'d', 'e', 'c'}
	local, _ := reconcile.NewSketch(256)
	remote, _ := reconcile.NewSketch(256)
	for i := range 256 {
		remote.Add(reconcile.HashElement(salt, binary.AppendUvarint(nil, uint64(i))))
	}

	reconcileCtx, cancelReconcile := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() {
		_ = server.rec.ServePeer(ctx, pServer, func(_ context.Context, scope uint64, capacity int) (*reconcile.Sketch, error) {
			if scope == 42 {
				// Cancel right as the reply is about to be sent/decoded so
				// either roundTrip or decodeContext sees cancellation.
				defer cancelReconcile()
			}
			return remote, nil
		})
	})
	defer func() { cancel(); wg.Wait() }()

	if _, err := client.rec.Reconcile(reconcileCtx, pClient, 42, local, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("Reconcile after cancellation err = %v, want context.Canceled", err)
	}

	// Concurrent urgency updates on a Span during Reconcile under -race.
	span := schedule.New(ctx, schedule.Options{Slot: 7, Class: schedule.ClassMempool})
	defer span.Cancel()
	small, _ := reconcile.NewSketch(8)
	stop := make(chan struct{})
	var flippers sync.WaitGroup
	for g := range 4 {
		flippers.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				span.SetUrgency(uint8((i + g) % (int(schedule.MaxUrgency) + 1)))
			}
		})
	}
	// Scope 1 uses a small matching sketch via a fresh server endpoint.
	smallClient := newEdgeNode(t, reconcile.Limits{MaxCapacity: 8})
	smallServer := newEdgeNode(t, reconcile.Limits{MaxCapacity: 8})
	pSC, pSS := connect(t, ctx, smallClient, smallServer)
	wg.Go(func() {
		_ = smallServer.rec.ServePeer(ctx, pSS, func(context.Context, uint64, int) (*reconcile.Sketch, error) {
			return small, nil
		})
	})
	for range 12 {
		if _, err := smallClient.rec.Reconcile(span.Context(), pSC, 1, small, nil); err != nil {
			t.Fatalf("Reconcile under concurrent urgency updates: %v", err)
		}
	}
	close(stop)
	flippers.Wait()
}
