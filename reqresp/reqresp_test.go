package reqresp_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/reqresp"
	"github.com/ethp2p/ethp2p/schedule"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

const testRPCProto wire.Protocol = 10

type rpcNode struct {
	key   *identity.PrivKey
	pc    net.PacketConn
	ep    *transport.Endpoint
	stack *ethp2p.Stack
	reg   *ethp2p.Registration
	rpc   *reqresp.Endpoint
}

func newRPCNode(t *testing.T, cfg transport.Config, limits reqresp.Limits) *rpcNode {
	t.Helper()
	key, err := identity.GenPrivKey()
	if err != nil {
		t.Fatalf("GenPrivKey: %v", err)
	}
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenPacket: %v", err)
	}
	ep, err := transport.NewEndpoint(key, pc, cfg)
	if err != nil {
		_ = pc.Close()
		t.Fatalf("NewEndpoint: %v", err)
	}
	stack, err := ethp2p.NewStack(ep, ethp2p.Config{PrivKey: key})
	if err != nil {
		_ = ep.Close()
		_ = pc.Close()
		t.Fatalf("NewStack: %v", err)
	}
	reg, err := stack.Register(testRPCProto)
	if err != nil {
		_ = stack.Close()
		_ = ep.Close()
		_ = pc.Close()
		t.Fatalf("Register: %v", err)
	}
	rpc, err := reqresp.New(reg, limits)
	if err != nil {
		_ = stack.Close()
		_ = ep.Close()
		_ = pc.Close()
		t.Fatalf("reqresp.New: %v", err)
	}
	if err := ep.Start(); err != nil {
		_ = stack.Close()
		_ = ep.Close()
		_ = pc.Close()
		t.Fatalf("ep.Start: %v", err)
	}
	t.Cleanup(func() {
		_ = stack.Close()
		_ = ep.Close()
		_ = pc.Close()
	})
	return &rpcNode{key: key, pc: pc, ep: ep, stack: stack, reg: reg, rpc: rpc}
}

func connectRPCNodes(t *testing.T, ctx context.Context, a, b *rpcNode) (peerOnA, peerOnB *ethp2p.Peer) {
	t.Helper()
	go func() { _ = ethp2p.Serve(ctx, b.stack, ethp2p.ServeOptions{MaxPeers: 8}) }()
	addr := b.ep.Addr().(*net.UDPAddr).AddrPort()
	if _, err := a.stack.Dial(ctx, addr, b.ep.PeerID()); err != nil {
		t.Fatalf("Dial: %v", err)
	}
	pA, err := a.reg.AcceptPeer(ctx)
	if err != nil {
		t.Fatalf("a AcceptPeer: %v", err)
	}
	pB, err := b.reg.AcceptPeer(ctx)
	if err != nil {
		t.Fatalf("b AcceptPeer: %v", err)
	}
	return pA, pB
}

func TestReqRespMultiChunkAndForkUnhandle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client := newRPCNode(t, transport.Interop(), reqresp.Limits{})
	server := newRPCNode(t, transport.Interop(), reqresp.Limits{})

	const (
		methodBlocks reqresp.MethodID = 2
		v2           reqresp.Version  = 2
	)
	forkDigest := []byte{0xaa, 0xbb, 0xcc, 0xdd}

	server.rpc.Handle(methodBlocks, v2, func(ctx context.Context, req reqresp.Request, w reqresp.ResponseWriter) error {
		if !bytes.Equal(req.Body, []byte("range:10..12")) {
			return w.WriteError(reqresp.StatusInvalidRequest, "bad range")
		}
		if err := w.WriteChunk(reqresp.StatusOK, forkDigest, []byte("block-10")); err != nil {
			return err
		}
		if err := w.WriteChunk(reqresp.StatusOK, forkDigest, []byte("block-11")); err != nil {
			return err
		}
		return w.WriteError(reqresp.StatusResourceUnavailable, "block-12 missing")
	})

	pClient, pServer := connectRPCNodes(t, ctx, client, server)
	var wg sync.WaitGroup
	wg.Go(func() { _ = server.rpc.ServePeer(ctx, pServer) })
	defer func() { cancel(); wg.Wait() }()

	resp, err := client.rpc.Call(ctx, pClient, methodBlocks, v2, []byte("range:10..12"))
	if err != nil {
		t.Fatalf("Call: %v", err)
	}
	defer resp.Close()

	c1, err := resp.Next()
	if err != nil || c1.Status != reqresp.StatusOK || !bytes.Equal(c1.Context, forkDigest) || string(c1.Payload) != "block-10" {
		t.Fatalf("chunk 1 = (%+v, %v)", c1, err)
	}
	c2, err := resp.Next()
	if err != nil || c2.Status != reqresp.StatusOK || string(c2.Payload) != "block-11" {
		t.Fatalf("chunk 2 = (%+v, %v)", c2, err)
	}
	c3, err := resp.Next()
	if err != nil || c3.Status != reqresp.StatusResourceUnavailable || string(c3.Payload) != "block-12 missing" {
		t.Fatalf("chunk 3 = (%+v, %v)", c3, err)
	}
	if _, err := resp.Next(); !errors.Is(err, io.EOF) {
		t.Fatalf("final Next = %v, want io.EOF", err)
	}

	// Fork transition: unregister method and confirm clean application/protocol rejection.
	server.rpc.Unhandle(methodBlocks, v2)
	resp2, err := client.rpc.Call(ctx, pClient, methodBlocks, v2, []byte("range:10..12"))
	if err == nil {
		defer resp2.Close()
		_, err = resp2.Next()
	}
	if !errors.Is(err, reqresp.ErrUnknownMethod) {
		t.Fatalf("unhandled method err = %v, want ErrUnknownMethod", err)
	}
}

func TestReqRespPreAllocBoundsAndChunkCap(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	clientLimits := reqresp.Limits{
		MaxRequestBytes:       64,
		MaxResponseChunkBytes: 32,
		MaxResponseChunks:     2,
	}
	serverLimits := reqresp.Limits{
		MaxRequestBytes:       64,
		MaxResponseChunkBytes: 32,
		MaxResponseChunks:     4,
	}
	client := newRPCNode(t, transport.Interop(), clientLimits)
	server := newRPCNode(t, transport.Interop(), serverLimits)

	server.rpc.Handle(1, 1, func(ctx context.Context, req reqresp.Request, w reqresp.ResponseWriter) error {
		n := 4
		if string(req.Body) == "exact" {
			n = 2
		}
		for range n {
			if err := w.WriteChunk(reqresp.StatusOK, nil, []byte("ok")); err != nil {
				return err
			}
		}
		return nil
	})

	pClient, pServer := connectRPCNodes(t, ctx, client, server)
	var wg sync.WaitGroup
	wg.Go(func() { _ = server.rpc.ServePeer(ctx, pServer) })
	defer func() { cancel(); wg.Wait() }()

	// Oversized request rejected before sending.
	if _, err := client.rpc.Call(ctx, pClient, 1, 1, make([]byte, 65)); !errors.Is(err, reqresp.ErrRequestTooLarge) {
		t.Fatalf("oversized req err = %v, want ErrRequestTooLarge", err)
	}

	// Exact MaxResponseChunks response finishes cleanly with io.EOF.
	exactResp, err := client.rpc.Call(ctx, pClient, 1, 1, []byte("exact"))
	if err != nil {
		t.Fatalf("Call exact: %v", err)
	}
	defer exactResp.Close()
	for i := range 2 {
		if _, err := exactResp.Next(); err != nil {
			t.Fatalf("exact chunk %d err = %v", i, err)
		}
	}
	if _, err := exactResp.Next(); !errors.Is(err, io.EOF) {
		t.Fatalf("exact final Next err = %v, want io.EOF", err)
	}

	// Response exceeding MaxResponseChunks fails cleanly on chunk 3.
	resp, err := client.rpc.Call(ctx, pClient, 1, 1, []byte("hi"))
	if err != nil {
		t.Fatalf("Call: %v", err)
	}
	defer resp.Close()
	for i := range 2 {
		if _, err := resp.Next(); err != nil {
			t.Fatalf("chunk %d err = %v", i, err)
		}
	}
	if _, err := resp.Next(); !errors.Is(err, reqresp.ErrTooManyChunks) {
		t.Fatalf("3rd chunk err = %v, want ErrTooManyChunks", err)
	}
}

func TestReqRespSpanBudgetAndDirectionProfileRejection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Verify ProfileDirection rejects bidi RPC cleanly with transport.ErrBidiDisabled.
	dirCfg := transport.Interop().WithProfiles(transport.ProfileDirection)
	dirA := newRPCNode(t, dirCfg, reqresp.Limits{})
	dirB := newRPCNode(t, dirCfg, reqresp.Limits{})
	pA, _ := connectRPCNodes(t, ctx, dirA, dirB)
	if _, err := dirA.rpc.Call(ctx, pA, 1, 1, []byte("ping")); !errors.Is(err, transport.ErrBidiDisabled) {
		t.Fatalf("ProfileDirection Call err = %v, want ErrBidiDisabled", err)
	}

	// Verify Span Budget preemption & cancellation on Call.
	client := newRPCNode(t, transport.Interop(), reqresp.Limits{})
	server := newRPCNode(t, transport.Interop(), reqresp.Limits{})
	server.rpc.Handle(1, 1, func(ctx context.Context, req reqresp.Request, w reqresp.ResponseWriter) error {
		return w.WriteChunk(reqresp.StatusOK, nil, []byte("pong"))
	})
	pClient, pServer := connectRPCNodes(t, ctx, client, server)
	var wg sync.WaitGroup
	wg.Go(func() { _ = server.rpc.ServePeer(ctx, pServer) })
	defer func() { cancel(); wg.Wait() }()

	budget := schedule.NewBudget(800_000, 1024)
	if !budget.TryReserve(0, 1024) {
		t.Fatal("drain burst failed")
	}
	span := schedule.New(ctx, schedule.Options{
		Slot:   9,
		Class:  schedule.ClassDAS,
		Budget: budget,
	})
	span.Cancel()
	if _, err := client.rpc.Call(span.Context(), pClient, 1, 1, []byte("ping")); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled span Call err = %v, want context.Canceled", err)
	}
}

func TestReqRespChunkAndContextBounds(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	limits := reqresp.Limits{MaxResponseChunkBytes: 8}
	client := newRPCNode(t, transport.Interop(), limits)
	server := newRPCNode(t, transport.Interop(), limits)

	const method reqresp.MethodID = 7
	type bounds struct{ chunkErr, ctxErr error }
	observed := make(chan bounds, 1)

	server.rpc.Handle(method, 1, func(ctx context.Context, req reqresp.Request, w reqresp.ResponseWriter) error {
		var b bounds
		// Both calls are rejected before allocating or writing frame bytes.
		b.chunkErr = w.WriteChunk(reqresp.StatusOK, nil, make([]byte, 9))
		b.ctxErr = w.WriteChunk(reqresp.StatusOK, make([]byte, 257), []byte("ok"))
		observed <- b
		return w.WriteChunk(reqresp.StatusOK, nil, []byte("ok"))
	})

	pClient, pServer := connectRPCNodes(t, ctx, client, server)
	var wg sync.WaitGroup
	wg.Go(func() { _ = server.rpc.ServePeer(ctx, pServer) })
	defer func() { cancel(); wg.Wait() }()

	resp, err := client.rpc.Call(ctx, pClient, method, 1, nil)
	if err != nil {
		t.Fatalf("Call: %v", err)
	}
	defer resp.Close()
	c, err := resp.Next()
	if err != nil || c.Status != reqresp.StatusOK || string(c.Payload) != "ok" {
		t.Fatalf("chunk = (%+v, %v)", c, err)
	}
	if _, err := resp.Next(); !errors.Is(err, io.EOF) {
		t.Fatalf("final Next = %v, want io.EOF", err)
	}

	b := <-observed
	if !errors.Is(b.chunkErr, reqresp.ErrChunkTooLarge) {
		t.Fatalf("oversized payload err = %v, want ErrChunkTooLarge", b.chunkErr)
	}
	if !errors.Is(b.ctxErr, reqresp.ErrContextTooLarge) {
		t.Fatalf("oversized context err = %v, want ErrContextTooLarge", b.ctxErr)
	}
}

func TestReqRespMaxConcurrentPerPeer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	const maxConcurrent = 2
	limits := reqresp.Limits{MaxConcurrentPerPeer: maxConcurrent}
	client := newRPCNode(t, transport.Interop(), limits)
	server := newRPCNode(t, transport.Interop(), limits)

	var active, peak atomic.Int32
	started := make(chan struct{}, 8)
	release := make(chan struct{})

	server.rpc.Handle(1, 1, func(ctx context.Context, req reqresp.Request, w reqresp.ResponseWriter) error {
		n := active.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		started <- struct{}{}
		<-release
		defer active.Add(-1)
		return w.WriteChunk(reqresp.StatusOK, nil, []byte("ok"))
	})

	pClient, pServer := connectRPCNodes(t, ctx, client, server)
	var wg sync.WaitGroup
	wg.Go(func() { _ = server.rpc.ServePeer(ctx, pServer) })
	defer func() { cancel(); wg.Wait() }()

	const calls = 3
	type result struct {
		resp *reqresp.Response
		err  error
	}
	results := make(chan result, calls)
	var callers sync.WaitGroup
	for range calls {
		callers.Go(func() {
			resp, err := client.rpc.Call(ctx, pClient, 1, 1, []byte("ping"))
			results <- result{resp: resp, err: err}
		})
	}
	callers.Wait()

	for range maxConcurrent {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("timed out waiting for handlers to start")
		}
	}
	if got := active.Load(); got != maxConcurrent {
		t.Fatalf("active handlers = %d, want %d", got, maxConcurrent)
	}
	select {
	case <-started:
		t.Fatal("handler started beyond MaxConcurrentPerPeer before a slot was freed")
	default:
	}

	resps := make([]*reqresp.Response, 0, calls)
	for range calls {
		r := <-results
		if r.err != nil {
			t.Fatalf("Call: %v", r.err)
		}
		resps = append(resps, r.resp)
	}
	close(release)
	for i, resp := range resps {
		chunk, err := resp.Next()
		if err != nil || string(chunk.Payload) != "ok" {
			t.Fatalf("call %d chunk = (%+v, %v)", i, chunk, err)
		}
		if _, err := resp.Next(); !errors.Is(err, io.EOF) {
			t.Fatalf("call %d final Next = %v, want io.EOF", i, err)
		}
		_ = resp.Close()
	}
	if got := peak.Load(); got > maxConcurrent {
		t.Fatalf("peak concurrent handlers = %d, want <= %d", got, maxConcurrent)
	}
}

func TestReqRespServePeerWaitsForActiveHandlers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client := newRPCNode(t, transport.Interop(), reqresp.Limits{})
	server := newRPCNode(t, transport.Interop(), reqresp.Limits{})

	started := make(chan struct{})
	exited := make(chan struct{})
	server.rpc.Handle(3, 1, func(ctx context.Context, req reqresp.Request, w reqresp.ResponseWriter) error {
		close(started)
		<-ctx.Done()
		close(exited)
		return nil
	})

	pClient, pServer := connectRPCNodes(t, ctx, client, server)
	serveCtx, stopServe := context.WithCancel(ctx)
	var wg sync.WaitGroup
	serveDone := make(chan struct{})
	wg.Go(func() {
		defer close(serveDone)
		_ = server.rpc.ServePeer(serveCtx, pServer)
	})
	defer func() { cancel(); stopServe(); wg.Wait() }()

	resp, err := client.rpc.Call(ctx, pClient, 3, 1, nil)
	if err != nil {
		t.Fatalf("Call: %v", err)
	}
	defer resp.Close()
	<-started
	stopServe()
	select {
	case <-serveDone:
	case <-ctx.Done():
		t.Fatal("ServePeer returned before an active handler exited")
	}
	select {
	case <-exited:
	default:
		t.Fatal("ServePeer returned while a handler was still running")
	}
}

func TestReqRespServeCleanShutdown(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client := newRPCNode(t, transport.Interop(), reqresp.Limits{})
	server := newRPCNode(t, transport.Interop(), reqresp.Limits{})

	var active atomic.Int32
	handlerDone := make(chan struct{}, 1)
	server.rpc.Handle(5, 1, func(ctx context.Context, req reqresp.Request, w reqresp.ResponseWriter) error {
		active.Add(1)
		defer func() {
			active.Add(-1)
			handlerDone <- struct{}{}
		}()
		return w.WriteChunk(reqresp.StatusOK, nil, []byte("served"))
	})

	serveCtx, stopServe := context.WithCancel(ctx)
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.rpc.Serve(serveCtx) }()
	go func() { _ = ethp2p.Serve(ctx, server.stack, ethp2p.ServeOptions{MaxPeers: 8}) }()

	addr := server.ep.Addr().(*net.UDPAddr).AddrPort()
	if _, err := client.stack.Dial(ctx, addr, server.ep.PeerID()); err != nil {
		t.Fatalf("Dial: %v", err)
	}
	pClient, err := client.reg.AcceptPeer(ctx)
	if err != nil {
		t.Fatalf("client AcceptPeer: %v", err)
	}

	resp, err := client.rpc.Call(ctx, pClient, 5, 1, nil)
	if err != nil {
		t.Fatalf("Call: %v", err)
	}
	chunk, err := resp.Next()
	if err != nil || string(chunk.Payload) != "served" {
		t.Fatalf("chunk = (%+v, %v)", chunk, err)
	}
	_ = resp.Close()
	<-handlerDone
	if got := active.Load(); got != 0 {
		t.Fatalf("active handlers after response = %d, want 0", got)
	}

	stopServe()
	select {
	case err := <-serveDone:
		if err != nil {
			t.Fatalf("Serve = %v, want nil after cancel", err)
		}
	case <-ctx.Done():
		t.Fatal("Serve did not return after cancel")
	}
}

func TestReqRespLiveUrgencyUpdates(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client := newRPCNode(t, transport.Interop(), reqresp.Limits{})
	server := newRPCNode(t, transport.Interop(), reqresp.Limits{})
	server.rpc.Handle(9, 1, func(ctx context.Context, req reqresp.Request, w reqresp.ResponseWriter) error {
		return w.WriteChunk(reqresp.StatusOK, nil, []byte("urgent"))
	})

	pClient, pServer := connectRPCNodes(t, ctx, client, server)
	var wg sync.WaitGroup
	wg.Go(func() { _ = server.rpc.ServePeer(ctx, pServer) })
	defer func() { cancel(); wg.Wait() }()

	span := schedule.New(ctx, schedule.Options{Slot: 3, Class: schedule.ClassDAS})
	defer span.Cancel()
	resp, err := client.rpc.Call(span.Context(), pClient, 9, 1, nil)
	if err != nil {
		t.Fatalf("Call: %v", err)
	}

	stop := make(chan struct{})
	var updates sync.WaitGroup
	updates.Go(func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			span.SetUrgency(uint8(i % (int(schedule.MaxUrgency) + 1)))
		}
	})
	chunk, err := resp.Next()
	if err != nil || string(chunk.Payload) != "urgent" {
		t.Fatalf("chunk = (%+v, %v)", chunk, err)
	}
	if _, err := resp.Next(); !errors.Is(err, io.EOF) {
		t.Fatalf("final Next = %v, want io.EOF", err)
	}
	_ = resp.Close()
	close(stop)
	updates.Wait()
	// Observer must be unregistered by Close: no callback may touch the stream.
	span.SetUrgency(0)
}

func TestReqRespClientRejectsOversizedWireChunk(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	limits := reqresp.Limits{MaxResponseChunkBytes: 8}
	client := newRPCNode(t, transport.Interop(), limits)
	server := newRPCNode(t, transport.Interop(), limits)
	pClient, pServer := connectRPCNodes(t, ctx, client, server)

	// exchange speaks the raw wire grammar on the server side so the client
	// decoder sees hostile lengths that WriteChunk would never emit.
	exchange := func(frame []byte) error {
		resp, err := client.rpc.Call(ctx, pClient, 1, 1, nil)
		if err != nil {
			t.Fatalf("Call: %v", err)
		}
		defer resp.Close()
		s, err := pServer.AcceptStream(ctx)
		if err != nil {
			t.Fatalf("AcceptStream: %v", err)
		}
		defer s.Close()
		if _, err := io.ReadAll(s); err != nil {
			t.Fatalf("read request: %v", err)
		}
		if _, err := s.Write(frame); err != nil {
			t.Fatalf("write frame: %v", err)
		}
		_, err = resp.Next()
		return err
	}

	// status 0, zero context bytes, uvarint(1024) payload length: the client
	// must reject on the length before allocating or waiting for the body.
	if err := exchange([]byte{byte(reqresp.StatusOK), 0, 0x80, 0x08}); !errors.Is(err, reqresp.ErrChunkTooLarge) {
		t.Fatalf("oversized payload Next = %v, want ErrChunkTooLarge", err)
	}
	// status 0, uvarint(257) context length.
	if err := exchange([]byte{byte(reqresp.StatusOK), 0x81, 0x02}); !errors.Is(err, reqresp.ErrContextTooLarge) {
		t.Fatalf("oversized context Next = %v, want ErrContextTooLarge", err)
	}
}

// TestReqRespTruncatedChunkIsNotEOFAndIsTerminal verifies Astra #05: an EOF
// mid-frame after the status byte is translated to ErrMalformedFrame wrapping
// io.ErrUnexpectedEOF (never io.EOF) and makes the Response iterator terminal.
func TestReqRespTruncatedChunkIsNotEOFAndIsTerminal(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	client := newRPCNode(t, transport.Interop(), reqresp.Limits{})
	server := newRPCNode(t, transport.Interop(), reqresp.Limits{})
	pClient, pServer := connectRPCNodes(t, ctx, client, server)

	cases := []struct {
		name  string
		frame []byte
		skip  int // valid chunks preceding the truncated one
	}{
		{"status only", []byte{byte(reqresp.StatusOK)}, 0},
		{"truncated context", []byte{byte(reqresp.StatusOK), 4, 'a', 'b'}, 0},
		{"missing payload length", []byte{byte(reqresp.StatusOK), 0}, 0},
		{"truncated payload", []byte{byte(reqresp.StatusOK), 0, 8, 'a', 'b', 'c'}, 0},
		{"valid chunk then status only", []byte{byte(reqresp.StatusOK), 0, 2, 'o', 'k', byte(reqresp.StatusOK)}, 1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := client.rpc.Call(ctx, pClient, 1, 1, nil)
			if err != nil {
				t.Fatalf("Call: %v", err)
			}
			defer resp.Close()

			s, err := pServer.AcceptStream(ctx)
			if err != nil {
				t.Fatalf("AcceptStream: %v", err)
			}
			if _, err := io.ReadAll(s); err != nil {
				t.Fatalf("read request: %v", err)
			}
			if _, err := s.Write(tc.frame); err != nil {
				t.Fatalf("write truncated frame: %v", err)
			}
			if err := s.Close(); err != nil {
				t.Fatalf("close stream: %v", err)
			}

			for i := range tc.skip {
				if _, err := resp.Next(); err != nil {
					t.Fatalf("expected valid chunk %d, got %v", i, err)
				}
			}
			_, err = resp.Next()
			if err == nil {
				t.Fatal("truncated chunk succeeded, want error")
			}
			if errors.Is(err, io.EOF) {
				t.Fatalf("truncated chunk matched io.EOF: %v", err)
			}
			if !errors.Is(err, reqresp.ErrMalformedFrame) || !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("truncated chunk err = %v, want ErrMalformedFrame wrapping io.ErrUnexpectedEOF", err)
			}
			// Framing failure must be terminal for subsequent Next() calls.
			_, err2 := resp.Next()
			if errors.Is(err2, io.EOF) || !errors.Is(err2, reqresp.ErrMalformedFrame) {
				t.Fatalf("second Next() after malformed chunk = %v, want terminal ErrMalformedFrame", err2)
			}
		})
	}
}

// TestReqRespHandlerFailureAfterChunkResetsStream verifies Astra #06: if a
// handler returns a non-nil error (or hits server chunk cap) after writing one
// or more chunks, the server resets the stream instead of sending a clean FIN.
func TestReqRespHandlerFailureAfterChunkResetsStream(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	client := newRPCNode(t, transport.Interop(), reqresp.Limits{MaxResponseChunks: 8})
	server := newRPCNode(t, transport.Interop(), reqresp.Limits{MaxResponseChunks: 1})

	server.rpc.Handle(1, 1, func(ctx context.Context, req reqresp.Request, w reqresp.ResponseWriter) error {
		if err := w.WriteChunk(reqresp.StatusOK, nil, []byte("chunk-1")); err != nil {
			return err
		}
		return errors.New("storage failure after chunk 1")
	})
	server.rpc.Handle(2, 1, func(ctx context.Context, req reqresp.Request, w reqresp.ResponseWriter) error {
		if err := w.WriteChunk(reqresp.StatusOK, nil, []byte("chunk-1")); err != nil {
			return err
		}
		// Exceeds server MaxResponseChunks=1; returns ErrTooManyChunks.
		return w.WriteChunk(reqresp.StatusOK, nil, []byte("chunk-2"))
	})

	pClient, pServer := connectRPCNodes(t, ctx, client, server)
	var wg sync.WaitGroup
	wg.Go(func() { _ = server.rpc.ServePeer(ctx, pServer) })
	defer func() { cancel(); wg.Wait() }()

	for _, tc := range []struct {
		name   string
		method reqresp.MethodID
	}{
		{"handler error after chunk 1", 1},
		{"server chunk cap after chunk 1", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := client.rpc.Call(ctx, pClient, tc.method, 1, nil)
			if err != nil {
				t.Fatalf("Call: %v", err)
			}
			defer resp.Close()
			for {
				_, err = resp.Next()
				if err != nil {
					break
				}
			}
			if errors.Is(err, io.EOF) {
				t.Fatalf("failed handler turned into clean io.EOF")
			}
		})
	}
}

// TestReqRespCancellationInterruptsStreamAndServerHandler verifies Astra #07:
// cancelling a call context interrupts blocked Response.Next immediately and
// cancels the server handler's per-request context without tearing down ServePeer.
func TestReqRespCancellationInterruptsStreamAndServerHandler(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	client := newRPCNode(t, transport.Interop(), reqresp.Limits{
		TTFBTimeout:     30 * time.Second,
		ResponseTimeout: 30 * time.Second,
	})
	server := newRPCNode(t, transport.Interop(), reqresp.Limits{})

	started := make(chan struct{})
	handlerErr := make(chan error, 1)
	server.rpc.Handle(1, 1, func(reqCtx context.Context, req reqresp.Request, w reqresp.ResponseWriter) error {
		close(started)
		<-reqCtx.Done()
		handlerErr <- reqCtx.Err()
		return reqCtx.Err()
	})
	server.rpc.Handle(2, 1, func(reqCtx context.Context, req reqresp.Request, w reqresp.ResponseWriter) error {
		return w.WriteChunk(reqresp.StatusOK, nil, []byte("still-alive"))
	})

	pClient, pServer := connectRPCNodes(t, ctx, client, server)
	var wg sync.WaitGroup
	wg.Go(func() { _ = server.rpc.ServePeer(ctx, pServer) })
	defer func() { cancel(); wg.Wait() }()

	callCtx, cancelCall := context.WithCancel(ctx)
	resp, err := client.rpc.Call(callCtx, pClient, 1, 1, []byte("wait"))
	if err != nil {
		t.Fatalf("Call: %v", err)
	}
	defer resp.Close()

	nextErr := make(chan error, 1)
	go func() {
		_, err := resp.Next()
		nextErr <- err
	}()

	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("handler did not start")
	}

	cancelCall()

	select {
	case err := <-nextErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled Next() = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancelled call did not interrupt blocked Response.Next()")
	}

	select {
	case err := <-handlerErr:
		if err == nil {
			t.Fatal("server handler context was not cancelled on stream loss")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server per-request context did not observe stream cancellation")
	}

	// ServePeer must still be alive for subsequent calls on the same peer.
	resp2, err := client.rpc.Call(ctx, pClient, 2, 1, nil)
	if err != nil {
		t.Fatalf("follow-up Call: %v", err)
	}
	defer resp2.Close()
	c, err := resp2.Next()
	if err != nil || string(c.Payload) != "still-alive" {
		t.Fatalf("follow-up chunk = (%+v, %v)", c, err)
	}
}

// TestReqRespUnknownMethodBeforeBodyAndTimeoutPreserved verifies Astra #24:
// unknown (method, version) is rejected before reading/allocating the request
// body, and deadline timeouts are preserved distinctly from ErrMalformedFrame.
func TestReqRespUnknownMethodBeforeBodyAndTimeoutPreserved(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	client := newRPCNode(t, transport.Interop(), reqresp.Limits{TTFBTimeout: 100 * time.Millisecond})
	server := newRPCNode(t, transport.Interop(), reqresp.Limits{
		MaxRequestBytes: 1 << 20,
		TTFBTimeout:     100 * time.Millisecond,
	})
	server.rpc.Handle(1, 1, func(ctx context.Context, req reqresp.Request, w reqresp.ResponseWriter) error {
		return w.WriteChunk(reqresp.StatusOK, nil, []byte("ok"))
	})

	pClient, pServer := connectRPCNodes(t, ctx, client, server)
	var wg sync.WaitGroup
	wg.Go(func() { _ = server.rpc.ServePeer(ctx, pServer) })
	defer func() { cancel(); wg.Wait() }()

	// 1. Unknown method header with 1 MiB declared bodyLen and NO body bytes:
	// server must immediately reset with wire.UnsupportedProtocol without
	// waiting for the body or timing out.
	s1, err := pClient.OpenStream(ctx)
	if err != nil {
		t.Fatalf("OpenStream 1: %v", err)
	}
	hdr := binary.AppendUvarint(nil, 99) // unknown method
	hdr = binary.AppendUvarint(hdr, 1)   // version
	hdr = binary.AppendUvarint(hdr, 1<<20)
	if _, err := s1.Write(hdr); err != nil {
		t.Fatalf("write unknown header: %v", err)
	}
	_ = s1.SetReadDeadline(time.Now().Add(2 * time.Second))
	var buf [1]byte
	_, err = s1.Read(buf[:])
	if se, ok := errors.AsType[*quic.StreamError](err); !ok || !se.Remote || wire.ParseCode(uint64(se.ErrorCode)) != wire.UnsupportedProtocol {
		t.Fatalf("unknown method without body err = %v, want remote wire.UnsupportedProtocol", err)
	}
	s1.CancelWrite(0)

	// 2. Registered method that stalls mid-request must reset with wire.Timeout,
	// not wire.Refused.
	s2, err := pClient.OpenStream(ctx)
	if err != nil {
		t.Fatalf("OpenStream 2: %v", err)
	}
	partial := binary.AppendUvarint(nil, 1) // registered method
	partial = binary.AppendUvarint(partial, 1)
	partial = binary.AppendUvarint(partial, 16) // declare 16 bytes, send none
	if _, err := s2.Write(partial); err != nil {
		t.Fatalf("write partial request: %v", err)
	}
	_ = s2.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, err = s2.Read(buf[:])
	if se, ok := errors.AsType[*quic.StreamError](err); !ok || !se.Remote || wire.ParseCode(uint64(se.ErrorCode)) != wire.Timeout {
		t.Fatalf("stalled request err = %v, want remote wire.Timeout", err)
	}
	s2.CancelWrite(0)

	// 3. Client-side mid-frame timeout must not be mislabeled as ErrMalformedFrame.
	rawServer := newRPCNode(t, transport.Interop(), reqresp.Limits{})
	rawClient := newRPCNode(t, transport.Interop(), reqresp.Limits{TTFBTimeout: 60 * time.Millisecond})
	pRawC, pRawS := connectRPCNodes(t, ctx, rawClient, rawServer)

	resp, err := rawClient.rpc.Call(ctx, pRawC, 1, 1, nil)
	if err != nil {
		t.Fatalf("raw Call: %v", err)
	}
	defer resp.Close()

	inStream, err := pRawS.AcceptStream(ctx)
	if err != nil {
		t.Fatalf("raw AcceptStream: %v", err)
	}
	defer inStream.CancelWrite(0)
	if _, err := io.ReadAll(inStream); err != nil {
		t.Fatalf("raw read request: %v", err)
	}
	// Write status byte only, then stall without closing.
	if _, err := inStream.Write([]byte{byte(reqresp.StatusOK)}); err != nil {
		t.Fatalf("write status byte: %v", err)
	}
	_, err = resp.Next()
	if err == nil {
		t.Fatal("stalled mid-frame read succeeded, want timeout")
	}
	if errors.Is(err, reqresp.ErrMalformedFrame) {
		t.Fatalf("mid-frame timeout mislabeled as ErrMalformedFrame: %v", err)
	}
	if ne, ok := errors.AsType[net.Error](err); !ok || !ne.Timeout() {
		t.Fatalf("mid-frame timeout err = %v, want net.Error timeout", err)
	}
}

// TestReqRespTrailingGarbageAndStreamCreditRelease verifies Astra #04: single-frame
// requests with trailing bytes are rejected, and 300+ completed/errored exchanges
// on one shared connection never exhaust QUIC stream credit.
func TestReqRespTrailingGarbageAndStreamCreditRelease(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	client := newRPCNode(t, transport.Interop(), reqresp.Limits{})
	server := newRPCNode(t, transport.Interop(), reqresp.Limits{})

	var handled atomic.Int32
	server.rpc.Handle(1, 1, func(ctx context.Context, req reqresp.Request, w reqresp.ResponseWriter) error {
		handled.Add(1)
		if string(req.Body) == "fail" {
			return errors.New("boom")
		}
		return w.WriteChunk(reqresp.StatusOK, nil, req.Body)
	})

	pClient, pServer := connectRPCNodes(t, ctx, client, server)
	var wg sync.WaitGroup
	wg.Go(func() { _ = server.rpc.ServePeer(ctx, pServer) })
	defer func() { cancel(); wg.Wait() }()

	// Trailing garbage after declared body must be rejected before handler runs.
	s, err := pClient.OpenStream(ctx)
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	frame := binary.AppendUvarint(nil, 1)
	frame = binary.AppendUvarint(frame, 1)
	frame = binary.AppendUvarint(frame, 2)
	frame = append(frame, 'h', 'i', 'X') // 1 trailing garbage byte
	if _, err := s.Write(frame); err != nil {
		t.Fatalf("write trailing frame: %v", err)
	}
	_ = s.Close()
	_ = s.SetReadDeadline(time.Now().Add(2 * time.Second))
	var b [1]byte
	_, err = s.Read(b[:])
	if se, ok := errors.AsType[*quic.StreamError](err); !ok || !se.Remote || wire.ParseCode(uint64(se.ErrorCode)) != wire.Refused {
		t.Fatalf("trailing garbage err = %v, want remote wire.Refused", err)
	}
	if handled.Load() != 0 {
		t.Fatalf("handler ran %d times on request with trailing garbage", handled.Load())
	}

	// Exceed default QUIC stream window (>256) with mixed success & error calls
	// on one shared connection to prove neither half leaks stream credit.
	for i := range 300 {
		switch i % 3 {
		case 0:
			resp, err := client.rpc.Call(ctx, pClient, 1, 1, []byte("ok"))
			if err != nil {
				t.Fatalf("call %d: %v", i, err)
			}
			c, err := resp.Next()
			if err != nil || string(c.Payload) != "ok" {
				t.Fatalf("call %d chunk = (%+v, %v)", i, c, err)
			}
			if _, err := resp.Next(); !errors.Is(err, io.EOF) {
				t.Fatalf("call %d EOF = %v", i, err)
			}
			_ = resp.Close()
		case 1:
			resp, err := client.rpc.Call(ctx, pClient, 99, 1, []byte("no"))
			if err == nil {
				_, err = resp.Next()
				_ = resp.Close()
			}
			if !errors.Is(err, reqresp.ErrUnknownMethod) {
				t.Fatalf("call %d unknown err = %v", i, err)
			}
		case 2:
			resp, err := client.rpc.Call(ctx, pClient, 1, 1, []byte("fail"))
			if err == nil {
				_, err = resp.Next()
				_ = resp.Close()
			}
			if err == nil || errors.Is(err, io.EOF) {
				t.Fatalf("call %d handler error = %v", i, err)
			}
		}
	}
}

// TestReqRespConcurrentUrgencyUpdates verifies Astra #18 under -race with
// multiple concurrent urgency flippers sharing a Span.
func TestReqRespConcurrentUrgencyUpdates(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	client := newRPCNode(t, transport.Interop(), reqresp.Limits{})
	server := newRPCNode(t, transport.Interop(), reqresp.Limits{})
	server.rpc.Handle(1, 1, func(ctx context.Context, req reqresp.Request, w reqresp.ResponseWriter) error {
		return w.WriteChunk(reqresp.StatusOK, nil, []byte("ok"))
	})

	pClient, pServer := connectRPCNodes(t, ctx, client, server)
	var wg sync.WaitGroup
	wg.Go(func() { _ = server.rpc.ServePeer(ctx, pServer) })
	defer func() { cancel(); wg.Wait() }()

	span := schedule.New(ctx, schedule.Options{Slot: 1, Class: schedule.ClassDAS})
	defer span.Cancel()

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
	for range 16 {
		resp, err := client.rpc.Call(span.Context(), pClient, 1, 1, nil)
		if err != nil {
			t.Fatalf("Call: %v", err)
		}
		if _, err := resp.Next(); err != nil {
			t.Fatalf("Next: %v", err)
		}
		if _, err := resp.Next(); !errors.Is(err, io.EOF) {
			t.Fatalf("EOF: %v", err)
		}
		_ = resp.Close()
	}
	close(stop)
	flippers.Wait()
}
