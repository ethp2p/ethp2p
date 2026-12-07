package broadcast_test

import (
	"bytes"
	"context"
	"io"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/broadcast"
)

type packetWriteGate struct {
	net.PacketConn
	armed   atomic.Bool
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (g *packetWriteGate) WriteTo(p []byte, addr net.Addr) (int, error) {
	if g.armed.Load() {
		g.once.Do(func() { close(g.entered) })
		<-g.release
	}
	return g.PacketConn.WriteTo(p, addr)
}

func TestEngineCloseWhileSharedDatagramQueueIsCongested(t *testing.T) {
	runtime.GC()
	base := runtime.NumGoroutine()
	t.Run("shared connection", testEngineCloseWhileSharedDatagramQueueIsCongested)
	waitUntil(t, testCtx(t), "goroutines to exit after the connection closes", func() bool {
		return runtime.NumGoroutine() <= base
	})
}

func testEngineCloseWhileSharedDatagramQueueIsCongested(t *testing.T) {
	ctx := testCtx(t)
	var sideA, sideB *ethp2p.Registration
	registerSide := func(dst **ethp2p.Registration) func(*ethp2p.Stack) {
		return func(stack *ethp2p.Stack) {
			reg, err := stack.Register(11)
			if err != nil {
				t.Fatal(err)
			}
			*dst = reg
		}
	}
	gate := &packetWriteGate{entered: make(chan struct{}), release: make(chan struct{})}
	unblock := sync.OnceFunc(func() { close(gate.release) })
	receiverNode := newTestNodeWithRoute(t, broadcast.Limits{}, func(conn net.PacketConn) net.PacketConn {
		gate.PacketConn = conn
		return gate
	}, registerSide(&sideA))
	defer unblock()
	originNode := newTestNodeWithRoute(t, broadcast.Limits{}, nil, registerSide(&sideB))
	scheme := singleShardScheme(t)
	receiver, err := receiverNode.eng.Join("congested", broadcast.TopicConfig{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	origin, err := originNode.eng.Join("congested", broadcast.TopicConfig{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	connectNodes(t, ctx, originNode, receiverNode)
	waitPeers(t, ctx, origin, 1)
	waitPeers(t, ctx, receiver, 1)
	a, err := sideA.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	b, err := sideB.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// The transport exposes neither the queue depth nor notification that an
	// enqueue blocked. Inspect goroutine stacks to observe the physical sender
	// entering quic-go's bounded datagram queue.
	blockedEnqueue := func(owner []byte) bool {
		stacks := make([]byte, 256<<10)
		stacks = stacks[:runtime.Stack(stacks, true)]
		for stack := range bytes.SplitSeq(stacks, []byte("\n\n")) {
			header, _, _ := bytes.Cut(stack, []byte("\n"))
			if bytes.Contains(header, []byte("[select")) &&
				bytes.Contains(stack, []byte("github.com/quic-go/quic-go.(*datagramQueue).Add")) &&
				bytes.Contains(stack, owner) {
				return true
			}
		}
		return false
	}

	// Arm the packet gate and saturate the lazy async drop-on-full datagram
	// queue (128-entry ring -> 32-entry QUIC datagramQueue). SendDatagram must
	// return nil immediately without blocking while the physical sender blocks
	// inside quic-go.(*datagramQueue).Add.
	gate.armed.Store(true)
	dgram := make([]byte, a.MaxDatagramSize())
	for range 192 {
		if err := a.SendDatagram(dgram); err != nil {
			t.Fatalf("SendDatagram on congested queue: %v", err)
		}
	}
	select {
	case <-gate.entered:
	case <-ctx.Done():
		t.Fatal("packet write gate was never entered")
	}
	waitUntil(t, ctx, "physical sender to block on the full QUIC datagram queue", func() bool {
		return blockedEnqueue([]byte("(*peerConn).writeDatagrams"))
	})

	id, data := makePayload(59, 64)
	if err := origin.Publish(ctx, broadcast.Object{ID: id, Data: data}, broadcast.PublishOptions{}); err != nil {
		t.Fatal(err)
	}
	delivery, err := receiver.Receive(ctx)
	if err != nil || !bytes.Equal(delivery.Data, data) {
		t.Fatalf("the receiver did not generate feedback: %v", err)
	}
	if !blockedEnqueue([]byte("(*peerConn).writeDatagrams")) {
		t.Fatal("physical sender unexpectedly unblocked before engine close")
	}

	closed := make(chan error, 1)
	go func() { closed <- receiverNode.eng.Close() }()
	closeCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-closeCtx.Done():
		t.Fatal("closing the broadcast engine depended on datagram send progress")
	}
	if blockedEnqueue([]byte("github.com/ethp2p/ethp2p/broadcast.")) {
		t.Fatal("broadcast enqueue remained blocked after engine close")
	}

	unblock()
	waitUntil(t, ctx, "shared physical datagram sender to drain", func() bool {
		return !blockedEnqueue([]byte("(*peerConn).writeDatagrams"))
	})
	stream, err := a.OpenStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Write([]byte("other route")); err != nil {
		t.Fatal(err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	in, err := b.AcceptStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	deadline, _ := ctx.Deadline()
	if err := in.SetReadDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(in)
	if err != nil || string(got) != "other route" {
		t.Fatalf("other route did not survive engine close: %q, %v", got, err)
	}
}
