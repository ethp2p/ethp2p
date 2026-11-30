package ethp2p

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p/control"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/transport/transporttest"
	"github.com/ethp2p/ethp2p/wire"
)

func TestDialerCoalescesConcurrentDials(t *testing.T) {
	a, b := transporttest.NewEndpoint(t), transporttest.NewEndpoint(t)
	left := newTestStack(t, a)
	lReg := registerTestProtocol(t, left, 1)
	startTestStack(t, left)
	dialer := NewDialer(left)

	// Gate b's server accept / HELLO so both Dialer.Dial callers overlap on the same call.
	var accepted atomic.Int32
	helloGate := make(chan struct{})
	bCtx, cancelB := context.WithCancel(t.Context())
	defer cancelB()
	bDone := make(chan struct{})
	go func() {
		defer close(bDone)
		for {
			conn, err := b.Eth.Accept(bCtx)
			if err != nil {
				return
			}
			accepted.Add(1)
			go func() {
				<-helloGate
				ctl, err := control.New([]wire.Protocol{1}, nil, defaultTimeout)
				if err != nil {
					return
				}
				sess, _, err := ctl.Handshake(bCtx, conn)
				if err != nil {
					return
				}
				<-bCtx.Done()
				sess.Close(wire.Closing, false)
			}()
		}
	}()
	t.Cleanup(func() {
		cancelB()
		<-bDone
	})

	err1 := make(chan error, 1)
	err2 := make(chan error, 1)
	go func() { err1 <- dialer.Dial(t.Context(), b.Record(t, 1)) }()
	waitFor(t, func() bool { return accepted.Load() == 1 })
	go func() { err2 <- dialer.Dial(t.Context(), b.Record(t, 4)) }()

	// Wait until the second caller is joined onto calls[b.PeerID].
	waitFor(t, func() bool {
		dialer.mu.Lock()
		defer dialer.mu.Unlock()
		c := dialer.calls[b.Endpoint.PeerID()]
		return c != nil && c.waiters == 2
	})

	close(helloGate)
	if e := <-err1; e != nil {
		t.Fatalf("caller 1 Dial = %v", e)
	}
	if e := <-err2; e != nil {
		t.Fatalf("caller 2 Dial = %v", e)
	}
	if got := accepted.Load(); got != 1 {
		t.Fatalf("accepted QUIC connections = %d, want 1", got)
	}
	lp := awaitPeer(t, lReg)
	if lp.Record().Seq() != 4 {
		t.Fatalf("joined caller's higher ENR seq lost: got %d, want 4", lp.Record().Seq())
	}
}

func TestDialerFirstCallerCancelKeepsDialAlive(t *testing.T) {
	a, b := transporttest.NewEndpoint(t), transporttest.NewEndpoint(t)
	left := newTestStack(t, a)
	registerTestProtocol(t, left, 1)
	startTestStack(t, left)
	dialer := NewDialer(left)

	var accepted atomic.Int32
	helloGate := make(chan struct{})
	bCtx, cancelB := context.WithCancel(t.Context())
	defer cancelB()
	bDone := make(chan struct{})
	go func() {
		defer close(bDone)
		conn, err := b.Eth.Accept(bCtx)
		if err != nil {
			return
		}
		accepted.Add(1)
		<-helloGate
		ctl, err := control.New([]wire.Protocol{1}, nil, defaultTimeout)
		if err != nil {
			return
		}
		sess, _, err := ctl.Handshake(bCtx, conn)
		if err != nil {
			return
		}
		<-bCtx.Done()
		sess.Close(wire.Closing, false)
	}()
	t.Cleanup(func() {
		cancelB()
		<-bDone
	})

	ctx1, cancel1 := context.WithCancel(t.Context())
	err1 := make(chan error, 1)
	go func() { err1 <- dialer.Dial(ctx1, b.Record(t, 1)) }()
	waitFor(t, func() bool { return accepted.Load() == 1 })

	err2 := make(chan error, 1)
	go func() { err2 <- dialer.Dial(t.Context(), b.Record(t, 1)) }()
	waitFor(t, func() bool {
		dialer.mu.Lock()
		defer dialer.mu.Unlock()
		c := dialer.calls[b.Endpoint.PeerID()]
		return c != nil && c.waiters == 2
	})

	// Cancelling the first waiter must not cancel the dial for the second waiter.
	cancel1()
	select {
	case e := <-err1:
		if !errors.Is(e, context.Canceled) {
			t.Fatalf("cancelled waiter err = %v, want context.Canceled", e)
		}
	case <-time.After(testTimeout):
		t.Fatal("cancelled waiter did not return")
	}

	close(helloGate)
	select {
	case e := <-err2:
		if e != nil {
			t.Fatalf("second waiter err = %v, want nil", e)
		}
	case <-time.After(testTimeout):
		t.Fatal("second waiter did not finish")
	}
}

func TestDialerAllCallersCancelAbortsDial(t *testing.T) {
	a, b := transporttest.NewEndpoint(t), transporttest.NewEndpoint(t)
	left := newTestStack(t, a)
	registerTestProtocol(t, left, 1)
	startTestStack(t, left)
	dialer := NewDialer(left)

	id := b.Endpoint.PeerID()
	hole := blackholeRecord(t, b)

	ctx1, cancel1 := context.WithCancel(t.Context())
	ctx2, cancel2 := context.WithCancel(t.Context())
	err1 := make(chan error, 1)
	err2 := make(chan error, 1)
	go func() { err1 <- dialer.Dial(ctx1, hole) }()
	go func() { err2 <- dialer.Dial(ctx2, hole) }()

	waitFor(t, func() bool {
		dialer.mu.Lock()
		defer dialer.mu.Unlock()
		c := dialer.calls[id]
		return c != nil && c.waiters == 2
	})

	cancel1()
	<-err1
	cancel2()
	<-err2

	// Both callers cancelled -> underlying Stack.Dial stops and cleans handshaking.
	waitFor(t, func() bool {
		left.mu.Lock()
		defer left.mu.Unlock()
		return len(left.handshaking[id]) == 0
	})
}

func TestDialerErrorPropagationAndRetry(t *testing.T) {
	a, b := transporttest.NewEndpoint(t), transporttest.NewEndpoint(t)
	keepLibp2p(t, a)
	keepLibp2p(t, b)
	left := newTestStack(t, a)
	right := newTestStack(t, b)
	registerTestProtocol(t, left, 1)
	registerTestProtocol(t, right, 2) // disjoint protocols -> NoSharedProtocols
	startTestStack(t, left)
	startTestStack(t, right)
	dialer := NewDialer(left)

	rec := b.Record(t, 1)
	err1 := dialer.Dial(t.Context(), rec)
	closed, ok := errors.AsType[*transport.ConnClosedError](err1)
	if !ok || closed.Code != wire.NoSharedProtocols {
		t.Fatalf("first Dial = %v, want NoSharedProtocols", err1)
	}

	// Failure is not cached: subsequent calls re-attempt.
	err2 := dialer.Dial(t.Context(), rec)
	if err2 == nil {
		t.Fatal("second Dial unexpectedly succeeded")
	}
}
