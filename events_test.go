package ethp2p

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
)

// collectEvents reads exactly n lifecycle events, blocking on NextEvent.
func collectEvents(t *testing.T, ctx context.Context, st *Stack, n int) []ConnEvent {
	t.Helper()
	out := make([]ConnEvent, 0, n)
	for len(out) < n {
		ev, err := st.NextEvent(ctx)
		if err != nil {
			t.Fatalf("NextEvent after %d/%d events: %v", len(out), n, err)
		}
		out = append(out, ev)
	}
	return out
}

// assertEventPairing verifies one admitted event precedes the matching closed
// event for every ConnID generation seen on a stack.
func assertEventPairing(t *testing.T, events []ConnEvent, peer identity.PeerID) {
	t.Helper()
	admittedAt := make(map[ConnID]int, len(events)/2)
	closedAt := make(map[ConnID]int, len(events)/2)
	for i, ev := range events {
		if ev.Peer.ID != peer {
			t.Fatalf("event %d peer = %q, want %q", i, ev.Peer.ID, peer)
		}
		if ev.Peer.Conn != ev.Stats.ID {
			t.Fatalf("event %d Peer.Conn = %d, Stats.ID = %d", i, ev.Peer.Conn, ev.Stats.ID)
		}
		switch ev.Kind {
		case ConnAdmitted:
			if _, dup := admittedAt[ev.Stats.ID]; dup {
				t.Fatalf("duplicate ConnAdmitted for ConnID %d", ev.Stats.ID)
			}
			admittedAt[ev.Stats.ID] = i
		case ConnClosed:
			if _, dup := closedAt[ev.Stats.ID]; dup {
				t.Fatalf("duplicate ConnClosed for ConnID %d", ev.Stats.ID)
			}
			closedAt[ev.Stats.ID] = i
		default:
			t.Fatalf("event %d kind = %d, want ConnAdmitted or ConnClosed", i, ev.Kind)
		}
	}
	if len(admittedAt) != len(closedAt) {
		t.Fatalf("admitted %d conns but closed %d: %+v", len(admittedAt), len(closedAt), events)
	}
	for conn, ai := range admittedAt {
		ci, ok := closedAt[conn]
		if !ok {
			t.Fatalf("ConnID %d admitted but never closed", conn)
		}
		if ai > ci {
			t.Fatalf("ConnID %d ConnClosed observed before ConnAdmitted", conn)
		}
	}
}

func TestConnEventsGenerationOrderingAndTransportStats(t *testing.T) {
	ctx := testCtx(t)
	srv := newTestStack(t, transport.Interop(), Config{EnableEvents: true}, false)
	cli := newTestStack(t, transport.Interop(), Config{EnableEvents: true}, false)
	srvReg := mustRegister(t, srv.st, 1)
	cliReg := mustRegister(t, cli.st, 1)

	serveCtx, cancelServe := context.WithCancel(ctx)
	serveDone := make(chan error, 1)
	go func() { serveDone <- Serve(serveCtx, srv.st, ServeOptions{}) }()
	defer func() {
		cancelServe()
		<-serveDone
	}()

	// First generation: admit, exchange traffic, then close from the client.
	info1, err := cli.st.Dial(ctx, srv.addr, srv.st.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	cliP1, err := cliReg.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	srvP1, err := srvReg.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	assertUniEcho(t, ctx, cliP1, srvP1, []byte("events-generation-1"))

	if !cli.st.Disconnect(srv.st.PeerID(), info1.Conn) {
		t.Fatalf("Disconnect(conn=%d) = false, want true", info1.Conn)
	}

	// Second generation: the same peers must reconnect on a fresh ConnID.
	info2, err := cli.st.Dial(ctx, srv.addr, srv.st.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	if info2.Conn != info1.Conn+1 {
		t.Fatalf("reconnect ConnID = %d, want %d", info2.Conn, info1.Conn+1)
	}
	cliP2, err := cliReg.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	srvP2, err := srvReg.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	assertUniEcho(t, ctx, cliP2, srvP2, []byte("events-generation-2"))

	// Stale generation is fenced; the live generation closes.
	if cli.st.Disconnect(srv.st.PeerID(), info1.Conn) {
		t.Fatalf("stale Disconnect(conn=%d) = true, want false", info1.Conn)
	}
	if !cli.st.Disconnect(srv.st.PeerID(), info2.Conn) {
		t.Fatalf("Disconnect(conn=%d) = false, want true", info2.Conn)
	}

	// Each stack observed exactly two admissions and two closures.
	cliEvents := collectEvents(t, ctx, cli.st, 4)
	srvEvents := collectEvents(t, ctx, srv.st, 4)
	assertEventPairing(t, cliEvents, srv.st.PeerID())
	assertEventPairing(t, srvEvents, cli.st.PeerID())

	for _, events := range [][]ConnEvent{cliEvents, srvEvents} {
		admitted := make(map[ConnID]bool, 2)
		for _, ev := range events {
			if ev.Kind != ConnAdmitted {
				continue
			}
			admitted[ev.Stats.ID] = true
			if ev.Stats.Peer != ev.Peer.ID {
				t.Fatalf("ConnAdmitted Stats.Peer = %q, Peer.ID = %q", ev.Stats.Peer, ev.Peer.ID)
			}
			if ev.Stats.RTT < 0 {
				t.Fatalf("ConnAdmitted RTT = %v, want >= 0", ev.Stats.RTT)
			}
		}
		if !admitted[info1.Conn] || !admitted[info2.Conn] {
			t.Fatalf("admitted ConnIDs = %v, want %d and %d", admitted, info1.Conn, info2.Conn)
		}
	}

	// The closed events carry the final transport snapshot: real RTT and byte counts.
	for _, ev := range cliEvents {
		if ev.Kind != ConnClosed {
			continue
		}
		if ev.Stats.RTT <= 0 {
			t.Fatalf("ConnClosed(conn=%d) RTT = %v, want > 0 after traffic", ev.Stats.ID, ev.Stats.RTT)
		}
		if ev.Stats.BytesSent == 0 || ev.Stats.BytesReceived == 0 {
			t.Fatalf("ConnClosed(conn=%d) traffic = (%d, %d), want non-zero",
				ev.Stats.ID, ev.Stats.BytesSent, ev.Stats.BytesReceived)
		}
		if ev.Stats.PacketsLost != 0 {
			t.Fatalf("ConnClosed(conn=%d) PacketsLost = %d on loopback, want 0", ev.Stats.ID, ev.Stats.PacketsLost)
		}
		if ev.Err == nil {
			t.Fatalf("ConnClosed(conn=%d) Err = nil, want close cause", ev.Stats.ID)
		}
	}

	// Third generation: events still queued at Close must be delivered before
	// NextEvent reports ErrStackClosed, in admission-before-closure order.
	info3, err := cli.st.Dial(ctx, srv.addr, srv.st.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	cliP3, err := cliReg.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	srvP3, err := srvReg.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	assertUniEcho(t, ctx, cliP3, srvP3, []byte("events-generation-3"))
	if err := cli.st.Close(); err != nil {
		t.Fatal(err)
	}
	terminal := collectEvents(t, ctx, cli.st, 2)
	if terminal[0].Kind != ConnAdmitted || terminal[0].Stats.ID != info3.Conn {
		t.Fatalf("terminal[0] = %+v, want ConnAdmitted conn=%d", terminal[0], info3.Conn)
	}
	if terminal[1].Kind != ConnClosed || terminal[1].Stats.ID != info3.Conn {
		t.Fatalf("terminal[1] = %+v, want ConnClosed conn=%d", terminal[1], info3.Conn)
	}
	if _, err := cli.st.NextEvent(ctx); !errors.Is(err, ErrStackClosed) {
		t.Fatalf("NextEvent after drain = %v, want ErrStackClosed", err)
	}
}

func TestStatsExposeLiveTransportTelemetry(t *testing.T) {
	ctx := testCtx(t)
	srv := newTestStack(t, transport.Interop(), Config{EnableEvents: true}, false)
	cli := newTestStack(t, transport.Interop(), Config{EnableEvents: true}, false)
	srvReg := mustRegister(t, srv.st, 1)
	cliReg := mustRegister(t, cli.st, 1)

	serveCtx, cancelServe := context.WithCancel(ctx)
	serveDone := make(chan error, 1)
	go func() { serveDone <- Serve(serveCtx, srv.st, ServeOptions{}) }()
	defer func() {
		cancelServe()
		<-serveDone
	}()

	info, err := cli.st.Dial(ctx, srv.addr, srv.st.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	cliPeer, err := cliReg.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	srvPeer, err := srvReg.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	assertUniEcho(t, ctx, cliPeer, srvPeer, []byte("telemetry"))

	conns := cli.st.Stats().Connections
	if len(conns) != 1 || conns[0].ID != info.Conn {
		t.Fatalf("Stats().Connections = %+v, want one conn %d", conns, info.Conn)
	}
	if conns[0].RTT <= 0 {
		t.Fatalf("Stats RTT = %v, want > 0 after traffic", conns[0].RTT)
	}
	if conns[0].PacketsLost != 0 {
		t.Fatalf("Stats PacketsLost = %d on loopback, want 0", conns[0].PacketsLost)
	}
	sent, recv := cli.st.Stats().Totals()
	if sent == 0 || recv == 0 {
		t.Fatalf("Stats.Totals() = (%d, %d), want non-zero", sent, recv)
	}
}

func TestEventRingBoundedDropOldestAndNoBlocking(t *testing.T) {
	ring := newEventRing(8)
	const total = 1000
	for i := range total {
		// Unread pushes must never block or grow past capacity.
		ring.push(ConnEvent{Kind: ConnAdmitted, Peer: PeerInfo{ID: identity.PeerID(strconv.Itoa(i)), Conn: ConnID(i)}})
	}
	if ring.n != 8 {
		t.Fatalf("ring length = %d, want 8", ring.n)
	}
	first, ok, err := ring.pop()
	if !ok || err != nil {
		t.Fatalf("pop() = (%v, %v), want event", ok, err)
	}
	if got := first.Peer.Conn; got != ConnID(total-8) {
		t.Fatalf("oldest retained event ConnID = %d, want %d", got, total-8)
	}
	if first.Peer.ID != identity.PeerID(strconv.Itoa(total-8)) {
		t.Fatalf("oldest retained peer = %q, want %d", first.Peer.ID, total-8)
	}
	for range 7 {
		if _, ok, err := ring.pop(); !ok || err != nil {
			t.Fatalf("pop() = (%v, %v), want drained event", ok, err)
		}
	}
	if _, ok, err := ring.pop(); ok || err != nil {
		t.Fatalf("pop() on empty open ring = (%v, %v), want (false, nil)", ok, err)
	}
	ring.close()
	if _, ok, err := ring.pop(); ok || !errors.Is(err, ErrStackClosed) {
		t.Fatalf("pop() on closed ring = (%v, %v), want ErrStackClosed", ok, err)
	}
}

func TestNextEventDisabledIsImmediate(t *testing.T) {
	srv := newTestStack(t, transport.Interop(), Config{}, false)
	start := time.Now()
	if _, err := srv.st.NextEvent(t.Context()); !errors.Is(err, ErrEventsDisabled) {
		t.Fatalf("NextEvent without EnableEvents = %v, want ErrEventsDisabled", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("NextEvent without EnableEvents took %v, must return immediately", elapsed)
	}
}

func TestConnEventsUnreadAndCloseWakeupNoLeak(t *testing.T) {
	base := runtime.NumGoroutine()
	ctx := testCtx(t)
	srv := newTestStack(t, transport.Interop(), Config{EnableEvents: true}, false)
	cli := newTestStack(t, transport.Interop(), Config{EnableEvents: true}, false)
	idle := newTestStack(t, transport.Interop(), Config{EnableEvents: true}, false)
	srvReg := mustRegister(t, srv.st, 1)
	cliReg := mustRegister(t, cli.st, 1)

	serveDone := make(chan error, 1)
	go func() { serveDone <- Serve(ctx, srv.st, ServeOptions{}) }()

	// Churn without ever reading events: producers must never block.
	for range 3 {
		info, err := cli.st.Dial(ctx, srv.addr, srv.st.PeerID())
		if err != nil {
			t.Fatal(err)
		}
		cliPeer, err := cliReg.AcceptPeer(ctx)
		if err != nil {
			t.Fatal(err)
		}
		srvPeer, err := srvReg.AcceptPeer(ctx)
		if err != nil {
			t.Fatal(err)
		}
		assertUniEcho(t, ctx, cliPeer, srvPeer, []byte("unread-events"))
		if !cli.st.Disconnect(srv.st.PeerID(), info.Conn) {
			t.Fatalf("Disconnect(conn=%d) = false", info.Conn)
		}
	}
	if n := cli.st.events.length(); n > maxQueuedEvents {
		t.Fatalf("event ring grew to %d, cap %d", n, maxQueuedEvents)
	}

	// A blocked reader must be released by Close with ErrStackClosed.
	blocked := make(chan error, 1)
	go func() {
		_, err := idle.st.NextEvent(ctx)
		blocked <- err
	}()
	if err := idle.st.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-blocked:
		if !errors.Is(err, ErrStackClosed) {
			t.Fatalf("blocked NextEvent returned %v, want ErrStackClosed", err)
		}
	case <-ctx.Done():
		t.Fatal("blocked NextEvent not released by Close")
	}

	_ = cli.st.Close()
	_ = srv.st.Close()
	if err := <-serveDone; !errors.Is(err, ErrStackClosed) {
		t.Fatalf("Serve after Stop = %v, want ErrStackClosed", err)
	}
	for _, ts := range []*testStack{srv, cli, idle} {
		_ = ts.st.Close()
		_ = ts.ep.Close()
		_ = ts.pc.Close()
	}

	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > base+2 && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	if after := runtime.NumGoroutine(); after > base+2 {
		t.Fatalf("goroutine leak after close: baseline=%d after=%d", base, after)
	}
}

func TestNextEventConcurrentReadersCloseAndBurstWake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ring := newEventRing(8)

		// Park 3 concurrent readers on an empty ring; push 2 events in a burst
		// and verify 2 readers wake and receive distinct events while the 3rd
		// stays parked until close.
		got := make(chan ConnID, 3)
		errs := make(chan error, 3)
		for range 3 {
			go func() {
				for {
					ev, ok, err := ring.pop()
					if err != nil {
						errs <- err
						return
					}
					if ok {
						got <- ev.Peer.Conn
						return
					}
					select {
					case <-ring.wake:
					case <-ring.closedCh:
					}
				}
			}()
		}
		synctest.Wait()

		ring.push(ConnEvent{Kind: ConnAdmitted, Peer: PeerInfo{Conn: 1}})
		ring.push(ConnEvent{Kind: ConnAdmitted, Peer: PeerInfo{Conn: 2}})
		synctest.Wait()

		seen := []ConnID{<-got, <-got}
		slices.Sort(seen)
		if !slices.Equal(seen, []ConnID{1, 2}) {
			t.Fatalf("burst events = %v, want [1 2]", seen)
		}

		// Close must wake the remaining parked reader AND multiple freshly parked readers.
		const extraReaders = 4
		ring2 := newEventRing(4)
		// Queue one event before close to verify drain-before-close with multiple readers.
		ring2.push(ConnEvent{Kind: ConnAdmitted, Peer: PeerInfo{Conn: 99}})
		ring2.close()
		ev, ok, err := ring2.pop()
		if !ok || err != nil || ev.Peer.Conn != 99 {
			t.Fatalf("drain before close = (%+v, %v, %v), want conn=99", ev, ok, err)
		}

		ring.close()
		synctest.Wait()
		if err := <-errs; !errors.Is(err, ErrStackClosed) {
			t.Fatalf("3rd reader after close = %v, want ErrStackClosed", err)
		}

		// Park multiple readers on an empty stack and verify Stack.Close releases ALL of them.
		ring3 := newEventRing(4)
		closedErrs := make(chan error, extraReaders)
		for range extraReaders {
			go func() {
				for {
					_, ok, err := ring3.pop()
					if err != nil {
						closedErrs <- err
						return
					}
					if ok {
						closedErrs <- nil
						return
					}
					select {
					case <-ring3.wake:
					case <-ring3.closedCh:
					}
				}
			}()
		}
		synctest.Wait()
		ring3.close()
		synctest.Wait()
		for range extraReaders {
			if err := <-closedErrs; !errors.Is(err, ErrStackClosed) {
				t.Fatalf("concurrent reader after close = %v, want ErrStackClosed", err)
			}
		}
	})
}

func TestNextEventMultipleReadersStackClose(t *testing.T) {
	ctx := testCtx(t)
	idle := newTestStack(t, transport.Interop(), Config{EnableEvents: true}, false)

	const readers = 4
	errs := make(chan error, readers)
	var wg sync.WaitGroup
	for range readers {
		wg.Go(func() {
			_, err := idle.st.NextEvent(context.Background())
			errs <- err
		})
	}
	if err := idle.st.Close(); err != nil {
		t.Fatal(err)
	}
	for range readers {
		select {
		case err := <-errs:
			if !errors.Is(err, ErrStackClosed) {
				t.Fatalf("NextEvent after Stack.Close = %v, want ErrStackClosed", err)
			}
		case <-ctx.Done():
			t.Fatal("NextEvent reader stranded after Stack.Close")
		}
	}
	wg.Wait()
}

func TestConnClosedEventPreservesLocalRemoteAndDuplicateCause(t *testing.T) {
	ctx := testCtx(t)
	srv := newTestStack(t, transport.Interop(), Config{EnableEvents: true}, false)
	cli := newTestStack(t, transport.Interop(), Config{EnableEvents: true}, false)
	srvReg := mustRegister(t, srv.st, 1)
	cliReg := mustRegister(t, cli.st, 1)

	serveCtx, cancelServe := context.WithCancel(ctx)
	serveDone := make(chan error, 1)
	go func() { serveDone <- Serve(serveCtx, srv.st, ServeOptions{}) }()
	defer func() {
		cancelServe()
		<-serveDone
	}()

	// 1. Local Disconnect vs remote close must preserve Code=Closing and Remote=false/true.
	info1, err := cli.st.Dial(ctx, srv.addr, srv.st.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	cliP1, err := cliReg.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	srvP1, err := srvReg.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	assertUniEcho(t, ctx, cliP1, srvP1, []byte("cause-1"))
	if !cli.st.Disconnect(srv.st.PeerID(), info1.Conn) {
		t.Fatal("Disconnect failed")
	}

	cliEvs := collectEvents(t, ctx, cli.st, 2)
	srvEvs := collectEvents(t, ctx, srv.st, 2)
	cliClosed, ok := errors.AsType[*transport.ConnClosedError](cliEvs[1].Err)
	if !ok || cliClosed.Code != wire.Closing || cliClosed.Remote {
		t.Fatalf("local Disconnect ConnClosed.Err = %v (%+v), want Code=Closing Remote=false", cliEvs[1].Err, cliClosed)
	}
	srvClosed, ok := errors.AsType[*transport.ConnClosedError](srvEvs[1].Err)
	if !ok || srvClosed.Code != wire.Closing || !srvClosed.Remote {
		t.Fatalf("remote close ConnClosed.Err = %v (%+v), want Code=Closing Remote=true", srvEvs[1].Err, srvClosed)
	}

	// 2. Same-direction duplicate replacement must preserve Code=Duplicate.
	info2, err := cli.st.Dial(ctx, srv.addr, srv.st.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cliReg.AcceptPeer(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := srvReg.AcceptPeer(ctx); err != nil {
		t.Fatal(err)
	}
	info3, err := cli.st.Dial(ctx, srv.addr, srv.st.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	if info3.Conn == info2.Conn {
		t.Fatalf("expected fresh ConnID on replacement, got %d", info3.Conn)
	}
	// Drain admitted(info2), closed(info2), admitted(info3) on both client and server.
	cliDupEvs := collectEvents(t, ctx, cli.st, 3)
	srvDupEvs := collectEvents(t, ctx, srv.st, 3)
	findClosed := func(evs []ConnEvent, connID ConnID) *ConnEvent {
		for i := range evs {
			if evs[i].Kind == ConnClosed && (connID == 0 || evs[i].Peer.Conn == connID) {
				return &evs[i]
			}
		}
		return nil
	}
	cliDupClosed := findClosed(cliDupEvs, info2.Conn)
	if cliDupClosed == nil {
		t.Fatalf("missing client ConnClosed for replaced conn %d in %+v", info2.Conn, cliDupEvs)
	}
	srvDupClosed := findClosed(srvDupEvs, 0)
	if srvDupClosed == nil {
		t.Fatalf("missing server ConnClosed for replaced conn in %+v", srvDupEvs)
	}
	cliDupErr, ok := errors.AsType[*transport.ConnClosedError](cliDupClosed.Err)
	if !ok || cliDupErr.Code != wire.Duplicate {
		t.Fatalf("client duplicate replacement ConnClosed.Err = %v (%+v), want Code=Duplicate", cliDupClosed.Err, cliDupErr)
	}
	srvDupErr, ok := errors.AsType[*transport.ConnClosedError](srvDupClosed.Err)
	if !ok || srvDupErr.Code != wire.Duplicate {
		t.Fatalf("server duplicate replacement ConnClosed.Err = %v (%+v), want Code=Duplicate", srvDupClosed.Err, srvDupErr)
	}
	if cliDupErr.Remote && srvDupErr.Remote {
		t.Fatalf("both sides reported Remote=true for duplicate replacement: cli=%+v srv=%+v", cliDupErr, srvDupErr)
	}
}

func TestRegistrationCloseStopsAdvertisingAndExistingRoutes(t *testing.T) {
	ctx := testCtx(t)
	srv := newTestStack(t, transport.Interop(), Config{}, false)
	cli1 := newTestStack(t, transport.Interop(), Config{}, false)
	cli2 := newTestStack(t, transport.Interop(), Config{}, false)

	srvKeep := mustRegister(t, srv.st, 1)
	srvDrop := mustRegister(t, srv.st, 20)
	cli1Keep := mustRegister(t, cli1.st, 1)
	cli1Drop := mustRegister(t, cli1.st, 20)
	mustRegister(t, cli2.st, 1)
	mustRegister(t, cli2.st, 20)

	serveCtx, cancelServe := context.WithCancel(ctx)
	serveDone := make(chan error, 1)
	go func() { serveDone <- Serve(serveCtx, srv.st, ServeOptions{}) }()
	defer func() {
		cancelServe()
		<-serveDone
	}()

	// Before Close, both protocols 1 and 20 are negotiated.
	info1, err := cli1.st.Dial(ctx, srv.addr, srv.st.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(info1.Protocols, []wire.Protocol{1, 20}) {
		t.Fatalf("before Close protocols = %v, want [1 20]", info1.Protocols)
	}
	sKeep1, err := srvKeep.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sDrop1, err := srvDrop.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cKeep1, err := cli1Keep.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cDrop1, err := cli1Drop.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	assertUniEcho(t, ctx, cDrop1, sDrop1, []byte("before-close"))

	// Block an AcceptPeer waiter on srvDrop and verify Close wakes it with ErrRegistrationClosed.
	acceptErr := make(chan error, 1)
	go func() {
		_, err := srvDrop.AcceptPeer(ctx)
		acceptErr <- err
	}()
	if err := srvDrop.Close(); err != nil {
		t.Fatal(err)
	}
	if err := srvDrop.Close(); err != nil { // idempotent
		t.Fatal(err)
	}
	if err := <-acceptErr; !errors.Is(err, ErrRegistrationClosed) {
		t.Fatalf("AcceptPeer after Registration.Close = %v, want ErrRegistrationClosed", err)
	}
	if sDrop1.Context().Err() == nil {
		t.Fatal("existing route on closed registration stayed open")
	}

	// Sibling protocol 1 on the same physical connection stays alive!
	assertUniEcho(t, ctx, cKeep1, sKeep1, []byte("sibling-alive"))

	// A new peer dialing srv must NOT negotiate closed protocol 20.
	info2, err := cli2.st.Dial(ctx, srv.addr, srv.st.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(info2.Protocols, []wire.Protocol{1}) {
		t.Fatalf("after Registration.Close protocols = %v, want [1]", info2.Protocols)
	}

	// Closing the last remaining registration leaves no shared protocols for new peers.
	if err := srvKeep.Close(); err != nil {
		t.Fatal(err)
	}
	cli3 := newTestStack(t, transport.Interop(), Config{}, false)
	mustRegister(t, cli3.st, 1)
	if _, err := cli3.st.Dial(ctx, srv.addr, srv.st.PeerID()); err == nil {
		t.Fatal("Dial succeeded after all server registrations closed")
	} else if cc, ok := errors.AsType[*transport.ConnClosedError](err); !ok || cc.Code != wire.NoSharedProtocols {
		t.Fatalf("Dial after all registrations closed = %v, want NoSharedProtocols", err)
	}
}

func TestRegisterBidiExcludedOnProfileDirection(t *testing.T) {
	ctx := testCtx(t)
	dirCfg := transport.Interop().WithProfiles(transport.ProfileDirection)
	srv := newTestStack(t, dirCfg, Config{}, false)
	cli := newTestStack(t, dirCfg, Config{}, false)

	if _, err := srv.st.RegisterBidi(20); err != nil {
		t.Fatal(err)
	}
	if _, err := cli.st.RegisterBidi(20); err != nil {
		t.Fatal(err)
	}

	serveCtx, cancelServe := context.WithCancel(ctx)
	serveDone := make(chan error, 1)
	go func() { serveDone <- Serve(serveCtx, srv.st, ServeOptions{}) }()
	defer func() {
		cancelServe()
		<-serveDone
	}()

	// With only a bidi-required protocol on ProfileDirection, HELLO excludes it -> NoSharedProtocols.
	if _, err := cli.st.Dial(ctx, srv.addr, srv.st.PeerID()); err == nil {
		t.Fatal("expected ProfileDirection Dial with only RegisterBidi to fail")
	} else if cc, ok := errors.AsType[*transport.ConnClosedError](err); !ok || cc.Code != wire.NoSharedProtocols {
		t.Fatalf("Dial err = %v, want NoSharedProtocols", err)
	}

	// When a uni-capable protocol coexists with a bidi-required one, only the uni-capable one negotiates on 0d.
	srv2 := newTestStack(t, dirCfg, Config{}, false)
	cli2 := newTestStack(t, dirCfg, Config{}, false)
	mustRegister(t, srv2.st, 1)
	if _, err := srv2.st.RegisterBidi(20); err != nil {
		t.Fatal(err)
	}
	mustRegister(t, cli2.st, 1)
	if _, err := cli2.st.RegisterBidi(20); err != nil {
		t.Fatal(err)
	}
	serve2Ctx, cancelServe2 := context.WithCancel(ctx)
	serve2Done := make(chan error, 1)
	go func() { serve2Done <- Serve(serve2Ctx, srv2.st, ServeOptions{}) }()
	defer func() {
		cancelServe2()
		<-serve2Done
	}()

	info, err := cli2.st.Dial(ctx, srv2.addr, srv2.st.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	if info.Profile != transport.ProfileDirection {
		t.Fatalf("PeerInfo.Profile = %v, want ProfileDirection", info.Profile)
	}
	if !slices.Equal(info.Protocols, []wire.Protocol{1}) {
		t.Fatalf("ProfileDirection protocols = %v, want [1] (bidi 20 excluded)", info.Protocols)
	}
}
