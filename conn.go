package ethp2p

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	"github.com/ethp2p/ethp2p/control"
	"github.com/ethp2p/ethp2p/enr"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/internal/queue"
	"github.com/ethp2p/ethp2p/internal/streamio"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

// maxHeaderReads is MAX_STREAMS_PENDING_CLASSIFY: the stream headers read at
// once per direction on one connection.
const maxHeaderReads = 4

const (
	uniDir  = 0
	bidiDir = 1
)

// peerConn is a single-use linear connection object (new -> admitted -> closed).
// Connections are never hot-swapped or reused across reconnects: replacement
// tears down old's handles strictly before publishing new's handles.
type peerConn struct {
	id       ConnID
	peerID   identity.PeerID
	outbound bool
	since    time.Time
	stack    *Stack
	conn     *transport.Conn
	ctl      *control.Session
	record   atomic.Pointer[enr.Record]

	ctx    context.Context
	cancel context.CancelFunc

	routes  map[wire.Protocol]*Peer
	handles []*Peer
	active  atomic.Int32

	uniSem  chan struct{}
	bidiSem chan struct{}
	reading [2]atomic.Int32
}

func (pc *peerConn) updateRecord(rec *enr.Record) {
	if rec == nil {
		return
	}
	for {
		old := pc.record.Load()
		if old != nil && rec.Seq() <= old.Seq() {
			return
		}
		if pc.record.CompareAndSwap(old, rec) {
			return
		}
	}
}

func (s *Stack) admit(
	hs *handshake,
	ctl *control.Session,
	helloRec *enr.Record,
	shared []*Registration,
	dialRec *enr.Record,
) error {
	id := hs.id
	conn := ctl.Conn()

	unlock := s.lockPeer(id)
	defer unlock()

	s.mu.Lock()
	if set := s.handshaking[id]; set != nil {
		delete(set, hs)
		if len(set) == 0 {
			delete(s.handshaking, id)
		}
	}
	aborted := hs.aborted
	hs.ctl = nil
	if s.state == stateClosed {
		s.mu.Unlock()
		if !aborted {
			ctl.Close(wire.Closing, true)
		}
		return ErrStackClosed
	}
	if aborted {
		s.mu.Unlock()
		return ErrDisconnected
	}

	old := s.peers[id]
	if old != nil {
		if old.outbound != conn.Outbound() {
			// Opposite directions: keep the connection dialed by the lower peer ID.
			wantOutbound := s.transport.PeerID() < id
			if conn.Outbound() != wantOutbound {
				old.updateRecord(dialRec)
				old.updateRecord(helloRec)
				s.mu.Unlock()
				s.reject(ctl, wire.Duplicate)
				return nil
			}
		}
		delete(s.peers, id)
		s.closingConns[old.conn] = struct{}{}
		s.wg.Add(1)
	}
	s.mu.Unlock()

	var prevRec *enr.Record
	if old != nil {
		prevRec = old.record.Load()
		// Close all handles on old strictly before publishing new to Registrations.
		old.teardownHandles(wire.Duplicate, false, wire.Closing)
		go func() {
			defer s.wg.Done()
			s.finishCloseConn(old, wire.Duplicate, true, nil)
		}()
	}

	connCtx, connCancel := context.WithCancel(context.Background())
	pc := &peerConn{
		peerID:   id,
		outbound: conn.Outbound(),
		since:    time.Now(),
		stack:    s,
		conn:     conn,
		ctl:      ctl,
		ctx:      connCtx,
		cancel:   connCancel,
		routes:   make(map[wire.Protocol]*Peer, len(shared)),
		handles:  make([]*Peer, 0, len(shared)),
		uniSem:   make(chan struct{}, maxHeaderReads),
		bidiSem:  make(chan struct{}, maxHeaderReads),
	}
	pc.updateRecord(prevRec)
	pc.updateRecord(dialRec)
	pc.updateRecord(helloRec)

	for _, reg := range shared {
		pCtx, pCancel := context.WithCancelCause(context.Background())
		peer := &Peer{
			ctx:      pCtx,
			cancel:   pCancel,
			id:       id,
			pc:       pc,
			protocol: reg,
			conn:     conn,
			uniQ:     queue.New[*quic.ReceiveStream](),
			bidiQ:    queue.New[*quic.Stream](),
		}
		pc.handles = append(pc.handles, peer)
		pc.routes[reg.id] = peer
	}
	pc.active.Store(int32(len(pc.handles)))

	s.mu.Lock()
	if s.state == stateClosed || hs.aborted {
		abortedNow := hs.aborted
		closedNow := s.state == stateClosed
		s.mu.Unlock()
		connCancel()
		pc.teardownHandles(wire.Closing, false, wire.Closing)
		if !abortedNow {
			if closedNow {
				ctl.Close(wire.Closing, true)
			} else {
				s.reject(ctl, wire.Closing)
			}
		}
		if closedNow {
			return ErrStackClosed
		}
		return ErrDisconnected
	}

	s.nextID++
	pc.id = s.nextID
	s.peers[id] = pc
	s.wg.Go(pc.watchGoAway)
	s.wg.Go(pc.watchConnClose)
	s.wg.Go(func() {
		pumpHeaders(pc, uniDir, pc.uniSem, pc.conn.AcceptUniStream, func(p *Peer, st *quic.ReceiveStream) bool {
			return p.uniQ.Push(st)
		})
	})
	s.wg.Go(func() {
		pumpHeaders(pc, bidiDir, pc.bidiSem, pc.conn.AcceptStream, func(p *Peer, st *quic.Stream) bool {
			return p.bidiQ.Push(st)
		})
	})
	s.mu.Unlock()

	// Publish to registrations while still holding peerGate so no replacement
	// teardown or subsequent peer can interleave out of order.
	for _, peer := range pc.handles {
		if !peer.protocol.peers.Push(peer) {
			peer.teardown(wire.Closing, false, wire.Closing)
		}
	}
	return nil
}

func (pc *peerConn) teardownHandles(code wire.Code, remote bool, resetCode wire.Code) {
	pc.cancel()
	for _, peer := range pc.handles {
		peer.teardown(code, remote, resetCode)
	}
}

func (s *Stack) evictAndTeardown(pc *peerConn, code wire.Code, goAway bool, done chan<- struct{}) {
	unlock := s.lockPeer(pc.peerID)

	s.mu.Lock()
	if s.state == stateClosed || s.peers[pc.peerID] != pc {
		s.mu.Unlock()
		unlock()
		if done != nil {
			close(done)
		}
		return
	}
	delete(s.peers, pc.peerID)
	s.closingConns[pc.conn] = struct{}{}
	s.wg.Add(1)
	s.mu.Unlock()

	pc.teardownHandles(code, !goAway, wire.Closing)
	unlock()

	go func() {
		defer s.wg.Done()
		s.finishCloseConn(pc, code, goAway, done)
	}()
}

func (s *Stack) finishCloseConn(pc *peerConn, code wire.Code, goAway bool, done chan<- struct{}) {
	pc.ctl.Close(code, goAway)
	s.mu.Lock()
	if _, ok := s.closingConns[pc.conn]; ok {
		sent, received := pc.conn.ConnectionStats()
		s.sent += sent
		s.received += received
		delete(s.closingConns, pc.conn)
	}
	s.mu.Unlock()
	if done != nil {
		close(done)
	}
}

func (pc *peerConn) watchGoAway() {
	code, goAway, ok := pc.ctl.AwaitGoAway()
	if ok {
		pc.stack.evictAndTeardown(pc, code, goAway, nil)
	}
}

func (pc *peerConn) watchConnClose() {
	select {
	case <-pc.ctx.Done():
		return
	case <-pc.conn.Context().Done():
		cause := context.Cause(pc.conn.Context())
		code := wire.TimeoutOr(cause, wire.Unspecified)
		if closed, ok := errors.AsType[*transport.ConnClosedError](cause); ok {
			code = closed.Code
		} else if pc.stack.ctx.Err() != nil {
			code = wire.Closing
		}
		pc.stack.evictAndTeardown(pc, code, false, nil)
	}
}

func pumpHeaders[S receivedStream](
	pc *peerConn,
	dir int,
	sem chan struct{},
	accept func(context.Context) (S, error),
	push func(*Peer, S) bool,
) {
	for {
		select {
		case sem <- struct{}{}:
		case <-pc.ctx.Done():
			return
		}
		s, err := accept(pc.ctx)
		if err != nil {
			<-sem
			return
		}
		pc.reading[dir].Add(1)
		pc.stack.wg.Go(func() {
			defer func() {
				pc.reading[dir].Add(-1)
				<-sem
			}()
			pc.handleStreamHeader(s, func(peer *Peer) bool { return push(peer, s) })
		})
	}
}

func (pc *peerConn) handleStreamHeader(s receivedStream, deliver func(*Peer) bool) {
	sel, err := readHeader(pc.ctx, pc.stack.config.HeaderTimeout, s)
	if err != nil {
		return
	}
	if sel == control.ControlProtocol {
		cancelReceived(s, wire.ControlViolation)
		pc.stack.evictAndTeardown(pc, wire.ControlViolation, true, nil)
		return
	}
	peer := pc.routes[sel]
	if peer == nil {
		cancelReceived(s, wire.UnsupportedProtocol)
		return
	}
	if !deliver(peer) {
		code := wire.UnsupportedProtocol
		if pc.ctx.Err() != nil {
			code = wire.Closing
		}
		cancelReceived(s, code)
	}
}

type receivedStreamCanceller struct{ s receivedStream }

func (c receivedStreamCanceller) SetReadDeadline(t time.Time) error {
	return c.s.SetReadDeadline(t)
}

func (c receivedStreamCanceller) CancelRead(code wire.Code) {
	cancelReceived(c.s, code)
}

// readHeader reads a stream header within timeout (CLASSIFY_TIMEOUT). On
// failure it cancels the stream with Timeout if the read deadline passed, else
// BadHeader; a peer's reset of a bidirectional stream resets its write side
// with Unspecified, and a connection end needs no reset. Cancellation of ctx
// cancels a read in progress with Closing and reports ctx's error.
func readHeader(ctx context.Context, timeout time.Duration, s receivedStream) (wire.Protocol, error) {
	var sel wire.Protocol
	err := streamio.WithRead(ctx, receivedStreamCanceller{s}, timeout, func(error) wire.Code {
		return wire.Closing
	}, func() error {
		var err error
		sel, err = wire.ReadHeader(s)
		return err
	})
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	if err != nil {
		_, reset := errors.AsType[*quic.StreamError](err)
		switch {
		case transport.ConnectionClosed(err):
		case reset:
			if bi, ok := s.(*quic.Stream); ok {
				bi.CancelWrite(streamCode(wire.Unspecified))
			}
		default:
			cancelReceived(s, wire.TimeoutOr(err, wire.BadHeader))
		}
	}
	return sel, err
}

func cancelReceived(s receivedStream, code wire.Code) {
	s.CancelRead(streamCode(code))
	if bi, ok := s.(*quic.Stream); ok {
		bi.CancelWrite(streamCode(code))
	}
}
