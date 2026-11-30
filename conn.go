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

type receivedStream interface {
	Read([]byte) (int, error)
	CancelRead(quic.StreamErrorCode)
	SetReadDeadline(time.Time) error
}

// peerConn is a single-use linear connection object (new -> admitted -> closed).
// Connections are never hot-swapped or reused across reconnects: replacement
// closes old handles strictly before publishing new handles under Stack.mu.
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

func (pc *peerConn) closeHandlesLocked(code wire.Code, remote bool) (uni []*quic.ReceiveStream, bidi []*quic.Stream) {
	pc.cancel()
	for _, peer := range pc.handles {
		if ran, u, b := peer.closeState(code, remote); ran {
			uni = append(uni, u...)
			bidi = append(bidi, b...)
		}
	}
	return uni, bidi
}

func (s *Stack) admit(
	pending *PendingConn,
	id identity.PeerID,
	ctl *control.Session,
	helloRec *enr.Record,
	shared []*Registration,
	dialRec *enr.Record,
) error {
	conn := ctl.Conn()

	s.mu.Lock()
	if pending != nil {
		if _, ok := s.pending[pending]; !ok {
			closed := s.state == stateClosed
			s.mu.Unlock()
			if closed {
				return ErrStackClosed
			}
			return errors.New("pending connection already decided")
		}
		delete(s.pending, pending)
	}
	if s.state == stateClosed {
		s.mu.Unlock()
		ctl.Close(wire.Closing, true)
		return ErrStackClosed
	}

	old := s.peers[id]
	var (
		prevRec  *enr.Record
		oldUni   []*quic.ReceiveStream
		oldBidi  []*quic.Stream
		replaced *peerConn
	)
	if old != nil {
		if old.outbound != conn.Outbound() && conn.Outbound() != (s.transport.PeerID() < id) {
			// Opposite directions: keep the connection dialed by the lower peer ID.
			old.updateRecord(dialRec)
			old.updateRecord(helloRec)
			s.mu.Unlock()
			s.reject(ctl, wire.Duplicate)
			return nil
		}
		sent, recv := old.conn.ConnectionStats()
		s.sent += sent
		s.received += recv
		delete(s.peers, id)
		prevRec = old.record.Load()
		// Close old's handles strictly before pushing new's to Registrations.
		oldUni, oldBidi = old.closeHandlesLocked(wire.Duplicate, false)
		replaced = old
		s.wg.Add(1)
	}

	connCtx, connCancel := context.WithCancel(context.Background())
	s.nextID++
	pc := &peerConn{
		id:       s.nextID,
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
	for _, peer := range pc.handles {
		if !peer.protocol.peers.Push(peer) {
			// Defensive: Registrations only close during Stack.Close, which is guarded above.
			_, u, b := peer.closeState(wire.Closing, false)
			oldUni = append(oldUni, u...)
			oldBidi = append(oldBidi, b...)
		}
	}
	s.mu.Unlock()

	resetStreams(oldUni, oldBidi, wire.Closing)
	if replaced != nil {
		go func() {
			defer s.wg.Done()
			replaced.ctl.Close(wire.Duplicate, true)
		}()
	}
	return nil
}

func (s *Stack) evictAndTeardown(pc *peerConn, code wire.Code, goAway bool) {
	s.mu.Lock()
	if s.state == stateClosed || s.peers[pc.peerID] != pc {
		s.mu.Unlock()
		return
	}
	sent, recv := pc.conn.ConnectionStats()
	s.sent += sent
	s.received += recv
	delete(s.peers, pc.peerID)
	uni, bidi := pc.closeHandlesLocked(code, !goAway)
	s.wg.Go(func() { pc.ctl.Close(code, goAway) })
	s.mu.Unlock()

	resetStreams(uni, bidi, wire.Closing)
}

func (pc *peerConn) watchGoAway() {
	code, goAway, ok := pc.ctl.AwaitGoAway()
	if ok {
		pc.stack.evictAndTeardown(pc, code, goAway)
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
		pc.stack.evictAndTeardown(pc, code, false)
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
		pc.stack.evictAndTeardown(pc, wire.ControlViolation, true)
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

// readHeader reads a stream header within timeout (CLASSIFY_TIMEOUT). On
// failure it cancels the stream with Timeout if the read deadline passed, else
// BadHeader; a peer's reset of a bidirectional stream resets its write side
// with Unspecified, and a connection end needs no reset. Cancellation of ctx
// cancels a read in progress with Closing and reports ctx's error.
func readHeader(ctx context.Context, timeout time.Duration, s receivedStream) (wire.Protocol, error) {
	var sel wire.Protocol
	err := streamio.Do(ctx, timeout, s.SetReadDeadline, func(error) {
		cancelReceived(s, wire.Closing)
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
				CancelWrite(bi, wire.Unspecified)
			}
		default:
			cancelReceived(s, wire.TimeoutOr(err, wire.BadHeader))
		}
	}
	return sel, err
}

func cancelReceived(s receivedStream, code wire.Code) {
	CancelRead(s, code)
	if bi, ok := s.(*quic.Stream); ok {
		CancelWrite(bi, code)
	}
}
