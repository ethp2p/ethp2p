package ethp2p

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/ethp2p/ethp2p/enr"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/internal/ctxjoin"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

const maxHeaderReads = 4

// peerConn owns one admitted physical connection and its stream/datagram dispatchers.
type peerConn struct {
	id       ConnID
	peerID   identity.PeerID
	outbound bool
	since    time.Time
	record   *enr.Record
	shared   []wire.Protocol
	stack    *Stack
	conn     *transport.Conn

	ctx     context.Context
	cancel  context.CancelCauseFunc
	routes  map[wire.Protocol]*Peer // immutable after construction
	handles []*Peer                 // sorted by protocol, immutable

	datagramMu      sync.Mutex
	datagramOut     chan outboundDatagram
	datagramRunning bool
	datagramWG      sync.WaitGroup
}

func newPeerConn(s *Stack, id ConnID, peerID identity.PeerID, conn *transport.Conn, rec *enr.Record, shared []wire.Protocol) *peerConn {
	ctx, cancel := context.WithCancelCause(context.Background())
	pc := &peerConn{
		id: id, peerID: peerID, outbound: conn.Outbound(), since: time.Now(),
		record: rec, shared: shared, stack: s, conn: conn, ctx: ctx, cancel: cancel,
		routes:  make(map[wire.Protocol]*Peer, len(shared)),
		handles: make([]*Peer, 0, len(shared)),
	}
	for _, proto := range shared {
		p := newPeer(pc, proto)
		pc.routes[proto] = p
		pc.handles = append(pc.handles, p)
	}
	return pc
}

func (pc *peerConn) info() PeerInfo {
	return PeerInfo{
		ID: pc.peerID, Conn: pc.id, Record: pc.record,
		Protocols: slices.Clone(pc.shared), Profile: pc.conn.Profile(), Outbound: pc.outbound, Since: pc.since,
	}
}

func (pc *peerConn) closeRoutes(cause error) (uni []*quic.ReceiveStream, bidi []*quic.Stream) {
	pc.cancel(cause)
	for _, p := range pc.handles {
		u, b := p.closeRoute(cause)
		uni, bidi = append(uni, u...), append(bidi, b...)
	}
	return uni, bidi
}

// handshakeAndCommit completes HELLO + optional Admission outside Stack.mu, then
// commits under Stack.mu. ReleaseLibp2p is called ONLY after commit succeeds.
func (s *Stack) handshakeAndCommit(
	ctx context.Context,
	conn *transport.Conn,
	admit Admission,
	enforceCap bool,
) (PeerInfo, error) {
	remoteID := conn.RemotePeer()
	if enforceCap {
		if err := s.checkOpenCapacity(remoteID); err != nil {
			code := wire.Refused
			if errors.Is(err, ErrStackClosed) {
				code = wire.Closing
			}
			_ = conn.CloseWithCode(code)
			return PeerInfo{}, err
		}
	}

	localProtos, err := s.helloProtocols(conn.Profile())
	if err != nil {
		_ = conn.CloseWithCode(wire.Closing)
		return PeerInfo{}, err
	}

	shared, remoteRec, closeCode, err := exchangeHello(ctx, conn, localProtos, s.localRecord.Load(), s.helloTimeout)
	if err != nil {
		_ = conn.CloseWithCode(closeCode)
		return PeerInfo{}, s.opErr(ctx, err)
	}
	if admit != nil {
		admitCtx, cleanup := ctxjoin.Join(ctx, conn.Context())
		cand := Candidate{ID: remoteID, Record: remoteRec, Protocols: slices.Clone(shared), Outbound: conn.Outbound()}
		admitErr := admit(admitCtx, cand)
		cleanup()
		if ctx.Err() != nil {
			_ = conn.CloseWithCode(wire.Closing)
			return PeerInfo{}, s.opErr(ctx, ctx.Err())
		}
		if conn.Context().Err() != nil {
			return PeerInfo{}, context.Cause(conn.Context())
		}
		if admitErr != nil {
			_ = conn.CloseWithCode(wire.Refused)
			return PeerInfo{}, admitErr
		}
	}
	return s.commitConn(conn, remoteID, remoteRec, shared)
}

func (s *Stack) checkOpenCapacity(remoteID identity.PeerID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrStackClosed
	}
	if s.maxPeers > 0 && len(s.peers) >= s.maxPeers && s.peers[remoteID] == nil {
		return &transport.ConnClosedError{Code: wire.Refused}
	}
	return nil
}

func (s *Stack) commitConn(
	conn *transport.Conn,
	remoteID identity.PeerID,
	remoteRec *enr.Record,
	shared []wire.Protocol,
) (PeerInfo, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = conn.CloseWithCode(wire.Closing)
		return PeerInfo{}, ErrStackClosed
	}
	if conn.Context().Err() != nil {
		s.mu.Unlock()
		return PeerInfo{}, context.Cause(conn.Context())
	}

	activeShared := make([]wire.Protocol, 0, len(shared))
	for _, proto := range shared {
		if reg := s.regs[proto]; reg != nil && !reg.closed && (!reg.requireBidi || conn.Profile() != transport.ProfileDirection) {
			activeShared = append(activeShared, proto)
		}
	}
	if len(activeShared) == 0 {
		s.mu.Unlock()
		_ = conn.CloseWithCode(wire.NoSharedProtocols)
		return PeerInfo{}, &transport.ConnClosedError{Code: wire.NoSharedProtocols}
	}
	shared = activeShared

	incumbent := s.peers[remoteID]
	if incumbent == nil && s.maxPeers > 0 && len(s.peers) >= s.maxPeers {
		s.mu.Unlock()
		_ = conn.CloseWithCode(wire.Refused)
		return PeerInfo{}, &transport.ConnClosedError{Code: wire.Refused}
	}

	var replaced *peerConn
	var oldUni []*quic.ReceiveStream
	var oldBidi []*quic.Stream
	if incumbent != nil {
		if incumbent.outbound != conn.Outbound() && conn.Outbound() != (s.ep.PeerID() < remoteID) {
			s.mu.Unlock()
			_ = conn.CloseWithCode(wire.Duplicate)
			return PeerInfo{}, &transport.ConnClosedError{Code: wire.Duplicate}
		}
		oldUni, oldBidi = s.retireLocked(incumbent, wrapPeerCause(&transport.ConnClosedError{Code: wire.Duplicate}), false)
		replaced = incumbent
	}

	s.nextID++
	pc := newPeerConn(s, s.nextID, remoteID, conn, remoteRec, shared)
	s.peers[remoteID] = pc
	s.updateCapacityLocked()
	info := pc.info()
	if replaced == nil {
		for _, p := range pc.handles {
			s.regs[p.proto].peers.push(p)
		}
		s.emitLocked(ConnEvent{Kind: ConnAdmitted, Peer: info, Stats: connStats(pc)})
		s.wg.Go(pc.run)
		s.mu.Unlock()
		conn.ReleaseLibp2p()
		return info, nil
	}
	s.mu.Unlock()

	// Close the replaced physical connection BEFORE publishing the new peer
	// handles so consumers never observe the replacement while an old stream
	// or libp2p view is still live.
	resetQueuedStreams(oldUni, oldBidi, wire.Duplicate)
	_ = replaced.conn.CloseWithCode(wire.Duplicate)

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return PeerInfo{}, ErrStackClosed
	}
	if s.peers[remoteID] != pc {
		s.mu.Unlock()
		return PeerInfo{}, &transport.ConnClosedError{Code: wire.Duplicate}
	}
	if pc.conn.Context().Err() != nil {
		uni, bidi := s.retireLocked(pc, wrapPeerCause(context.Cause(pc.conn.Context())), true)
		s.mu.Unlock()
		resetQueuedStreams(uni, bidi, wire.Closing)
		return PeerInfo{}, context.Cause(pc.conn.Context())
	}
	for _, p := range pc.handles {
		s.regs[p.proto].peers.push(p)
	}
	s.emitLocked(ConnEvent{Kind: ConnAdmitted, Peer: info, Stats: connStats(pc)})
	s.wg.Go(pc.run)
	s.mu.Unlock()
	conn.ReleaseLibp2p()
	return info, nil
}

func (s *Stack) onConnClosed(pc *peerConn) {
	cause := cmp.Or(context.Cause(pc.conn.Context()), error(&transport.ConnClosedError{Code: wire.Closing}))
	s.mu.Lock()
	uni, bidi := s.retireLocked(pc, wrapPeerCause(cause), true)
	s.mu.Unlock()
	resetQueuedStreams(uni, bidi, wire.Closing)
}

func (pc *peerConn) run() {
	defer pc.stack.emitClosed(pc)
	var wg sync.WaitGroup
	wg.Go(func() { acceptLoop(pc.ctx, pc.conn.AcceptUniStream, pc.dispatchUni) })
	if pc.conn.Profile() != transport.ProfileDirection {
		wg.Go(func() { acceptLoop(pc.ctx, pc.conn.AcceptStream, pc.dispatchBidi) })
	}
	wg.Go(pc.readDatagrams)

	select {
	case <-pc.conn.Context().Done():
		pc.stack.onConnClosed(pc)
	case <-pc.ctx.Done():
	}
	wg.Wait()
	// Cancellation and the mutex fence a last enqueue before joining the sender.
	pc.datagramMu.Lock()
	for len(pc.datagramOut) > 0 {
		<-pc.datagramOut
	}
	pc.datagramMu.Unlock()
	pc.datagramWG.Wait()
}

func acceptLoop[S any](ctx context.Context, accept func(context.Context) (S, error), dispatch func(S)) {
	sem := make(chan struct{}, maxHeaderReads)
	var wg sync.WaitGroup
	defer wg.Wait()
	for {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			return
		}
		s, err := accept(ctx)
		if err != nil {
			<-sem
			return
		}
		wg.Go(func() {
			defer func() { <-sem }()
			dispatch(s)
		})
	}
}

func (pc *peerConn) dispatchUni(rs *quic.ReceiveStream) {
	proto, err := readStreamHeader(pc.ctx, rs, pc.stack.headerTimeout)
	if err != nil {
		if pc.ctx.Err() == nil {
			rs.CancelRead(quicCode(wire.TimeoutOr(err, wire.BadHeader)))
		}
		return
	}
	peer, ok := pc.routes[proto]
	if !ok {
		rs.CancelRead(quicCode(wire.UnsupportedProtocol))
		return
	}
	if !peer.uniQ.push(rs) {
		rs.CancelRead(quicCode(wire.Closing))
	}
}

func (pc *peerConn) dispatchBidi(s *quic.Stream) {
	proto, err := readStreamHeader(pc.ctx, s, pc.stack.headerTimeout)
	if err != nil {
		if pc.ctx.Err() == nil {
			if reset, ok := errors.AsType[*quic.StreamError](err); ok && reset.Remote {
				resetBi(s, wire.Unspecified)
			} else {
				resetBi(s, wire.TimeoutOr(err, wire.BadHeader))
			}
		}
		return
	}
	peer, ok := pc.routes[proto]
	if !ok {
		resetBi(s, wire.UnsupportedProtocol)
		return
	}
	if !peer.bidiQ.push(s) {
		resetBi(s, wire.Closing)
	}
}

type deadlineReader interface {
	Read([]byte) (int, error)
	SetReadDeadline(time.Time) error
}

func readStreamHeader(ctx context.Context, r deadlineReader, timeout time.Duration) (wire.Protocol, error) {
	hctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var proto wire.Protocol
	err := withDeadlineCancel(hctx, r.SetReadDeadline, func() error {
		var rerr error
		proto, rerr = wire.ReadHeader(r)
		return rerr
	})
	if err != nil {
		return 0, err
	}
	return proto, r.SetReadDeadline(time.Time{})
}

func withDeadlineCancel(ctx context.Context, setDeadline func(time.Time) error, fn func() error) error {
	if dl, ok := ctx.Deadline(); ok {
		if err := setDeadline(dl); err != nil {
			return err
		}
	}
	stop := context.AfterFunc(ctx, func() { _ = setDeadline(time.Now()) })
	err := fn()
	if !stop() {
		return cmp.Or(err, ctx.Err())
	}
	return err
}

func wrapPeerCause(cause error) error { return fmt.Errorf("%w: %w", ErrPeerClosed, cause) }

func quicCode(code wire.Code) quic.StreamErrorCode { return quic.StreamErrorCode(code.Wire()) }

func resetBi(s *quic.Stream, code wire.Code) {
	c := quicCode(code)
	s.CancelRead(c)
	s.CancelWrite(c)
}

func resetQueuedStreams(uni []*quic.ReceiveStream, bidi []*quic.Stream, code wire.Code) {
	c := quicCode(code)
	for _, rs := range uni {
		rs.CancelRead(c)
	}
	for _, s := range bidi {
		resetBi(s, code)
	}
}
