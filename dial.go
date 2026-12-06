package ethp2p

import (
	"context"
	"errors"
	"net"
	"net/netip"

	"github.com/ethp2p/ethp2p/enr"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/internal/ctxjoin"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
)

type dialCall struct {
	done    chan struct{}
	cancel  context.CancelFunc
	waiters int
	info    PeerInfo
	err     error
}

// Dial connects to addr, verifies expected when non-empty, runs HELLO, and commits.
func (s *Stack) Dial(ctx context.Context, addr netip.AddrPort, expected identity.PeerID) (PeerInfo, error) {
	if !addr.IsValid() {
		return PeerInfo{}, errors.New("ethp2p: invalid dial address")
	}
	protos, err := s.activate()
	if err != nil {
		return PeerInfo{}, err
	}
	dialCtx, cleanup := ctxjoin.Join(ctx, s.ctx)
	defer cleanup()
	return s.dial(dialCtx, protos, addr, expected)
}

func (s *Stack) dial(ctx context.Context, protos []wire.Protocol, addr netip.AddrPort, expected identity.PeerID) (PeerInfo, error) {
	conn, err := s.ep.Dial(ctx, net.UDPAddrFromAddrPort(addr), expected)
	if err != nil {
		return PeerInfo{}, s.opErr(ctx, err)
	}
	return s.handshakeAndCommit(ctx, conn, protos, nil, true)
}

// DialRecord dials rec with per-peer single-flight coalescing on s. If the peer
// is already admitted it returns its current [PeerInfo] immediately; otherwise
// it tries rec.QUIC() addresses in order, stopping on [transport.ErrDialLegacyPeer]
// or a [wire.Duplicate] close.
func DialRecord(ctx context.Context, s *Stack, rec *enr.Record) (PeerInfo, error) {
	if s == nil || rec == nil {
		return PeerInfo{}, errors.New("ethp2p: nil stack or record")
	}
	protos, err := s.activate()
	if err != nil {
		return PeerInfo{}, err
	}
	id := rec.PeerID()

	s.dialMu.Lock()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		s.dialMu.Unlock()
		return PeerInfo{}, ErrStackClosed
	}
	if pc, ok := s.peers[id]; ok {
		info := pc.info()
		s.mu.Unlock()
		s.dialMu.Unlock()
		return info, nil
	}
	call := s.inFlight[id]
	if call == nil {
		addrs := rec.QUIC()
		if len(addrs) == 0 {
			s.mu.Unlock()
			s.dialMu.Unlock()
			return PeerInfo{}, errors.New("ethp2p: record has no QUIC addresses")
		}
		callCtx, cancelCall := context.WithCancel(s.ctx)
		call = &dialCall{done: make(chan struct{}), cancel: cancelCall, waiters: 1}
		s.inFlight[id] = call
		s.wg.Go(func() {
			call.info, call.err = s.dialAddrs(callCtx, protos, addrs, id)
			s.dialMu.Lock()
			if s.inFlight[id] == call {
				delete(s.inFlight, id)
			}
			close(call.done)
			cancelCall()
			s.dialMu.Unlock()
		})
	} else {
		call.waiters++
	}
	s.mu.Unlock()
	s.dialMu.Unlock()

	select {
	case <-call.done:
		return call.info, call.err
	case <-ctx.Done():
		s.dialMu.Lock()
		if call.waiters--; call.waiters == 0 {
			call.cancel()
			if s.inFlight[id] == call {
				delete(s.inFlight, id)
			}
		}
		s.dialMu.Unlock()
		return PeerInfo{}, s.opErr(ctx, ctx.Err())
	case <-s.ctx.Done():
		return PeerInfo{}, ErrStackClosed
	}
}

func (s *Stack) dialAddrs(ctx context.Context, protos []wire.Protocol, addrs []netip.AddrPort, expected identity.PeerID) (PeerInfo, error) {
	var lastErr error
	for _, addr := range addrs {
		info, err := s.dial(ctx, protos, addr, expected)
		if err == nil {
			return info, nil
		}
		lastErr = err
		if ctx.Err() != nil || errors.Is(err, transport.ErrDialLegacyPeer) || errors.Is(err, ErrStackClosed) {
			return PeerInfo{}, err
		}
		if cc, ok := errors.AsType[*transport.ConnClosedError](err); ok && cc.Code == wire.Duplicate {
			return PeerInfo{}, err
		}
	}
	return PeerInfo{}, lastErr
}
