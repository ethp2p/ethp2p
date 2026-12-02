package ethp2p

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/netip"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethp2p/ethp2p/enr"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

const (
	defaultHelloTimeout  = 5 * time.Second
	defaultHeaderTimeout = 5 * time.Second
)

var (
	// ErrStackClosed reports operations on a closed [Stack].
	ErrStackClosed = errors.New("ethp2p: stack closed")
	// ErrAlreadyActive reports [Stack.Register] called after first Accept, Serve, or Dial.
	ErrAlreadyActive = errors.New("ethp2p: stack already active")
	// ErrInvalidProtocol reports a reserved, control, duplicate, or out-of-range protocol ID.
	ErrInvalidProtocol = errors.New("ethp2p: invalid protocol")
	// ErrPeerClosed reports operations on a stopped or closed [Peer].
	ErrPeerClosed = errors.New("ethp2p: peer closed")
	// ErrDatagramsDisabled reports [Peer.SendDatagram] when datagrams were not negotiated.
	ErrDatagramsDisabled = errors.New("ethp2p: datagrams disabled")
	// ErrDatagramTooLarge reports [Peer.SendDatagram] when payload exceeds [Peer.MaxDatagramSize].
	ErrDatagramTooLarge = errors.New("ethp2p: datagram too large")
)

// ConnID uniquely identifies an admitted connection within a [Stack].
type ConnID uint64

// Config configures a [Stack].
type Config struct {
	LocalRecord   *enr.Record       // optional; if nil and PrivKey != nil, auto-signs from ep.Addr()
	PrivKey       *identity.PrivKey // optional signing key for auto-signed LocalRecord
	HelloTimeout  time.Duration     // default 5s
	HeaderTimeout time.Duration     // default 5s
}

// Candidate describes an authenticated peer awaiting [Admission] after HELLO.
type Candidate struct {
	ID        identity.PeerID
	Record    *enr.Record
	Protocols []wire.Protocol
	Outbound  bool
}

// Admission decides whether an authenticated peer [Candidate] may be committed.
// Returning a non-nil error closes the connection with [wire.Refused] before
// releasing any coexisting libp2p view.
type Admission func(context.Context, Candidate) error

// PeerInfo is an immutable snapshot of an admitted peer connection.
type PeerInfo struct {
	ID        identity.PeerID
	Conn      ConnID
	Record    *enr.Record
	Protocols []wire.Protocol
	Outbound  bool
	Since     time.Time
}

// ConnectionStats is a point-in-time traffic snapshot of one active connection.
type ConnectionStats struct {
	ID            ConnID
	Peer          identity.PeerID
	Outbound      bool
	Since         time.Time
	BytesSent     uint64
	BytesReceived uint64
}

// Stats holds active connection stats and cumulative traffic from closed connections.
type Stats struct {
	Connections    []ConnectionStats
	ClosedSent     uint64
	ClosedReceived uint64
}

// Totals returns cumulative bytes sent and received across active and closed connections.
func (s Stats) Totals() (sent, received uint64) {
	sent, received = s.ClosedSent, s.ClosedReceived
	for _, c := range s.Connections {
		sent += c.BytesSent
		received += c.BytesReceived
	}
	return sent, received
}

// Stack owns ethp2p protocol registrations, the HELLO handshake, and admitted
// peer connections over a [transport.Endpoint]. Construct with [NewStack].
type Stack struct {
	ep            *transport.Endpoint
	helloTimeout  time.Duration
	headerTimeout time.Duration

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	localRecord atomic.Pointer[enr.Record]

	mu             sync.Mutex
	active         bool
	closed         bool
	protocols      []wire.Protocol // sorted once when active becomes true
	regs           map[wire.Protocol]*Registration
	peers          map[identity.PeerID]*peerConn
	nextID         ConnID
	maxPeers       int
	closedSent     uint64
	closedReceived uint64

	dialMu   sync.Mutex // lock order: dialMu -> mu
	inFlight map[identity.PeerID]*dialCall
}

// NewStack binds a passive [Stack] to ep without spawning any goroutines.
func NewStack(ep *transport.Endpoint, cfg Config) (*Stack, error) {
	if ep == nil {
		return nil, errors.New("ethp2p: nil endpoint")
	}
	if cfg.HelloTimeout < 0 || cfg.HeaderTimeout < 0 {
		return nil, errors.New("ethp2p: negative timeout")
	}
	if cfg.LocalRecord != nil && cfg.LocalRecord.PeerID() != ep.PeerID() {
		return nil, errors.New("ethp2p: local record identity mismatch")
	}
	if cfg.PrivKey != nil && cfg.PrivKey.Public().PeerID() != ep.PeerID() {
		return nil, errors.New("ethp2p: private key identity mismatch")
	}

	rec := cfg.LocalRecord
	if rec == nil && cfg.PrivKey != nil {
		var err error
		if rec, err = autoSignRecord(cfg.PrivKey, ep.Addr()); err != nil {
			return nil, fmt.Errorf("ethp2p: auto-sign local record: %w", err)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	s := &Stack{
		ep:            ep,
		helloTimeout:  cmp.Or(cfg.HelloTimeout, defaultHelloTimeout),
		headerTimeout: cmp.Or(cfg.HeaderTimeout, defaultHeaderTimeout),
		ctx:           ctx,
		cancel:        cancel,
		regs:          make(map[wire.Protocol]*Registration),
		peers:         make(map[identity.PeerID]*peerConn),
		inFlight:      make(map[identity.PeerID]*dialCall),
	}
	if rec != nil {
		s.localRecord.Store(rec)
	}
	return s, nil
}

// Register registers protocol id before the first [Stack.Accept], [Serve], or [Stack.Dial].
func (s *Stack) Register(id wire.Protocol) (*Registration, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrStackClosed
	}
	if s.active {
		return nil, ErrAlreadyActive
	}
	if id == controlProtocol || id == wire.ReservedProtocol || len(s.regs) >= maxProtocols {
		return nil, ErrInvalidProtocol
	}
	if _, exists := s.regs[id]; exists {
		return nil, ErrInvalidProtocol
	}
	reg := &Registration{stack: s, id: id, peers: newWaitQueue[*Peer](0)}
	s.regs[id] = reg
	return reg, nil
}

// SetLocalRecord validates rec and atomically stores it for subsequent HELLO exchanges.
func (s *Stack) SetLocalRecord(rec *enr.Record) error {
	if rec == nil || rec.PeerID() != s.ep.PeerID() {
		return errors.New("ethp2p: local record must be non-nil and match stack peer ID")
	}
	s.localRecord.Store(rec)
	return nil
}

// LocalRecord returns the local ENR currently advertised in HELLO, or nil.
func (s *Stack) LocalRecord() *enr.Record { return s.localRecord.Load() }

// PeerID returns the local peer identity of the underlying endpoint.
func (s *Stack) PeerID() identity.PeerID { return s.ep.PeerID() }

// Accept accepts one native transport connection, runs HELLO and admit, and commits it.
func (s *Stack) Accept(ctx context.Context, admit Admission) (PeerInfo, error) {
	protos, err := s.activate()
	if err != nil {
		return PeerInfo{}, err
	}
	acceptCtx, cleanup := joinContext(ctx, s.ctx)
	defer cleanup()

	conn, err := s.ep.Accept(acceptCtx)
	if err != nil {
		return PeerInfo{}, s.opErr(ctx, err)
	}
	return s.handshakeAndCommit(acceptCtx, ctx, conn, protos, admit, true)
}

// Disconnect closes id's active connection if and only if its [ConnID] matches conn.
func (s *Stack) Disconnect(id identity.PeerID, conn ConnID) bool {
	s.mu.Lock()
	pc, ok := s.peers[id]
	if !ok || pc.id != conn {
		s.mu.Unlock()
		return false
	}
	uni, bidi := s.retireLocked(pc, wrapPeerCause(&transport.ConnClosedError{Code: wire.Closing}), true)
	s.mu.Unlock()

	resetQueuedStreams(uni, bidi, wire.Closing)
	_ = pc.conn.CloseWithCode(wire.Closing)
	return true
}

// Peers returns snapshots of all currently admitted peer connections.
func (s *Stack) Peers() []PeerInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]PeerInfo, 0, len(s.peers))
	for _, pc := range s.peers {
		out = append(out, pc.info())
	}
	slices.SortFunc(out, func(a, b PeerInfo) int { return cmp.Compare(a.Conn, b.Conn) })
	return out
}

// Stats returns active connection stats and cumulative closed-connection traffic.
func (s *Stack) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := Stats{
		Connections:    make([]ConnectionStats, 0, len(s.peers)),
		ClosedSent:     s.closedSent,
		ClosedReceived: s.closedReceived,
	}
	for _, pc := range s.peers {
		sent, recv := pc.conn.Traffic()
		st.Connections = append(st.Connections, ConnectionStats{
			ID: pc.id, Peer: pc.peerID, Outbound: pc.outbound,
			Since: pc.since, BytesSent: sent, BytesReceived: recv,
		})
	}
	slices.SortFunc(st.Connections, func(a, b ConnectionStats) int { return cmp.Compare(a.ID, b.ID) })
	return st
}

// Close shuts down s, closes active connections and registrations, and joins all
// stack-owned goroutines. It is idempotent and does not close the endpoint.
func (s *Stack) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		s.wg.Wait()
		return nil
	}
	s.closed = true
	s.cancel()

	cause := wrapPeerCause(&transport.ConnClosedError{Code: wire.Closing})
	conns := make([]*peerConn, 0, len(s.peers))
	var uni []*quic.ReceiveStream
	var bidi []*quic.Stream
	for _, pc := range s.peers {
		u, b := s.retireLocked(pc, cause, false)
		uni, bidi = append(uni, u...), append(bidi, b...)
		conns = append(conns, pc)
	}
	s.maxPeers = 0
	s.updateCapacityLocked()
	for _, reg := range s.regs {
		reg.peers.close()
	}
	s.mu.Unlock()

	resetQueuedStreams(uni, bidi, wire.Closing)
	for _, pc := range conns {
		_ = pc.conn.CloseWithCode(wire.Closing)
	}
	s.wg.Wait()
	return nil
}

func (s *Stack) activate() ([]wire.Protocol, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrStackClosed
	}
	if !s.active {
		s.active = true
		s.protocols = slices.Sorted(maps.Keys(s.regs))
	}
	return s.protocols, nil
}

func (s *Stack) retireLocked(pc *peerConn, cause error, updateCap bool) ([]*quic.ReceiveStream, []*quic.Stream) {
	if s.peers[pc.peerID] == pc {
		sent, recv := pc.conn.Traffic()
		s.closedSent += sent
		s.closedReceived += recv
		delete(s.peers, pc.peerID)
		if updateCap {
			s.updateCapacityLocked()
		}
	}
	for _, p := range pc.handles {
		if reg := s.regs[p.proto]; reg != nil {
			reg.peers.removeFunc(func(queued *Peer) bool { return queued == p })
		}
	}
	return pc.closeRoutes(cause)
}

func (s *Stack) updateCapacityLocked() {
	s.ep.SetNativeAtCapacity(s.maxPeers > 0 && len(s.peers) >= s.maxPeers)
}

func (s *Stack) opErr(callerCtx context.Context, err error) error {
	if s.ctx.Err() != nil {
		return ErrStackClosed
	}
	if callerCtx.Err() != nil {
		return callerCtx.Err()
	}
	return err
}

func autoSignRecord(key *identity.PrivKey, addr net.Addr) (*enr.Record, error) {
	var entries []enr.Entry
	if addr != nil {
		var ap netip.AddrPort
		if ua, ok := addr.(*net.UDPAddr); ok {
			ap = ua.AddrPort()
		} else if parsed, err := netip.ParseAddrPort(addr.String()); err == nil {
			ap = parsed
		}
		if ap.IsValid() && ap.Port() != 0 {
			ip := ap.Addr().Unmap()
			switch {
			case !ip.IsUnspecified() && !ip.IsMulticast():
				entries = enr.EndpointEntries(netip.AddrPortFrom(ip, ap.Port()))
			case ip.Is6():
				entries = []enr.Entry{enr.EntryQUIC6(ap.Port())}
			default:
				entries = []enr.Entry{enr.EntryQUIC(ap.Port())}
			}
		}
	}
	return enr.Sign(key, 1, entries...)
}

func joinContext(ctx, bound context.Context) (context.Context, func()) {
	joined, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(bound, func() { cancel(context.Cause(bound)) })
	if bound.Err() != nil {
		cancel(context.Cause(bound))
	}
	return joined, func() { stop(); cancel(nil) }
}
