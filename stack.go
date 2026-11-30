package ethp2p

import (
	"cmp"
	"context"
	"errors"
	"net"
	"net/netip"
	"slices"
	"sync"
	"time"

	"github.com/ethp2p/ethp2p/control"
	"github.com/ethp2p/ethp2p/enr"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

// ErrStackClosed reports operations on a closed stack.
var ErrStackClosed = errors.New("stack closed")

const defaultTimeout = 5 * time.Second

// Stack owns ethp2p protocol registrations, the control protocol, and admitted
// peer connections. It is Level 1 of the three-level Go stdlib Accept model
// ([Stack] -> [Registration] -> [Peer]), acting like net.Listener / net.Dialer
// for validated ethp2p connections without autonomous accept loops or retries.
// Construct it with [NewStack]; its zero value is not usable.
type Stack struct {
	config Config

	ctx    context.Context // ends in Close; stops Accept and handshakes
	cancel context.CancelFunc
	// wg holds all active peerConn goroutines and async connection closures;
	// joined by Close after stateClosed.
	wg sync.WaitGroup

	transport *transport.Ethp2pTransport

	// control owns our HELLO and opens each connection's control.Session; set by Start.
	control *control.Control
	enr     *enr.Record // set by Start if Config.ENR or Config.PrivKey is set

	mu sync.Mutex
	// state only moves forward: stateNew, stateStarted, stateClosed.
	state         lifecycle
	registrations []*Registration // appended by Register; immutable once started
	peers         map[identity.PeerID]*peerConn
	pending       map[*PendingConn]struct{}

	nextID         ConnID
	sent, received uint64
}

// lifecycle is a Stack's position in new -> started -> closed. Guarded by Stack.mu.
type lifecycle uint8

const (
	stateNew lifecycle = iota
	stateStarted
	stateClosed
)

// Config configures a Stack.
type Config struct {
	// PrivKey signs an auto-generated local ENR from the transport's listen
	// address at Start when ENR is nil.
	PrivKey *identity.PrivKey
	// ENR is the optional local record sent in HELLO, signed by the
	// endpoint's identity. Overrides PrivKey when both are set.
	ENR *enr.Record
	// HelloTimeout is HELLO_TIMEOUT, counted from when the connection's
	// handshake starts. Zero means 5 seconds.
	HelloTimeout time.Duration
	// HeaderTimeout is CLASSIFY_TIMEOUT for reading one stream header.
	// Zero means 5 seconds.
	HeaderTimeout time.Duration
}

// Effective returns c with zero timeouts replaced by their defaults.
func (c *Config) Effective() Config {
	return Config{
		PrivKey:       c.PrivKey,
		ENR:           c.ENR,
		HelloTimeout:  cmp.Or(c.HelloTimeout, defaultTimeout),
		HeaderTimeout: cmp.Or(c.HeaderTimeout, defaultTimeout),
	}
}

// ConnID identifies an admitted connection locally. IDs increase and are never reused.
type ConnID uint64

// ConnectionStats is a point-in-time snapshot of an active connection.
type ConnectionStats struct {
	ID            ConnID
	Peer          identity.PeerID
	Outbound      bool
	Since         time.Time
	BytesSent     uint64
	BytesReceived uint64
}

// Stats is a snapshot of active connections and cumulative traffic from closed
// and closing connections on a Stack.
type Stats struct {
	Connections    []ConnectionStats
	ClosedSent     uint64
	ClosedReceived uint64
}

// Totals returns cumulative bytes sent and received across both active and
// closed connections.
func (st Stats) Totals() (sent, received uint64) {
	sent, received = st.ClosedSent, st.ClosedReceived
	for _, c := range st.Connections {
		sent += c.BytesSent
		received += c.BytesReceived
	}
	return sent, received
}

// NewStack binds configuration to an ethp2p transport without starting it.
func NewStack(t *transport.Ethp2pTransport, cfg Config) (*Stack, error) {
	if t == nil {
		return nil, errors.New("nil ethp2p transport")
	}
	if cfg.ENR != nil && cfg.ENR.PeerID() != t.PeerID() {
		return nil, errors.New("local record identity mismatch")
	}
	if cfg.PrivKey != nil && cfg.PrivKey.Public().PeerID() != t.PeerID() {
		return nil, errors.New("local private key identity mismatch")
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Stack{
		transport: t,
		config:    cfg.Effective(),
		ctx:       ctx,
		cancel:    cancel,
		peers:     make(map[identity.PeerID]*peerConn),
		pending:   make(map[*PendingConn]struct{}),
	}, nil
}

// Start freezes registration and builds the HELLO every connection sends.
// It may be called once. Listening itself begins at Endpoint.Start, which the
// application calls before Start per the startup choreography. Unlike prior
// versions, Start spawns no accept loop; call [Stack.Accept] (or Serve).
func (s *Stack) Start() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch s.state {
	case stateStarted:
		return errors.New("stack already started")
	case stateClosed:
		return ErrStackClosed
	}

	var rec *enr.Record
	switch {
	case s.config.ENR != nil:
		rec = s.config.ENR
	case s.config.PrivKey != nil:
		var err error
		rec, err = localENR(s.config.PrivKey, s.transport.Addr())
		if err != nil {
			return err
		}
	}

	var record []byte
	if rec != nil {
		record = rec.Encode()
	}

	ctl, err := control.New(protocolIDs(s.registrations), record, s.config.HelloTimeout)
	if err != nil {
		return err
	}
	s.enr = rec
	s.control = ctl
	s.state = stateStarted
	return nil
}

func localENR(key *identity.PrivKey, addr net.Addr) (*enr.Record, error) {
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
			if !ip.IsUnspecified() && !ip.IsMulticast() {
				entries = enr.EndpointEntries(netip.AddrPortFrom(ip, ap.Port()))
			} else if ip.Is6() {
				entries = []enr.Entry{enr.EntryQUIC6(ap.Port())}
			} else {
				entries = []enr.Entry{enr.EntryQUIC(ap.Port())}
			}
		}
	}
	return enr.Sign(key, 1, entries...)
}

// Record returns the local ENR advertised in HELLO, or nil if the stack has
// not started or neither ENR nor PrivKey was configured.
func (s *Stack) Record() *enr.Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.enr
}

func (s *Stack) ensureStarted() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch s.state {
	case stateNew:
		return errors.New("stack not started")
	case stateClosed:
		return ErrStackClosed
	default:
		return nil
	}
}

func protocolIDs(regs []*Registration) []wire.Protocol {
	protocols := make([]wire.Protocol, len(regs))
	for i, reg := range regs {
		protocols[i] = reg.id
	}
	slices.Sort(protocols)
	return protocols
}

func (s *Stack) acceptErr(ctx context.Context, err error) error {
	if s.ctx.Err() != nil {
		return ErrStackClosed
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

func (s *Stack) reject(ctl *control.Session, code wire.Code) {
	s.mu.Lock()
	if s.state != stateClosed {
		s.wg.Go(func() { ctl.Close(code, true) })
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()
	ctl.Close(code, true)
}

func (s *Stack) validateHello(id identity.PeerID, hello control.PeerHello) (*enr.Record, []*Registration, wire.Code) {
	var rec *enr.Record
	if len(hello.Record) != 0 {
		var err error
		rec, err = enr.Decode(hello.Record)
		if err != nil || rec.PeerID() != id {
			return nil, nil, wire.ControlViolation
		}
	}
	// s.registrations is immutable after Start.
	var protocols []*Registration
	for _, reg := range s.registrations {
		if reg.sharedWith(hello.Protocols) {
			protocols = append(protocols, reg)
		}
	}
	if len(protocols) == 0 {
		return nil, nil, wire.NoSharedProtocols
	}
	return rec, protocols, wire.Unspecified
}

// PendingConn is an authenticated inbound connection that passed control HELLO
// and phase-3 validation (ENR identity and shared protocols), awaiting the
// application's admission decision via [PendingConn.Admit] or [PendingConn.Reject].
type PendingConn struct {
	stack     *Stack
	id        identity.PeerID
	ctl       *control.Session
	record    *enr.Record
	protocols []*Registration
}

// PeerID returns the remote peer's authenticated identity.
func (p *PendingConn) PeerID() identity.PeerID { return p.id }

// Record returns the peer's ENR from HELLO, or nil if absent.
func (p *PendingConn) Record() *enr.Record { return p.record }

// Protocols returns the sorted protocol numbers shared with this peer.
func (p *PendingConn) Protocols() []wire.Protocol {
	return protocolIDs(p.protocols)
}

// Admit applies the duplicate rule, promotes the connection into the stack,
// starts stream header readers, and delivers [*Peer] handles to shared
// registrations.
func (p *PendingConn) Admit() error {
	return p.stack.admit(p, p.id, p.ctl, p.record, p.protocols, nil)
}

// Reject closes the pending connection with code (sending GOAWAY) without
// notifying any registration or displacing an existing connection. Idempotent.
func (p *PendingConn) Reject(code wire.Code) {
	p.stack.mu.Lock()
	if _, ok := p.stack.pending[p]; !ok {
		p.stack.mu.Unlock()
		return
	}
	delete(p.stack.pending, p)
	p.stack.mu.Unlock()
	p.stack.reject(p.ctl, code)
}

// Accept waits for the next valid inbound connection (completing QUIC accept,
// control HELLO, and phase-3 validation) and returns it as a [*PendingConn] for
// the caller to [PendingConn.Admit] or [PendingConn.Reject]. Connections that
// fail handshake or validation are closed automatically and Accept continues.
func (s *Stack) Accept(ctx context.Context) (*PendingConn, error) {
	if err := s.ensureStarted(); err != nil {
		return nil, err
	}
	bound, cleanup := joinContext(ctx, s.ctx)
	defer cleanup()

	for {
		conn, err := s.transport.Accept(bound)
		if err != nil {
			return nil, s.acceptErr(ctx, err)
		}
		pending, err := s.handshakeInbound(bound, conn)
		if err == nil {
			return pending, nil
		}
		if s.ctx.Err() != nil || ctx.Err() != nil {
			return nil, s.acceptErr(ctx, err)
		}
	}
}

func (s *Stack) handshakeInbound(ctx context.Context, conn *transport.Conn) (*PendingConn, error) {
	ctl, hello, err := s.control.Handshake(ctx, conn)
	if err != nil {
		return nil, err
	}

	id := conn.RemotePeerID()
	rec, protos, failCode := s.validateHello(id, hello)
	if failCode != wire.Unspecified {
		s.reject(ctl, failCode)
		return nil, &transport.ConnClosedError{Code: failCode}
	}

	s.mu.Lock()
	if s.state == stateClosed {
		s.mu.Unlock()
		ctl.Close(wire.Closing, true)
		return nil, ErrStackClosed
	}
	p := &PendingConn{
		stack:     s,
		id:        id,
		ctl:       ctl,
		record:    rec,
		protocols: protos,
	}
	s.pending[p] = struct{}{}
	s.mu.Unlock()
	return p, nil
}

// Dial connects to target's QUIC endpoints in order, completes the control
// handshake and phase-3 validation, and admits the connection under the
// duplicate rule. If target already has an active connection, Dial updates its
// record if target has a higher Seq and returns nil.
//
// Dial does not coalesce concurrent calls to the same peer.
func (s *Stack) Dial(ctx context.Context, target *enr.Record) error {
	if target == nil {
		return errors.New("nil target record")
	}
	id := target.PeerID()
	if id == s.transport.PeerID() {
		return errors.New("cannot connect to self")
	}
	endpoints := target.QUIC()
	if len(endpoints) == 0 {
		return errors.New("record has no QUIC endpoints")
	}

	s.mu.Lock()
	if s.state != stateStarted {
		state := s.state
		s.mu.Unlock()
		if state == stateClosed {
			return ErrStackClosed
		}
		return errors.New("stack not started")
	}
	if pc := s.peers[id]; pc != nil {
		pc.updateRecord(target)
		s.mu.Unlock()
		return nil
	}
	s.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return err
	}

	bound, cleanup := joinContext(ctx, s.ctx)
	defer cleanup()

	var failures []error
	for _, ep := range endpoints {
		if s.ctx.Err() != nil {
			return ErrStackClosed
		}
		if ctx.Err() != nil {
			failures = append(failures, ctx.Err())
			break
		}

		conn, err := s.transport.Dial(bound, net.UDPAddrFromAddrPort(ep), id)
		if err != nil {
			if s.ctx.Err() != nil {
				return ErrStackClosed
			}
			failures = append(failures, err)
			if errors.Is(err, transport.ErrDialLegacyPeer) || ctx.Err() != nil {
				break
			}
			continue
		}

		ctl, hello, err := s.control.Handshake(bound, conn)
		if err != nil {
			if s.ctx.Err() != nil {
				return ErrStackClosed
			}
			failures = append(failures, err)
			if ctx.Err() != nil {
				break
			}
			continue
		}

		rec, protos, failCode := s.validateHello(id, hello)
		if failCode != wire.Unspecified {
			s.reject(ctl, failCode)
			failures = append(failures, &transport.ConnClosedError{Code: failCode})
			continue
		}

		err = s.admit(nil, id, ctl, rec, protos, target)
		if err == nil {
			return nil
		}
		if errors.Is(err, ErrStackClosed) {
			return err
		}
		failures = append(failures, err)
	}

	if s.ctx.Err() != nil {
		return ErrStackClosed
	}
	return errors.Join(failures...)
}

// Disconnect releases any admitted connection for id with wire.Closing,
// returning once it is released. An unknown or non-admitted peer is a no-op.
func (s *Stack) Disconnect(id identity.PeerID) error {
	s.mu.Lock()
	pc := s.peers[id]
	if pc == nil {
		s.mu.Unlock()
		return nil
	}
	sent, recv := pc.conn.ConnectionStats()
	s.sent += sent
	s.received += recv
	delete(s.peers, id)
	uni, bidi := pc.closeHandlesLocked(wire.Closing, false)
	tracked := s.state != stateClosed
	if tracked {
		s.wg.Add(1)
	}
	s.mu.Unlock()

	if tracked {
		defer s.wg.Done()
	}
	resetStreams(uni, bidi, wire.Closing)
	pc.ctl.Close(wire.Closing, true)
	return nil
}

// Close aborts all undecided pending connections, closes every admitted
// connection with wire.Closing, closes every [Registration]'s peer queue,
// and waits for all stack goroutines. Idempotent.
func (s *Stack) Close() error {
	s.mu.Lock()
	if s.state == stateClosed {
		s.mu.Unlock()
		return nil
	}
	s.state = stateClosed
	s.cancel()

	pendingCtls := make([]*control.Session, 0, len(s.pending))
	for p := range s.pending {
		pendingCtls = append(pendingCtls, p.ctl)
	}
	clear(s.pending)

	closingPeers := make([]*peerConn, 0, len(s.peers))
	var (
		allUni  []*quic.ReceiveStream
		allBidi []*quic.Stream
	)
	for _, pc := range s.peers {
		sent, recv := pc.conn.ConnectionStats()
		s.sent += sent
		s.received += recv
		uni, bidi := pc.closeHandlesLocked(wire.Closing, false)
		allUni = append(allUni, uni...)
		allBidi = append(allBidi, bidi...)
		closingPeers = append(closingPeers, pc)
	}
	clear(s.peers)
	for _, reg := range s.registrations {
		reg.peers.Close()
	}
	s.mu.Unlock()

	resetStreams(allUni, allBidi, wire.Closing)
	for _, ctl := range pendingCtls {
		s.wg.Go(func() { ctl.Close(wire.Closing, true) })
	}
	for _, pc := range closingPeers {
		s.wg.Go(func() { pc.ctl.Close(wire.Closing, true) })
	}

	s.wg.Wait()
	return nil
}

func (s *Stack) updatePeerRecord(id identity.PeerID, rec *enr.Record) {
	if rec == nil {
		return
	}
	s.mu.Lock()
	if pc := s.peers[id]; pc != nil {
		pc.updateRecord(rec)
	}
	s.mu.Unlock()
}

// Stats returns snapshots of active connections sorted by local ConnID and
// cumulative QUIC traffic across closed connections. Shared connections include
// libp2p bytes.
func (s *Stack) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()

	conns := make([]ConnectionStats, 0, len(s.peers))
	for _, pc := range s.peers {
		sent, received := pc.conn.ConnectionStats()
		conns = append(conns, ConnectionStats{
			ID:            pc.id,
			Peer:          pc.peerID,
			Outbound:      pc.outbound,
			Since:         pc.since,
			BytesSent:     sent,
			BytesReceived: received,
		})
	}
	slices.SortFunc(conns, func(a, b ConnectionStats) int { return cmp.Compare(a.ID, b.ID) })

	return Stats{
		Connections:    conns,
		ClosedSent:     s.sent,
		ClosedReceived: s.received,
	}
}

// joinContext bounds wait by bound without losing ctx's deadline or cancellation.
func joinContext(ctx, bound context.Context) (context.Context, func()) {
	joined, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(bound, func() { cancel(context.Cause(bound)) })
	if bound.Err() != nil {
		cancel(context.Cause(bound))
	}
	return joined, func() { stop(); cancel(nil) }
}
