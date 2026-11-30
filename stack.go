package ethp2p

import (
	"cmp"
	"context"
	"errors"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethp2p/ethp2p/control"
	"github.com/ethp2p/ethp2p/enr"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
)

var (
	// ErrStackClosed reports operations on a closed stack.
	ErrStackClosed = errors.New("stack closed")
	// ErrDisconnected reports a Dial or PendingConn abandoned by Disconnect.
	ErrDisconnected = errors.New("connection attempt disconnected")
)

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

	// gateMu guards gates. Per-peer gates serialize teardown(old) -> publish(new)
	// outside s.mu so Registrations observe strict old-close-before-new ordering.
	gateMu sync.Mutex
	gates  map[identity.PeerID]*peerGate

	mu sync.Mutex
	// state only moves forward: stateNew, stateStarted, stateClosed.
	state         lifecycle
	registrations []*Registration // appended by Register; immutable once started
	peers         map[identity.PeerID]*peerConn
	closingConns  map[*transport.Conn]struct{}
	handshaking   map[identity.PeerID]map[*handshake]struct{}

	nextID         ConnID
	sent, received uint64
}

type peerGate struct {
	mu   sync.Mutex
	refs int
}

// handshake tracks an in-flight dial, inbound handshake, or undecided
// PendingConn so Disconnect and Stack.Close can abort it cleanly.
type handshake struct {
	id      identity.PeerID
	cancel  context.CancelFunc
	ctl     *control.Session // guarded by s.mu; set once HELLO finishes
	aborted bool             // guarded by s.mu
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
	// ENR is the optional local record sent in HELLO, signed by the
	// endpoint's identity.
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
		ENR:           c.ENR,
		HelloTimeout:  cmp.Or(c.HelloTimeout, defaultTimeout),
		HeaderTimeout: cmp.Or(c.HeaderTimeout, defaultTimeout),
	}
}

// ConnID identifies an admitted connection locally. IDs increase and are never reused.
type ConnID uint64

// ConnInfo is a snapshot of an active connection.
type ConnInfo struct {
	ID       ConnID
	Peer     identity.PeerID
	Outbound bool
	Since    time.Time
}

// NewStack binds configuration to an ethp2p transport without starting it.
func NewStack(t *transport.Ethp2pTransport, cfg Config) (*Stack, error) {
	if t == nil {
		return nil, errors.New("nil ethp2p transport")
	}
	if cfg.ENR != nil && cfg.ENR.PeerID() != t.PeerID() {
		return nil, errors.New("local record identity mismatch")
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Stack{
		transport:    t,
		config:       cfg.Effective(),
		ctx:          ctx,
		cancel:       cancel,
		gates:        make(map[identity.PeerID]*peerGate),
		peers:        make(map[identity.PeerID]*peerConn),
		closingConns: make(map[*transport.Conn]struct{}),
		handshaking:  make(map[identity.PeerID]map[*handshake]struct{}),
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

	var record []byte
	if s.config.ENR != nil {
		record = s.config.ENR.Encode()
	}

	ctl, err := control.New(s.localProtocols(), record, s.config.HelloTimeout)
	if err != nil {
		return err
	}
	s.control = ctl
	s.state = stateStarted
	return nil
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

// localProtocols runs under s.mu.
func (s *Stack) localProtocols() []wire.Protocol {
	protocols := make([]wire.Protocol, len(s.registrations))
	for i, protocol := range s.registrations {
		protocols[i] = protocol.id
	}
	slices.Sort(protocols)
	return protocols
}

func (s *Stack) lockPeer(id identity.PeerID) func() {
	s.gateMu.Lock()
	g := s.gates[id]
	if g == nil {
		g = &peerGate{}
		s.gates[id] = g
	}
	g.refs++
	s.gateMu.Unlock()

	g.mu.Lock()
	return func() {
		g.mu.Unlock()
		s.gateMu.Lock()
		g.refs--
		if g.refs == 0 {
			delete(s.gates, id)
		}
		s.gateMu.Unlock()
	}
}

func (s *Stack) registerHandshake(id identity.PeerID, cancel context.CancelFunc) (*handshake, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state == stateClosed {
		return nil, ErrStackClosed
	}
	hs := &handshake{id: id, cancel: cancel}
	set := s.handshaking[id]
	if set == nil {
		set = make(map[*handshake]struct{})
		s.handshaking[id] = set
	}
	set[hs] = struct{}{}
	return hs, nil
}

func (s *Stack) unregisterHandshake(hs *handshake) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if set := s.handshaking[hs.id]; set != nil {
		delete(set, hs)
		if len(set) == 0 {
			delete(s.handshaking, hs.id)
		}
	}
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
	hs        *handshake
	ctl       *control.Session
	record    *enr.Record
	protocols []*Registration
	decided   atomic.Bool
}

// PeerID returns the remote peer's authenticated identity.
func (p *PendingConn) PeerID() identity.PeerID { return p.hs.id }

// Record returns the peer's ENR from HELLO, or nil if absent.
func (p *PendingConn) Record() *enr.Record { return p.record }

// Protocols returns the sorted protocol numbers shared with this peer.
func (p *PendingConn) Protocols() []wire.Protocol {
	out := make([]wire.Protocol, len(p.protocols))
	for i, reg := range p.protocols {
		out[i] = reg.id
	}
	slices.Sort(out)
	return out
}

// Admit applies the duplicate rule, promotes the connection into the stack,
// starts stream header readers, and delivers [*Peer] handles to shared
// registrations.
func (p *PendingConn) Admit() error {
	if !p.decided.CompareAndSwap(false, true) {
		return errors.New("pending connection already decided")
	}
	return p.stack.admit(p.hs, p.ctl, p.record, p.protocols, nil)
}

// Reject closes the pending connection with code (sending GOAWAY) without
// notifying any registration or displacing an existing connection.
func (p *PendingConn) Reject(code wire.Code) {
	if !p.decided.CompareAndSwap(false, true) {
		return
	}
	p.stack.mu.Lock()
	aborted := p.hs.aborted
	if set := p.stack.handshaking[p.hs.id]; set != nil {
		delete(set, p.hs)
		if len(set) == 0 {
			delete(p.stack.handshaking, p.hs.id)
		}
	}
	p.stack.mu.Unlock()
	if !aborted {
		p.stack.reject(p.ctl, code)
	}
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
			if s.ctx.Err() != nil {
				return nil, ErrStackClosed
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, err
		}
		pending, err := s.handshakeInbound(bound, conn)
		if err == nil {
			return pending, nil
		}
		if s.ctx.Err() != nil {
			return nil, ErrStackClosed
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}
}

func (s *Stack) handshakeInbound(ctx context.Context, conn *transport.Conn) (*PendingConn, error) {
	hctx, cancel := context.WithCancel(ctx)
	hs, err := s.registerHandshake(conn.RemotePeerID(), cancel)
	if err != nil {
		cancel()
		conn.CloseWithCode(wire.Closing)
		return nil, err
	}

	ctl, hello, err := s.control.Handshake(hctx, conn)
	if err != nil {
		cancel()
		s.unregisterHandshake(hs)
		return nil, err
	}

	rec, protos, failCode := s.validateHello(hs.id, hello)
	if failCode != wire.Unspecified {
		cancel()
		s.unregisterHandshake(hs)
		s.reject(ctl, failCode)
		return nil, &transport.ConnClosedError{Code: failCode}
	}

	s.mu.Lock()
	if s.state == stateClosed {
		if set := s.handshaking[hs.id]; set != nil {
			delete(set, hs)
			if len(set) == 0 {
				delete(s.handshaking, hs.id)
			}
		}
		s.mu.Unlock()
		cancel()
		ctl.Close(wire.Closing, true)
		return nil, ErrStackClosed
	}
	if hs.aborted {
		if set := s.handshaking[hs.id]; set != nil {
			delete(set, hs)
			if len(set) == 0 {
				delete(s.handshaking, hs.id)
			}
		}
		s.mu.Unlock()
		cancel()
		s.reject(ctl, wire.Closing)
		return nil, ErrDisconnected
	}
	hs.ctl = ctl
	s.mu.Unlock()

	return &PendingConn{
		stack:     s,
		hs:        hs,
		ctl:       ctl,
		record:    rec,
		protocols: protos,
	}, nil
}

// Dial connects to target's QUIC endpoints in order, completes the control
// handshake and phase-3 validation, and admits the connection under the
// duplicate rule. If target already has an active connection, Dial updates its
// record if target has a higher Seq and returns nil.
//
// Unlike prior versions, Dial does not coalesce concurrent calls to the same
// peer; wrap with Dialer if coalescing is desired.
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
	switch s.state {
	case stateNew:
		s.mu.Unlock()
		return errors.New("stack not started")
	case stateClosed:
		s.mu.Unlock()
		return ErrStackClosed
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
	hctx, cancel := context.WithCancel(bound)
	defer cancel()

	hs, err := s.registerHandshake(id, cancel)
	if err != nil {
		return err
	}
	defer s.unregisterHandshake(hs)

	var failures []error
	for _, ep := range endpoints {
		s.mu.Lock()
		closed := s.state == stateClosed
		aborted := hs.aborted
		s.mu.Unlock()
		if closed {
			return ErrStackClosed
		}
		if aborted {
			return ErrDisconnected
		}
		if err := ctx.Err(); err != nil {
			failures = append(failures, err)
			break
		}

		conn, err := s.transport.Dial(hctx, net.UDPAddrFromAddrPort(ep), id)
		if err != nil {
			s.mu.Lock()
			closed = s.state == stateClosed
			aborted = hs.aborted
			s.mu.Unlock()
			if closed {
				return ErrStackClosed
			}
			if aborted {
				return ErrDisconnected
			}
			failures = append(failures, err)
			if errors.Is(err, transport.ErrDialLegacyPeer) || ctx.Err() != nil {
				break
			}
			continue
		}

		ctl, hello, err := s.control.Handshake(hctx, conn)
		if err != nil {
			s.mu.Lock()
			closed = s.state == stateClosed
			aborted = hs.aborted
			s.mu.Unlock()
			if closed {
				return ErrStackClosed
			}
			if aborted {
				return ErrDisconnected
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

		err = s.admit(hs, ctl, rec, protos, target)
		if err == nil {
			return nil
		}
		if errors.Is(err, ErrStackClosed) || errors.Is(err, ErrDisconnected) {
			return err
		}
		failures = append(failures, err)
	}

	if s.ctx.Err() != nil {
		return ErrStackClosed
	}
	s.mu.Lock()
	aborted := hs.aborted
	s.mu.Unlock()
	if aborted {
		return ErrDisconnected
	}
	return errors.Join(failures...)
}

// Disconnect aborts in-flight handshakes and pending connections for id and
// releases any active connection with wire.Closing, returning once the active
// connection is released. An unknown peer is a no-op.
func (s *Stack) Disconnect(id identity.PeerID) error {
	unlock := s.lockPeer(id)

	s.mu.Lock()
	var pendingCtls []*control.Session
	if set := s.handshaking[id]; set != nil {
		for hs := range set {
			hs.aborted = true
			hs.cancel()
			if hs.ctl != nil {
				pendingCtls = append(pendingCtls, hs.ctl)
				hs.ctl = nil
			}
		}
	}
	pc := s.peers[id]
	if pc != nil && s.state != stateClosed {
		delete(s.peers, id)
		s.closingConns[pc.conn] = struct{}{}
		s.wg.Add(1)
	}
	if s.state != stateClosed && len(pendingCtls) > 0 {
		s.wg.Add(len(pendingCtls))
	}
	closed := s.state == stateClosed
	s.mu.Unlock()

	for _, ctl := range pendingCtls {
		if closed {
			ctl.Close(wire.Closing, true)
		} else {
			go func() {
				defer s.wg.Done()
				ctl.Close(wire.Closing, true)
			}()
		}
	}

	if pc == nil {
		unlock()
		return nil
	}

	pc.teardownHandles(wire.Closing, false, wire.Closing)
	unlock()

	done := make(chan struct{})
	if closed {
		s.finishCloseConn(pc, wire.Closing, true, done)
	} else {
		go func() {
			defer s.wg.Done()
			s.finishCloseConn(pc, wire.Closing, true, done)
		}()
	}
	<-done
	return nil
}

// Close aborts all in-flight handshakes and pending connections, closes every
// admitted connection with wire.Closing, closes every [Registration]'s peer
// queue, and waits for all stack goroutines. Idempotent.
func (s *Stack) Close() error {
	s.mu.Lock()
	if s.state == stateClosed {
		s.mu.Unlock()
		return nil
	}
	s.state = stateClosed
	s.cancel()

	var pendingCtls []*control.Session
	for _, set := range s.handshaking {
		for hs := range set {
			hs.aborted = true
			hs.cancel()
			if hs.ctl != nil {
				pendingCtls = append(pendingCtls, hs.ctl)
				hs.ctl = nil
			}
		}
	}

	closingPeers := make([]*peerConn, 0, len(s.peers))
	for id, pc := range s.peers {
		delete(s.peers, id)
		s.closingConns[pc.conn] = struct{}{}
		closingPeers = append(closingPeers, pc)
	}
	regs := slices.Clone(s.registrations)
	s.wg.Add(len(closingPeers) + len(pendingCtls))
	s.mu.Unlock()

	for _, reg := range regs {
		reg.peers.Close()
	}
	for _, ctl := range pendingCtls {
		go func() {
			defer s.wg.Done()
			ctl.Close(wire.Closing, true)
		}()
	}
	for _, pc := range closingPeers {
		go func() {
			defer s.wg.Done()
			unlock := s.lockPeer(pc.peerID)
			pc.teardownHandles(wire.Closing, false, wire.Closing)
			unlock()
			s.finishCloseConn(pc, wire.Closing, true, nil)
		}()
	}

	s.wg.Wait()
	return nil
}

// Connections returns snapshots of active connections sorted by local ConnID.
func (s *Stack) Connections() []ConnInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	infos := make([]ConnInfo, 0, len(s.peers))
	for _, pc := range s.peers {
		infos = append(infos, ConnInfo{
			ID:       pc.id,
			Peer:     pc.peerID,
			Outbound: pc.outbound,
			Since:    pc.since,
		})
	}
	slices.SortFunc(infos, func(a, b ConnInfo) int { return cmp.Compare(a.ID, b.ID) })
	return infos
}

// Traffic returns cumulative QUIC traffic across committed connections, including
// released ones. Shared connections include libp2p bytes.
func (s *Stack) Traffic() (sent, received uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sent, received = s.sent, s.received
	for _, pc := range s.peers {
		a, b := pc.conn.ConnectionStats()
		sent += a
		received += b
	}
	for conn := range s.closingConns {
		a, b := conn.ConnectionStats()
		sent += a
		received += b
	}
	return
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
