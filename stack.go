package ethp2p

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/ethp2p/ethp2p/control"
	"github.com/ethp2p/ethp2p/enr"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
)

var (
	// ErrStackClosed reports Start, Register or Connect after stack closure.
	ErrStackClosed = errors.New("stack closed")
	// ErrDisconnected reports a Connect abandoned by Disconnect.
	ErrDisconnected = errors.New("connection attempt disconnected")
)

const defaultTimeout = 5 * time.Second

// Stack owns ethp2p connections, registration, the control protocol and delivery
// queues. Construct it with NewStack; its zero value is not usable. It runs
// one accept loop and one supervisor goroutine per peer; the supervisor runs
// that peer's dial and a control handshake per new connection.
type Stack struct {
	config Config

	ctx    context.Context // ends in Close; stops the accept loop and handshakes
	cancel context.CancelFunc
	// wg holds the accept loop, dials, handshakes, supervisors, control writers
	// and readers, header reads and closeConn goroutines; joined by Close.
	wg sync.WaitGroup

	transport *transport.Ethp2pTransport

	// control owns our HELLO and each connection's control session; set by Start.
	control *control.Control
	// acceptDone closes when the accept loop returns; set by Start.
	acceptDone chan struct{}

	mu sync.RWMutex
	// state only moves forward: stateNew, stateStarted, stateClosed.
	state lifecycle
	// enr is our current enr record, mutated under the lock.
	// TODO: we generate our ENR ourselves. Config takes our PrivKey, we take our addresses from the transport.
	enr           *enr.Record
	registrations []*Registration // appended by Register; immutable once serving
	peers         map[identity.PeerID]*peerSupervisor
	connections   map[*transport.Conn]struct{} // committed connections not yet released

	nextID         ConnID
	sent, received uint64
}

// lifecycle is a Stack's position in new → started → closed. It is guarded
// by Stack.mu and never moves backwards.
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
	ID   ConnID
	Peer identity.PeerID

	// TODO: these two fields move to conn.Stat() ConnStat.
	// TODO: ConnInfo disappears
	Outbound bool
	Since    time.Time
}

// NewStack binds identity and configuration to an endpoint without starting it.
func NewStack(t *transport.Ethp2pTransport, cfg Config) (*Stack, error) {
	if t == nil {
		return nil, errors.New("nil ethp2p transport")
	}
	if cfg.ENR != nil && cfg.ENR.PeerID() != t.PeerID() {
		return nil, errors.New("local record identity mismatch")
	}
	ctx, cancel := context.WithCancel(context.Background())

	ret := &Stack{
		transport:   t,
		config:      cfg.Effective(),
		ctx:         ctx,
		cancel:      cancel,
		peers:       make(map[identity.PeerID]*peerSupervisor),
		connections: make(map[*transport.Conn]struct{}),
	}
	return ret, nil
}

// Start freezes registration, fixes the HELLO every connection sends, and starts
// accepting connections. It may be called once. Listening itself begins at
// Endpoint.Start, which the application calls before Start per
// the startup choreography.
func (s *Stack) Start() error {
	// mu is held until the accept loop is in wg, so a Close that takes mu
	// next either sees the loop spawned or none at all. Listen never calls
	// back into the stack, so holding mu across it cannot deadlock.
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
	s.acceptDone = make(chan struct{})
	s.wg.Go(func() {
		defer close(s.acceptDone)
		s.acceptLoop()
	})
	return nil
}

// acceptLoop hands each inbound connection to its peer's supervisor, which runs
// the handshake, so a peer slow to send HELLO never delays the next accept.
func (s *Stack) acceptLoop() {
	for {
		conn, err := s.transport.Accept(s.ctx)
		if err != nil {
			return
		}
		s.supervise(conn)
	}
}

// supervise hands an accepted connection to its peer's supervisor, which runs
// the handshake under the stack's context, then admission. From here the
// supervisor owns the connection. If the stack is closed the connection is
// closed here instead.
func (s *Stack) supervise(conn *transport.Conn) {
	s.mu.Lock()
	if s.state == stateClosed {
		s.mu.Unlock()
		conn.CloseWithCode(wire.Closing)
		return
	}
	sup := s.supervisorFor(conn.RemotePeerID())
	sup.inbox = append(sup.inbox, func() { sup.startHandshake(s.ctx, conn, nil) })
	s.mu.Unlock()
	sup.signal()
}

// supervisorFor returns id's supervisor, starting one when needed. It runs
// under mu.
func (s *Stack) supervisorFor(id identity.PeerID) *peerSupervisor {
	sup := s.peers[id]
	if sup == nil {
		sup = &peerSupervisor{
			stack:   s,
			id:      id,
			wakeCh:  make(chan struct{}, 1),
			pending: make(map[*transport.Conn]*pendingHandshake),
		}
		s.peers[id] = sup
		s.wg.Go(sup.run)
	}
	return sup
}

// closeConn releases a connection with code in a goroutine joined by Close:
// GOAWAY_TIMEOUT bounds the GOAWAY write, so the supervisor never waits for
// it. goAway is false when the peer closed the connection or the underlying QUIC connection ended.
// done, if given, closes once the connection's traffic is accounted.
func (s *Stack) closeConn(ctl *control.Session, code wire.Code, goAway bool, done chan<- struct{}) {
	conn := ctl.Conn()
	s.wg.Go(func() {
		ctl.Close(code, goAway)
		s.mu.Lock()
		if _, ok := s.connections[conn]; ok {
			sent, received := conn.ConnectionStats()
			s.sent += sent
			s.received += received
			delete(s.connections, conn)
		}
		s.mu.Unlock()
		if done != nil {
			close(done)
		}
	})
}

// localProtocols runs under mu.
func (s *Stack) localProtocols() []wire.Protocol {
	protocols := make([]wire.Protocol, len(s.registrations))
	for i, protocol := range s.registrations {
		protocols[i] = protocol.id
	}
	slices.Sort(protocols)
	return protocols
}

// Disconnect abandons the peer's dial and releases its connection, returning once
// the connection is released. Handshakes in progress with the peer are
// cancelled and their connections rejected, but may still be releasing when
// Disconnect returns. Marking the dial record disconnected keeps an outbound
// dial that completes afterwards from being accepted; a dial started later
// gets a fresh record and is unaffected. An unknown peer is a no-op.
func (s *Stack) Disconnect(id identity.PeerID) error {
	s.mu.Lock()
	sup := s.peers[id]
	if sup == nil {
		s.mu.Unlock()
		return nil
	}
	if d := sup.dial; d != nil && d.state == dialInFlight {
		d.state = dialDisconnected
		d.cancel()
	}
	done := make(chan struct{})
	sup.inbox = append(sup.inbox, func() {
		sup.cancelPending()
		sup.dropConn(wire.Closing, true, done)
	})
	s.mu.Unlock()
	sup.signal()
	<-done
	return nil
}

// Close releases every connection without closing the endpoint or socket, then joins
// every stack goroutine. It is idempotent: later calls return nil at once.
// The phases are sequenced: cancel stops the accept loop and handshakes,
// the accept loop (the only handshake spawner) is joined, supervisors are
// signalled to drop their connections, and only then is wg joined - so no
// goroutine can be added to wg while Close waits on it.
func (s *Stack) Close() error {
	s.mu.Lock()
	if s.state == stateClosed {
		s.mu.Unlock()
		return nil
	}
	s.state = stateClosed
	s.cancel()
	acceptDone := s.acceptDone
	var sups []*peerSupervisor
	for _, sup := range s.peers {
		if d := sup.dial; d != nil {
			d.cancel()
		}
		sup.inbox = append(sup.inbox, func() { sup.dropConn(wire.Closing, true, nil) })
		sups = append(sups, sup)
	}
	s.mu.Unlock()
	if acceptDone != nil {
		<-acceptDone
	}
	for _, sup := range sups {
		sup.signal()
	}
	// Supervisors and the closeConn goroutines they start are all in wg, so
	// this also waits for every connection's release.
	s.wg.Wait()
	return nil
}

// Connections returns snapshots of active connections sorted by local ConnID.
func (s *Stack) Connections() []ConnInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	var infos []ConnInfo
	for _, sup := range s.peers {
		if sup.info != nil {
			infos = append(infos, *sup.info)
		}
	}
	slices.SortFunc(infos, func(a, b ConnInfo) int { return cmp.Compare(a.ID, b.ID) })
	return infos
}

// Traffic returns cumulative QUIC traffic across committed connections, including
// released ones. Shared connections include libp2p bytes.
//
// TODO: rename to Stats, and return a copy of all connection stats, maybe with a custom type []ConnectionStats with Totals().
func (s *Stack) Traffic() (sent, received uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sent, received = s.sent, s.received
	for conn := range s.connections {
		a, b := conn.ConnectionStats()
		sent += a
		received += b
	}
	return
}

// Connect authenticates and admits a peer using the record's endpoints.
// Concurrent callers share one dial, run by the peer's supervisor for the
// first caller and ended by that caller's context. If that caller cancels, a
// live waiter may take over with a fresh dial. No dial goroutine is detached.
// TODO: rename to Dial
func (s *Stack) Connect(ctx context.Context, target *enr.Record) error {
	id := target.PeerID()
	if id == s.transport.PeerID() {
		return errors.New("cannot connect to self")
	}
	endpoints := target.QUIC()
	if len(endpoints) == 0 {
		return errors.New("record has no QUIC endpoints")
	}
	for {
		s.mu.Lock()
		switch s.state {
		case stateNew:
			s.mu.Unlock()
			return errors.New("stack not started")
		case stateClosed:
			s.mu.Unlock()
			return ErrStackClosed
		}
		// TODO: wth is this? if we have a supervisor, a dial attempt with an ENR does not update the ENR.
		if sup := s.peers[id]; sup != nil && sup.info != nil {
			sup.updateRecord(target)
			s.mu.Unlock()
			return nil
		}
		if err := ctx.Err(); err != nil {
			s.mu.Unlock()
			return err
		}
		// The supervisor stays until the dial ends, so Disconnect and the
		// dial's events always find it.
		sup := s.supervisorFor(id)
		if d := sup.dial; d != nil {
			s.mu.Unlock()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-d.done:
			}
			s.mu.Lock()
			if sup := s.peers[id]; sup != nil && sup.info != nil {
				sup.updateRecord(target)
				s.mu.Unlock()
				return nil
			}
			closed := s.state == stateClosed
			s.mu.Unlock()
			if closed {
				return ErrStackClosed
			}
			if d.state == dialDriverGone && ctx.Err() == nil {
				continue
			}
			return d.err
		}
		dialCtx, cancel := context.WithCancel(ctx)
		d := &dialAttempt{rec: target, endpoints: endpoints, ctx: dialCtx, cancel: cancel, done: make(chan struct{})}
		sup.dial = d
		sup.inbox = append(sup.inbox, func() { sup.dialNext(d) })
		s.mu.Unlock()
		sup.signal()
		// dialCtx derives from ctx, so a cancelled caller ends the dial and
		// done closes without a second case here.
		<-d.done
		return d.err
	}
}
