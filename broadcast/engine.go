package broadcast

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/identity"
)

var (
	// ErrClosed reports operations on a closed [Engine] or [Topic].
	ErrClosed = errors.New("broadcast: closed")
	// ErrNotWanted may be returned by [TopicConfig.Admit] to refuse an offer without peer fault.
	ErrNotWanted = errors.New("broadcast: not wanted")
	// ErrExpired reports [Delivery.Accept] called after the object's ServeUntil deadline.
	ErrExpired = errors.New("broadcast: expired")
	// ErrRetired reports [Delivery.Accept] or [Topic.Publish] on a retired object.
	ErrRetired = errors.New("broadcast: retired")
	// ErrDuplicate reports [Engine.Join] for a topic already joined on this engine.
	ErrDuplicate = errors.New("broadcast: topic already joined")
	// ErrOverloaded reports that local MaxPending, MaxBytes, or MaxActivePerTopic capacity is full.
	ErrOverloaded = errors.New("broadcast: overloaded")
)

const defaultServeTTL = 30 * time.Second

// TopicID names a broadcast topic.
type TopicID string

// ObjectID uniquely identifies a broadcast object within a topic.
type ObjectID [32]byte

// Object is a payload published onto a [Topic].
type Object struct {
	ID   ObjectID
	Data []byte
}

// RelayMode controls when an inbound object may be forwarded to peers.
type RelayMode uint8

const (
	// AfterValidation buffers inbound pieces until decoded and accepted via [Delivery.Accept].
	AfterValidation RelayMode = iota
	// VerifiedCutThrough forwards each inbound piece once Admit and Session.Verify pass.
	VerifiedCutThrough
)

// Limits configures resource bounds and telemetry for an [Engine].
type Limits struct {
	MaxObjectSize      int // default 16 MiB
	MaxOutboundPerPeer int // default 8 concurrent uni streams
	MaxActivePerTopic  int // default 256
	MaxVerifyWorkers   int // default GOMAXPROCS
	MaxDecodeWorkers   int // default max(2, GOMAXPROCS/2)
	Observer           Observer
}

// Offer describes an unknown inbound object presented to [TopicConfig.Admit]
// before reading its payload body.
type Offer struct {
	From       identity.PeerID
	ID         ObjectID
	Size       uint32
	Commitment [32]byte
	SchemeID   uint8
	Params     []byte
	Evidence   []byte
}

// TopicConfig configures a joined [Topic].
type TopicConfig struct {
	Scheme     Scheme
	Relay      RelayMode
	Admit      func(context.Context, Offer) (serveUntil time.Time, err error) // required for VerifiedCutThrough; nil = default 30s TTL for AfterValidation
	MaxPending int                                                            // default 32
	MaxBytes   int                                                            // default 64 MiB
	Priority   int                                                            // higher = strictly preferred on busy peers
	OnFault    func(Fault)                                                    // optional reliable fault callback (invoked off-actor; must not call Topic.Close synchronously)
}

// PublishOptions configures one [Topic.Publish] call.
type PublishOptions struct {
	ServeUntil time.Time
	Evidence   []byte
	Attest     func(context.Context, Manifest) ([]byte, error) // optional, called post-Encode
}

type decodeJob struct {
	topic  *Topic
	sessID uint64
	objID  ObjectID
	sess   Session
}

// Engine multiplexes broadcast [Topic]s over an [ethp2p.Stack] registration for [Protocol].
type Engine struct {
	reg       *ethp2p.Registration
	limits    Limits
	obs       Observer
	verifySem chan struct{}

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu     sync.Mutex
	closed bool
	topics map[TopicID]*Topic
	peers  map[PeerKey]*peer

	decodeMu     sync.Mutex
	decodeClosed bool
	decodeActive int
	decodeQ      []decodeJob
}

// New registers [Protocol] on stack and starts accepting broadcast peers.
func New(stack *ethp2p.Stack, limits Limits) (*Engine, error) {
	if stack == nil {
		return nil, errors.New("broadcast: nil stack")
	}
	if min(limits.MaxObjectSize, limits.MaxOutboundPerPeer, limits.MaxActivePerTopic, limits.MaxVerifyWorkers, limits.MaxDecodeWorkers) < 0 {
		return nil, errors.New("broadcast: negative limit")
	}
	limits.MaxObjectSize = cmp.Or(limits.MaxObjectSize, defaultMaxObjectSize)
	limits.MaxOutboundPerPeer = cmp.Or(limits.MaxOutboundPerPeer, defaultOutboundSlotsPerPeer)
	limits.MaxActivePerTopic = cmp.Or(limits.MaxActivePerTopic, defaultMaxActivePerTopic)
	limits.MaxVerifyWorkers = cmp.Or(limits.MaxVerifyWorkers, max(1, runtime.GOMAXPROCS(0)))
	limits.MaxDecodeWorkers = cmp.Or(limits.MaxDecodeWorkers, max(2, runtime.GOMAXPROCS(0)/2))

	reg, err := stack.Register(Protocol)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	e := &Engine{
		reg: reg, limits: limits, obs: limits.Observer,
		verifySem: make(chan struct{}, limits.MaxVerifyWorkers),
		ctx:       ctx, cancel: cancel,
		topics: make(map[TopicID]*Topic), peers: make(map[PeerKey]*peer),
	}
	e.wg.Go(e.acceptPeers)
	return e, nil
}

// Join joins topic id with cfg, announces subscription to connected peers, and
// starts the topic's single-goroutine actor.
func (e *Engine) Join(id TopicID, cfg TopicConfig) (*Topic, error) {
	if len(id) == 0 || len(id) > maxTopicIDLen || cfg.Scheme == nil ||
		(cfg.Relay != AfterValidation && cfg.Relay != VerifiedCutThrough) ||
		cfg.MaxPending < 0 || cfg.MaxBytes < 0 {
		return nil, fmt.Errorf("broadcast: invalid topic config for %q", id)
	}
	if cfg.Relay == VerifiedCutThrough && cfg.Admit == nil {
		return nil, fmt.Errorf("broadcast: VerifiedCutThrough for %q requires non-nil Admit", id)
	}
	cfg.MaxPending = cmp.Or(cfg.MaxPending, defaultMaxPending)
	cfg.MaxBytes = cmp.Or(cfg.MaxBytes, defaultMaxBytes)

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil, ErrClosed
	}
	if _, exists := e.topics[id]; exists {
		e.mu.Unlock()
		return nil, ErrDuplicate
	}
	t := newTopic(e, id, cfg)
	e.topics[id] = t
	e.recomputeUrgenciesLocked()
	peers := slices.Collect(maps.Values(e.peers))
	e.wg.Go(t.run)
	e.mu.Unlock()

	for _, p := range peers {
		p.sendControl(true, id)
		if p.isRemoteSubscribed(id) {
			t.post(func() { t.onPeerJoin(p) })
		}
	}
	return t, nil
}

// Close shuts down the engine, closes all joined topics, stops all peer routes,
// and joins every spawned goroutine. It is idempotent and safe in both
// Engine-before-Stack and Stack-before-Engine close orders.
func (e *Engine) Close() error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		e.wg.Wait()
		return nil
	}
	e.closed = true
	e.cancel()
	topics := slices.Collect(maps.Values(e.topics))
	peers := slices.Collect(maps.Values(e.peers))
	clear(e.topics)
	e.mu.Unlock()

	e.decodeMu.Lock()
	e.decodeClosed, e.decodeQ = true, nil
	e.decodeMu.Unlock()

	for _, t := range topics {
		t.shutdown(false)
	}
	for _, p := range peers {
		p.close()
	}
	e.wg.Wait()
	return nil
}

func (e *Engine) acceptPeers() {
	for {
		ep, err := e.reg.AcceptPeer(e.ctx)
		if err != nil {
			return
		}
		e.mu.Lock()
		if e.closed {
			e.mu.Unlock()
			ep.Stop()
			return
		}
		p := newPeer(e, ep, slices.Collect(maps.Keys(e.topics)))
		e.peers[p.key] = p
		e.wg.Go(p.run)
		e.mu.Unlock()
	}
}

func (e *Engine) topic(id TopicID) *Topic {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.topics[id]
}

func (e *Engine) removeTopic(t *Topic) []*peer {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.topics[t.id] == t {
		delete(e.topics, t.id)
		e.recomputeUrgenciesLocked()
	}
	return slices.Collect(maps.Values(e.peers))
}

func (e *Engine) removePeer(key PeerKey) []*Topic {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.peers, key)
	return slices.Collect(maps.Values(e.topics))
}

// recomputeUrgenciesLocked maps distinct Topic.Priority values monotonically
// onto RFC 9218 urgencies 1..7 (reserving 0 for peer control streams).
func (e *Engine) recomputeUrgenciesLocked() {
	if len(e.topics) == 0 {
		return
	}
	prios := make([]int, 0, len(e.topics))
	for _, t := range e.topics {
		prios = append(prios, t.cfg.Priority)
	}
	slices.Sort(prios)
	slices.Reverse(prios)
	prios = slices.Compact(prios)
	for _, t := range e.topics {
		if len(prios) == 1 {
			t.urgency.Store(3)
			continue
		}
		u := int32(1 + slices.Index(prios, t.cfg.Priority)*6/(len(prios)-1))
		t.urgency.Store(min(max(u, 1), 7))
	}
}

func (e *Engine) enqueueDecode(job decodeJob) {
	e.decodeMu.Lock()
	if !e.decodeClosed {
		e.decodeQ = append(e.decodeQ, job)
		if e.decodeActive < e.limits.MaxDecodeWorkers {
			e.decodeActive++
			e.wg.Go(e.runDecodeWorker)
		}
	}
	e.decodeMu.Unlock()
}

func (e *Engine) runDecodeWorker() {
	for {
		e.decodeMu.Lock()
		if e.decodeClosed || len(e.decodeQ) == 0 {
			e.decodeActive--
			e.decodeMu.Unlock()
			return
		}
		job := popHead(&e.decodeQ)
		e.decodeMu.Unlock()
		if job.topic.ctx.Err() != nil {
			continue
		}
		data, err := job.sess.Decode(job.topic.ctx)
		job.topic.post(func() { job.topic.onDecodeDone(job.sessID, job.objID, data, err) })
	}
}

func joinContext(a, b context.Context) (context.Context, func()) {
	joined, cancel := context.WithCancel(a)
	stop := context.AfterFunc(b, cancel)
	if b.Err() != nil {
		cancel()
	}
	return joined, func() { stop(); cancel() }
}
