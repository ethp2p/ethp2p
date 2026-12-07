package broadcast

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/internal/ctxjoin"
	"github.com/ethp2p/ethp2p/schedule"
	"github.com/ethp2p/ethp2p/wire"
)

const (
	topicInboxCap        = 256
	maxRetiredEntries    = 4096
	maxUnverifiedPerPeer = 4
)

type sessionState uint8

const (
	sessReceiving sessionState = iota
	sessDecoding
	sessPending
	sessServing
)

type objSession struct {
	id              uint64
	objID           ObjectID
	manifest        Manifest
	evidence        []byte
	schemeSess      Session
	state           sessionState
	serveable       bool
	reserved        bool
	reservedBytes   int
	initiator       PeerKey
	unverified      bool
	unverifiedBytes int
	inFlightReaders int
	readers         map[int]*pieceReservation
	serveUntil      time.Time
	span            *schedule.Span
	stopped         atomic.Bool
	peerDone        map[PeerKey]bool
	suppliers       map[identity.PeerID]struct{}
}

type unresolvedEntry struct {
	id         ObjectID
	serveUntil time.Time
	state      *atomic.Uint32
}

type admitEntry struct {
	token         uint64
	initiator     PeerKey
	reservedBytes int
	done          chan struct{}
}

type inAction uint8

const (
	inActionAccept inAction = iota
	inActionAdmit
	inActionWaitAdmit
	inActionReject
	inActionFault
)

type inboundCheck struct {
	action     inAction
	sessID     uint64
	admitToken uint64
	verifier   Session
	serveUntil time.Time
	waitCh     chan struct{}
	leaseUntil time.Time
	code       wire.Code
	faultKind  FaultKind
	err        error
}

// Topic is one broadcast topic managed by a single-goroutine actor.
type Topic struct {
	engine  *Engine
	id      TopicID
	cfg     TopicConfig
	urgency atomic.Int32

	ctx      context.Context
	cancel   context.CancelFunc
	stopCh   chan struct{}
	done     chan struct{}
	inbox    chan func()
	recvWake chan struct{}

	faultWG   sync.WaitGroup
	faults    *faultDispatcher
	closeOnce sync.Once
	statsMu   sync.Mutex
	lastStats TopicStats

	// Actor-owned state (touched exclusively by Topic.run).
	nextID                uint64
	members               map[PeerKey]*peer
	sessions              map[ObjectID]*objSession
	admitting             map[ObjectID]*admitEntry
	unverifiedByPeer      map[PeerKey]int
	unverifiedBytesByPeer map[PeerKey]int
	retired               map[ObjectID]time.Time
	pending               []*Delivery
	pendingBytes          int
	inFlightSlots         int
	inFlightBytes         int
	deliveries            map[uint64]unresolvedEntry
	unresolvedCnt         int
	writeRetries          map[writeRetry]time.Time
	nextWriteRetry        time.Time
	stats                 TopicStats
}

func newTopic(e *Engine, id TopicID, cfg TopicConfig) *Topic {
	ctx, cancel := context.WithCancel(e.ctx)
	t := &Topic{
		engine: e, id: id, cfg: cfg, ctx: ctx, cancel: cancel,
		stopCh: make(chan struct{}), done: make(chan struct{}),
		inbox: make(chan func(), topicInboxCap), recvWake: make(chan struct{}, 1),
		members: make(map[PeerKey]*peer), sessions: make(map[ObjectID]*objSession),
		admitting: make(map[ObjectID]*admitEntry), unverifiedByPeer: make(map[PeerKey]int),
		unverifiedBytesByPeer: make(map[PeerKey]int), retired: make(map[ObjectID]time.Time),
		deliveries: make(map[uint64]unresolvedEntry),
	}
	t.urgency.Store(3)
	t.faults = newFaultDispatcher(cfg.OnFault, &t.faultWG)
	return t
}

// ID returns this topic's identifier.
func (t *Topic) ID() TopicID { return t.id }

// Publish encodes obj off-actor, runs optional [PublishOptions.Attest], and
// registers the object for serving until opts.ServeUntil. It copies obj.Data
// before returning and does not echo locally to [Topic.Receive].
//
// When ctx carries a [schedule.Span], the object's outbound piece sends adopt
// the span's live RFC 9218 urgency and shared rate budget; unless the caller
// sets opts.ServeUntil explicitly, the span's deadline becomes the serving
// window.
func (t *Topic) Publish(ctx context.Context, obj Object, opts PublishOptions) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if t.ctx.Err() != nil {
		return ErrClosed
	}
	if len(obj.Data) > t.engine.limits.MaxObjectSize || len(opts.Evidence) > maxEvidenceLen {
		return errBodyTooLarge
	}
	span := schedule.FromContext(ctx)

	manifest, sess, err := t.cfg.Scheme.Encode(obj.ID, bytes.Clone(obj.Data))
	if err != nil {
		return err
	}
	if manifest.SchemeID != t.cfg.Scheme.ID() {
		return fmt.Errorf("broadcast: scheme encode ID mismatch (%d != %d)", manifest.SchemeID, t.cfg.Scheme.ID())
	}

	evidence := bytes.Clone(opts.Evidence)
	if opts.Attest != nil {
		attestCtx, cleanup := ctxjoin.Join(ctx, t.ctx)
		ev, err := opts.Attest(attestCtx, manifest)
		cleanup()
		if err != nil {
			if t.ctx.Err() != nil {
				return ErrClosed
			}
			return err
		}
		if len(ev) > maxEvidenceLen {
			return errBodyTooLarge
		}
		evidence = bytes.Clone(ev)
	}

	serveUntil := opts.ServeUntil
	if serveUntil.IsZero() {
		serveUntil = time.Now().Add(defaultServeTTL)
		// A consensus span bounds how long the object is worth serving;
		// keep an explicit ServeUntil independent of that in-flight window.
		if dl, ok := span.Deadline(); ok {
			serveUntil = dl
		}
	}
	var pubErr error
	if !t.call(ctx, func() { pubErr = t.publishActor(obj.ID, manifest, sess, evidence, serveUntil, span) }) {
		return cmp.Or(ctx.Err(), ErrClosed)
	}
	return pubErr
}

// Receive waits for the next decoded inbound [Delivery]. If ctx is cancelled,
// no queued delivery is dropped and its pending reservation remains intact.
func (t *Topic) Receive(ctx context.Context) (*Delivery, error) {
	woke := false
	for {
		var d *Delivery
		ok := t.call(ctx, func() {
			if len(t.pending) == 0 {
				return
			}
			if ctx.Err() != nil {
				signalNonBlocking(t.recvWake)
				return
			}
			d = popHead(&t.pending)
			t.pendingBytes -= d.size
			t.stats.Delivered++
			if len(t.pending) > 0 {
				signalNonBlocking(t.recvWake)
			}
		})
		if d != nil {
			return d, nil
		}
		if !ok {
			if woke && t.ctx.Err() == nil {
				signalNonBlocking(t.recvWake)
			}
			return nil, cmp.Or(ctx.Err(), ErrClosed)
		}
		woke = false
		select {
		case <-t.recvWake:
			woke = true
		case <-t.done:
			return nil, ErrClosed
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// Retire stops serving id, cancels in-flight outbound sends for id, and
// suppresses late inbound pieces for id.
func (t *Topic) Retire(id ObjectID) {
	t.call(context.Background(), func() { t.retireActor(id, time.Now()) })
}

// Peers returns the connected peers currently subscribed to this topic.
func (t *Topic) Peers() []identity.PeerID {
	var out []identity.PeerID
	t.call(context.Background(), func() {
		seen := make(map[identity.PeerID]struct{}, len(t.members))
		for _, m := range t.members {
			seen[m.id] = struct{}{}
		}
		out = slices.Sorted(maps.Keys(seen))
	})
	return out
}

// Stats returns a point-in-time snapshot of this topic's counters and gauges.
func (t *Topic) Stats() TopicStats {
	var st TopicStats
	if t.call(context.Background(), func() { t.evictExpired(time.Now()); st = t.snapshotStats() }) {
		return st
	}
	t.statsMu.Lock()
	defer t.statsMu.Unlock()
	return t.lastStats
}

// Close unsubscribes from the topic, stops its actor, drains queued faults, and
// cancels in-flight sends. It is idempotent. Callers must not invoke Close
// synchronously inside [TopicConfig.OnFault].
func (t *Topic) Close() error { t.shutdown(true); return nil }

func (t *Topic) shutdown(notifyPeers bool) {
	t.closeOnce.Do(func() {
		peers := t.engine.removeTopic(t)
		t.cancel()
		close(t.stopCh)
		if notifyPeers {
			for _, p := range peers {
				p.cancelTopic(t.id)
				p.sendControl(false, t.id)
			}
		}
	})
	<-t.done
	t.faults.close()
	t.faultWG.Wait()
}

func (t *Topic) emitFault(peer identity.PeerID, obj ObjectID, kind FaultKind, err error) {
	t.faults.emit(Fault{Peer: peer, Topic: t.id, Object: obj, Kind: kind, Err: err})
}

func (t *Topic) post(fn func()) bool {
	select {
	case t.inbox <- fn:
		return true
	case <-t.done:
		return false
	}
}

func (t *Topic) call(ctx context.Context, fn func()) bool {
	if ctx.Err() != nil {
		return false
	}
	done := make(chan struct{})
	select {
	case t.inbox <- func() { fn(); close(done) }:
	case <-t.done:
		return false
	case <-ctx.Done():
		return false
	}
	select {
	case <-done:
		return true
	case <-t.done:
		return false
	}
}

func (t *Topic) run() {
	var timer *time.Timer
	var timerCh <-chan time.Time
	defer func() {
		if timer != nil {
			timer.Stop()
		}
		for _, sess := range t.sessions {
			sess.stopped.Store(true)
		}
		for _, ad := range t.admitting {
			close(ad.done)
		}
		clear(t.admitting)
		for _, m := range t.members {
			m.cancelTopic(t.id)
		}
		t.statsMu.Lock()
		t.lastStats = t.snapshotStats()
		t.statsMu.Unlock()
		clear(t.deliveries)
		clear(t.sessions)
		clear(t.writeRetries)
		t.pending = nil
		t.pendingBytes = 0
		close(t.done)
	}()

	resetTimer := func() {
		if timer != nil {
			timer.Stop()
			timer, timerCh = nil, nil
		}
		if next, ok := t.earliestExpiry(); ok {
			timer = time.NewTimer(max(time.Until(next), 0))
			timerCh = timer.C
		}
	}
	for {
		select {
		case <-t.stopCh:
			return
		case <-timerCh:
			now := time.Now()
			t.evictExpired(now)
			t.retryWrites(now)
			resetTimer()
		case fn := <-t.inbox:
			fn()
			resetTimer()
		}
	}
}

func (t *Topic) onPeerJoin(p *peer) {
	if p.ctx.Err() != nil || !p.isRemoteSubscribed(t.id) {
		return
	}
	t.members[p.key] = p
	hasWork := false
	for _, sess := range t.sessions {
		if p.hasEarlyEnough(t.id, sess.objID) {
			sess.peerDone[p.key] = true
		} else if sess.serveable {
			hasWork = true
		}
	}
	if hasWork {
		p.notifyTopicReady(t)
	}
}

func (t *Topic) onPeerLeave(key PeerKey) {
	delete(t.members, key)
	for _, sess := range t.sessions {
		delete(sess.peerDone, key)
		sess.schemeSess.Detach(key)
		if sess.serveable {
			t.wakeEligible(sess)
		}
	}
}

func (t *Topic) publishActor(id ObjectID, m Manifest, schemeSess Session, ev []byte, serveUntil time.Time, span *schedule.Span) error {
	t.evictExpired(time.Now())
	if _, ret := t.retired[id]; ret {
		return ErrRetired
	}
	if existing := t.sessions[id]; existing != nil {
		if existing.manifest.Commitment != m.Commitment {
			return fmt.Errorf("broadcast: conflicting commitment for %x", id[:4])
		}
		if span != nil {
			// A republish may scope the same object to a newer consensus span.
			existing.span = span
		}
		if serveUntil.After(existing.serveUntil) {
			existing.serveUntil = serveUntil
		}
		if existing.state == sessReceiving || existing.state == sessDecoding {
			t.cancelPieceReaders(existing)
			t.clearUnverified(existing)
			t.releaseReservation(existing)
			existing.schemeSess, existing.evidence = schemeSess, ev
			for _, p := range t.members {
				p.sendEnough(t.id, id)
			}
		}
		if !existing.serveable || existing.state != sessServing {
			existing.serveable, existing.state = true, sessServing
			t.wakeAllMembers()
		}
		return nil
	}
	if len(t.sessions)+len(t.admitting) >= t.engine.limits.MaxActivePerTopic {
		return ErrOverloaded
	}
	t.installSession(id, m, ev, schemeSess, sessServing, true, serveUntil, false, 0).span = span
	t.stats.Published++
	if t.engine.obs != nil {
		t.engine.obs.OnPublish(t.id, id, int(m.ObjectLength))
	}
	t.wakeAllMembers()
	return nil
}

func (t *Topic) checkInbound(p *peer, m Manifest, pieceHeader []byte, reader *pieceReader) inboundCheck {
	t.evictExpired(time.Now())
	objID := m.ObjectID
	if _, ret := t.retired[objID]; ret {
		p.sendEnough(t.id, objID)
		return inboundCheck{action: inActionReject, code: Redundant}
	}
	if sess := t.sessions[objID]; sess != nil {
		if sess.manifest.Commitment != m.Commitment ||
			sess.manifest.ObjectLength != m.ObjectLength ||
			!bytes.Equal(sess.manifest.Params, m.Params) {
			return inboundCheck{
				action: inActionFault, code: wire.Refused,
				faultKind: FaultBadOffer, err: errors.New("broadcast: conflicting manifest"),
			}
		}
		if sess.state != sessReceiving {
			p.sendEnough(t.id, objID)
			return inboundCheck{action: inActionReject, code: Redundant}
		}
		if !sess.schemeSess.Wants(pieceHeader) {
			return inboundCheck{action: inActionReject, code: Redundant}
		}
		return t.acceptReader(sess, pieceHeader, reader)
	}
	if ad := t.admitting[objID]; ad != nil {
		return inboundCheck{action: inActionWaitAdmit, waitCh: ad.done}
	}

	objBytes := int(m.ObjectLength)
	unverifiedCap := 1
	if t.members[p.key] != nil {
		unverifiedCap = min(maxUnverifiedPerPeer, t.cfg.MaxPending)
	}
	peerByteOver := t.cfg.MaxPending > maxUnverifiedPerPeer &&
		t.unverifiedBytesByPeer[p.key] > 0 &&
		t.unverifiedBytesByPeer[p.key]+objBytes > t.cfg.MaxBytes/2
	if t.unverifiedByPeer[p.key] >= unverifiedCap ||
		peerByteOver ||
		t.inFlightSlots+len(t.pending)+1 > t.cfg.MaxPending ||
		t.inFlightBytes+t.pendingBytes+objBytes > t.cfg.MaxBytes ||
		len(t.sessions)+len(t.admitting)+1 > t.engine.limits.MaxActivePerTopic {
		t.stats.RefusedOverloaded++
		return inboundCheck{action: inActionReject, code: wire.Refused}
	}
	t.nextID++
	t.inFlightSlots++
	t.inFlightBytes += objBytes
	t.unverifiedByPeer[p.key]++
	t.unverifiedBytesByPeer[p.key] += objBytes
	t.admitting[objID] = &admitEntry{token: t.nextID, initiator: p.key, reservedBytes: objBytes, done: make(chan struct{})}
	return inboundCheck{action: inActionAdmit, admitToken: t.nextID}
}

func (t *Topic) finishAdmit(
	p *peer,
	head inboundHead,
	token uint64,
	schemeSess Session,
	serveUntil time.Time,
	err error,
	reader *pieceReader,
) inboundCheck {
	objID := head.manifest.ObjectID
	ad := t.admitting[objID]
	if ad == nil || ad.token != token {
		return inboundCheck{action: inActionReject, code: Redundant}
	}
	delete(t.admitting, objID)
	defer close(ad.done)

	_, retired := t.retired[objID]
	var code wire.Code
	switch {
	case err != nil:
		code = wire.Refused
	case retired || t.sessions[objID] != nil || !serveUntil.After(time.Now()):
		code = Redundant
	case p.ctx.Err() != nil:
		code = wire.Closing
	case !schemeSess.Wants(head.pieceHeader):
		code = Redundant
	}
	if code != wire.Unspecified {
		t.inFlightSlots--
		t.inFlightBytes -= ad.reservedBytes
		t.releaseUnverifiedPeer(ad.initiator, ad.reservedBytes)
		return inboundCheck{action: inActionReject, code: code}
	}
	m := head.manifest
	m.Params = bytes.Clone(m.Params)
	sess := t.installSession(objID, m, bytes.Clone(head.evidence), schemeSess, sessReceiving, false, serveUntil, true, ad.reservedBytes)
	sess.initiator = ad.initiator
	sess.unverified = true
	sess.unverifiedBytes = ad.reservedBytes
	return t.acceptReader(sess, head.pieceHeader, reader)
}

func (t *Topic) onReaderDone(sessID uint64, objID ObjectID, reader *pieceReader) {
	sess := t.sessions[objID]
	if sess == nil || sess.id != sessID {
		return
	}
	t.releaseReader(sess, reader, false)
	t.dropIfUnverifiedIdle(sess)
}

func (t *Topic) dropIfUnverifiedIdle(sess *objSession) {
	if sess.state == sessReceiving && len(sess.suppliers) == 0 && sess.inFlightReaders == 0 {
		t.dropSession(sess.objID)
	}
}

func (t *Topic) onPieceVerified(sessID uint64, objID ObjectID, p *peer, piece Piece, rawBytes int, reader *pieceReader) {
	sess := t.sessions[objID]
	if sess == nil || sess.id != sessID || !sess.ownsReader(reader) {
		return
	}
	if p.ctx.Err() != nil {
		t.releaseReader(sess, reader, false)
		t.dropIfUnverifiedIdle(sess)
		return
	}
	fromKey, fromID := p.key, p.id
	if sess.state != sessReceiving {
		t.releaseReader(sess, reader, false)
		if m := t.members[fromKey]; m != nil {
			m.sendEnough(t.id, objID)
		}
		if t.engine.obs != nil {
			t.engine.obs.OnPieceRecv(t.id, objID, fromID, VerdictRedundant, rawBytes)
		}
		return
	}
	t.stats.PayloadBytesRecv += uint64(rawBytes)
	verdict, decodable := sess.schemeSess.Add(fromKey, piece)
	t.releaseReader(sess, reader, verdict == VerdictAccepted)
	if t.engine.obs != nil {
		t.engine.obs.OnPieceRecv(t.id, objID, fromID, verdict, rawBytes)
	}
	if verdict == VerdictInvalid {
		t.emitFault(fromID, objID, FaultBadPieceProof, errors.New("broadcast: piece rejected by session"))
		t.dropIfUnverifiedIdle(sess)
		return
	}
	if verdict == VerdictAccepted {
		t.clearUnverified(sess)
		sess.suppliers[fromID] = struct{}{}
		if t.cfg.Relay == VerifiedCutThrough {
			sess.serveable = true
			t.wakeEligible(sess)
		}
	}
	if decodable {
		sess.state = sessDecoding
		t.cancelPieceReaders(sess)
		for _, m := range t.members {
			m.sendEnough(t.id, objID)
		}
		t.engine.enqueueDecode(decodeJob{topic: t, sessID: sess.id, objID: objID, sess: sess.schemeSess})
		return
	}
	t.dropIfUnverifiedIdle(sess)
}

func (t *Topic) onDecodeDone(sessID uint64, objID ObjectID, data []byte, err error) {
	sess := t.sessions[objID]
	if sess == nil || sess.id != sessID || sess.state != sessDecoding {
		return
	}
	if err != nil {
		sup := sess.suppliers
		t.dropSession(objID)
		if peerID, ok := singleSupplier(sup); ok {
			t.emitFault(peerID, objID, FaultInvalidObject, err)
		}
		return
	}
	t.releaseReservation(sess)
	if t.engine.obs != nil {
		t.engine.obs.OnDecoded(t.id, objID, len(data))
	}
	sess.state = sessPending
	state := new(atomic.Uint32)
	d := &Delivery{ID: objID, Data: data, topic: t, sessID: sess.id, size: len(data), serveUntil: sess.serveUntil, state: state}
	if !time.Now().Before(sess.serveUntil) {
		state.Store(delivExpired)
		t.stats.ExpiredUnresolved++
		t.dropSession(objID)
	} else {
		t.unresolvedCnt++
		t.deliveries[sess.id] = unresolvedEntry{id: objID, serveUntil: sess.serveUntil, state: state}
	}
	t.pending = append(t.pending, d)
	t.pendingBytes += d.size
	signalNonBlocking(t.recvWake)
}

func (t *Topic) pullNext(ctx context.Context, key PeerKey) (sendTask, bool) {
	var task sendTask
	var ok bool
	t.call(ctx, func() {
		t.evictExpired(time.Now())
		if _, member := t.members[key]; !member {
			return
		}
		for _, sess := range t.sessions {
			if !sess.serveable || sess.peerDone[key] {
				continue
			}
			if header, body, has := sess.schemeSess.Next(key); has {
				urgency := int8(t.urgency.Load())
				if sess.span != nil {
					// Live span urgency preempts the topic's static priority.
					urgency = int8(sess.span.Urgency())
				}
				index := -1
				var epoch uint64
				if routing, ok := sess.schemeSess.(PieceRouting); ok {
					if i, ok := routing.PieceIndex(header); ok {
						index = i
					}
				}
				if routing, ok := sess.schemeSess.(EpochRouting); ok {
					epoch = routing.ReceiverEpoch(key)
				}
				task = sendTask{
					topic: t, sessID: sess.id, sessStopped: &sess.stopped, objID: sess.objID, manifest: sess.manifest,
					evidence: sess.evidence, header: header, body: body, index: index, receiverEpoch: epoch, urgency: urgency, span: sess.span,
				}
				ok = true
				return
			}
		}
	})
	return task, ok
}

func (t *Topic) onSendDone(task sendTask, toKey PeerKey, toID identity.PeerID, res SendResult, markPeerDone bool) {
	t.stats.PayloadBytesSent += uint64(res.PayloadBytes)
	if res.Outcome != SendWritten {
		t.stats.WastedBytesSent += uint64(res.PayloadBytes)
	}
	if t.engine.obs != nil {
		t.engine.obs.OnPieceSent(t.id, task.objID, toID, res.Outcome, res.PayloadBytes)
	}
	if sess := t.sessions[task.objID]; sess != nil && sess.id == task.sessID {
		if markPeerDone {
			sess.peerDone[toKey] = true
		}
		if routing, ok := sess.schemeSess.(EpochRouting); ok {
			routing.SentInEpoch(toKey, task.header, res, task.receiverEpoch)
		} else {
			sess.schemeSess.Sent(toKey, task.header, res)
		}
		if sess.serveable {
			if res.Outcome != SendWritten {
				// Releasing an in-flight credit may unblock other peers whose
				// outbound loops went idle while ForwardMultiplier was full.
				t.wakeEligible(sess)
			} else if m := t.members[toKey]; m != nil && !sess.peerDone[toKey] {
				t.watchWrite(sess, toKey, task.header)
				m.notifyTopicReady(t)
			}
		}
	}
}

func (t *Topic) applyVerdict(d *Delivery, kind verdictKind, rejectErr error) error {
	now := time.Now()
	t.evictExpired(now)
	_, present := t.deliveries[d.sessID]
	delete(t.deliveries, d.sessID)
	if !present {
		return cmp.Or(d.terminalErr(), ErrExpired)
	}
	t.unresolvedCnt--
	sess := t.sessions[d.ID]
	if kind == verdictAccept {
		if sess == nil || sess.id != d.sessID {
			d.state.Store(delivRetired)
			return ErrRetired
		}
		sess.state, sess.serveable = sessServing, true
		t.wakeAllMembers()
		return nil
	}
	var sup map[identity.PeerID]struct{}
	if sess != nil && sess.id == d.sessID {
		sup = sess.suppliers
		t.dropSession(d.ID)
	}
	t.markRetired(d.ID, maxTime(d.serveUntil, now.Add(defaultServeTTL)))
	if kind == verdictReject {
		if peerID, ok := singleSupplier(sup); ok {
			t.emitFault(peerID, d.ID, FaultInvalidObject, rejectErr)
		}
	}
	return nil
}

func (t *Topic) retireActor(id ObjectID, now time.Time) {
	expiry := now.Add(defaultServeTTL)
	if sess := t.sessions[id]; sess != nil {
		expiry = maxTime(expiry, sess.serveUntil)
		t.dropSession(id)
	}
	for sessID, entry := range t.deliveries {
		if entry.id != id {
			continue
		}
		expiry = maxTime(expiry, entry.serveUntil)
		entry.state.Store(delivRetired)
		delete(t.deliveries, sessID)
		t.unresolvedCnt--
	}
	t.pending = slices.DeleteFunc(t.pending, func(d *Delivery) bool {
		if d.ID != id {
			return false
		}
		t.pendingBytes -= d.size
		d.state.Store(delivRetired)
		return true
	})
	t.markRetired(id, expiry)
}

func (t *Topic) installSession(
	objID ObjectID,
	m Manifest,
	ev []byte,
	schemeSess Session,
	state sessionState,
	serveable bool,
	serveUntil time.Time,
	reserved bool,
	reservedBytes int,
) *objSession {
	t.nextID++
	sess := &objSession{
		id: t.nextID, objID: objID, manifest: m, evidence: ev, schemeSess: schemeSess,
		state: state, serveable: serveable, serveUntil: serveUntil,
		reserved: reserved, reservedBytes: reservedBytes,
		peerDone: make(map[PeerKey]bool), suppliers: make(map[identity.PeerID]struct{}),
	}
	for key, m := range t.members {
		if m.hasEarlyEnough(t.id, objID) {
			sess.peerDone[key] = true
		}
	}
	t.sessions[objID] = sess
	return sess
}

func (t *Topic) dropSession(objID ObjectID) {
	if sess := t.sessions[objID]; sess != nil {
		sess.stopped.Store(true)
		t.cancelPieceReaders(sess)
		t.clearUnverified(sess)
		t.releaseReservation(sess)
		delete(t.sessions, objID)
	}
	for _, m := range t.members {
		m.cancelObject(t.id, objID, SendCancelled, wire.Closing, false)
	}
}

func (t *Topic) clearUnverified(sess *objSession) {
	if !sess.unverified {
		return
	}
	sess.unverified = false
	t.releaseUnverifiedPeer(sess.initiator, sess.unverifiedBytes)
	sess.unverifiedBytes = 0
}

func (t *Topic) releaseUnverifiedPeer(key PeerKey, n int) {
	if c := t.unverifiedByPeer[key] - 1; c > 0 {
		t.unverifiedByPeer[key] = c
	} else {
		delete(t.unverifiedByPeer, key)
	}
	if b := t.unverifiedBytesByPeer[key] - n; b > 0 {
		t.unverifiedBytesByPeer[key] = b
	} else {
		delete(t.unverifiedBytesByPeer, key)
	}
}

func (t *Topic) releaseReservation(sess *objSession) {
	if sess.reserved {
		sess.reserved = false
		t.inFlightSlots--
		t.inFlightBytes -= sess.reservedBytes
		sess.reservedBytes = 0
	}
}

func (t *Topic) evictExpired(now time.Time) {
	for objID, sess := range t.sessions {
		if !now.Before(sess.serveUntil) {
			t.dropSession(objID)
		}
	}
	for sessID, entry := range t.deliveries {
		if !now.Before(entry.serveUntil) {
			entry.state.Store(delivExpired)
			delete(t.deliveries, sessID)
			t.unresolvedCnt--
			t.stats.ExpiredUnresolved++
		}
	}
	maps.DeleteFunc(t.retired, func(_ ObjectID, exp time.Time) bool {
		return !now.Before(exp)
	})
}

func (t *Topic) earliestExpiry() (time.Time, bool) {
	minT := t.nextWriteRetry
	found := !minT.IsZero()
	for _, sess := range t.sessions {
		if !found || sess.serveUntil.Before(minT) {
			minT, found = sess.serveUntil, true
		}
	}
	for _, entry := range t.deliveries {
		if !found || entry.serveUntil.Before(minT) {
			minT, found = entry.serveUntil, true
		}
	}
	return minT, found
}

func (t *Topic) markRetired(id ObjectID, exp time.Time) {
	evictOldest(t.retired, maxRetiredEntries, 0, time.Time{})
	t.retired[id] = exp
}

func (t *Topic) wakeAllMembers() {
	for _, m := range t.members {
		m.notifyTopicReady(t)
	}
}

func (t *Topic) wakeEligible(sess *objSession) {
	for key, m := range t.members {
		if !sess.peerDone[key] {
			m.notifyTopicReady(t)
		}
	}
}

func (t *Topic) snapshotStats() TopicStats {
	st := t.stats
	st.Peers, st.ActiveSessions = len(t.members), len(t.sessions)
	st.PendingDeliveries, st.PendingBytes, st.UnresolvedDeliveries = len(t.pending), t.pendingBytes, t.unresolvedCnt
	return st
}

func singleSupplier(sup map[identity.PeerID]struct{}) (identity.PeerID, bool) {
	if len(sup) != 1 {
		return "", false
	}
	for id := range sup {
		return id, true
	}
	return "", false
}

func maxTime(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}
