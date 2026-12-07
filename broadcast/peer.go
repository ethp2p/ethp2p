package broadcast

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/internal/ctxjoin"
	"github.com/ethp2p/ethp2p/schedule"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

const (
	headerReadTimeout      = 5 * time.Second
	defaultBodyReadTimeout = 10 * time.Second
	enoughCooldown         = 100 * time.Millisecond
	earlyEnoughTTL         = 2 * time.Minute
	maxEarlyEnough         = 1024
	maxEnoughSent          = 1024
	maxRemoteSubs          = 1024
	enoughQueueCap         = 64
	routingQueueCap        = 64
	routingBatchDelay      = 8 * time.Millisecond
	minInboundPerPeer      = 16
	sendBackoffBase        = 5 * time.Millisecond
	sendBackoffMax         = 500 * time.Millisecond
)

type enoughKey struct {
	topic TopicID
	obj   ObjectID
}

type controlMsg struct {
	sub   bool
	topic TopicID
}

type sendTask struct {
	topic         *Topic
	sessID        uint64
	sessStopped   *atomic.Bool
	objID         ObjectID
	manifest      Manifest
	evidence      []byte
	header        []byte
	body          []byte
	index         int
	receiverEpoch uint64
	urgency       int8
	span          *schedule.Span
}

type abortCause struct {
	outcome    SendOutcome
	code       wire.Code
	suppressed bool
}

func (abortCause) Error() string { return "broadcast: send aborted" }

type inflightEntry struct {
	topic  TopicID
	obj    ObjectID
	sessID uint64
	index  int
	cancel context.CancelCauseFunc
}

type peer struct {
	engine     *Engine
	ep         *ethp2p.Peer
	id         identity.PeerID
	key        PeerKey
	ctx        context.Context
	wg         sync.WaitGroup
	gotControl atomic.Bool
	inboundSem chan struct{}

	ctrlMu      sync.Mutex
	ctrlQ       []controlMsg
	ctrlWake    chan struct{}
	enoughOut   chan enoughKey
	routingOut  map[enoughKey][]byte
	routingWake chan struct{}

	schedMu      sync.Mutex
	remoteSubs   map[TopicID]struct{}
	ready        map[TopicID]*Topic
	readySeq     map[TopicID]uint64
	rrCursor     map[int]int
	earlyEnough  map[enoughKey]time.Time
	inflight     map[uint64]inflightEntry
	nextSendID   uint64
	failStreak   int
	backoffUntil time.Time
	outWake      chan struct{}
}

func newPeer(e *Engine, ep *ethp2p.Peer, initialSubs []TopicID) *peer {
	p := &peer{
		engine: e, ep: ep, id: ep.ID(), key: PeerKey(ep.ConnID()),
		ctx:        ep.Context(),
		inboundSem: make(chan struct{}, max(minInboundPerPeer, 2*e.limits.MaxOutboundPerPeer)),
		ctrlWake:   make(chan struct{}, 1), enoughOut: make(chan enoughKey, enoughQueueCap),
		routingOut: make(map[enoughKey][]byte), routingWake: make(chan struct{}, 1),
		remoteSubs: make(map[TopicID]struct{}), ready: make(map[TopicID]*Topic),
		readySeq: make(map[TopicID]uint64), rrCursor: make(map[int]int),
		earlyEnough: make(map[enoughKey]time.Time), inflight: make(map[uint64]inflightEntry),
		outWake: make(chan struct{}, 1),
	}
	for _, id := range initialSubs {
		p.ctrlQ = append(p.ctrlQ, controlMsg{sub: true, topic: id})
	}
	if len(p.ctrlQ) > 0 {
		p.ctrlWake <- struct{}{}
	}
	return p
}

func (p *peer) close() { p.ep.Stop() }

func (p *peer) run() {
	p.wg.Go(p.controlLoop)
	p.wg.Go(p.readStreams)
	p.wg.Go(p.readDatagrams)
	p.wg.Go(p.outboundLoop)
	p.wg.Wait()

	p.cancelInflight(func(inflightEntry) bool { return true }, SendFailed, wire.Closing, false)
	p.ep.Stop()
	for _, t := range p.engine.removePeer(p.key) {
		t.post(func() { t.onPeerLeave(p.key) })
	}
}

func (p *peer) sendControl(sub bool, topic TopicID) {
	p.ctrlMu.Lock()
	p.ctrlQ = append(p.ctrlQ, controlMsg{sub: sub, topic: topic})
	p.ctrlMu.Unlock()
	signalNonBlocking(p.ctrlWake)
}

func (p *peer) sendEnough(topic TopicID, obj ObjectID) {
	select {
	case p.enoughOut <- enoughKey{topic: topic, obj: obj}:
	default:
	}
}

func (p *peer) queueRouting(topic TopicID, obj ObjectID, snapshot []byte) {
	key := enoughKey{topic: topic, obj: obj}
	p.ctrlMu.Lock()
	if p.routingOut[key] != nil || len(p.routingOut) < routingQueueCap {
		p.routingOut[key] = snapshot
	}
	p.ctrlMu.Unlock()
	signalNonBlocking(p.routingWake)
}

func (p *peer) isRemoteSubscribed(topic TopicID) bool {
	p.schedMu.Lock()
	defer p.schedMu.Unlock()
	_, ok := p.remoteSubs[topic]
	return ok
}

func (p *peer) hasEarlyEnough(topic TopicID, obj ObjectID) bool {
	p.schedMu.Lock()
	defer p.schedMu.Unlock()
	return p.isSuppressedLocked(topic, obj)
}

func (p *peer) isSuppressedLocked(topic TopicID, obj ObjectID) bool {
	key := enoughKey{topic: topic, obj: obj}
	ts, ok := p.earlyEnough[key]
	if ok && time.Since(ts) > earlyEnoughTTL {
		delete(p.earlyEnough, key)
		return false
	}
	return ok
}

func (p *peer) markSuppressed(topic TopicID, obj ObjectID) {
	now := time.Now()
	p.schedMu.Lock()
	evictOldest(p.earlyEnough, maxEarlyEnough, earlyEnoughTTL, now)
	p.earlyEnough[enoughKey{topic: topic, obj: obj}] = now
	p.schedMu.Unlock()
}

func (p *peer) notifyTopicReady(t *Topic) {
	p.schedMu.Lock()
	if _, sub := p.remoteSubs[t.id]; sub {
		p.ready[t.id] = t
		p.readySeq[t.id]++
	}
	p.schedMu.Unlock()
	signalNonBlocking(p.outWake)
}

func (p *peer) cancelObject(topic TopicID, obj ObjectID, reason SendOutcome, code wire.Code, suppressed bool) {
	p.cancelInflight(func(e inflightEntry) bool { return e.topic == topic && e.obj == obj }, reason, code, suppressed)
}

func (p *peer) cancelTopic(topic TopicID) {
	p.schedMu.Lock()
	delete(p.ready, topic)
	p.schedMu.Unlock()
	p.cancelInflight(func(e inflightEntry) bool { return e.topic == topic }, SendCancelled, wire.Closing, false)
}

func (p *peer) cancelInflight(match func(inflightEntry) bool, reason SendOutcome, code wire.Code, suppressed bool) {
	p.schedMu.Lock()
	var cancels []context.CancelCauseFunc
	for _, e := range p.inflight {
		if match(e) {
			cancels = append(cancels, e.cancel)
		}
	}
	p.schedMu.Unlock()
	cause := abortCause{outcome: reason, code: code, suppressed: suppressed}
	for _, fn := range cancels {
		fn(cause)
	}
}

func (p *peer) controlLoop() {
	s, err := p.ep.OpenUniStream(p.ctx)
	if err != nil {
		p.ep.Stop()
		return
	}
	s.SetPriority(0, false)
	stop := context.AfterFunc(p.ctx, func() { s.CancelWrite(quicCode(wire.Closing)) })
	defer func() { stop(); s.CancelWrite(quicCode(wire.Closing)) }()

	if _, err := s.Write(wire.AppendHeader(nil, wireKindControl)); err != nil {
		p.ep.Stop()
		return
	}
	enoughSent := make(map[enoughKey]time.Time)
	flush := func() bool {
		for {
			p.ctrlMu.Lock()
			batch := p.ctrlQ
			p.ctrlQ = nil
			p.ctrlMu.Unlock()
			if len(batch) == 0 {
				return true
			}
			var buf []byte
			for _, msg := range batch {
				buf = appendControlFrame(buf, msg.sub, msg.topic)
			}
			if _, err := s.Write(buf); err != nil {
				return false
			}
		}
	}
	if !flush() {
		p.ep.Stop()
		return
	}
	var routingTimer *time.Timer
	var routingTick <-chan time.Time
	defer func() {
		if routingTimer != nil {
			routingTimer.Stop()
		}
	}()
	sendEnough := func(k enoughKey) {
		if p.ep.MaxDatagramSize() == 0 {
			return
		}
		now := time.Now()
		if last, ok := enoughSent[k]; ok && now.Sub(last) < enoughCooldown {
			return
		}
		evictOldest(enoughSent, maxEnoughSent, enoughCooldown, now)
		enoughSent[k] = now
		_ = p.ep.SendDatagram(appendEnoughDatagram(nil, k.topic, k.obj))
	}
	for {
		select {
		case <-p.ctx.Done():
			return
		case <-p.ctrlWake:
			if !flush() {
				p.ep.Stop()
				return
			}
		case <-p.routingWake:
			if routingTick == nil {
				routingTimer = time.NewTimer(routingBatchDelay)
				routingTick = routingTimer.C
			}
		case <-routingTick:
			routingTimer, routingTick = nil, nil
			p.ctrlMu.Lock()
			batch := p.routingOut
			p.routingOut = make(map[enoughKey][]byte)
			p.ctrlMu.Unlock()
			for key, snapshot := range batch {
				select {
				case k := <-p.enoughOut:
					sendEnough(k)
				default:
				}
				if p.isRemoteSubscribed(key.topic) {
					_ = p.ep.SendDatagram(appendRoutingDatagram(key.topic, key.obj, snapshot))
				}
			}
		case k := <-p.enoughOut:
			sendEnough(k)
		}
	}
}

func (p *peer) readDatagrams() {
	for {
		raw, err := p.ep.ReceiveDatagram(p.ctx)
		if err != nil {
			return
		}
		topicID, objID, ok := decodeEnoughDatagram(raw)
		if !ok {
			if topic, id, snapshot, ok := decodeRoutingDatagram(raw); ok {
				if t := p.engine.topic(topic); t != nil {
					t.post(func() { t.observeRouting(p, id, snapshot) })
				}
			}
			continue
		}
		p.markSuppressed(topicID, objID)
		p.cancelObject(topicID, objID, SendCancelled, Redundant, true)
		if t := p.engine.topic(topicID); t != nil {
			t.post(func() {
				if sess := t.sessions[objID]; sess != nil {
					sess.peerDone[p.key] = true
				}
			})
		}
	}
}

func (p *peer) readStreams() {
	defer p.ep.Stop()
	for {
		s, err := p.ep.AcceptUniStream(p.ctx)
		if err != nil {
			return
		}
		stop := context.AfterFunc(p.ctx, func() { s.CancelRead(quicCode(wire.Closing)) })
		_ = s.SetReadDeadline(time.Now().Add(headerReadTimeout))
		kind, err := wire.ReadHeader(s)
		if err != nil {
			stop()
			s.CancelRead(quicCode(wire.TimeoutOr(err, wire.BadHeader)))
			continue
		}
		switch kind {
		case wireKindControl:
			if !p.gotControl.CompareAndSwap(false, true) {
				stop()
				s.CancelRead(quicCode(wire.ControlViolation))
				continue
			}
			_ = s.SetReadDeadline(time.Time{})
			p.wg.Go(func() { defer func() { stop(); s.CancelRead(quicCode(wire.Closing)) }(); p.readControl(s) })
		case wireKindObject, wireKindShard:
			select {
			case p.inboundSem <- struct{}{}:
				p.wg.Go(func() {
					defer func() { <-p.inboundSem; stop() }()
					p.handleInboundPiece(kind, s)
				})
			case <-p.ctx.Done():
				stop()
				s.CancelRead(quicCode(wire.Closing))
				return
			}
		default:
			stop()
			s.CancelRead(quicCode(wire.BadHeader))
		}
	}
}

func (p *peer) readControl(s *quic.ReceiveStream) {
	defer p.ep.Stop()
	for {
		sub, topicID, err := readControlFrame(s)
		if err != nil {
			if !errors.Is(err, io.EOF) && p.ctx.Err() == nil {
				s.CancelRead(quicCode(wire.ControlViolation))
			}
			return
		}
		if sub {
			p.schedMu.Lock()
			if len(p.remoteSubs) < maxRemoteSubs {
				p.remoteSubs[topicID] = struct{}{}
			}
			p.schedMu.Unlock()
			if t := p.engine.topic(topicID); t != nil {
				t.post(func() { t.onPeerJoin(p) })
			}
		} else {
			p.schedMu.Lock()
			delete(p.remoteSubs, topicID)
			p.schedMu.Unlock()
			p.cancelTopic(topicID)
			if t := p.engine.topic(topicID); t != nil {
				t.post(func() { t.onPeerLeave(p.key) })
			}
		}
	}
}

func (p *peer) handleInboundPiece(kind wire.Protocol, s *quic.ReceiveStream) {
	head, err := readPieceHead(s, kind, p.engine.limits.MaxObjectSize)
	if err != nil {
		code := wire.TimeoutOr(err, wire.Refused)
		s.CancelRead(quicCode(code))
		if code != wire.Timeout && p.ctx.Err() == nil {
			if t := p.engine.topic(head.topic); t != nil {
				t.emitFault(p.id, head.manifest.ObjectID, FaultMalformedWire, err)
			}
		}
		return
	}

	t := p.engine.topic(head.topic)
	if t == nil || t.ctx.Err() != nil {
		s.CancelRead(quicCode(NotInterested))
		return
	}
	stopTopic := context.AfterFunc(t.ctx, func() { s.CancelRead(quicCode(NotInterested)) })
	defer stopTopic()

	fail := func(code wire.Code, fk FaultKind, ferr error) {
		s.CancelRead(quicCode(code))
		if fk != 0 {
			t.emitFault(p.id, head.manifest.ObjectID, fk, ferr)
		}
	}
	if head.manifest.SchemeID != t.cfg.Scheme.ID() {
		fail(wire.Refused, FaultMalformedWire, fmt.Errorf("broadcast: scheme ID %d != %d", head.manifest.SchemeID, t.cfg.Scheme.ID()))
		return
	}

	reader := &pieceReader{cancel: func(code wire.Code) { s.CancelRead(quicCode(code)) }}
	var chk inboundCheck
	var expectedSize int
	var readerActive bool
	defer func() {
		if readerActive {
			t.post(func() { t.onReaderDone(chk.sessID, head.manifest.ObjectID, reader) })
		}
	}()
	for {
		if !t.call(p.ctx, func() { chk = t.checkInbound(p, head.manifest, head.pieceHeader, reader) }) {
			fail(NotInterested, 0, nil)
			return
		}
		switch chk.action {
		case inActionReject:
			fail(chk.code, 0, nil)
			return
		case inActionFault:
			fail(chk.code, chk.faultKind, chk.err)
			return
		case inActionWaitAdmit:
			select {
			case <-chk.waitCh:
				continue
			case <-p.ctx.Done():
				fail(wire.Closing, 0, nil)
				return
			case <-t.done:
				fail(NotInterested, 0, nil)
				return
			}
		case inActionAccept:
			readerActive = true
			var fault FaultKind
			expectedSize, fault, err = p.pieceSize(t, head)
			if err != nil {
				fail(wire.Refused, fault, err)
				return
			}
		case inActionAdmit:
			chk, expectedSize = p.runAdmit(t, head, chk.admitToken, reader)
			if chk.action != inActionAccept {
				fail(chk.code, chk.faultKind, chk.err)
				return
			}
			readerActive = true
		}
		break
	}

	if chk.waitCh != nil && !p.waitForPiece(t, head.manifest.ObjectID, chk, reader) {
		code := wire.Closing
		if t.ctx.Err() != nil {
			code = NotInterested
		}
		s.CancelRead(quicCode(code))
		return
	}
	deadline := time.Now().Add(defaultBodyReadTimeout)
	if !chk.serveUntil.IsZero() && chk.serveUntil.Before(deadline) {
		deadline = chk.serveUntil
	}
	_ = s.SetReadDeadline(deadline)

	var body []byte
	var bodyReader io.Reader = s
	if reader.index >= 0 {
		size := int64(expectedSize)
		if size < 0 {
			size = int64(head.manifest.ObjectLength)
		}
		reader.setRate(size, time.Until(deadline))
		bodyReader = pieceBodyReader{Reader: s, tracker: reader}
	}
	switch {
	case expectedSize >= 0:
		body, err = readExact(bodyReader, expectedSize)
	case kind == wireKindObject:
		body, err = readExact(bodyReader, int(head.manifest.ObjectLength))
	default:
		limit := min(int64(p.engine.limits.MaxObjectSize), int64(head.manifest.ObjectLength)+maxShardBodySlack)
		body, err = readBounded(bodyReader, limit)
	}
	if err != nil {
		if errors.Is(err, errBodyTooLarge) || errors.Is(err, errMalformedWire) {
			fail(wire.Refused, FaultMalformedWire, err)
		} else if p.ctx.Err() == nil && t.ctx.Err() == nil {
			s.CancelRead(quicCode(wire.TimeoutOr(err, wire.Closing)))
		}
		return
	}
	select {
	case p.engine.verifySem <- struct{}{}:
	case <-p.ctx.Done():
		return
	case <-t.ctx.Done():
		return
	}
	piece, err := chk.verifier.Verify(head.pieceHeader, body)
	<-p.engine.verifySem
	if err != nil {
		t.emitFault(p.id, head.manifest.ObjectID, FaultBadPieceProof, err)
		if p.engine.obs != nil {
			p.engine.obs.OnPieceRecv(t.id, head.manifest.ObjectID, p.id, VerdictInvalid, len(body))
		}
		return
	}
	readerActive = false
	t.post(func() { t.onPieceVerified(chk.sessID, head.manifest.ObjectID, p, piece, len(body), reader) })
}

func (p *peer) waitForPiece(t *Topic, id ObjectID, chk inboundCheck, reader *pieceReader) bool {
	timer := time.NewTimer(time.Until(chk.leaseUntil))
	defer timer.Stop()
	for {
		select {
		case <-chk.waitCh:
		case <-timer.C:
		case <-p.ctx.Done():
			return false
		case <-t.ctx.Done():
			return false
		}
		var starts bool
		var next time.Time
		if !t.call(p.ctx, func() { starts, next = t.startAlternate(id, chk.sessID, reader) }) || next.IsZero() {
			return starts
		}
		timer.Reset(time.Until(next))
	}
}

func (p *peer) pieceSize(t *Topic, head inboundHead) (int, FaultKind, error) {
	sizer, ok := t.cfg.Scheme.(PieceSizer)
	if !ok {
		return -1, 0, nil
	}
	size, err := sizer.PieceSize(head.manifest, head.pieceHeader)
	if err != nil {
		return 0, FaultBadPieceProof, err
	}
	if size < 0 || size > p.engine.limits.MaxObjectSize+maxShardBodySlack {
		return 0, FaultMalformedWire, errBodyTooLarge
	}
	return size, 0, nil
}

func (p *peer) runAdmit(t *Topic, head inboundHead, token uint64, reader *pieceReader) (inboundCheck, int) {
	abort := func(err error, code wire.Code, fault FaultKind) (inboundCheck, int) {
		t.call(context.Background(), func() {
			t.finishAdmit(p, head, token, nil, time.Time{}, err, reader)
		})
		return inboundCheck{action: inActionReject, code: code, faultKind: fault, err: err}, 0
	}

	schemeSess, err := t.cfg.Scheme.Open(head.manifest)
	if err != nil {
		return abort(err, wire.Refused, FaultMalformedWire)
	}

	expectedSize, fault, err := p.pieceSize(t, head)
	if err != nil {
		return abort(err, wire.Refused, fault)
	}

	serveUntil := time.Now().Add(defaultServeTTL)
	if t.cfg.Admit != nil {
		admitCtx, cleanup := ctxjoin.Join(p.ctx, t.ctx)
		offer := Offer{
			From:       p.id,
			ID:         head.manifest.ObjectID,
			Size:       head.manifest.ObjectLength,
			Commitment: head.manifest.Commitment,
			SchemeID:   head.manifest.SchemeID,
			Params:     bytes.Clone(head.manifest.Params),
			Evidence:   bytes.Clone(head.evidence),
		}
		su, aerr := t.cfg.Admit(admitCtx, offer)
		cleanup()
		if aerr != nil {
			switch {
			case p.ctx.Err() != nil:
				return abort(aerr, wire.Closing, 0)
			case t.ctx.Err() != nil || errors.Is(aerr, ErrNotWanted):
				return abort(aerr, NotInterested, 0)
			case isInvalidErr(aerr):
				return abort(aerr, wire.Refused, FaultBadOffer)
			default:
				return abort(aerr, wire.Refused, 0)
			}
		}
		if !su.IsZero() {
			serveUntil = su
		}
	}

	var chk inboundCheck
	if !t.call(context.Background(), func() {
		chk = t.finishAdmit(p, head, token, schemeSess, serveUntil, nil, reader)
	}) {
		return inboundCheck{action: inActionReject, code: NotInterested}, 0
	}
	return chk, expectedSize
}

func (p *peer) hasReady() bool {
	p.schedMu.Lock()
	defer p.schedMu.Unlock()
	return len(p.ready) > 0
}

func (p *peer) recordSendOutcome(outcome SendOutcome) {
	p.schedMu.Lock()
	if outcome == SendFailed {
		p.failStreak++
		shift := min(p.failStreak-1, 7)
		delay := min(sendBackoffBase<<shift, sendBackoffMax)
		p.backoffUntil = time.Now().Add(delay)
	} else {
		p.failStreak = 0
		p.backoffUntil = time.Time{}
	}
	p.schedMu.Unlock()
}

func (p *peer) waitBackoff() bool {
	p.schedMu.Lock()
	until := p.backoffUntil
	p.schedMu.Unlock()
	d := time.Until(until)
	if d <= 0 {
		return p.ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return p.ctx.Err() == nil
	case <-p.ctx.Done():
		return false
	}
}

func (p *peer) outboundLoop() {
	sem := make(chan struct{}, p.engine.limits.MaxOutboundPerPeer)
	for {
		if !p.hasReady() {
			select {
			case <-p.outWake:
				continue
			case <-p.ctx.Done():
				return
			}
		}
		if !p.waitBackoff() {
			return
		}
		select {
		case sem <- struct{}{}:
		case <-p.ctx.Done():
			return
		}
		t, seq := p.pickReadyTopic()
		if t == nil {
			<-sem
			continue
		}
		task, ok := t.pullNext(p.ctx, p.key)
		if !ok {
			<-sem
			p.schedMu.Lock()
			if p.readySeq[t.id] == seq {
				delete(p.ready, t.id)
			}
			p.schedMu.Unlock()
			continue
		}
		sendCtx, cancel := context.WithCancelCause(p.ctx)
		p.schedMu.Lock()
		p.nextSendID++
		sendID := p.nextSendID
		p.inflight[sendID] = inflightEntry{topic: task.topic.id, obj: task.objID, sessID: task.sessID, index: task.index, cancel: cancel}
		_, sub := p.remoteSubs[task.topic.id]
		suppressed := p.isSuppressedLocked(task.topic.id, task.objID)
		p.schedMu.Unlock()

		if !sub || suppressed || task.sessStopped.Load() || task.topic.ctx.Err() != nil || sendCtx.Err() != nil {
			if ae, ok := errors.AsType[abortCause](context.Cause(sendCtx)); ok && ae.suppressed {
				suppressed = true
			}
			p.schedMu.Lock()
			delete(p.inflight, sendID)
			p.schedMu.Unlock()
			cancel(nil)
			<-sem
			task.topic.post(func() {
				task.topic.onSendDone(task, p.key, p.id, SendResult{Outcome: SendCancelled}, suppressed)
			})
			continue
		}
		p.wg.Go(func() {
			defer func() { <-sem; signalNonBlocking(p.outWake) }()
			p.sendPiece(sendID, sendCtx, cancel, task)
		})
	}
}

func (p *peer) pickReadyTopic() (*Topic, uint64) {
	p.schedMu.Lock()
	defer p.schedMu.Unlock()
	var bestPrio int
	var cands []*Topic
	for id, t := range p.ready {
		if _, sub := p.remoteSubs[id]; !sub {
			delete(p.ready, id)
			continue
		}
		switch {
		case len(cands) == 0 || t.cfg.Priority > bestPrio:
			bestPrio, cands = t.cfg.Priority, append(cands[:0], t)
		case t.cfg.Priority == bestPrio:
			cands = append(cands, t)
		}
	}
	if len(cands) == 0 {
		return nil, 0
	}
	slices.SortFunc(cands, func(a, b *Topic) int { return cmp.Compare(a.id, b.id) })
	idx := p.rrCursor[bestPrio] % len(cands)
	p.rrCursor[bestPrio] = idx + 1
	return cands[idx], p.readySeq[cands[idx].id]
}

func (p *peer) sendPiece(sendID uint64, sendCtx context.Context, cancel context.CancelCauseFunc, task sendTask) {
	defer func() {
		cancel(nil)
		p.schedMu.Lock()
		delete(p.inflight, sendID)
		p.schedMu.Unlock()
	}()

	res, suppressed := p.writePieceStream(sendCtx, task)
	p.recordSendOutcome(res.Outcome)
	task.topic.post(func() {
		task.topic.onSendDone(task, p.key, p.id, res, suppressed)
	})
}

func (p *peer) writePieceStream(sendCtx context.Context, task sendTask) (SendResult, bool) {
	if task.span != nil {
		// Tie the send to the span's consensus window: a cancelled or expired
		// span releases a blocked budget reservation immediately instead of
		// parking a goroutine until the peer or topic goes away.
		joined, cleanup := ctxjoin.Join(sendCtx, task.span.Context())
		defer cleanup()
		sendCtx = joined
	}
	head := appendPieceStreamHead(nil, task.topic.id, task.manifest, task.evidence, task.header, task.body)

	// A span-scoped piece is gated by the span's shared EIP-7870 budget before
	// a stream is opened, so rate-limited pieces never pin a QUIC stream.
	if task.span != nil {
		if budget := task.span.Budget(); budget != nil {
			if err := budget.Reserve(sendCtx, task.span.Urgency(), len(head)+len(task.body)); err != nil {
				return p.abortBeforeStream(sendCtx, task.span)
			}
		}
	}

	s, err := p.ep.OpenUniStream(sendCtx)
	if err != nil {
		return p.abortBeforeStream(sendCtx, task.span)
	}
	stop := context.AfterFunc(sendCtx, func() {
		code := wire.Closing
		if ae, ok := errors.AsType[abortCause](context.Cause(sendCtx)); ok {
			code = ae.code
		}
		s.CancelWrite(quicCode(code))
	})
	defer stop()

	// Non-incremental RFC 9218 stream priority avoids shard interleaving across outbound workers.
	s.SetPriority(task.urgency, false)
	if task.span != nil {
		// Track the span's live urgency for the lifetime of this stream.
		unreg := task.span.OnUrgencyChange(func(u uint8) { s.SetPriority(int8(u), false) })
		defer unreg()
		s.SetPriority(int8(task.span.Urgency()), false)
	}

	var written int
	if sendCtx.Err() != nil {
		err = sendCtx.Err()
	} else if _, err = s.Write(head); err == nil {
		if len(task.body) > 0 {
			written, err = s.Write(task.body)
		}
		if err == nil {
			err = s.Close()
		}
	}
	if err == nil {
		return SendResult{Outcome: SendWritten, PayloadBytes: written}, false
	}
	if ae, ok := errors.AsType[abortCause](context.Cause(sendCtx)); ok {
		s.CancelWrite(quicCode(ae.code))
		return SendResult{Outcome: ae.outcome, PayloadBytes: written}, ae.suppressed
	}
	if task.span != nil && task.span.Context().Err() != nil {
		s.CancelWrite(quicCode(wire.Closing))
		return SendResult{Outcome: SendCancelled, PayloadBytes: written}, true
	}
	if se, ok := errors.AsType[*quic.StreamError](err); ok && se.Remote {
		switch wire.ParseCode(uint64(se.ErrorCode)) {
		case Redundant:
			return SendResult{Outcome: SendRemoteRedundant, PayloadBytes: written}, false
		case NotInterested:
			p.markSuppressed(task.topic.id, task.objID)
			p.cancelObject(task.topic.id, task.objID, SendCancelled, wire.Closing, true)
			return SendResult{Outcome: SendCancelled, PayloadBytes: written}, true
		case wire.UnsupportedProtocol:
			p.ep.Stop()
			return SendResult{Outcome: SendCancelled, PayloadBytes: written}, true
		}
	}
	s.CancelWrite(quicCode(wire.Closing))
	return SendResult{Outcome: SendFailed, PayloadBytes: written}, false
}

// abortBeforeStream classifies pre-stream failures from budget waits and opens.
func (p *peer) abortBeforeStream(sendCtx context.Context, span *schedule.Span) (SendResult, bool) {
	if ae, ok := errors.AsType[abortCause](context.Cause(sendCtx)); ok {
		return SendResult{Outcome: ae.outcome}, ae.suppressed
	}
	if span != nil && span.Context().Err() != nil {
		return SendResult{Outcome: SendCancelled}, true
	}
	return SendResult{Outcome: SendFailed}, false
}
