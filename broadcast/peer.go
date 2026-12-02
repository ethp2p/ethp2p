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
	topic       *Topic
	sessID      uint64
	sessStopped *atomic.Bool
	objID       ObjectID
	manifest    Manifest
	evidence    []byte
	header      []byte
	body        []byte
	urgency     int8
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
	cancel context.CancelCauseFunc
}

type peer struct {
	engine     *Engine
	ep         *ethp2p.Peer
	id         identity.PeerID
	key        PeerKey
	ctx        context.Context
	cancel     context.CancelFunc
	wg         sync.WaitGroup
	gotControl atomic.Bool
	inboundSem chan struct{}

	ctrlMu    sync.Mutex
	ctrlQ     []controlMsg
	ctrlWake  chan struct{}
	enoughOut chan enoughKey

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
	ctx, cancel := context.WithCancel(e.ctx)
	stop := context.AfterFunc(ep.Context(), cancel)
	p := &peer{
		engine: e, ep: ep, id: ep.ID(), key: PeerKey(ep.ConnID()),
		ctx: ctx, cancel: func() { stop(); cancel() },
		inboundSem: make(chan struct{}, max(minInboundPerPeer, 2*e.limits.MaxOutboundPerPeer)),
		ctrlWake:   make(chan struct{}, 1), enoughOut: make(chan enoughKey, enoughQueueCap),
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

func (p *peer) close() { p.cancel(); p.ep.Stop() }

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
		p.cancel()
		return
	}
	s.SetPriority(0, false)
	stop := context.AfterFunc(p.ctx, func() { s.CancelWrite(quicCode(wire.Closing)) })
	defer func() { stop(); s.CancelWrite(quicCode(wire.Closing)) }()

	if _, err := s.Write(wire.AppendHeader(nil, wireKindControl)); err != nil {
		p.cancel()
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
		p.cancel()
		return
	}
	for {
		select {
		case <-p.ctx.Done():
			return
		case <-p.ctrlWake:
			if !flush() {
				p.cancel()
				return
			}
		case k := <-p.enoughOut:
			if p.ep.MaxDatagramSize() == 0 {
				continue
			}
			now := time.Now()
			if last, ok := enoughSent[k]; ok && now.Sub(last) < enoughCooldown {
				continue
			}
			evictOldest(enoughSent, maxEnoughSent, enoughCooldown, now)
			enoughSent[k] = now
			_ = p.ep.SendDatagram(appendEnoughDatagram(nil, k.topic, k.obj))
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
	defer p.cancel()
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
	defer p.cancel()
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

	sizer, hasSizer := t.cfg.Scheme.(PieceSizer)
	var sessID uint64
	var verifier Session
	var serveUntil time.Time
	var expectedSize int
	var hasExpected bool
	var readerActive bool
	defer func() {
		if readerActive {
			t.post(func() { t.onReaderDone(sessID, head.manifest.ObjectID) })
		}
	}()
	for {
		var chk inboundCheck
		if !t.call(p.ctx, func() { chk = t.checkInbound(p, head.manifest, head.pieceHeader) }) {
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
			sessID, verifier, serveUntil = chk.sessID, chk.verifier, chk.serveUntil
			readerActive = true
			if hasSizer {
				sz, serr := sizer.PieceSize(head.manifest, head.pieceHeader)
				if serr != nil {
					fail(wire.Refused, FaultBadPieceProof, serr)
					return
				}
				if sz < 0 || sz > p.engine.limits.MaxObjectSize+maxShardBodySlack {
					fail(wire.Refused, FaultMalformedWire, errBodyTooLarge)
					return
				}
				expectedSize, hasExpected = sz, true
			}
		case inActionAdmit:
			var ok bool
			if sessID, verifier, serveUntil, expectedSize, hasExpected, ok = p.runAdmit(t, s, head, chk.admitToken); !ok {
				return
			}
			readerActive = true
		}
		break
	}

	deadline := time.Now().Add(defaultBodyReadTimeout)
	if !serveUntil.IsZero() && serveUntil.Before(deadline) {
		deadline = serveUntil
	}
	_ = s.SetReadDeadline(deadline)

	var body []byte
	switch {
	case hasExpected:
		body, err = readExact(s, expectedSize)
	case kind == wireKindObject:
		body, err = readExact(s, int(head.manifest.ObjectLength))
	default:
		limit := min(int64(p.engine.limits.MaxObjectSize), int64(head.manifest.ObjectLength)+maxShardBodySlack)
		body, err = readBounded(s, limit)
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
	piece, err := verifier.Verify(head.pieceHeader, body)
	<-p.engine.verifySem
	if err != nil {
		t.emitFault(p.id, head.manifest.ObjectID, FaultBadPieceProof, err)
		if p.engine.obs != nil {
			p.engine.obs.OnPieceRecv(t.id, head.manifest.ObjectID, p.id, VerdictInvalid, len(body))
		}
		return
	}
	readerActive = false
	t.post(func() { t.onPieceVerified(sessID, head.manifest.ObjectID, p, piece, len(body)) })
}

func (p *peer) runAdmit(t *Topic, s *quic.ReceiveStream, head inboundHead, token uint64) (uint64, Session, time.Time, int, bool, bool) {
	abort := func(err error, code wire.Code, fk FaultKind) {
		t.call(context.Background(), func() {
			t.finishAdmit(p, head, token, nil, time.Time{}, err)
		})
		s.CancelRead(quicCode(code))
		if fk != 0 {
			t.emitFault(p.id, head.manifest.ObjectID, fk, err)
		}
	}

	schemeSess, err := t.cfg.Scheme.Open(head.manifest)
	if err != nil {
		abort(err, wire.Refused, FaultMalformedWire)
		return 0, nil, time.Time{}, 0, false, false
	}

	var expectedSize int
	var hasExpected bool
	if sizer, ok := t.cfg.Scheme.(PieceSizer); ok {
		sz, serr := sizer.PieceSize(head.manifest, head.pieceHeader)
		if serr != nil {
			abort(serr, wire.Refused, FaultBadPieceProof)
			return 0, nil, time.Time{}, 0, false, false
		}
		if sz < 0 || sz > p.engine.limits.MaxObjectSize+maxShardBodySlack {
			abort(errBodyTooLarge, wire.Refused, FaultMalformedWire)
			return 0, nil, time.Time{}, 0, false, false
		}
		expectedSize, hasExpected = sz, true
	}

	serveUntil := time.Now().Add(defaultServeTTL)
	if t.cfg.Admit != nil {
		admitCtx, cleanup := joinContext(p.ctx, t.ctx)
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
			case isInvalidErr(aerr):
				abort(aerr, wire.Refused, FaultBadOffer)
			case errors.Is(aerr, ErrNotWanted):
				abort(aerr, NotInterested, 0)
			default:
				abort(aerr, wire.Refused, 0)
			}
			return 0, nil, time.Time{}, 0, false, false
		}
		if !su.IsZero() {
			serveUntil = su
		}
	}

	var sessID uint64
	var wants bool
	var code wire.Code
	if !t.call(context.Background(), func() {
		sessID, wants, code = t.finishAdmit(p, head, token, schemeSess, serveUntil, nil)
	}) || !wants {
		s.CancelRead(quicCode(cmp.Or(code, NotInterested)))
		return 0, nil, time.Time{}, 0, false, false
	}
	return sessID, schemeSess, serveUntil, expectedSize, hasExpected, true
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
		p.inflight[sendID] = inflightEntry{topic: task.topic.id, obj: task.objID, cancel: cancel}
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
				task.topic.onSendDone(task.sessID, task.objID, p.key, p.id, task.header, SendResult{Outcome: SendCancelled}, suppressed)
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
		task.topic.onSendDone(task.sessID, task.objID, p.key, p.id, task.header, res, suppressed)
	})
}

func (p *peer) writePieceStream(sendCtx context.Context, task sendTask) (SendResult, bool) {
	s, err := p.ep.OpenUniStream(sendCtx)
	if err != nil {
		if ae, ok := errors.AsType[abortCause](context.Cause(sendCtx)); ok {
			return SendResult{Outcome: ae.outcome}, ae.suppressed
		}
		return SendResult{Outcome: SendFailed}, false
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
	head := appendPieceStreamHead(nil, task.topic.id, task.manifest, task.evidence, task.header, task.body)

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
	if se, ok := errors.AsType[*quic.StreamError](err); ok && se.Remote {
		switch wire.ParseCode(uint64(se.ErrorCode)) {
		case Redundant:
			return SendResult{Outcome: SendRemoteRedundant, PayloadBytes: written}, false
		case NotInterested:
			p.markSuppressed(task.topic.id, task.objID)
			p.cancelObject(task.topic.id, task.objID, SendCancelled, wire.Closing, true)
			return SendResult{Outcome: SendCancelled, PayloadBytes: written}, true
		case wire.UnsupportedProtocol:
			p.cancel()
			return SendResult{Outcome: SendCancelled, PayloadBytes: written}, true
		}
	}
	s.CancelWrite(quicCode(wire.Closing))
	return SendResult{Outcome: SendFailed, PayloadBytes: written}, false
}
