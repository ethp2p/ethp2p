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
	headerReadTimeout = 5 * time.Second
	enoughCooldown    = 100 * time.Millisecond
	earlyEnoughTTL    = 2 * time.Minute
	maxEarlyEnough    = 1024
	maxEnoughSent     = 1024
	maxRemoteSubs     = 1024
	enoughQueueCap    = 64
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
	topic    *Topic
	sessID   uint64
	objID    ObjectID
	manifest Manifest
	evidence []byte
	header   []byte
	body     []byte
	urgency  int8
}

type abortCause struct {
	outcome SendOutcome
	code    wire.Code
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

	ctrlMu    sync.Mutex
	ctrlQ     []controlMsg
	ctrlWake  chan struct{}
	enoughOut chan enoughKey

	schedMu     sync.Mutex
	remoteSubs  map[TopicID]struct{}
	ready       map[TopicID]*Topic
	readySeq    map[TopicID]uint64
	rrCursor    map[int]int
	earlyEnough map[enoughKey]time.Time
	inflight    map[uint64]inflightEntry
	nextSendID  uint64
	outWake     chan struct{}
}

func newPeer(e *Engine, ep *ethp2p.Peer, initialSubs []TopicID) *peer {
	ctx, cancel := context.WithCancel(e.ctx)
	stop := context.AfterFunc(ep.Context(), cancel)
	p := &peer{
		engine: e, ep: ep, id: ep.ID(), key: PeerKey(ep.ConnID()),
		ctx: ctx, cancel: func() { stop(); cancel() },
		ctrlWake: make(chan struct{}, 1), enoughOut: make(chan enoughKey, enoughQueueCap),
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

	p.cancelInflight(func(inflightEntry) bool { return true }, SendFailed, wire.Closing)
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
	key := enoughKey{topic: topic, obj: obj}
	ts, ok := p.earlyEnough[key]
	if ok && time.Since(ts) > earlyEnoughTTL {
		delete(p.earlyEnough, key)
		return false
	}
	return ok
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

func (p *peer) cancelObject(topic TopicID, obj ObjectID, reason SendOutcome, code wire.Code) {
	p.cancelInflight(func(e inflightEntry) bool { return e.topic == topic && e.obj == obj }, reason, code)
}

func (p *peer) cancelTopic(topic TopicID) {
	p.schedMu.Lock()
	delete(p.ready, topic)
	p.schedMu.Unlock()
	p.cancelInflight(func(e inflightEntry) bool { return e.topic == topic }, SendCancelled, wire.Closing)
}

func (p *peer) cancelInflight(match func(inflightEntry) bool, reason SendOutcome, code wire.Code) {
	p.schedMu.Lock()
	var cancels []context.CancelCauseFunc
	for _, e := range p.inflight {
		if match(e) {
			cancels = append(cancels, e.cancel)
		}
	}
	p.schedMu.Unlock()
	cause := abortCause{outcome: reason, code: code}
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
	defer stop()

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
		now := time.Now()
		p.schedMu.Lock()
		evictOldest(p.earlyEnough, maxEarlyEnough, earlyEnoughTTL, now)
		p.earlyEnough[enoughKey{topic: topicID, obj: objID}] = now
		p.schedMu.Unlock()

		p.cancelObject(topicID, objID, SendRemoteRedundant, Redundant)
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
			s.CancelRead(quicCode(wire.BadHeader))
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
			p.wg.Go(func() { defer stop(); p.readControl(s) })
		case wireKindObject, wireKindShard:
			select {
			case p.engine.verifySem <- struct{}{}:
				p.wg.Go(func() {
					defer func() { <-p.engine.verifySem; stop() }()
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
		s.CancelRead(quicCode(wire.Refused))
		if t := p.engine.topic(head.topic); t != nil {
			t.emitFault(p.id, head.manifest.ObjectID, FaultMalformedWire, err)
		}
		return
	}
	_ = s.SetReadDeadline(time.Time{})

	t := p.engine.topic(head.topic)
	if t == nil {
		s.CancelRead(quicCode(NotInterested))
		return
	}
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

	var sessID uint64
	var verifier Session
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
			sessID, verifier = chk.sessID, chk.verifier
		case inActionAdmit:
			var ok bool
			if sessID, verifier, ok = p.runAdmit(t, s, head, chk.admitToken); !ok {
				return
			}
		}
		break
	}

	limit := min(int64(p.engine.limits.MaxObjectSize), int64(head.manifest.ObjectLength)+maxShardBodySlack)
	if kind == wireKindObject {
		limit = int64(head.manifest.ObjectLength)
	}
	body, err := readBounded(s, limit)
	if err == nil && kind == wireKindObject && int64(len(body)) != limit {
		err = fmt.Errorf("%w: object length %d != %d", errMalformedWire, len(body), limit)
	}
	if err != nil {
		if errors.Is(err, errBodyTooLarge) || errors.Is(err, errMalformedWire) {
			fail(wire.Refused, FaultMalformedWire, err)
		}
		return
	}
	piece, err := verifier.Verify(head.pieceHeader, body)
	if err != nil {
		t.emitFault(p.id, head.manifest.ObjectID, FaultBadPieceProof, err)
		if p.engine.obs != nil {
			p.engine.obs.OnPieceRecv(t.id, head.manifest.ObjectID, p.id, VerdictInvalid, len(body))
		}
		return
	}
	t.post(func() { t.onPieceVerified(sessID, head.manifest.ObjectID, p.key, p.id, piece, len(body)) })
}

func (p *peer) runAdmit(t *Topic, s *quic.ReceiveStream, head inboundHead, token uint64) (uint64, Session, bool) {
	abort := func(err error, code wire.Code, fk FaultKind) {
		t.call(context.Background(), func() {
			t.finishAdmit(head, token, nil, time.Time{}, err)
		})
		s.CancelRead(quicCode(code))
		if fk != 0 {
			t.emitFault(p.id, head.manifest.ObjectID, fk, err)
		}
	}

	schemeSess, err := t.cfg.Scheme.Open(head.manifest)
	if err != nil {
		abort(err, wire.Refused, FaultMalformedWire)
		return 0, nil, false
	}

	serveUntil := time.Now().Add(defaultServeTTL)
	if t.cfg.Admit != nil {
		admitCtx, cleanup := joinContext(p.ctx, t.ctx)
		offer := Offer{
			From: p.id, ID: head.manifest.ObjectID, Size: head.manifest.ObjectLength,
			Commitment: head.manifest.Commitment, Evidence: bytes.Clone(head.evidence),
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
			return 0, nil, false
		}
		if !su.IsZero() {
			serveUntil = su
		}
	}

	var sessID uint64
	var wants bool
	var code wire.Code
	if !t.call(context.Background(), func() {
		sessID, wants, code = t.finishAdmit(head, token, schemeSess, serveUntil, nil)
	}) || !wants {
		s.CancelRead(quicCode(cmp.Or(code, NotInterested)))
		return 0, nil, false
	}
	return sessID, schemeSess, true
}

func (p *peer) hasReady() bool {
	p.schedMu.Lock()
	defer p.schedMu.Unlock()
	return len(p.ready) > 0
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
		p.wg.Go(func() {
			defer func() { <-sem; signalNonBlocking(p.outWake) }()
			p.sendPiece(task)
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

func (p *peer) sendPiece(task sendTask) {
	if p.hasEarlyEnough(task.topic.id, task.objID) {
		task.topic.post(func() {
			task.topic.onSendDone(task.sessID, task.objID, p.key, p.id, task.header, SendResult{Outcome: SendRemoteRedundant})
		})
		return
	}
	sendCtx, cancel := context.WithCancelCause(p.ctx)
	defer cancel(nil)

	p.schedMu.Lock()
	p.nextSendID++
	id := p.nextSendID
	p.inflight[id] = inflightEntry{topic: task.topic.id, obj: task.objID, cancel: cancel}
	p.schedMu.Unlock()
	defer func() {
		p.schedMu.Lock()
		delete(p.inflight, id)
		p.schedMu.Unlock()
	}()

	res := p.writePieceStream(sendCtx, task)
	task.topic.post(func() {
		task.topic.onSendDone(task.sessID, task.objID, p.key, p.id, task.header, res)
	})
}

func (p *peer) writePieceStream(sendCtx context.Context, task sendTask) SendResult {
	s, err := p.ep.OpenUniStream(sendCtx)
	if err != nil {
		if ae, ok := errors.AsType[abortCause](context.Cause(sendCtx)); ok {
			return SendResult{Outcome: ae.outcome}
		}
		return SendResult{Outcome: SendFailed}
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
		return SendResult{Outcome: SendWritten, PayloadBytes: written}
	}
	if ae, ok := errors.AsType[abortCause](context.Cause(sendCtx)); ok {
		return SendResult{Outcome: ae.outcome, PayloadBytes: written}
	}
	if se, ok := errors.AsType[*quic.StreamError](err); ok && se.Remote {
		switch wire.ParseCode(uint64(se.ErrorCode)) {
		case Redundant:
			return SendResult{Outcome: SendRemoteRedundant, PayloadBytes: written}
		case NotInterested:
			return SendResult{Outcome: SendCancelled, PayloadBytes: written}
		}
	}
	s.CancelWrite(quicCode(wire.Closing))
	return SendResult{Outcome: SendFailed, PayloadBytes: written}
}
