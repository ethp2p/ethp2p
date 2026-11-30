package broadcast

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	ethp2p "github.com/ethp2p/ethp2p"
	bcastpb "github.com/ethp2p/ethp2p/broadcast/pb"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/internal/streamio"
	"github.com/ethp2p/ethp2p/wire"
)

const (
	handshakeTimeout = 10 * time.Second
	streamQueueCap   = 64
	// maxOpeningReads bounds concurrent opening-message reads per peer, so a
	// peer that stalls its streams stalls only its own openers.
	maxOpeningReads = 8
	// openingTimeout bounds the read of one opening message, and of the
	// PREAMBLE that follows OPEN.
	openingTimeout = 5 * time.Second

	peerInboxCap = 128
)

// peerHandle is the stack's handle for one binding (*ethp2p.Peer).
type peerHandle interface {
	OpenUniStream(context.Context) (ethp2p.SendStream, error)
	AcceptUniStream(context.Context) (ethp2p.ReceiveStream, error)
	Close(wire.Code)
	Context() context.Context
}

// PeerConn holds the broadcast state for one connected remote peer via a
// single-ownership lockless actor (run). Mutable connection state lives inside
// peerLoopState, owned exclusively by run(); edge I/O goroutines communicate via
// typed events and escape cleanly when ctx ends.
type PeerConn struct {
	engine *Engine
	// announced is the channel list our Hello carries. Engine sets it before
	// startOn, and run() reads it once on cmdHandshakeAck.
	announced []ChannelID
	id        identity.PeerID
	handle    peerHandle

	// subs is the remote's channel subscriptions, owned exclusively by Engine.run.
	subs map[ChannelID]struct{}

	cmds   chan peerCmd   // Engine & Channel -> PeerConn.run
	events chan peerEvent // edge I/O goroutines -> PeerConn.run

	ctx    context.Context
	cancel context.CancelCauseFunc
	done   chan struct{} // initialized by startOn; closed at exit of run()
	wg     sync.WaitGroup
}

// opening is an admitted stream with its decoded opening message: open for a
// session stream, header for a chunk stream.
type opening struct {
	stream ethp2p.ReceiveStream
	open   *bcastpb.Sess_Open
	header *bcastpb.Chunk_Header
}

type earlyChunkRoute struct {
	ch     *channelHandle
	stream ethp2p.ReceiveStream
	header *bcastpb.Chunk_Header
}

type sessionChunkQueue struct {
	gen         uint64
	streamReady bool
	pending     []peerSendChunk
}

// peerLoopState is owned exclusively by PeerConn.run(): zero locks, zero atomics.
type peerLoopState struct {
	handshook             bool
	inboundHSDone         bool
	outboundHSDone        bool
	handshakeSentToEngine bool

	ctrlIn         ethp2p.ReceiveStream
	ctrlOut        ethp2p.SendStream
	remoteChannels []ChannelID

	early          []opening
	channels       map[ChannelID]*channelHandle
	activeSessions int

	ctrl     *ctrlOutState
	ctrlBusy bool
	ctrlTx   chan peerCtrlEvent // cap 1; written only when !ctrlBusy

	chunkBusy     bool
	chunkTx       chan peerSendChunk // cap 1; written only when !chunkBusy
	chunkSessions map[sessionKey]*sessionChunkQueue
	chunkOrder    []sessionKey
	rrCursor      int
	nextGen       uint64
}

func newPeerLoopState() *peerLoopState {
	return &peerLoopState{
		ctrl:          newCtrlOutState(),
		ctrlTx:        make(chan peerCtrlEvent, 1),
		chunkTx:       make(chan peerSendChunk, 1),
		channels:      make(map[ChannelID]*channelHandle),
		chunkSessions: make(map[sessionKey]*sessionChunkQueue),
	}
}

type peerCmd interface {
	peerCmd()
}

type cmdHandshakeAck struct {
	channels      map[ChannelID]*channelHandle
	localChannels []ChannelID
}

type cmdBindChannel struct {
	id     ChannelID
	handle *channelHandle
}

type cmdUnbindChannel struct {
	id ChannelID
}

type cmdAnnounceChannel struct {
	id      ChannelID
	present bool
}

// cmdInspectHeldCount queries how many pre-handshake openings are parked.
type cmdInspectHeldCount struct {
	reply chan int
}

func (cmdHandshakeAck) peerCmd()     {}
func (cmdBindChannel) peerCmd()      {}
func (cmdUnbindChannel) peerCmd()    {}
func (cmdAnnounceChannel) peerCmd()  {}
func (cmdInspectHeldCount) peerCmd() {}

type peerEvent interface {
	peerEvent()
}

type evInboundHandshake struct {
	stream ethp2p.ReceiveStream
	msg    *bcastpb.Bcast_Handshake
}

type evOutboundHandshake struct {
	stream ethp2p.SendStream
	err    error
}

type openDecision struct {
	parked    bool
	ch        *channelHandle
	sessionOK bool
}

type evOpening struct {
	op    opening
	reply chan openDecision
}

type evLookupChannel struct {
	id    ChannelID
	reply chan *channelHandle
}

type evSessionReaderDone struct{}

type evCtrlDone struct {
	openedKey *sessionKey
	openGen   uint64
	ok        bool
}

type evChunkDone struct{}

func (evInboundHandshake) peerEvent()  {}
func (evOutboundHandshake) peerEvent() {}
func (evOpening) peerEvent()           {}
func (evLookupChannel) peerEvent()     {}
func (evSessionReaderDone) peerEvent() {}
func (evCtrlDone) peerEvent()          {}
func (evChunkDone) peerEvent()         {}

func newPeerConn(engine *Engine, bindCtx context.Context, id identity.PeerID, handle peerHandle) *PeerConn {
	ctx, cancelContext := context.WithCancelCause(bindCtx)
	var stopEngineCancel func() bool
	if engine != nil && engine.ctx != nil {
		stopEngineCancel = context.AfterFunc(engine.ctx, func() { cancelContext(nil) })
	}
	cancel := func(cause error) {
		if stopEngineCancel != nil {
			stopEngineCancel()
		}
		cancelContext(cause)
	}
	return &PeerConn{
		id:     id,
		handle: handle,
		cmds:   make(chan peerCmd, peerInboxCap),
		events: make(chan peerEvent, peerInboxCap),
		engine: engine,
		ctx:    ctx,
		cancel: cancel,
	}
}

func (p *PeerConn) startOn(wg *sync.WaitGroup) {
	p.done = make(chan struct{})
	wg.Go(p.run)
}

// Close cancels the peer connection binding and waits for its actor and edge
// goroutines to exit (if started).
func (p *PeerConn) Close() {
	p.cancel(nil)
	if p.done != nil {
		<-p.done
	}
}

func (p *PeerConn) sendCmd(stop <-chan struct{}, cmd peerCmd) bool {
	select {
	case p.cmds <- cmd:
		return true
	case <-stop:
		return false
	case <-p.ctx.Done():
		return false
	}
}

func (p *PeerConn) sendEvent(evt peerEvent) bool {
	select {
	case p.events <- evt:
		return true
	case <-p.ctx.Done():
		return false
	}
}

// run drives the peer's lockless actor loop: handshake, active routing, and cleanup.
func (p *PeerConn) run() {
	st := newPeerLoopState()
	hsCtx, hsCancel := context.WithCancel(p.ctx)
	handshakeTimer := time.NewTimer(handshakeTimeout)

	defer func() {
		p.cancel(nil)
		hsCancel()
		handshakeTimer.Stop()
		p.wg.Wait()

		closeCode := streamFailureCode(p.ctx.Err())
		for _, o := range st.early {
			o.stream.CancelRead(closeCode)
		}
		if !st.handshook {
			if st.ctrlIn != nil {
				st.ctrlIn.CancelRead(closeCode)
			}
			if st.ctrlOut != nil {
				st.ctrlOut.CancelWrite(closeCode)
			}
		}

		cause := context.Cause(p.ctx)
		if errors.Is(cause, context.Canceled) {
			cause = nil
		}
		if p.handle != nil {
			p.handle.Close(wire.Unspecified)
		}
		if p.engine != nil && p.engine.cmds != nil {
			p.engine.sendCmd(nil, cmdPeerGone{peer: p, cause: cause})
		}
		close(p.done)
	}()

	if p.ctx.Err() != nil {
		return
	}

	p.wg.Go(p.runInboundAccept)
	p.wg.Go(func() { p.writeHandshake(hsCtx) })

	for {
		var timerCh <-chan time.Time
		if !st.handshakeSentToEngine {
			timerCh = handshakeTimer.C
		}
		select {
		case <-p.ctx.Done():
			return
		case <-timerCh:
			hsCancel()
			p.cancel(fmt.Errorf("broadcast handshake: %w", context.DeadlineExceeded))
			return
		case cmd := <-p.cmds:
			p.handleCmd(st, cmd)
		case evt := <-p.events:
			p.handleEvent(st, evt, hsCancel, handshakeTimer)
		}
	}
}

func (p *PeerConn) handleCmd(st *peerLoopState, cmd peerCmd) {
	switch c := cmd.(type) {
	case cmdHandshakeAck:
		if p.ctx.Err() != nil || st.handshook {
			return
		}
		st.handshook = true
		for id, h := range c.channels {
			st.channels[id] = h
		}
		st.ctrl.syncLocal(p.announced, c.localChannels)

		ctrlIn, ctrlOut := st.ctrlIn, st.ctrlOut
		p.wg.Go(func() { p.runCtrlReader(ctrlIn) })
		p.wg.Go(func() { p.runCtrlWriter(ctrlOut, st.ctrlTx) })
		p.wg.Go(func() { p.runChunkWriter(st.chunkTx) })

		early := st.early
		st.early = nil
		var earlyChunks []earlyChunkRoute
		for _, o := range early {
			if o.open != nil {
				if !p.startInboundSession(st, o.stream, o.open) {
					o.stream.CancelRead(wire.Unspecified)
				}
				continue
			}
			ch := st.channels[ChannelID(o.header.Channel)]
			if ch == nil {
				o.stream.CancelRead(wire.Refused)
				continue
			}
			earlyChunks = append(earlyChunks, earlyChunkRoute{ch: ch, stream: o.stream, header: o.header})
		}
		if len(earlyChunks) > 0 {
			p.wg.Go(func() { p.drainEarlyChunks(earlyChunks) })
		}

		p.maybeDispatchCtrl(st)
		p.maybeDispatchChunk(st)

	case cmdBindChannel:
		st.channels[c.id] = c.handle

	case cmdUnbindChannel:
		delete(st.channels, c.id)

	case cmdAnnounceChannel:
		st.ctrl.announce(c.id, c.present)
		p.maybeDispatchCtrl(st)

	case peerOpenSession:
		key := sessionKey{c.channelID, c.messageID}
		st.nextGen++
		gen := st.nextGen
		q, exists := st.chunkSessions[key]
		if !exists {
			q = &sessionChunkQueue{gen: gen}
			st.chunkSessions[key] = q
			st.chunkOrder = append(st.chunkOrder, key)
		} else {
			clear(q.pending)
			q.pending = nil
			q.streamReady = false
			q.gen = gen
		}
		c.openGen = gen
		st.ctrl.openSession(c)
		p.maybeDispatchCtrl(st)

	case peerCloseSession:
		key := sessionKey(c)
		st.ctrl.closeSession(key)
		if q, ok := st.chunkSessions[key]; ok {
			clear(q.pending)
			delete(st.chunkSessions, key)
			if idx := slices.Index(st.chunkOrder, key); idx >= 0 {
				st.chunkOrder = slices.Delete(st.chunkOrder, idx, idx+1)
				if len(st.chunkOrder) == 0 {
					st.rrCursor = 0
				} else if st.rrCursor > idx {
					st.rrCursor--
				} else {
					st.rrCursor %= len(st.chunkOrder)
				}
			}
		}
		p.maybeDispatchCtrl(st)

	case peerCloseStream:
		st.ctrl.closeSessionStream(sessionKey(c))
		p.maybeDispatchCtrl(st)

	case peerSendRouting:
		st.ctrl.setRouting(c)
		p.maybeDispatchCtrl(st)

	case peerSendChunk:
		key := sessionKey{c.channelID, c.messageID}
		if q := st.chunkSessions[key]; q != nil {
			q.pending = append(q.pending, c)
			p.maybeDispatchChunk(st)
		}

	case cmdInspectHeldCount:
		c.reply <- len(st.early)
	}
}

func (p *PeerConn) startInboundSession(st *peerLoopState, stream ethp2p.ReceiveStream, openMsg *bcastpb.Sess_Open) bool {
	if st.activeSessions >= streamQueueCap {
		return false
	}
	st.activeSessions++
	p.wg.Go(func() { p.runInboundSession(stream, openMsg) })
	return true
}

func (p *PeerConn) handleEvent(st *peerLoopState, evt peerEvent, hsCancel context.CancelFunc, handshakeTimer *time.Timer) {
	switch e := evt.(type) {
	case evInboundHandshake:
		if st.inboundHSDone {
			e.stream.CancelRead(wire.Refused)
			hsCancel()
			p.cancel(peerViolation(errors.New("second HANDSHAKE")))
			return
		}
		st.inboundHSDone = true
		st.ctrlIn = e.stream
		remote := make([]ChannelID, len(e.msg.Channels))
		for i, ch := range e.msg.Channels {
			remote[i] = ChannelID(ch)
		}
		st.remoteChannels = remote
		p.maybeCompleteHandshake(st, hsCancel, handshakeTimer)

	case evOutboundHandshake:
		if e.err != nil {
			hsCancel()
			p.cancel(fmt.Errorf("broadcast handshake: %w", e.err))
			return
		}
		st.outboundHSDone = true
		st.ctrlOut = e.stream
		p.maybeCompleteHandshake(st, hsCancel, handshakeTimer)

	case evOpening:
		if !st.handshook {
			st.early = append(st.early, e.op)
			e.reply <- openDecision{parked: true}
			return
		}
		if e.op.open != nil {
			e.reply <- openDecision{sessionOK: p.startInboundSession(st, e.op.stream, e.op.open)}
			return
		}
		ch := st.channels[ChannelID(e.op.header.Channel)]
		e.reply <- openDecision{ch: ch}

	case evLookupChannel:
		e.reply <- st.channels[e.id]

	case evSessionReaderDone:
		if st.activeSessions > 0 {
			st.activeSessions--
		}

	case evCtrlDone:
		st.ctrlBusy = false
		if e.openedKey != nil && e.ok {
			if q := st.chunkSessions[*e.openedKey]; q != nil && q.gen == e.openGen {
				q.streamReady = true
			}
		}
		p.maybeDispatchCtrl(st)
		p.maybeDispatchChunk(st)

	case evChunkDone:
		st.chunkBusy = false
		p.maybeDispatchChunk(st)
	}
}

func (p *PeerConn) maybeCompleteHandshake(st *peerLoopState, hsCancel context.CancelFunc, handshakeTimer *time.Timer) {
	if !st.inboundHSDone || !st.outboundHSDone || st.handshakeSentToEngine {
		return
	}
	st.handshakeSentToEngine = true
	handshakeTimer.Stop()
	hsCancel()
	remote := st.remoteChannels
	p.wg.Go(func() {
		p.engine.sendCmd(p.ctx.Done(), cmdPeerReady{peer: p, channels: remote})
	})
}

func (p *PeerConn) maybeDispatchCtrl(st *peerLoopState) {
	if !st.handshook || st.ctrlBusy {
		return
	}
	evt, ok := st.ctrl.next()
	if !ok {
		return
	}
	st.ctrlBusy = true
	// st.ctrlTx has capacity 1 and is only written when !st.ctrlBusy.
	st.ctrlTx <- evt
}

func (p *PeerConn) maybeDispatchChunk(st *peerLoopState) {
	if !st.handshook || st.chunkBusy || len(st.chunkOrder) == 0 {
		return
	}
	n := len(st.chunkOrder)
	start := st.rrCursor % n
	for off := range n {
		idx := (start + off) % n
		key := st.chunkOrder[idx]
		q := st.chunkSessions[key]
		if q == nil || !q.streamReady || len(q.pending) == 0 {
			continue
		}
		chunk := q.pending[0]
		q.pending[0] = peerSendChunk{}
		q.pending = q.pending[1:]
		if len(q.pending) == 0 {
			q.pending = nil
		}
		st.rrCursor = (idx + 1) % n
		st.chunkBusy = true
		// st.chunkTx has capacity 1 and is only written when !st.chunkBusy.
		st.chunkTx <- chunk
		return
	}
}

// writeHandshake opens the outbound control stream and sends HANDSHAKE
// concurrently with inbound HANDSHAKE reception so large channel lists never
// deadlock against QUIC stream flow control.
func (p *PeerConn) writeHandshake(hsCtx context.Context) {
	channelStrings := make([]string, len(p.announced))
	for i, ch := range p.announced {
		channelStrings[i] = string(ch)
	}
	hsMsg := &bcastpb.Bcast_Handshake{Channels: channelStrings}

	out, err := p.handle.OpenUniStream(hsCtx)
	if err == nil {
		err = streamio.WithWrite(hsCtx, out, 0, streamFailureCode, func() error {
			return writeFrame(out, handshakeFrame, hsMsg)
		})
		if err != nil && hsCtx.Err() == nil {
			out.CancelWrite(streamFailureCode(err))
		}
	}
	if !p.sendEvent(evOutboundHandshake{stream: out, err: err}) {
		if err == nil && out != nil {
			out.CancelWrite(streamFailureCode(p.ctx.Err()))
		}
	}
}
