package broadcast

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	ethp2p "github.com/ethp2p/ethp2p"
	bcastpb "github.com/ethp2p/ethp2p/broadcast/pb"
	"github.com/ethp2p/ethp2p/frame"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/internal/streamio"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

const (
	handshakeTimeout = 10 * time.Second
	streamQueueCap   = 64
	// maxOpeningReads bounds concurrent opening-message reads per peer, so a
	// peer that stalls its streams stalls only its own openers.
	maxOpeningReads  = 8
	chunkReadTimeout = 5 * time.Second
	maxChunkDataSize = 1 << 20 // 1 MiB
)

// openingTimeout bounds the read of one opening message, and of the
// PREAMBLE that follows OPEN. Mutable only in tests.
var openingTimeout = 5 * time.Second

var errChannelClosed = errors.New("channel closed")

type inboundHS struct {
	stream *quic.ReceiveStream
	msg    *bcastpb.Bcast_Handshake
}

// PeerConn holds the broadcast state for one connected remote peer.
type PeerConn struct {
	engine    *Engine
	announced []ChannelID
	id        identity.PeerID
	handle    *ethp2p.Peer

	// subs is the remote's channel subscriptions, guarded by Engine.mu.
	subs     map[ChannelID]struct{}
	channels atomic.Pointer[map[ChannelID]*channelHandle] // CoW under Engine.mu

	hsReceived atomic.Bool
	inHS       chan inboundHS // cap 1
	handshook  chan struct{}  // closed once onPeerReady completes
	earlySem   chan struct{}  // bounds streams parked awaiting handshake
	sessionSem chan struct{}  // bounds concurrent inbound session readers

	out outState

	ctx    context.Context
	cancel context.CancelCauseFunc
	done   chan struct{}
	wg     sync.WaitGroup
}

func newPeerConn(engine *Engine, bindCtx context.Context, id identity.PeerID, handle *ethp2p.Peer) *PeerConn {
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
	p := &PeerConn{
		engine:     engine,
		id:         id,
		handle:     handle,
		inHS:       make(chan inboundHS, 1),
		handshook:  make(chan struct{}),
		earlySem:   make(chan struct{}, streamQueueCap),
		sessionSem: make(chan struct{}, streamQueueCap),
		ctx:        ctx,
		cancel:     cancel,
	}
	p.out.init()
	return p
}

func (p *PeerConn) startOn(wg *sync.WaitGroup) {
	p.done = make(chan struct{})
	wg.Go(p.serve)
}

// Close cancels the peer connection binding and waits for its goroutines to
// exit (if started).
func (p *PeerConn) Close() {
	p.cancel(nil)
	if p.done != nil {
		<-p.done
	}
}

func (p *PeerConn) setChannelLocked(id ChannelID, h *channelHandle) {
	old := p.channels.Load()
	var next map[ChannelID]*channelHandle
	if old != nil {
		next = maps.Clone(*old)
	} else {
		next = make(map[ChannelID]*channelHandle)
	}
	if h == nil {
		delete(next, id)
	} else {
		next[id] = h
	}
	p.channels.Store(&next)
}

func (p *PeerConn) lookupChannel(id ChannelID) *channelHandle {
	m := p.channels.Load()
	if m == nil {
		return nil
	}
	return (*m)[id]
}

func (p *PeerConn) exitCause() error {
	cause := context.Cause(p.ctx)
	if errors.Is(cause, context.Canceled) {
		return nil
	}
	return cause
}

func (p *PeerConn) serve() {
	hsCtx, hsCancel := context.WithTimeout(p.ctx, handshakeTimeout)
	var (
		ctrlIn  *quic.ReceiveStream
		ctrlOut *quic.SendStream
		outErr  error
		hsOutCh = make(chan struct{})
	)

	defer func() {
		p.cancel(nil)
		hsCancel()
		p.out.close()
		p.wg.Wait()

		code := streamFailureCode(p.ctx.Err())
		select {
		case in := <-p.inHS:
			ethp2p.CancelRead(in.stream, code)
		default:
		}
		if ctrlIn != nil {
			ethp2p.CancelRead(ctrlIn, code)
		}
		if ctrlOut != nil {
			ethp2p.CancelWrite(ctrlOut, code)
		}
		if p.handle != nil {
			p.handle.Close(wire.Unspecified)
		}
		if p.engine != nil {
			p.engine.onPeerGone(p, p.exitCause())
		}
		close(p.done)
	}()

	if p.ctx.Err() != nil {
		return
	}

	p.wg.Go(p.runInboundAccept)
	p.wg.Go(func() {
		ctrlOut, outErr = p.writeHandshake(hsCtx)
		close(hsOutCh)
	})

	var remote []ChannelID
	inDone, outDone := false, false
	for !inDone || !outDone {
		var inCh <-chan inboundHS
		if !inDone {
			inCh = p.inHS
		}
		var outCh <-chan struct{}
		if !outDone {
			outCh = hsOutCh
		}
		select {
		case <-p.ctx.Done():
			return
		case <-hsCtx.Done():
			p.cancel(fmt.Errorf("broadcast handshake: %w", context.DeadlineExceeded))
			return
		case in := <-inCh:
			inDone = true
			ctrlIn = in.stream
			remote = make([]ChannelID, len(in.msg.Channels))
			for i, ch := range in.msg.Channels {
				remote[i] = ChannelID(ch)
			}
		case <-outCh:
			outDone = true
			if outErr != nil {
				p.cancel(fmt.Errorf("broadcast handshake: %w", outErr))
				return
			}
		}
	}
	hsCancel()

	if p.engine != nil && !p.engine.onPeerReady(p, remote) {
		return
	}
	close(p.handshook)

	// Transfer control stream ownership to reader/writer goroutines.
	in, out := ctrlIn, ctrlOut
	ctrlIn, ctrlOut = nil, nil
	p.wg.Go(func() { p.runCtrlReader(in) })
	p.wg.Go(func() { p.runCtrlWriter(out) })
	p.wg.Go(p.runChunkWriter)

	<-p.ctx.Done()
}

// writeHandshake opens the outbound control stream and sends HANDSHAKE
// concurrently with inbound HANDSHAKE reception so large channel lists never
// deadlock against QUIC stream flow control.
func (p *PeerConn) writeHandshake(hsCtx context.Context) (*quic.SendStream, error) {
	channelStrings := make([]string, len(p.announced))
	for i, ch := range p.announced {
		channelStrings[i] = string(ch)
	}
	hsMsg := &bcastpb.Bcast_Handshake{Channels: channelStrings}

	out, err := p.handle.OpenUniStream(hsCtx)
	if err != nil {
		return nil, err
	}
	err = streamio.Do(hsCtx, 0, out.SetWriteDeadline, func(cause error) {
		ethp2p.CancelWrite(out, streamFailureCode(cause))
	}, func() error {
		return writeFrame(out, handshakeFrame, hsMsg)
	})
	if err != nil {
		if hsCtx.Err() == nil {
			ethp2p.CancelWrite(out, streamFailureCode(err))
		}
		return nil, err
	}
	return out, nil
}

func (p *PeerConn) runInboundAccept() {
	openSem := make(chan struct{}, maxOpeningReads)
	for {
		select {
		case openSem <- struct{}{}:
		case <-p.ctx.Done():
			return
		}
		s, err := p.handle.AcceptUniStream(p.ctx)
		if err != nil {
			<-openSem
			return
		}
		p.wg.Go(func() {
			p.openWithRelease(s, func() { <-openSem })
		})
	}
}

func (p *PeerConn) openWithRelease(s *quic.ReceiveStream, release func()) {
	releaseOnce := func() {
		if release != nil {
			release()
			release = nil
		}
	}
	defer releaseOnce()

	var (
		typ  frame.Type
		data []byte
	)
	err := streamio.Do(p.ctx, openingTimeout, s.SetReadDeadline, func(cause error) {
		ethp2p.CancelRead(s, streamFailureCode(cause))
	}, func() error {
		var readErr error
		typ, data, readErr = frame.ReadLimit(s, openingLimit)
		return readErr
	})
	if p.ctx.Err() != nil {
		return
	}
	if err != nil {
		if isPeerFault(err) {
			p.violate(s, fmt.Errorf("opening message: %w", err))
			return
		}
		ethp2p.CancelRead(s, streamCancellationCode(err))
		return
	}

	switch typ {
	case handshakeFrame:
		msg := new(bcastpb.Bcast_Handshake)
		if err := unmarshalFrame(data, msg); err != nil {
			p.violate(s, err)
			return
		}
		releaseOnce()
		if !p.hsReceived.CompareAndSwap(false, true) {
			p.violate(s, errors.New("second HANDSHAKE"))
			return
		}
		select {
		case p.inHS <- inboundHS{stream: s, msg: msg}:
		case <-p.ctx.Done():
			ethp2p.CancelRead(s, streamFailureCode(p.ctx.Err()))
		}
	case openFrame:
		msg := new(bcastpb.Sess_Open)
		if err := unmarshalFrame(data, msg); err != nil {
			p.violate(s, err)
			return
		}
		releaseOnce()
		p.dispatchOpening(s, msg, nil)
	case headerFrame:
		msg := new(bcastpb.Chunk_Header)
		if err := unmarshalFrame(data, msg); err != nil {
			p.violate(s, err)
			return
		}
		releaseOnce()
		p.dispatchOpening(s, nil, msg)
	default:
		p.violate(s, fmt.Errorf("frame type %d cannot open a stream", typ))
	}
}

func (p *PeerConn) dispatchOpening(s *quic.ReceiveStream, openMsg *bcastpb.Sess_Open, hdrMsg *bcastpb.Chunk_Header) {
	select {
	case <-p.handshook:
	default:
		select {
		case p.earlySem <- struct{}{}:
		default:
			ethp2p.CancelRead(s, wire.Unspecified)
			return
		}
		select {
		case <-p.handshook:
			<-p.earlySem
		case <-p.ctx.Done():
			<-p.earlySem
			ethp2p.CancelRead(s, streamFailureCode(p.ctx.Err()))
			return
		}
	}

	if openMsg != nil {
		select {
		case p.sessionSem <- struct{}{}:
		default:
			ethp2p.CancelRead(s, wire.Unspecified)
			return
		}
		defer func() { <-p.sessionSem }()
		p.runInboundSession(s, openMsg)
		return
	}

	ch := p.lookupChannel(ChannelID(hdrMsg.Channel))
	if ch == nil {
		ethp2p.CancelRead(s, wire.Refused)
		return
	}
	p.routeChunk(ch, s, hdrMsg)
}

func (p *PeerConn) violate(s *quic.ReceiveStream, err error) {
	ethp2p.CancelRead(s, wire.Refused)
	p.cancel(peerViolation(err))
}

func peerViolation(err error) error { return fmt.Errorf("%w: %w", ErrPeerViolation, err) }

// runInboundSession reads a session stream after its OPEN: a PREAMBLE frame,
// then UPDATE frames. FIN means the peer disposed its session; a reset with
// Reconstructed means it reconstructed the object.
func (p *PeerConn) runInboundSession(s *quic.ReceiveStream, so *bcastpb.Sess_Open) {
	preamble := new(bcastpb.Sess_Preamble)
	err := streamio.Do(p.ctx, openingTimeout, s.SetReadDeadline, func(cause error) {
		ethp2p.CancelRead(s, streamFailureCode(cause))
	}, func() error {
		return readFrame(s, preambleFrame, preamble)
	})
	if p.ctx.Err() != nil {
		return
	}
	if err != nil {
		ethp2p.CancelRead(s, streamCancellationCode(err))
		return
	}

	channelID := ChannelID(so.Channel)
	messageID := MessageID(so.ObjectId)

	if p.engine != nil && p.engine.config.Observer != nil {
		p.engine.config.Observer.OnPreambleOpened(p.id, channelID, messageID)
	}

	ch := p.lookupChannel(channelID)
	if ch == nil {
		if p.ctx.Err() != nil {
			ethp2p.CancelRead(s, streamFailureCode(p.ctx.Err()))
		} else {
			ethp2p.CancelRead(s, wire.Refused)
		}
		return
	}

	select {
	case ch.inbox <- channelSessionOpen{
		peerID:   p.id,
		msg:      so,
		preamble: preamble.Data,
	}:
	case <-ch.ctx.Done():
		ethp2p.CancelRead(s, wire.Unspecified)
		return
	case <-p.ctx.Done():
		ethp2p.CancelRead(s, streamFailureCode(p.ctx.Err()))
		return
	}

	reconstructed := false
	defer func() {
		if reconstructed {
			return
		}
		select {
		case ch.inbox <- channelPeerSessionEnded{messageID: messageID, peerID: p.id, peer: p}:
		case <-ch.ctx.Done():
		case <-p.ctx.Done():
		}
	}()

	uCtx, uCleanup := joinContext(p.ctx, ch.ctx, errChannelClosed)
	defer uCleanup()
	onCancel := func(cause error) {
		if errors.Is(cause, errChannelClosed) {
			ethp2p.CancelRead(s, wire.Unspecified)
			return
		}
		ethp2p.CancelRead(s, streamFailureCode(cause))
	}

	for {
		ru := new(bcastpb.Sess_Update)
		err := streamio.Do(uCtx, 0, s.SetReadDeadline, onCancel, func() error {
			return readFrame(s, updateFrame, ru)
		})
		if uCtx.Err() != nil {
			return
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return
			}
			if code, ok := ethp2p.ResetCode(err); ok {
				if code == Reconstructed {
					reconstructed = true
					select {
					case ch.inbox <- channelPeerReconstructed{messageID: messageID, peerID: p.id}:
					case <-ch.ctx.Done():
					case <-p.ctx.Done():
					}
				}
				return
			}
			ethp2p.CancelRead(s, streamCancellationCode(err))
			return
		}
		select {
		case ch.inbox <- channelRoutingUpdate{peerID: p.id, messageID: messageID, msg: ru}:
		case <-ch.ctx.Done():
			ethp2p.CancelRead(s, wire.Unspecified)
			return
		case <-p.ctx.Done():
			ethp2p.CancelRead(s, streamFailureCode(p.ctx.Err()))
			return
		}
	}
}

// routeChunk hands a chunk stream, positioned after its HEADER, to its channel.
func (p *PeerConn) routeChunk(ch *channelHandle, s *quic.ReceiveStream, header *bcastpb.Chunk_Header) {
	if ch == nil {
		ethp2p.CancelRead(s, wire.Refused)
		return
	}
	select {
	case ch.inbox <- channelChunkStream{peerID: p.id, frame: header, stream: s}:
		// Channel.drainInbox starts only after ch.ctx ends, so a send it
		// missed is visible here.
		if ch.ctx.Err() != nil {
			ethp2p.CancelRead(s, wire.Unspecified)
		}
	case <-ch.ctx.Done():
		ethp2p.CancelRead(s, wire.Unspecified)
	case <-p.ctx.Done():
		ethp2p.CancelRead(s, streamFailureCode(p.ctx.Err()))
	}
}
