package broadcast

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	ethp2p "github.com/ethp2p/ethp2p"
	bcastpb "github.com/ethp2p/ethp2p/broadcast/pb"
	"github.com/ethp2p/ethp2p/frame"
	"github.com/ethp2p/ethp2p/internal/streamio"
	"github.com/ethp2p/ethp2p/wire"
)

const (
	chunkReadTimeout = 5 * time.Second
	maxChunkDataSize = 1 << 20 // 1 MiB
)

var errChannelClosed = errors.New("channel closed")

// runInboundAccept reads incoming unidirectional broadcast streams directly via
// peerHandle.AcceptUniStream, bounding concurrent opening-message reads with
// openSem.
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

// open reads a single stream's opening message and routes it (without semaphore).
func (p *PeerConn) open(s ethp2p.ReceiveStream) {
	p.openWithRelease(s, nil)
}

func (p *PeerConn) openWithRelease(s ethp2p.ReceiveStream, release func()) {
	released := false
	releaseOnce := func() {
		if !released && release != nil {
			released = true
			release()
		}
	}
	defer releaseOnce()

	var (
		typ  frame.Type
		data []byte
	)
	err := streamio.WithRead(p.ctx, s, openingTimeout, streamFailureCode, func() error {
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
		s.CancelRead(streamCancellationCode(err))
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
		if !p.sendEvent(evInboundHandshake{stream: s, msg: msg}) {
			s.CancelRead(streamFailureCode(p.ctx.Err()))
		}
	case openFrame:
		msg := new(bcastpb.Sess_Open)
		if err := unmarshalFrame(data, msg); err != nil {
			p.violate(s, err)
			return
		}
		releaseOnce()
		p.admitOpening(opening{stream: s, open: msg})
	case headerFrame:
		msg := new(bcastpb.Chunk_Header)
		if err := unmarshalFrame(data, msg); err != nil {
			p.violate(s, err)
			return
		}
		releaseOnce()
		p.admitOpening(opening{stream: s, header: msg})
	default:
		p.violate(s, fmt.Errorf("frame type %d cannot open a stream", typ))
	}
}

func (p *PeerConn) admitOpening(o opening) {
	reply := make(chan openDecision, 1)
	if !p.sendEvent(evOpening{op: o, reply: reply}) {
		o.stream.CancelRead(streamFailureCode(p.ctx.Err()))
		return
	}
	var dec openDecision
	select {
	case dec = <-reply:
	case <-p.ctx.Done():
		o.stream.CancelRead(streamFailureCode(p.ctx.Err()))
		return
	}
	if dec.parked {
		return
	}
	if o.open != nil {
		if !dec.sessionOK {
			o.stream.CancelRead(wire.Unspecified)
		}
		return
	}
	if dec.ch == nil {
		o.stream.CancelRead(wire.Refused)
		return
	}
	p.routeChunk(dec.ch, o.stream, o.header)
}

func (p *PeerConn) drainEarlyChunks(chunks []earlyChunkRoute) {
	for _, item := range chunks {
		if p.ctx.Err() != nil {
			item.stream.CancelRead(streamFailureCode(p.ctx.Err()))
			continue
		}
		p.routeChunk(item.ch, item.stream, item.header)
	}
}

// violate refuses s and ends the binding with a violation cause. run()'s exit
// reports it through OnPeerGone and closes the stack handle.
func (p *PeerConn) violate(s ethp2p.ReceiveStream, err error) {
	s.CancelRead(wire.Refused)
	p.cancel(peerViolation(err))
}

func peerViolation(err error) error { return fmt.Errorf("%w: %w", ErrPeerViolation, err) }

// runInboundSession reads a session stream after its OPEN: a PREAMBLE frame,
// then UPDATE frames. FIN means the peer disposed its session; a reset with
// Reconstructed means it reconstructed the object.
func (p *PeerConn) runInboundSession(s ethp2p.ReceiveStream, so *bcastpb.Sess_Open) {
	defer func() { p.sendEvent(evSessionReaderDone{}) }()

	preamble := new(bcastpb.Sess_Preamble)
	err := streamio.WithRead(p.ctx, s, openingTimeout, streamFailureCode, func() error {
		return readFrame(s, preambleFrame, preamble)
	})
	if p.ctx.Err() != nil {
		return
	}
	if err != nil {
		s.CancelRead(streamCancellationCode(err))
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
			s.CancelRead(streamFailureCode(p.ctx.Err()))
		} else {
			s.CancelRead(wire.Refused)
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
		s.CancelRead(wire.Unspecified)
		return
	case <-p.ctx.Done():
		s.CancelRead(streamFailureCode(p.ctx.Err()))
		return
	}

	// Whatever ends the stream except Reconstructed removes this peer from the
	// session. If the connection itself is going away, handlePeerUnbound covers it.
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

	uCtx, uCleanup := joinPeerAndChannel(p.ctx, ch.ctx)
	defer uCleanup()
	cancelCode := func(cause error) wire.Code {
		if errors.Is(cause, errChannelClosed) {
			return wire.Unspecified
		}
		return streamFailureCode(cause)
	}

	for {
		ru := new(bcastpb.Sess_Update)
		err := streamio.WithRead(uCtx, s, 0, cancelCode, func() error {
			return readFrame(s, updateFrame, ru)
		})
		if uCtx.Err() != nil {
			return
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return
			}
			if re, ok := errors.AsType[*ethp2p.ResetError](err); ok {
				if re.Code == Reconstructed {
					reconstructed = true
					select {
					case ch.inbox <- channelPeerReconstructed{messageID: messageID, peerID: p.id}:
					case <-ch.ctx.Done():
					case <-p.ctx.Done():
					}
				}
				return
			}
			s.CancelRead(streamCancellationCode(err))
			return
		}
		select {
		case ch.inbox <- channelRoutingUpdate{peerID: p.id, messageID: messageID, msg: ru}:
		case <-ch.ctx.Done():
			s.CancelRead(wire.Unspecified)
			return
		case <-p.ctx.Done():
			s.CancelRead(streamFailureCode(p.ctx.Err()))
			return
		}
	}
}

func (p *PeerConn) lookupChannel(id ChannelID) *channelHandle {
	reply := make(chan *channelHandle, 1)
	if !p.sendEvent(evLookupChannel{id: id, reply: reply}) {
		return nil
	}
	select {
	case ch := <-reply:
		return ch
	case <-p.ctx.Done():
		return nil
	}
}

// routeChunk hands a chunk stream, positioned after its HEADER, to its channel.
func (p *PeerConn) routeChunk(ch *channelHandle, s ethp2p.ReceiveStream, header *bcastpb.Chunk_Header) {
	if ch == nil {
		s.CancelRead(wire.Refused)
		return
	}
	select {
	case ch.inbox <- channelChunkStream{peerID: p.id, frame: header, stream: s}:
		// Channel.drainInbox starts only after ch.ctx ends, so a send it
		// missed is visible here.
		if ch.ctx.Err() != nil {
			s.CancelRead(wire.Unspecified)
		}
	case <-ch.ctx.Done():
		s.CancelRead(wire.Unspecified)
	case <-p.ctx.Done():
		s.CancelRead(streamFailureCode(p.ctx.Err()))
	}
}

func joinPeerAndChannel(peerCtx, chCtx context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancelCause(peerCtx)
	stop := context.AfterFunc(chCtx, func() { cancel(errChannelClosed) })
	if chCtx.Err() != nil {
		cancel(errChannelClosed)
	}
	return ctx, func() { stop(); cancel(nil) }
}
