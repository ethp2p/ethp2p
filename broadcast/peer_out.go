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
	"github.com/quic-go/quic-go"
	"google.golang.org/protobuf/proto"
)

const chunkWriteTimeout = 5 * time.Second

type sessionKey struct {
	channelID ChannelID
	messageID MessageID
}

// runCtrlReader reads and dispatches control messages from the peer's inbound
// control stream. When the stream ends, it stops this broadcast binding, with
// a violation cause if the peer sent a bad frame.
func (p *PeerConn) runCtrlReader(ctrlIn *quic.ReceiveStream) {
	var cause error
	defer func() { p.cancel(cause) }()
	for {
		var (
			typ  frame.Type
			data []byte
		)
		err := streamio.Do(p.ctx, 0, ctrlIn.SetReadDeadline, func(c error) {
			ethp2p.CancelRead(ctrlIn, streamFailureCode(c))
		}, func() error {
			var readErr error
			typ, data, readErr = frame.Read(ctrlIn, maxBroadcastFrame)
			return readErr
		})
		if p.ctx.Err() != nil {
			return
		}
		if err != nil {
			// FIN between frames ends the binding without a violation.
			if !errors.Is(err, io.EOF) && isPeerFault(err) {
				cause = peerViolation(fmt.Errorf("control stream: %w", err))
			}
			ethp2p.CancelRead(ctrlIn, streamCancellationCode(err))
			return
		}
		var (
			channel string
			isSub   bool
		)
		switch typ {
		case subscribeFrame:
			var msg bcastpb.Bcast_Subscribe
			err = unmarshalFrame(data, &msg)
			channel, isSub = msg.Channel, true
		case unsubscribeFrame:
			var msg bcastpb.Bcast_Unsubscribe
			err = unmarshalFrame(data, &msg)
			channel, isSub = msg.Channel, false
		default:
			// HANDSHAKE comes only first, and the handshake consumed it.
			err = fmt.Errorf("frame type %d: %w", typ, errUnexpectedFrame)
		}
		if err != nil {
			cause = peerViolation(fmt.Errorf("control stream: %w", err))
			ethp2p.CancelRead(ctrlIn, wire.Refused)
			return
		}
		channelID := ChannelID(channel)
		if isSub {
			p.engine.onPeerSub(p, channelID)
		} else {
			p.engine.onPeerUnsub(p, channelID)
		}
	}
}

// runCtrlWriter drains coalesced outbound control transitions in phase order
// and sleeps on p.out.ctrlWake when idle.
func (p *PeerConn) runCtrlWriter(ctrlOut *quic.SendStream) {
	sessions := make(map[sessionKey]*quic.SendStream)
	defer func() {
		if ctrlOut != nil {
			ethp2p.CancelWrite(ctrlOut, wire.Unspecified)
		}
		for _, s := range sessions {
			ethp2p.CancelWrite(s, wire.Unspecified)
		}
	}()

	for {
		evt, ok := p.out.nextCtrl()
		if !ok {
			select {
			case <-p.out.ctrlWake:
				continue
			case <-p.ctx.Done():
				return
			}
		}
		ok = p.handleCtrl(evt, ctrlOut, sessions)
		if open, isOpen := evt.(peerOpenSession); isOpen {
			p.out.markOpened(sessionKey{channelID: open.channelID, messageID: open.messageID}, open.openGen, ok)
		}
		if p.ctx.Err() != nil {
			return
		}
	}
}

// runChunkWriter drains ready chunk sends in round-robin order and sleeps on
// p.out.chunkWake when idle.
func (p *PeerConn) runChunkWriter() {
	for {
		chunk, ok := p.out.nextChunk()
		if !ok {
			select {
			case <-p.out.chunkWake:
				continue
			case <-p.ctx.Done():
				return
			}
		}
		p.handleSendChunk(chunk)
		if p.ctx.Err() != nil {
			return
		}
	}
}

func (p *PeerConn) handleCtrl(
	evt peerCtrlEvent,
	ctrlOut *quic.SendStream,
	sessions map[sessionKey]*quic.SendStream,
) bool {
	switch e := evt.(type) {
	case peerOpenSession:
		return p.handleSessionOpen(e, sessions)
	case peerSendRouting:
		p.handleSendRoutingUpdate(e, sessions)
		return true
	case peerSubscribe:
		return p.writeCtrl(ctrlOut, subscribeFrame, &bcastpb.Bcast_Subscribe{Channel: string(e.channelID)})
	case peerUnsubscribe:
		return p.writeCtrl(ctrlOut, unsubscribeFrame, &bcastpb.Bcast_Unsubscribe{Channel: string(e.channelID)})
	case peerCloseSession:
		key := sessionKey(e)
		if s := sessions[key]; s != nil {
			if err := s.Close(); err != nil {
				ethp2p.CancelWrite(s, streamFailureCode(err))
			}
			delete(sessions, key)
		}
		return true
	case peerCloseStream:
		key := sessionKey(e)
		if s := sessions[key]; s != nil {
			ethp2p.CancelWrite(s, Reconstructed)
			delete(sessions, key)
		}
		return true
	}
	return true
}

func (p *PeerConn) handleSessionOpen(e peerOpenSession, sessions map[sessionKey]*quic.SendStream) bool {
	key := sessionKey{e.channelID, e.messageID}
	if previous := sessions[key]; previous != nil {
		if err := previous.Close(); err != nil {
			ethp2p.CancelWrite(previous, streamFailureCode(err))
		}
		delete(sessions, key)
	}

	s, err := p.handle.OpenUniStream(p.ctx)
	if err != nil {
		p.cancel(nil)
		return false
	}

	// OPEN and PREAMBLE go in one write.
	frames, err := appendFrame(nil, openFrame, &bcastpb.Sess_Open{
		Channel:       string(e.channelID),
		ObjectId:      string(e.messageID),
		InitialUpdate: e.initialRouting,
	})
	if err == nil {
		frames, err = appendFrame(frames, preambleFrame, &bcastpb.Sess_Preamble{Data: e.preamble})
	}
	if err == nil {
		err = streamio.Do(p.ctx, 0, s.SetWriteDeadline, func(cause error) {
			ethp2p.CancelWrite(s, streamFailureCode(cause))
		}, func() error {
			_, werr := s.Write(frames)
			return werr
		})
	}
	if err != nil {
		if p.ctx.Err() == nil {
			ethp2p.CancelWrite(s, streamFailureCode(err))
		}
		p.cancel(nil)
		return false
	}

	sessions[key] = s
	return true
}

func (p *PeerConn) writeCtrl(ctrlOut *quic.SendStream, typ frame.Type, msg proto.Message) bool {
	err := streamio.Do(p.ctx, 0, ctrlOut.SetWriteDeadline, func(cause error) {
		ethp2p.CancelWrite(ctrlOut, streamFailureCode(cause))
	}, func() error {
		return writeFrame(ctrlOut, typ, msg)
	})
	if err != nil {
		if p.ctx.Err() == nil {
			ethp2p.CancelWrite(ctrlOut, streamFailureCode(err))
		}
		p.cancel(nil)
		return false
	}
	return true
}

func (p *PeerConn) handleSendRoutingUpdate(e peerSendRouting, sessions map[sessionKey]*quic.SendStream) {
	key := sessionKey{e.channelID, e.messageID}
	stream := sessions[key]
	if stream == nil {
		return
	}
	upd := &bcastpb.Sess_Update{Data: e.update}
	err := streamio.Do(p.ctx, 0, stream.SetWriteDeadline, func(cause error) {
		ethp2p.CancelWrite(stream, streamFailureCode(cause))
	}, func() error {
		return writeFrame(stream, updateFrame, upd)
	})
	if err != nil {
		if p.ctx.Err() == nil {
			ethp2p.CancelWrite(stream, streamFailureCode(err))
		}
		delete(sessions, key)
	}
}

func (p *PeerConn) handleSendChunk(e peerSendChunk) {
	size, err := p.doSendChunk(e)
	select {
	case e.resultCh <- channelChunkSent{
		messageID: e.messageID, peerID: e.peerID, handle: e.handle, err: err, size: size,
	}:
	case <-e.sessionDone:
	case <-p.ctx.Done():
	}
}

func encodeChunkHead(e peerSendChunk) ([]byte, error) {
	header, err := proto.Marshal(&bcastpb.Chunk_Header{
		Channel:    string(e.channelID),
		ObjectId:   string(e.messageID),
		ChunkId:    e.chunkID,
		DataLength: uint32(len(e.payload)),
	})
	if err != nil {
		return nil, err
	}
	// HEADER and the DATA frame's type and length go in one write; the
	// payload follows uncopied.
	head := frame.Append(nil, headerFrame, header)
	return frame.AppendHead(head, dataFrame, len(e.payload)), nil
}

func (p *PeerConn) doSendChunk(e peerSendChunk) (int, error) {
	head, err := encodeChunkHead(e)
	if err != nil {
		return 0, ErrChunkWriteFail
	}

	ctx, cancel := context.WithTimeout(p.ctx, chunkWriteTimeout)
	defer cancel()
	s, err := p.handle.OpenUniStream(ctx)
	if err != nil {
		return 0, ErrChunkWriteFail
	}

	err = streamio.Do(ctx, 0, s.SetWriteDeadline, func(cause error) {
		ethp2p.CancelWrite(s, streamFailureCode(errors.Join(cause, p.ctx.Err())))
	}, func() error {
		if _, err := s.Write(head); err != nil {
			return err
		}
		if _, err := s.Write(e.payload); err != nil {
			return err
		}
		return s.Close()
	})
	if err != nil {
		if ctx.Err() == nil {
			ethp2p.CancelWrite(s, streamFailureCode(err))
		}
		return 0, ErrChunkWriteFail
	}
	return len(e.payload), nil
}
