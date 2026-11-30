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
func (p *PeerConn) runCtrlReader(ctrlIn ethp2p.ReceiveStream) {
	var cause error
	defer func() { p.cancel(cause) }()
	for {
		var (
			typ  frame.Type
			data []byte
		)
		err := streamio.WithRead(p.ctx, ctrlIn, 0, streamFailureCode, func() error {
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
			ctrlIn.CancelRead(streamCancellationCode(err))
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
			ctrlIn.CancelRead(wire.Refused)
			return
		}
		channelID := ChannelID(channel)
		if isSub {
			p.engine.sendCmd(p.ctx.Done(), cmdPeerSub{peer: p, channelID: channelID})
		} else {
			p.engine.sendCmd(p.ctx.Done(), cmdPeerUnsub{peer: p, channelID: channelID})
		}
	}
}

// runCtrlWriter executes one control write at a time received on ctrlTx (cap 1),
// reporting evCtrlDone after each transition so PeerConn.run can schedule the next.
func (p *PeerConn) runCtrlWriter(ctrlOut ethp2p.SendStream, ctrlTx <-chan peerCtrlEvent) {
	sessions := make(map[sessionKey]ethp2p.SendStream)
	defer func() {
		if ctrlOut != nil {
			ctrlOut.CancelWrite(wire.Unspecified)
		}
		for _, s := range sessions {
			s.CancelWrite(wire.Unspecified)
		}
	}()

	for {
		select {
		case evt := <-ctrlTx:
			ok, openedKey, openGen := p.handleCtrl(evt, ctrlOut, sessions)
			if !p.sendEvent(evCtrlDone{openedKey: openedKey, openGen: openGen, ok: ok}) {
				return
			}
		case <-p.ctx.Done():
			return
		}
	}
}

// runChunkWriter executes one chunk send at a time received on chunkTx (cap 1),
// posting channelChunkSent directly to the session's channel and evChunkDone back
// to PeerConn.run.
func (p *PeerConn) runChunkWriter(chunkTx <-chan peerSendChunk) {
	for {
		select {
		case chunk := <-chunkTx:
			p.handleSendChunk(chunk)
			if !p.sendEvent(evChunkDone{}) {
				return
			}
		case <-p.ctx.Done():
			return
		}
	}
}

func (p *PeerConn) handleCtrl(
	evt peerCtrlEvent,
	ctrlOut ethp2p.SendStream,
	sessions map[sessionKey]ethp2p.SendStream,
) (ok bool, openedKey *sessionKey, openGen uint64) {
	switch e := evt.(type) {
	case peerOpenSession:
		if p.handleSessionOpen(e, sessions) {
			key := sessionKey{channelID: e.channelID, messageID: e.messageID}
			return true, &key, e.openGen
		}
		return false, nil, 0
	case peerSendRouting:
		p.handleSendRoutingUpdate(e, sessions)
		return true, nil, 0
	case peerSubscribe:
		return p.writeCtrl(ctrlOut, subscribeFrame, &bcastpb.Bcast_Subscribe{Channel: string(e.channelID)}), nil, 0
	case peerUnsubscribe:
		return p.writeCtrl(ctrlOut, unsubscribeFrame, &bcastpb.Bcast_Unsubscribe{Channel: string(e.channelID)}), nil, 0
	case peerCloseSession:
		key := sessionKey(e)
		if s := sessions[key]; s != nil {
			if err := s.Close(); err != nil {
				s.CancelWrite(streamFailureCode(err))
			}
			delete(sessions, key)
		}
		return true, nil, 0
	case peerCloseStream:
		key := sessionKey(e)
		if s := sessions[key]; s != nil {
			s.CancelWrite(Reconstructed)
			delete(sessions, key)
		}
		return true, nil, 0
	}
	return true, nil, 0
}

func (p *PeerConn) handleSessionOpen(e peerOpenSession, sessions map[sessionKey]ethp2p.SendStream) bool {
	key := sessionKey{e.channelID, e.messageID}
	if previous := sessions[key]; previous != nil {
		if err := previous.Close(); err != nil {
			previous.CancelWrite(streamFailureCode(err))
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
		err = streamio.WithWrite(p.ctx, s, 0, streamFailureCode, func() error {
			_, werr := s.Write(frames)
			return werr
		})
	}
	if err != nil {
		if p.ctx.Err() == nil {
			s.CancelWrite(streamFailureCode(err))
		}
		p.cancel(nil)
		return false
	}

	sessions[key] = s
	return true
}

// writeCtrl writes a frame of type typ to ctrlOut. On failure, cancels the peer
// context so all goroutines shut down.
func (p *PeerConn) writeCtrl(ctrlOut ethp2p.SendStream, typ frame.Type, msg proto.Message) bool {
	err := streamio.WithWrite(p.ctx, ctrlOut, 0, streamFailureCode, func() error {
		return writeFrame(ctrlOut, typ, msg)
	})
	if err != nil {
		if p.ctx.Err() == nil {
			ctrlOut.CancelWrite(streamFailureCode(err))
		}
		p.cancel(nil)
		return false
	}
	return true
}

func (p *PeerConn) handleSendRoutingUpdate(e peerSendRouting, sessions map[sessionKey]ethp2p.SendStream) {
	key := sessionKey{e.channelID, e.messageID}
	stream := sessions[key]
	if stream == nil {
		return
	}
	upd := &bcastpb.Sess_Update{Data: e.update}
	err := streamio.WithWrite(p.ctx, stream, 0, streamFailureCode, func() error {
		return writeFrame(stream, updateFrame, upd)
	})
	if err != nil {
		if p.ctx.Err() == nil {
			stream.CancelWrite(streamFailureCode(err))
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

func (p *PeerConn) doSendChunk(e peerSendChunk) (int, error) {
	// This check is load-bearing, not a shortcut: e.ctx is a per-chunk
	// context derived from the session ctx, cancelled individually via the
	// session's outboundCancels. It is not derived from p.ctx, and nothing
	// below consults it, so without this check a chunk cancelled on its own
	// would still be sent.
	if e.ctx.Err() != nil {
		return 0, ErrChunkCancelled
	}

	ctx, cancel := context.WithDeadline(p.ctx, time.Now().Add(chunkWriteTimeout))
	defer cancel()
	s, err := p.handle.OpenUniStream(ctx)
	if err != nil {
		return 0, ErrChunkWriteFail
	}

	header, err := proto.Marshal(&bcastpb.Chunk_Header{
		Channel:    string(e.channelID),
		ObjectId:   string(e.messageID),
		ChunkId:    e.chunkID,
		DataLength: uint32(len(e.payload)),
	})
	if err != nil {
		s.CancelWrite(wire.Unspecified)
		return 0, ErrChunkWriteFail
	}
	// HEADER and the DATA frame's type and length go in one write; the
	// payload follows uncopied.
	head := frame.Append(nil, headerFrame, header)
	head = frame.AppendHead(head, dataFrame, len(e.payload))

	err = streamio.WithWrite(ctx, s, chunkWriteTimeout, func(cause error) wire.Code {
		return streamFailureCode(errors.Join(cause, p.ctx.Err()))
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
			s.CancelWrite(streamFailureCode(err))
		}
		return 0, ErrChunkWriteFail
	}
	return len(e.payload), nil
}
