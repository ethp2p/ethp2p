package broadcast

import (
	"context"
	"time"

	ethp2p "github.com/ethp2p/ethp2p"

	bcastpb "github.com/ethp2p/ethp2p/broadcast/pb"
	"github.com/ethp2p/ethp2p/identity"
)

// channelEvent is the marker interface for events sent to a Channel inbox.
type channelEvent interface {
	channelEvent()
}

// parkedGroup is one message's parked chunk streams and the first chunk's
// arrival time, which bounds the group's TTL.
type parkedGroup struct {
	at      time.Time
	streams []channelChunkStream
}

// channelChunkStream represents an inbound chunk stream. The frame carries
// the wire metadata; the stream holds the unread payload.
type channelChunkStream struct {
	peerID identity.PeerID
	frame  *bcastpb.Chunk_Header
	stream ethp2p.ReceiveStream
}

// channelChunkReadDone is posted by a read goroutine (spawned by session) when
// an inbound chunk payload read completes, succeeds, or fails.
type channelChunkReadDone[CI ChunkIdent] struct {
	messageID MessageID
	peerID    identity.PeerID
	chunk     CI
	payload   []byte
	ok        bool
}

// channelExpiry is posted by a session's or parked group's deadline timer.
type channelExpiry struct{}

type channelSessionOpen struct {
	peerID   identity.PeerID
	msg      *bcastpb.Sess_Open
	preamble []byte
}

// channelPeerChange notifies the channel of a topology mutation.
// peerRef != nil means joined; nil means left.
type channelPeerChange struct {
	peerID  identity.PeerID
	peerRef *PeerConn // non-nil = joined, nil = left
}

// channelPeerReconstructed is sent by PeerConn when a remote peer resets its
// session stream with Reconstructed.
type channelPeerReconstructed struct {
	messageID MessageID
	peerID    identity.PeerID
}

// channelPeerSessionEnded is sent by PeerConn when a peer's inbound session
// stream for a message ends for any reason other than Reconstructed (clean
// close, other reset, or read error) while the connection is still live. The
// peer leaves that session only. peer identifies the connection that owned the
// stream. The peer is not re-attached if it later opens the message again;
// its initial_update is still applied.
type channelPeerSessionEnded struct {
	messageID MessageID
	peerID    identity.PeerID
	peer      *PeerConn
}

type channelPublish[CI ChunkIdent, R Wire] struct {
	messageID    MessageID
	strategy     Strategy[CI, R]
	preambleData []byte // pre-marshalled preamble
	errCh        chan error
}

type channelSubscribe struct {
	ch    chan FullMessage
	errCh chan error
}

type channelChunkSent struct {
	messageID MessageID
	peerID    identity.PeerID
	handle    ChunkHandle
	err       error
	size      int
}

type channelRoutingUpdate struct {
	peerID    identity.PeerID
	messageID MessageID
	msg       *bcastpb.Sess_Update
}

type channelVerifyResult[CI ChunkIdent] struct {
	messageID MessageID
	peerID    identity.PeerID
	chunk     CI
	payload   []byte
	verdict   Verdict
}

type channelDecoded struct {
	messageID MessageID
	payload   []byte
	err       error
}

func (channelChunkStream) channelEvent()       {}
func (channelChunkReadDone[CI]) channelEvent() {}
func (channelExpiry) channelEvent()            {}
func (channelSessionOpen) channelEvent()       {}
func (channelPeerChange) channelEvent()        {}
func (channelPeerReconstructed) channelEvent() {}
func (channelPeerSessionEnded) channelEvent()  {}
func (channelPublish[CI, R]) channelEvent()    {}
func (channelSubscribe) channelEvent()         {}
func (channelChunkSent) channelEvent()         {}
func (channelRoutingUpdate) channelEvent()     {}
func (channelVerifyResult[CI]) channelEvent()  {}
func (channelDecoded) channelEvent()           {}

// peerCtrlEvent is a control event from Session to PeerConn's outbound loop.
type peerCtrlEvent interface {
	peerCtrlEvent()
}

type peerOpenSession struct {
	channelID      ChannelID
	messageID      MessageID
	preamble       []byte
	initialRouting []byte // embedded in SessionOpen proto message
	openGen        uint64 // internal PeerConn generation matching evCtrlDone
}

type peerSubscribe struct {
	channelID ChannelID
}

type peerUnsubscribe struct {
	channelID ChannelID
}

type peerSendRouting struct {
	channelID ChannelID
	messageID MessageID
	update    []byte
}

type peerCloseSession struct {
	channelID ChannelID
	messageID MessageID
}

// peerCloseStream tells PeerConn to close the outbound session
// stream (signaling we no longer need chunks) but keep the chunk slot
// alive so we can continue serving chunks to this peer.
type peerCloseStream struct {
	channelID ChannelID
	messageID MessageID
}

func (peerOpenSession) peerCtrlEvent()  {}
func (peerSendRouting) peerCtrlEvent()  {}
func (peerSubscribe) peerCtrlEvent()    {}
func (peerUnsubscribe) peerCtrlEvent()  {}
func (peerCloseSession) peerCtrlEvent() {}
func (peerCloseStream) peerCtrlEvent()  {}

func (peerOpenSession) peerCmd()  {}
func (peerSendRouting) peerCmd()  {}
func (peerCloseSession) peerCmd() {}
func (peerCloseStream) peerCmd()  {}
func (peerSendChunk) peerCmd()    {}

// peerSendChunk is a chunk send request from Session to PeerConn.
// Each event carries its return address (resultCh) so PeerConn does not
// maintain a session-to-inbox map. handle is threaded back in
// channelChunkSent for correlation; chunkID carries the wire bytes.
type peerSendChunk struct {
	peerID      identity.PeerID
	channelID   ChannelID
	messageID   MessageID
	handle      ChunkHandle
	chunkID     []byte
	payload     []byte
	ctx         context.Context
	resultCh    chan<- channelEvent
	sessionDone <-chan struct{}
}
