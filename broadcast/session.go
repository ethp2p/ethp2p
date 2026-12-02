package broadcast

import (
	"context"
	"fmt"
	"sync"
	"time"

	ethp2p "github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/internal/streamio"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

const (
	maxConcurrentReads       = 64
	maxOutboundChunksPerPeer = 16
)

type pendingChunkRead[CI ChunkIdent] struct {
	peer    identity.PeerID
	chunk   CI
	dataLen uint32
	stream  *quic.ReceiveStream
}

// dedupGroup tracks a shared cancellation context for concurrent reads
// of chunks with the same dedup key. When one read succeeds with
// VerdictAccepted, the group is cancelled, aborting the others.
type dedupGroup struct {
	ctx    context.Context
	cancel context.CancelCauseFunc
}

type sessionPeer struct {
	conn      *PeerConn
	inflight  int
	completed bool
}

// sessionStage tracks the lifecycle of a session as a linear progression.
// Integer comparison is intentional: s.stage >= stageDecoding means
// "complete or beyond, including origin".
type sessionStage uint8

const (
	stageConsuming     sessionStage = iota // relay, accepting chunks
	stageDecoding                          // relay, decode goroutine running
	stageReconstructed                     // relay, decode succeeded
	stageOrigin                            // origin, has the payload from the start
)

// session is the per-message state struct, generic on chunk identifier CI and
// routing type R. All Strategy mutations happen inside the owning
// Channel's run() goroutine.
type session[CI ChunkIdent, R Wire] struct {
	channelID ChannelID
	messageID MessageID
	preamble  []byte // wire bytes, sent to new peers
	stage     sessionStage

	strategy Strategy[CI, R]
	newCI    func() CI
	newR     func() R

	createdAt time.Time

	// everHadPeers is set on the first handlePeerAttached call.
	// idle uses it to distinguish "no peers yet" (wait for
	// peer attachment) from "all peers gone" (dispose).
	everHadPeers bool
	peers        map[identity.PeerID]*sessionPeer
	channelInbox chan<- channelEvent
	observer     Observer

	// activeReads bounds the number of concurrent inbound data reads.
	activeReads int
	readQueue   []pendingChunkRead[CI]

	// dedupGroups maps dedup keys to cancel functions. All concurrent
	// reads with the same non-nil key share a context; when one
	// completes with VerdictAccepted, the cancel cancels the others.
	dedupGroups map[string]*dedupGroup

	wg sync.WaitGroup

	// sessCtx is a child of the channel context. Cancelling it cancels this
	// session's inbound reads. It does not cancel a chunk write already in
	// progress: doSendChunk bounds that write by the peer context and
	// chunkWriteTimeout only.
	sessCtx    context.Context
	sessCancel context.CancelCauseFunc
}

// Close performs synchronous cleanup. Called from the channel goroutine only.
// Drops queued outbound sends, cancels inbound reads, waits for background
// goroutines to finish, closes strategy and notifies peers.
func (s *session[CI, R]) Close() {
	s.closeWithCode(wire.Unspecified)
}

// closeWithCode propagates the reason for session disposal to active stream
// readers before waiting for their cancellation to complete.
func (s *session[CI, R]) closeWithCode(code wire.Code) {
	s.notifyPeersSessionDone()
	cause := error(context.Canceled)
	switch code {
	case Redundant:
		cause = errChunkRedundant
	case wire.Refused:
		cause = errStreamRefused
	}
	s.sessCancel(cause)
	for _, pending := range s.readQueue {
		ethp2p.CancelRead(pending.stream, code)
	}
	s.readQueue = nil
	s.wg.Wait()
	s.strategy.Close()
}

// notifyPeersComplete marks every peer's outbound session stream for closure,
// telling it we no longer need chunks. Called as soon as the strategy signals
// completeness (before decode), since decode failure is non-recoverable.
func (s *session[CI, R]) notifyPeersComplete() {
	key := sessionKey{s.channelID, s.messageID}
	for _, sp := range s.peers {
		sp.conn.out.closeSessionStream(key)
	}
}

// notifyPeersSessionDone marks the peer session closed so the outbound loop
// closes its session stream and drops the chunk slot. It covers completed peers
// too: notifyPeersComplete ended only their session stream, and their chunk slot
// stays registered until this close.
func (s *session[CI, R]) notifyPeersSessionDone() {
	key := sessionKey{s.channelID, s.messageID}
	for _, sp := range s.peers {
		sp.conn.out.closeSession(key)
	}
}

// handleChunkStream decodes chunkID once, validates dataLen, and either starts
// an inbound payload read or queues the stream when activeReads is at cap.
func (s *session[CI, R]) handleChunkStream(peer identity.PeerID, chunkID []byte, dataLen uint32, stream *quic.ReceiveStream) {
	chunk := s.newCI()
	if err := chunk.Unmarshal(chunkID); err != nil {
		s.observer.OnChunkError(ChunkProcessError{
			Peer:      peer,
			ChannelID: s.channelID,
			MessageID: s.messageID,
			Err:       fmt.Errorf("unmarshal chunk id: %w", err),
		})
		ethp2p.CancelRead(stream, wire.Unspecified)
		return
	}
	if dataLen > maxChunkDataSize {
		s.observer.OnChunkError(ChunkProcessError{
			Peer:      peer,
			ChannelID: s.channelID,
			MessageID: s.messageID,
			Err:       fmt.Errorf("chunk data length %d exceeds max %d", dataLen, maxChunkDataSize),
		})
		ethp2p.CancelRead(stream, wire.Unspecified)
		return
	}
	s.enqueueOrStartRead(peer, chunk, dataLen, stream)
}

func (s *session[CI, R]) redundantVerdict() Verdict {
	if s.stage >= stageReconstructed {
		return VerdictSurplus
	}
	if s.stage == stageDecoding {
		return VerdictDecoding
	}
	return VerdictRedundant
}

func (s *session[CI, R]) enqueueOrStartRead(peer identity.PeerID, chunk CI, dataLen uint32, stream *quic.ReceiveStream) {
	// The strategy is frozen for Decode once the session leaves stageConsuming,
	// so HaveChunk is consulted only before that.
	haveChunk := s.stage < stageDecoding && s.strategy.HaveChunk(chunk)
	if s.stage >= stageDecoding || haveChunk {
		s.observer.OnChunkRcvd(peer, s.channelID, s.messageID, s.redundantVerdict())
		ethp2p.CancelRead(stream, Redundant)
		return
	}

	// The actor never waits for a reader. Queue independent payload reads and
	// let handleReadDone wake drainReads when an active reader finishes.
	if s.activeReads >= maxConcurrentReads {
		s.readQueue = append(s.readQueue, pendingChunkRead[CI]{peer, chunk, dataLen, stream})
		return
	}
	s.activeReads++

	readCtx := s.sessCtx
	dedupKey := s.strategy.DedupKey(chunk)
	if dedupKey != nil {
		key := string(dedupKey)
		grp, ok := s.dedupGroups[key]
		if !ok {
			ctx, cancel := context.WithCancelCause(s.sessCtx)
			grp = &dedupGroup{ctx: ctx, cancel: cancel}
			s.dedupGroups[key] = grp
		}
		readCtx = grp.ctx
	}

	msgID := s.messageID
	inbox := s.channelInbox
	s.wg.Go(func() {
		var (
			buf []byte
			ok  bool
		)
		defer func() {
			select {
			case inbox <- channelChunkReadDone[CI]{
				messageID: msgID,
				peerID:    peer,
				chunk:     chunk,
				payload:   buf,
				ok:        ok,
			}:
			case <-s.sessCtx.Done():
			}
		}()

		err := streamio.Do(readCtx, chunkReadTimeout, stream.SetReadDeadline, func(cause error) {
			ethp2p.CancelRead(stream, streamCancellationCode(cause))
		}, func() error {
			var readErr error
			buf, readErr = readChunkData(stream, dataLen)
			return readErr
		})
		if err != nil {
			if readCtx.Err() == nil {
				// Reads never cancel a side, so end it here with the read error's code.
				ethp2p.CancelRead(stream, streamCancellationCode(err))
			}
			buf = nil
			return
		}
		ok = true
	})
}

func (s *session[CI, R]) handleReadDone(e channelChunkReadDone[CI]) {
	if s.activeReads > 0 {
		s.activeReads--
	}
	if e.ok {
		s.handleChunkData(e.peerID, e.chunk, e.payload)
	}
	s.drainReads()
}

func (s *session[CI, R]) drainReads() {
	for len(s.readQueue) > 0 && s.activeReads < maxConcurrentReads {
		pending := s.readQueue[0]
		s.readQueue[0] = pendingChunkRead[CI]{}
		s.readQueue = s.readQueue[1:]
		s.enqueueOrStartRead(pending.peer, pending.chunk, pending.dataLen, pending.stream)
	}
	if len(s.readQueue) == 0 {
		s.readQueue = nil
	}
}

// handleChunkData processes fully-read chunk data using the already-decoded
// chunk identifier. Called on the channel goroutine via channelChunkReadDone.
func (s *session[CI, R]) handleChunkData(peer identity.PeerID, chunk CI, payload []byte) {
	if s.strategy.HaveChunk(chunk) {
		s.observer.OnChunkRcvd(peer, s.channelID, s.messageID, s.redundantVerdict())
		return
	}

	verdict := s.strategy.VerifyChunk(peer, chunk, payload)
	switch verdict {
	case VerdictAccepted:
		s.acceptChunk(peer, chunk, payload)
	case VerdictPending:
	default:
		s.observer.OnChunkRcvd(peer, s.channelID, s.messageID, verdict)
	}
}

// handleVerifyResult processes the outcome of an async chunk verification.
// Called on the channel goroutine via channelVerifyResult.
func (s *session[CI, R]) handleVerifyResult(peer identity.PeerID, chunk CI, payload []byte, verdict Verdict) {
	switch verdict {
	case VerdictAccepted:
		s.acceptChunk(peer, chunk, payload)
	default:
		s.observer.OnChunkRcvd(peer, s.channelID, s.messageID, verdict)
	}
}

// acceptChunk delivers a verified chunk to the strategy. The strategy
// decides when to cancel the dedup group by calling dedup.Cancel().
// Called from handleChunkData (sync verification) and
// handleVerifyResult (async verification).
func (s *session[CI, R]) acceptChunk(peer identity.PeerID, chunk CI, payload []byte) {
	dedup := s.buildDedupCancel(chunk)
	verdict, complete, err := s.strategy.TakeChunk(peer, chunk, payload, dedup)
	if err != nil {
		s.observer.OnChunkError(ChunkProcessError{Peer: peer, ChannelID: s.channelID, MessageID: s.messageID, Err: err})
	}
	s.observer.OnChunkRcvd(peer, s.channelID, s.messageID, verdict)

	if verdict == VerdictAccepted {
		have, need := s.strategy.Progress()
		s.observer.OnStrategyProgress(s.channelID, s.messageID, have, need)
		if complete && s.stage == stageConsuming {
			// Tell peers we no longer need chunks immediately,
			// before the decode goroutine starts. Since decode
			// failure is non-recoverable, there is no reason to
			// keep accepting inbound traffic.
			s.stage = stageDecoding
			s.notifyPeersComplete()
			strategy := s.strategy
			msgID := s.messageID
			inbox := s.channelInbox
			s.wg.Go(func() {
				payload, err := strategy.Decode()
				select {
				case inbox <- channelDecoded{messageID: msgID, payload: payload, err: err}:
				case <-s.sessCtx.Done():
				}
			})
		}
	}
	s.drainPolls()
}

// buildDedupCancel looks up the dedup group for chunk and returns a
// cancel handle that, when called, tears down the group context and
// cleans up session bookkeeping (dedupGroups).
func (s *session[CI, R]) buildDedupCancel(chunk CI) *DedupCancel {
	dedupKey := s.strategy.DedupKey(chunk)
	if dedupKey == nil {
		return nil
	}
	key := string(dedupKey)
	grp, ok := s.dedupGroups[key]
	if !ok {
		return nil
	}
	return &DedupCancel{CancelFunc: func() {
		grp.cancel(errChunkRedundant)
		delete(s.dedupGroups, key)
	}}
}

func (s *session[CI, R]) cancelPeerHandles(sp *sessionPeer, peer identity.PeerID, handles []ChunkHandle) {
	for _, handle := range handles {
		if sp.inflight > 0 {
			sp.inflight--
		}
		s.strategy.ChunkSent(peer, handle, ErrChunkCancelled)
	}
}

func (s *session[CI, R]) handleRoutingUpdate(peer identity.PeerID, data []byte) {
	update := s.newR()
	if err := update.Unmarshal(data); err != nil {
		s.observer.OnChunkError(ChunkProcessError{Peer: peer, ChannelID: s.channelID, MessageID: s.messageID, Err: err})
		return
	}
	cancelHandles, err := s.strategy.RoutingUpdate(peer, update)
	if err != nil {
		s.observer.OnChunkError(ChunkProcessError{Peer: peer, ChannelID: s.channelID, MessageID: s.messageID, Err: err})
	}
	s.observer.OnRoutingUpdate(peer, s.channelID, s.messageID)
	if len(cancelHandles) > 0 {
		if sp := s.peers[peer]; sp != nil {
			key := sessionKey{s.channelID, s.messageID}
			s.cancelPeerHandles(sp, peer, sp.conn.out.cancelChunks(key, cancelHandles))
		}
	}
	s.drainPolls()
}

func (s *session[CI, R]) handleSendComplete(peer identity.PeerID, handle ChunkHandle, err error, size int) {
	if sp := s.peers[peer]; sp != nil && sp.inflight > 0 {
		sp.inflight--
	}
	s.strategy.ChunkSent(peer, handle, err)
	if err == nil {
		s.observer.OnChunkSent(peer, s.channelID, s.messageID, size)
	}
	s.drainPolls()
}

func (s *session[CI, R]) handlePeerAttached(p *PeerConn) {
	// The channel unbinds a peer ID before it binds that ID's next PeerConn,
	// so an attached ID here is p itself and attaching is idempotent.
	if s.peers[p.id] != nil {
		return
	}
	s.everHadPeers = true
	sp := &sessionPeer{conn: p}
	s.peers[p.id] = sp
	s.strategy.AttachPeer(p.id)

	// Bundle initial routing with SessionOpen so the peer has our
	// inventory before any chunk traffic.
	// TODO: this leaks origin identity; a peer receiving "I have everything"
	// as the first routing update can infer it is directly connected to the
	// publisher. Consider delaying or fuzzing the initial routing update for
	// origin sessions.
	var initialRouting []byte
	if routing, ok := s.strategy.PollRouting(true); ok {
		initialRouting, _ = routing.Marshal()
		s.observer.OnRoutingUpdate(p.id, s.channelID, s.messageID)
	}
	p.out.openSession(peerOpenSession{
		channelID:      s.channelID,
		messageID:      s.messageID,
		preamble:       s.preamble,
		initialRouting: initialRouting,
	})
	s.drainPolls()
}

func (s *session[CI, R]) handlePeerDropped(peer identity.PeerID) {
	if sp := s.peers[peer]; sp != nil {
		key := sessionKey{s.channelID, s.messageID}
		s.cancelPeerHandles(sp, peer, sp.conn.out.closeSession(key))
	}
	kept := s.readQueue[:0]
	for _, pending := range s.readQueue {
		if pending.peer == peer {
			ethp2p.CancelRead(pending.stream, wire.Unspecified)
		} else {
			kept = append(kept, pending)
		}
	}
	clear(s.readQueue[len(kept):])
	if len(kept) == 0 {
		s.readQueue = nil
	} else {
		s.readQueue = kept
	}
	delete(s.peers, peer)
	s.strategy.DetachPeer(peer, false)
}

func (s *session[CI, R]) handlePeerCompleted(peer identity.PeerID) {
	sp, ok := s.peers[peer]
	if !ok || sp.completed {
		return
	}
	sp.completed = true
	key := sessionKey{s.channelID, s.messageID}
	s.cancelPeerHandles(sp, peer, sp.conn.out.dropSessionChunks(key))
	s.strategy.DetachPeer(peer, true)
}

// idle reports that the session has no remaining work.
func (s *session[CI, R]) idle() bool {
	if !s.everHadPeers {
		return false
	}
	switch s.stage {
	case stageConsuming:
		return len(s.peers) == 0
	case stageDecoding:
		return false
	default: // stageReconstructed, stageOrigin
		for _, sp := range s.peers {
			if !sp.completed {
				return false
			}
		}
		return true
	}
}

// drainPolls emits routing first so peers learn our state before
// receiving chunks, then dispatches all pending chunk sends.
func (s *session[CI, R]) drainPolls() {
	if routing, ok := s.strategy.PollRouting(false); ok {
		s.broadcastRouting(routing)
	}
	chunks := s.strategy.PollChunks()
	for _, c := range chunks {
		s.sendChunk(c.Peer, c.ChunkID, c.Data)
	}
}

// sendChunk marshals and dispatches a chunk to the target peer, up to
// maxOutboundChunksPerPeer concurrent in-flight chunks per peer.
func (s *session[CI, R]) sendChunk(peer identity.PeerID, chunkID CI, data []byte) {
	handle := chunkID.Handle()
	chunkIDBytes, err := chunkID.Marshal()
	if err != nil {
		s.strategy.ChunkSent(peer, handle, ErrChunkMarshal)
		return
	}
	sp := s.peers[peer]
	if sp == nil {
		s.strategy.ChunkSent(peer, handle, ErrChunkPeerGone)
		return
	}
	if sp.inflight >= maxOutboundChunksPerPeer {
		s.strategy.ChunkSent(peer, handle, ErrChunkSlotFull)
		return
	}
	chunk := peerSendChunk{
		peerID:      peer,
		channelID:   s.channelID,
		messageID:   s.messageID,
		handle:      handle,
		chunkID:     chunkIDBytes,
		payload:     data,
		resultCh:    s.channelInbox,
		sessionDone: s.sessCtx.Done(),
	}
	if !sp.conn.out.enqueueChunk(chunk) {
		s.strategy.ChunkSent(peer, handle, ErrChunkPeerGone)
		return
	}
	sp.inflight++
}

func (s *session[CI, R]) broadcastRouting(update R) {
	data, err := update.Marshal()
	if err != nil {
		return
	}
	for pid, sp := range s.peers {
		if sp.completed {
			continue
		}
		if sp.conn.out.setRouting(peerSendRouting{
			channelID: s.channelID,
			messageID: s.messageID,
			update:    data,
		}) {
			s.observer.OnRoutingUpdate(pid, s.channelID, s.messageID)
		}
	}
}
