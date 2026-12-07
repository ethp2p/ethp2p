package broadcast

import "context"

// Manifest describes an encoded object's immutable coding parameters and
// cryptographic commitment carried on the wire.
type Manifest struct {
	ObjectID     ObjectID
	Commitment   [32]byte
	SchemeID     uint8
	ObjectLength uint32
	Params       []byte
}

// Piece is one verified unit of a coded or whole object.
type Piece struct {
	Header []byte
	Body   []byte
}

// Verdict reports how a [Session] classified a verified inbound [Piece].
type Verdict uint8

const (
	// VerdictAccepted indicates the piece was novel and accepted by the session.
	VerdictAccepted Verdict = iota
	// VerdictRedundant indicates the piece was already known or no longer needed.
	VerdictRedundant
	// VerdictInvalid indicates the piece was inconsistent with the session.
	VerdictInvalid
)

// SendOutcome reports the terminal result of an outbound piece stream.
type SendOutcome uint8

const (
	// SendWritten indicates the piece was completely written and finished cleanly.
	SendWritten SendOutcome = iota
	// SendRemoteRedundant indicates the remote peer reported the piece or object redundant.
	SendRemoteRedundant
	// SendCancelled indicates the local node cancelled the send before completion.
	SendCancelled
	// SendFailed indicates the send failed due to a transport or peer error.
	SendFailed
)

// SendResult summarizes an outbound piece transmission for [Session.Sent].
type SendResult struct {
	Outcome      SendOutcome
	PayloadBytes int
}

// PeerKey is an opaque per-connection peer attachment handle mapped from [ethp2p.ConnID].
type PeerKey uint64

// Scheme encodes locally published objects and opens receive sessions for
// inbound objects on a [Topic]. Implementations must not import ethp2p or quic-go.
type Scheme interface {
	ID() uint8
	Encode(id ObjectID, data []byte) (Manifest, Session, error)
	Open(m Manifest) (Session, error)
}

// Session holds the per-object state for one coding scheme.
//
// Concurrency contract:
//   - Verify is pure over the immutable Manifest and runs concurrently on reader workers.
//   - Wants, Add, Next, Sent, and Detach are called exclusively by the Topic actor goroutine.
//   - Decode runs at most once on a decode worker after Add returns decodable == true;
//     Add is never called again once decodable becomes true.
type Session interface {
	Verify(header, body []byte) (Piece, error)
	Wants(header []byte) bool
	Add(from PeerKey, p Piece) (v Verdict, decodable bool)
	Next(to PeerKey) (header, body []byte, ok bool)
	Sent(to PeerKey, header []byte, r SendResult)
	Detach(PeerKey)
	Decode(context.Context) ([]byte, error)
}

// PieceSizer is an optional capability interface for schemes that can validate
// a piece header and compute its exact payload byte length before reading the
// piece body from the wire.
type PieceSizer interface {
	PieceSize(m Manifest, header []byte) (int, error)
}

// Routing is an optional capability interface for schemes that exchange
// soft-state cumulative snapshots between peers. Snapshot and Observe are
// called by the topic actor. A nil snapshot suppresses transmission. Observe
// reports whether an incoming snapshot changed the scheduler's view.
type Routing interface {
	Snapshot() []byte
	Observe(from PeerKey, snapshot []byte) (changed bool, err error)
}

// WriteRecovery lets a scheme retry locally completed sends that are missing
// from the receiver's verified inventory. The topic calls it on its actor.
type WriteRecovery interface {
	PieceRouting
	WritePending(peer PeerKey, index int) bool
	RetryWrite(peer PeerKey, index int) bool
}

// EpochRouting fences stream results against the receiver session observed
// at dispatch. A stale completion still releases its local in-flight credit.
type EpochRouting interface {
	ReceiverEpoch(peer PeerKey) uint64
	SentInEpoch(peer PeerKey, header []byte, result SendResult, epoch uint64)
}

// PieceRouting opts a session into indexed reader reservations and their
// advertisement. PieceIndex validates the header geometry. SetPieceBusy
// reflects whether the topic currently has a reader for that index.
type PieceRouting interface {
	Routing
	PieceIndex(header []byte) (int, bool)
	SetPieceBusy(index int, busy bool)
	// PeerVerified reports the receiver's explicit cumulative inventory.
	PeerVerified(peer PeerKey, index int) bool
}
