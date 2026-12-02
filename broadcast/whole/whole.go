// Package whole implements the uncoded whole-object [broadcast.Scheme] (k=1, n=1).
package whole

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"

	"github.com/ethp2p/ethp2p/broadcast"
)

// SchemeID identifies the whole-object scheme on the broadcast wire.
const SchemeID uint8 = 1

const (
	peerInflight uint8 = 1 << iota
	peerDone
)

type scheme struct{}

var _ broadcast.PieceSizer = scheme{}

// NewScheme returns a [broadcast.Scheme] that transmits each object whole as a
// single SHA-256-committed piece.
func NewScheme() broadcast.Scheme { return scheme{} }

func (scheme) ID() uint8 { return SchemeID }

func (scheme) Encode(id broadcast.ObjectID, data []byte) (broadcast.Manifest, broadcast.Session, error) {
	if len(data) == 0 || uint64(len(data)) > math.MaxUint32 {
		return broadcast.Manifest{}, nil, fmt.Errorf("whole: invalid payload length %d", len(data))
	}
	buf := bytes.Clone(data)
	comm := sha256.Sum256(buf)
	m := broadcast.Manifest{ObjectID: id, Commitment: comm, SchemeID: SchemeID, ObjectLength: uint32(len(buf))}
	s := &session{commitment: comm, objLen: m.ObjectLength, data: buf, have: true, peers: make(map[broadcast.PeerKey]uint8)}
	return m, s, nil
}

func (scheme) Open(m broadcast.Manifest) (broadcast.Session, error) {
	if m.SchemeID != SchemeID || len(m.Params) != 0 || m.ObjectLength == 0 {
		return nil, fmt.Errorf("whole: invalid manifest scheme=%d params=%d len=%d", m.SchemeID, len(m.Params), m.ObjectLength)
	}
	return &session{commitment: m.Commitment, objLen: m.ObjectLength, peers: make(map[broadcast.PeerKey]uint8)}, nil
}

func (scheme) PieceSize(m broadcast.Manifest, header []byte) (int, error) {
	if m.SchemeID != SchemeID || len(m.Params) != 0 || m.ObjectLength == 0 {
		return 0, fmt.Errorf("whole: invalid manifest scheme=%d params=%d len=%d", m.SchemeID, len(m.Params), m.ObjectLength)
	}
	if len(header) != 0 {
		return 0, fmt.Errorf("whole: unexpected piece header length %d", len(header))
	}
	return int(m.ObjectLength), nil
}

type session struct {
	// Immutable after construction (read concurrently by Verify and Decode).
	commitment [32]byte
	objLen     uint32

	// Written once on the Topic actor before Add returns decodable == true;
	// frozen and read-only thereafter.
	data []byte

	// Actor-owned mutable state (Topic.run goroutine exclusively).
	have  bool
	peers map[broadcast.PeerKey]uint8
}

func (s *session) Verify(header, body []byte) (broadcast.Piece, error) {
	if len(header) != 0 || uint64(len(body)) != uint64(s.objLen) {
		return broadcast.Piece{}, fmt.Errorf("whole: invalid piece header=%d body=%d want=%d", len(header), len(body), s.objLen)
	}
	if sha256.Sum256(body) != s.commitment {
		return broadcast.Piece{}, errors.New("whole: commitment mismatch")
	}
	return broadcast.Piece{Body: body}, nil
}

func (s *session) Wants([]byte) bool { return !s.have }

func (s *session) Add(from broadcast.PeerKey, p broadcast.Piece) (broadcast.Verdict, bool) {
	if len(p.Header) != 0 || uint64(len(p.Body)) != uint64(s.objLen) {
		return broadcast.VerdictInvalid, false
	}
	s.peers[from] |= peerDone
	if s.have {
		return broadcast.VerdictRedundant, false
	}
	s.data, s.have = p.Body, true
	return broadcast.VerdictAccepted, true
}

func (s *session) Next(to broadcast.PeerKey) ([]byte, []byte, bool) {
	if !s.have || s.peers[to] != 0 {
		return nil, nil, false
	}
	s.peers[to] = peerInflight
	return nil, s.data, true
}

func (s *session) Sent(to broadcast.PeerKey, _ []byte, r broadcast.SendResult) {
	flags, ok := s.peers[to]
	if !ok {
		return
	}
	flags &^= peerInflight
	if r.Outcome == broadcast.SendWritten || r.Outcome == broadcast.SendRemoteRedundant {
		flags |= peerDone
	}
	if flags == 0 {
		delete(s.peers, to)
		return
	}
	s.peers[to] = flags
}

func (s *session) Detach(k broadcast.PeerKey) { delete(s.peers, k) }

func (s *session) Decode(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.data == nil {
		return nil, errors.New("whole: payload not received")
	}
	return s.data, nil
}
