// Package rs implements the Reed-Solomon erasure-coded [broadcast.Scheme] with
// per-shard SHA-256 Merkle inclusion proofs and monotonic peer inventory.
package rs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"math/rand/v2"
	"slices"

	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/klauspost/reedsolomon"
)

const (
	// SchemeID identifies the Reed-Solomon coding scheme on the broadcast wire.
	SchemeID uint8 = 2
	// MaxRSShards is the hard upper bound on total shards (data + parity).
	MaxRSShards = 1024
	// maxRSWorkspace caps worst-case shard/Leopard working memory per object.
	maxRSWorkspace uint64 = 128 << 20
)

// Config configures a Reed-Solomon [broadcast.Scheme].
type Config struct {
	DataShards        int
	ParityShards      int
	ForwardMultiplier int
}

// DefaultConfig returns the standard RS coding configuration (16 data, 16 parity,
// and 4x relay fan-out per shard).
func DefaultConfig() Config {
	return Config{DataShards: 16, ParityShards: 16, ForwardMultiplier: 4}
}

type scheme struct {
	cfg Config
	enc reedsolomon.Encoder // nil when ParityShards == 0
}

var _ broadcast.PieceSizer = (*scheme)(nil)

// NewScheme validates cfg and returns a Reed-Solomon [broadcast.Scheme].
func NewScheme(cfg Config) (broadcast.Scheme, error) {
	if cfg.DataShards < 1 || cfg.ParityShards < 0 ||
		cfg.DataShards > MaxRSShards || cfg.ParityShards > MaxRSShards-cfg.DataShards {
		return nil, fmt.Errorf("rs: invalid shard config data=%d parity=%d", cfg.DataShards, cfg.ParityShards)
	}
	if cfg.ForwardMultiplier < 1 {
		return nil, fmt.Errorf("rs: ForwardMultiplier must be >= 1, got %d", cfg.ForwardMultiplier)
	}
	var enc reedsolomon.Encoder
	if cfg.ParityShards > 0 {
		var err error
		if enc, err = reedsolomon.New(cfg.DataShards, cfg.ParityShards); err != nil {
			return nil, fmt.Errorf("rs: create encoder: %w", err)
		}
	}
	return &scheme{cfg: cfg, enc: enc}, nil
}

func (s *scheme) ID() uint8 { return SchemeID }

func (s *scheme) Encode(id broadcast.ObjectID, data []byte) (broadcast.Manifest, broadcast.Session, error) {
	if len(data) == 0 || uint64(len(data)) > math.MaxUint32 {
		return broadcast.Manifest{}, nil, fmt.Errorf("rs: invalid payload length %d", len(data))
	}
	k, n := s.cfg.DataShards, s.cfg.DataShards+s.cfg.ParityShards
	objLen := uint32(len(data))
	sLen := shardSize(objLen, k, n)
	if ws := rsWorkspaceBytes(sLen, k, n); ws > maxRSWorkspace {
		return broadcast.Manifest{}, nil, fmt.Errorf("rs: workspace %d exceeds limit %d (len=%d k=%d n=%d)", ws, maxRSWorkspace, objLen, k, n)
	}

	backing := make([]byte, n*sLen)
	copy(backing, data)
	shards := make([][]byte, n)
	for i := range n {
		lo := i * sLen
		shards[i] = backing[lo : lo+sLen : lo+sLen]
	}
	if s.enc != nil {
		if err := s.enc.Encode(shards); err != nil {
			return broadcast.Manifest{}, nil, fmt.Errorf("rs: encode: %w", err)
		}
	}

	tree := buildMerkleTree(shards)
	root := tree.nodes[1]
	sess := s.newSession(root, objLen, k, n, shards)
	sess.haveList = make([]int, n)
	hdrLen := 2 + sess.proofDepth*sha256.Size
	for i := range n {
		hdr := binary.BigEndian.AppendUint16(make([]byte, 0, hdrLen), uint16(i))
		sess.headers[i] = tree.appendProof(hdr, i)
		sess.haveList[i] = i
	}
	sess.decodable, sess.decodeShards = true, slices.Clone(shards)

	params := binary.BigEndian.AppendUint16(binary.BigEndian.AppendUint16(make([]byte, 0, 4), uint16(k)), uint16(n))
	return broadcast.Manifest{
		ObjectID: id, Commitment: root, SchemeID: SchemeID, ObjectLength: objLen, Params: params,
	}, sess, nil
}

func (s *scheme) Open(m broadcast.Manifest) (broadcast.Session, error) {
	k, n, _, err := s.validateManifest(m)
	if err != nil {
		return nil, err
	}
	return s.newSession(m.Commitment, m.ObjectLength, k, n, nil), nil
}

func (s *scheme) PieceSize(m broadcast.Manifest, header []byte) (int, error) {
	_, n, sLen, err := s.validateManifest(m)
	if err != nil {
		return 0, err
	}
	wantHdr := 2 + merkleDepth(n)*sha256.Size
	if len(header) != wantHdr {
		return 0, fmt.Errorf("rs: invalid piece header length %d != %d", len(header), wantHdr)
	}
	if idx := int(binary.BigEndian.Uint16(header[:2])); idx >= n {
		return 0, fmt.Errorf("rs: shard index %d >= %d", idx, n)
	}
	return sLen, nil
}

func (s *scheme) validateManifest(m broadcast.Manifest) (k, n, sLen int, err error) {
	if m.SchemeID != SchemeID || len(m.Params) != 4 || m.ObjectLength == 0 {
		return 0, 0, 0, fmt.Errorf("rs: invalid manifest scheme=%d params=%d len=%d", m.SchemeID, len(m.Params), m.ObjectLength)
	}
	k = int(binary.BigEndian.Uint16(m.Params[0:2]))
	n = int(binary.BigEndian.Uint16(m.Params[2:4]))
	if k != s.cfg.DataShards || n != s.cfg.DataShards+s.cfg.ParityShards {
		return 0, 0, 0, fmt.Errorf("rs: manifest geometry k=%d n=%d != configured k=%d n=%d", k, n, s.cfg.DataShards, s.cfg.DataShards+s.cfg.ParityShards)
	}
	sLen = shardSize(m.ObjectLength, k, n)
	if ws := rsWorkspaceBytes(sLen, k, n); ws > maxRSWorkspace {
		return 0, 0, 0, fmt.Errorf("rs: workspace %d exceeds limit %d (len=%d k=%d n=%d)", ws, maxRSWorkspace, m.ObjectLength, k, n)
	}
	return k, n, sLen, nil
}

func (s *scheme) newSession(comm [32]byte, objLen uint32, k, n int, originShards [][]byte) *session {
	shards := originShards
	if shards == nil {
		shards = make([][]byte, n)
	}
	return &session{
		commitment: comm, objLen: objLen, k: k, n: n,
		shardLen: shardSize(objLen, k, n), proofDepth: merkleDepth(n),
		isOrigin: originShards != nil, forwardMult: s.cfg.ForwardMultiplier,
		seed: rand.Uint64() ^ binary.BigEndian.Uint64(comm[:8]), enc: s.enc,
		shards: shards, headers: make([][]byte, n),
		allocCount: make([]int, n), sentCount: make([]int, n), inflightCount: make([]int, n),
		peers: make(map[broadcast.PeerKey]*peerState),
	}
}

type bitset []uint64

func newBitset(n int) bitset    { return make(bitset, (n+63)/64) }
func (b bitset) get(i int) bool { return b[i>>6]&(1<<(i&63)) != 0 }
func (b bitset) set(i int)      { b[i>>6] |= 1 << (i & 63) }
func (b bitset) clear(i int)    { b[i>>6] &^= 1 << (i & 63) }

type peerState struct {
	has, inflight bitset
}

type session struct {
	// Immutable fields read concurrently by Verify and Decode.
	commitment                 [32]byte
	objLen                     uint32
	k, n, shardLen, proofDepth int
	isOrigin                   bool
	forwardMult                int
	seed                       uint64
	enc                        reedsolomon.Encoder
	decodeShards               [][]byte // frozen by Add before returning decodable == true

	// Actor-owned mutable state (Topic.run goroutine exclusively).
	shards, headers                                [][]byte
	haveList, allocCount, sentCount, inflightCount []int
	decodable                                      bool
	peers                                          map[broadcast.PeerKey]*peerState
}

func (s *session) parseHeader(header []byte) (int, bool) {
	if len(header) != 2+s.proofDepth*sha256.Size {
		return 0, false
	}
	idx := int(binary.BigEndian.Uint16(header[:2]))
	return idx, idx < s.n
}

func (s *session) Verify(header, body []byte) (broadcast.Piece, error) {
	idx, ok := s.parseHeader(header)
	if !ok || len(body) != s.shardLen {
		return broadcast.Piece{}, fmt.Errorf("rs: invalid piece header=%d body=%d wantBody=%d", len(header), len(body), s.shardLen)
	}
	if !VerifyProof(s.commitment, idx, s.n, body, header[2:]) {
		return broadcast.Piece{}, fmt.Errorf("rs: invalid merkle proof for shard %d", idx)
	}
	return broadcast.Piece{Header: bytes.Clone(header), Body: body}, nil
}

func (s *session) Wants(header []byte) bool {
	if s.decodable {
		return false
	}
	// Let malformed or out-of-range headers reach Verify to emit FaultBadPieceProof.
	idx, ok := s.parseHeader(header)
	return !ok || s.shards[idx] == nil
}

func (s *session) Add(from broadcast.PeerKey, p broadcast.Piece) (broadcast.Verdict, bool) {
	idx, ok := s.parseHeader(p.Header)
	if !ok || len(p.Body) != s.shardLen {
		return broadcast.VerdictInvalid, false
	}
	s.peer(from).has.set(idx)
	if s.decodable || s.shards[idx] != nil {
		return broadcast.VerdictRedundant, false
	}
	s.shards[idx], s.headers[idx] = p.Body, p.Header
	s.haveList = append(s.haveList, idx)
	if len(s.haveList) == s.k {
		s.decodable = true
		s.decodeShards = slices.Clone(s.shards)
		return broadcast.VerdictAccepted, true
	}
	return broadcast.VerdictAccepted, false
}

func (s *session) Next(to broadcast.PeerKey) ([]byte, []byte, bool) {
	if len(s.haveList) == 0 {
		return nil, nil, false
	}
	ps := s.peers[to]
	bestIdx := -1
	var bestAlloc int
	var bestPrio uint64
	for _, idx := range s.haveList {
		if (ps != nil && (ps.has.get(idx) || ps.inflight.get(idx))) ||
			(!s.isOrigin && s.sentCount[idx]+s.inflightCount[idx] >= s.forwardMult) {
			continue
		}
		alloc := s.allocCount[idx]
		prio := shardPriority(s.seed, to, idx)
		if bestIdx < 0 || alloc < bestAlloc || (alloc == bestAlloc && prio < bestPrio) {
			bestIdx, bestAlloc, bestPrio = idx, alloc, prio
		}
	}
	if bestIdx < 0 {
		return nil, nil, false
	}
	s.peer(to).inflight.set(bestIdx)
	s.inflightCount[bestIdx]++
	s.allocCount[bestIdx]++
	return s.headers[bestIdx], s.shards[bestIdx], true
}

func (s *session) Sent(to broadcast.PeerKey, header []byte, r broadcast.SendResult) {
	if len(header) < 2 {
		return
	}
	idx := int(binary.BigEndian.Uint16(header[:2]))
	ps := s.peers[to]
	if idx >= s.n || ps == nil {
		return
	}
	wasInflight := ps.inflight.get(idx)
	ps.inflight.clear(idx)
	if wasInflight && s.inflightCount[idx] > 0 {
		s.inflightCount[idx]--
	}

	switch r.Outcome {
	case broadcast.SendWritten:
		ps.has.set(idx)
		if wasInflight && !s.isOrigin {
			s.sentCount[idx]++
		}
		return
	case broadcast.SendRemoteRedundant:
		ps.has.set(idx)
	}
	// Non-written outcomes release the allocation count without unsetting ps.has.
	if wasInflight && s.allocCount[idx] > 0 {
		s.allocCount[idx]--
	}
}

func (s *session) Detach(k broadcast.PeerKey) {
	ps := s.peers[k]
	if ps == nil {
		return
	}
	for w, word := range ps.inflight {
		for word != 0 {
			tz := bits.TrailingZeros64(word)
			if idx := w*64 + tz; idx < s.n {
				if s.inflightCount[idx] > 0 {
					s.inflightCount[idx]--
				}
				if s.allocCount[idx] > 0 {
					s.allocCount[idx]--
				}
			}
			word &^= 1 << tz
		}
	}
	delete(s.peers, k)
}

func (s *session) Decode(ctx context.Context) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(s.decodeShards) != s.n {
		return nil, errors.New("rs: insufficient shards to decode")
	}
	work := slices.Clone(s.decodeShards)
	if slices.ContainsFunc(work[:s.k], func(b []byte) bool { return len(b) == 0 }) {
		if s.n == s.k || s.enc == nil {
			return nil, errors.New("rs: missing data shard with zero parity")
		}
		if err := s.enc.ReconstructData(work); err != nil {
			return nil, fmt.Errorf("rs: reconstruct data: %w", err)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	out := make([]byte, s.objLen)
	for i, off := 0, 0; i < s.k && off < len(out); i++ {
		off += copy(out[off:], work[i])
	}
	return out, nil
}

func (s *session) peer(k broadcast.PeerKey) *peerState {
	ps := s.peers[k]
	if ps == nil {
		ps = &peerState{has: newBitset(s.n), inflight: newBitset(s.n)}
		s.peers[k] = ps
	}
	return ps
}

func rsWorkspaceBytes(sLen, k, n int) uint64 {
	workShards := uint64(1) << merkleDepth(n)
	if n > 256 && n > k {
		m := 1 << merkleDepth(n-k)
		workShards = max(workShards, uint64(1)<<merkleDepth(m+k))
	}
	return uint64(sLen) * workShards
}

func shardSize(objLen uint32, k, n int) int {
	sz := int((uint64(objLen) + uint64(k) - 1) / uint64(k))
	// klauspost/reedsolomon uses GF(2^16) Leopard for >256 total shards with parity,
	// requiring 64-byte aligned shard sizes.
	if n > 256 && n > k {
		sz = (sz + 63) &^ 63
	}
	return sz
}

func shardPriority(seed uint64, to broadcast.PeerKey, idx int) uint64 {
	x := seed ^ (uint64(to) * 0x9E3779B97F4A7C15) ^ (uint64(idx) * 0xBF58476D1CE4E5B9)
	x ^= x >> 30
	x *= 0xBF58476D1CE4E5B9
	x ^= x >> 27
	x *= 0x94D049BB133111EB
	return x ^ (x >> 31)
}
