// Package rs implements the Reed-Solomon erasure-coded [broadcast.Scheme] with
// per-shard Merkle inclusion proofs and monotonic peer inventory.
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
	"sync/atomic"
	"time"

	"github.com/ethp2p/ethp2p"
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
	inventorySize         = 4 * 8
	busyLifetime          = 350 * time.Millisecond
)

// Epochs order session replacements while a peer connection survives.
var inventoryEpoch atomic.Uint64

// HashAlgo selects the hash used in the shard Merkle tree.
type HashAlgo uint8

const (
	// HashSHA256 uses SHA-256 and the original four-byte manifest parameters.
	HashSHA256 HashAlgo = iota
	// HashKeccak256 uses legacy Keccak-256 and an explicit manifest hash tag.
	HashKeccak256
)

// Config configures a Reed-Solomon [broadcast.Scheme].
type Config struct {
	DataShards        int
	ParityShards      int
	ForwardMultiplier int
	Hash              HashAlgo
}

// WithProfile returns a copy of c with the profile's Merkle hash policy.
func (c Config) WithProfile(p ethp2p.Profile) Config {
	c.Hash = HashSHA256
	if p.PreferKeccak() {
		c.Hash = HashKeccak256
	}
	return c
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
var _ broadcast.PieceRouting = (*session)(nil)

// NewScheme validates cfg and returns a Reed-Solomon [broadcast.Scheme].
func NewScheme(cfg Config) (broadcast.Scheme, error) {
	if cfg.Hash != HashSHA256 && cfg.Hash != HashKeccak256 {
		return nil, fmt.Errorf("rs: unknown Merkle hash %d", cfg.Hash)
	}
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

	tree := s.cfg.Hash.buildMerkleTree(shards)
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

	params := make([]byte, 4, 5)
	binary.BigEndian.PutUint16(params[:2], uint16(k))
	binary.BigEndian.PutUint16(params[2:4], uint16(n))
	if s.cfg.Hash == HashKeccak256 {
		params = append(params, byte(HashKeccak256))
	}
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
	if m.SchemeID != SchemeID || m.ObjectLength == 0 {
		return 0, 0, 0, fmt.Errorf("rs: invalid manifest scheme=%d params=%d len=%d", m.SchemeID, len(m.Params), m.ObjectLength)
	}
	validHash := len(m.Params) == 4 && s.cfg.Hash == HashSHA256 ||
		len(m.Params) == 5 && s.cfg.Hash == HashKeccak256 && m.Params[4] == byte(HashKeccak256)
	if !validHash {
		return 0, 0, 0, fmt.Errorf("rs: invalid manifest params for Merkle hash %d", s.cfg.Hash)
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
		isOrigin: originShards != nil, forwardMult: s.cfg.ForwardMultiplier, hash: s.cfg.Hash,
		seed: rand.Uint64() ^ binary.BigEndian.Uint64(comm[:8]), enc: s.enc,
		shards: shards, headers: make([][]byte, n),
		allocCount: make([]int, n), sentCount: make([]int, n), inflightCount: make([]int, n),
		peers: make(map[broadcast.PeerKey]*peerState),
		epoch: inventoryEpoch.Add(1),
	}
}

type bitset []uint64

func newBitset(n int) bitset    { return make(bitset, (n+63)/64) }
func (b bitset) get(i int) bool { return b[i>>6]&(1<<(i&63)) != 0 }
func (b bitset) set(i int)      { b[i>>6] |= 1 << (i & 63) }
func (b bitset) clear(i int)    { b[i>>6] &^= 1 << (i & 63) }

type peerState struct {
	has, inflight, written         bitset
	credited, retryQueued, retried bitset
	hintEpoch, hintSeq             uint64
	verified, busy                 uint64
	busyUntil                      time.Time
}

type session struct {
	// Immutable fields read concurrently by Verify and Decode.
	commitment                 [32]byte
	hash                       HashAlgo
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
	epoch, seq                                     uint64
	busy                                           uint64
	peers                                          map[broadcast.PeerKey]*peerState
}

func (s *session) PieceIndex(header []byte) (int, bool) {
	if len(header) != 2+s.proofDepth*sha256.Size {
		return 0, false
	}
	idx := int(binary.BigEndian.Uint16(header[:2]))
	return idx, idx < s.n
}

func (s *session) Verify(header, body []byte) (broadcast.Piece, error) {
	idx, ok := s.PieceIndex(header)
	if !ok || len(body) != s.shardLen {
		return broadcast.Piece{}, fmt.Errorf("rs: invalid piece header=%d body=%d wantBody=%d", len(header), len(body), s.shardLen)
	}
	if !s.hash.verifyProof(s.commitment, idx, s.n, body, header[2:]) {
		return broadcast.Piece{}, fmt.Errorf("rs: invalid merkle proof for shard %d", idx)
	}
	return broadcast.Piece{Header: bytes.Clone(header), Body: body}, nil
}

func (s *session) Wants(header []byte) bool {
	if s.decodable {
		return false
	}
	// Let malformed or out-of-range headers reach Verify to emit FaultBadPieceProof.
	idx, ok := s.PieceIndex(header)
	return !ok || s.shards[idx] == nil
}

func (s *session) Add(from broadcast.PeerKey, p broadcast.Piece) (broadcast.Verdict, bool) {
	idx, ok := s.PieceIndex(p.Header)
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
	var busy uint64
	if ps != nil && time.Now().Before(ps.busyUntil) {
		busy = ps.busy
	}
	bestIdx := -1
	var bestBusy bool
	var bestAlloc int
	var bestPrio uint64
	for _, idx := range s.haveList {
		bit := uint64(1) << idx
		if ps != nil && (ps.has.get(idx) || ps.inflight.get(idx) ||
			(ps.written.get(idx) && !ps.retryQueued.get(idx)) || ps.verified&bit != 0) {
			continue
		}
		if !s.isOrigin && s.sentCount[idx]+s.inflightCount[idx] >= s.forwardMult &&
			(ps == nil || !ps.credited.get(idx)) {
			continue
		}
		alloc := s.allocCount[idx]
		prio := shardPriority(s.seed, to, idx)
		shardBusy := busy&bit != 0
		if bestIdx < 0 || (bestBusy && !shardBusy) ||
			(shardBusy == bestBusy && (alloc < bestAlloc || (alloc == bestAlloc && prio < bestPrio))) {
			bestIdx, bestBusy, bestAlloc, bestPrio = idx, shardBusy, alloc, prio
		}
	}
	if bestIdx < 0 {
		return nil, nil, false
	}
	ps = s.peer(to)
	ps.inflight.set(bestIdx)
	ps.retryQueued.clear(bestIdx)
	if !ps.credited.get(bestIdx) {
		s.inflightCount[bestIdx]++
	}
	s.allocCount[bestIdx]++
	return s.headers[bestIdx], s.shards[bestIdx], true
}

func (s *session) SetPieceBusy(index int, busy bool) {
	bit := uint64(1) << index
	if busy {
		s.busy |= bit
	} else {
		s.busy &^= bit
	}
}

func (s *session) Snapshot() []byte {
	if s.n > 64 {
		return nil
	}
	var have uint64
	for _, index := range s.haveList {
		have |= uint64(1) << index
	}
	s.seq++
	snapshot := binary.LittleEndian.AppendUint64(make([]byte, 0, inventorySize), s.epoch)
	snapshot = binary.LittleEndian.AppendUint64(snapshot, s.seq)
	snapshot = binary.LittleEndian.AppendUint64(snapshot, have)
	return binary.LittleEndian.AppendUint64(snapshot, s.busy)
}

func (s *session) Observe(from broadcast.PeerKey, snapshot []byte) (bool, error) {
	if s.n > 64 || len(snapshot) != inventorySize {
		return false, errors.New("rs: invalid inventory length")
	}
	epoch := binary.LittleEndian.Uint64(snapshot[:8])
	seq := binary.LittleEndian.Uint64(snapshot[8:16])
	have := binary.LittleEndian.Uint64(snapshot[16:24])
	busy := binary.LittleEndian.Uint64(snapshot[24:])
	if epoch == 0 || seq == 0 || (have|busy)>>s.n != 0 || have&busy != 0 {
		return false, errors.New("rs: invalid inventory")
	}
	ps := s.peer(from)
	if epoch < ps.hintEpoch || (epoch == ps.hintEpoch && seq <= ps.hintSeq) {
		return false, nil
	}
	now := time.Now()
	oldBusy := ps.busy
	if !now.Before(ps.busyUntil) {
		oldBusy = 0
	}
	changed := have&^ps.verified != 0 || busy != oldBusy
	if ps.hintEpoch != 0 && epoch > ps.hintEpoch {
		previous := ps.has[0] | ps.written[0]&^ps.retryQueued[0] | ps.verified
		changed = changed || previous&^have != 0
		ps.has[0], ps.written[0], ps.verified = 0, 0, 0
		ps.retryQueued[0] = 0
	}
	ps.hintEpoch, ps.hintSeq = epoch, seq
	ps.verified |= have
	ps.written[0] &^= have
	ps.retryQueued[0] &^= have
	ps.busy, ps.busyUntil = busy, now.Add(busyLifetime)
	return changed, nil
}

func (s *session) PeerVerified(peer broadcast.PeerKey, index int) bool {
	ps := s.peers[peer]
	return ps != nil && ps.verified&(uint64(1)<<index) != 0
}

func (s *session) WritePending(peer broadcast.PeerKey, index int) bool {
	ps := s.peers[peer]
	return ps != nil && ps.written.get(index) && !ps.retried.get(index) && !ps.has.get(index)
}

func (s *session) RetryWrite(peer broadcast.PeerKey, index int) bool {
	if !s.WritePending(peer, index) {
		return false
	}
	ps := s.peers[peer]
	ps.retried.set(index)
	ps.retryQueued.set(index)
	return true
}

func (s *session) ReceiverEpoch(peer broadcast.PeerKey) uint64 {
	if ps := s.peers[peer]; ps != nil {
		return ps.hintEpoch
	}
	return 0
}

func (s *session) Sent(to broadcast.PeerKey, header []byte, r broadcast.SendResult) {
	s.SentInEpoch(to, header, r, s.ReceiverEpoch(to))
}

func (s *session) SentInEpoch(to broadcast.PeerKey, header []byte, r broadcast.SendResult, epoch uint64) {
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
	credited := ps.credited.get(idx)
	if wasInflight && !credited {
		s.inflightCount[idx]--
	}
	if wasInflight && (r.Outcome != broadcast.SendWritten || credited) {
		s.allocCount[idx]--
	}
	if wasInflight && r.Outcome == broadcast.SendWritten && !s.isOrigin && !credited {
		ps.credited.set(idx)
		s.sentCount[idx]++
	}
	if epoch != ps.hintEpoch {
		return
	}

	switch r.Outcome {
	case broadcast.SendWritten:
		if ps.verified&(uint64(1)<<idx) == 0 && !ps.has.get(idx) {
			ps.written.set(idx)
		}
	case broadcast.SendRemoteRedundant:
		ps.has.set(idx)
		ps.written.clear(idx)
		ps.retryQueued.clear(idx)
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
				if !ps.credited.get(idx) {
					s.inflightCount[idx]--
				}
				s.allocCount[idx]--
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
		ps = &peerState{
			has: newBitset(s.n), inflight: newBitset(s.n), written: newBitset(s.n),
			credited: newBitset(s.n), retryQueued: newBitset(s.n), retried: newBitset(s.n),
		}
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
