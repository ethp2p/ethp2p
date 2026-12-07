// Package obliviouspull implements information-theoretic multi-peer XOR
// Private Information Retrieval (Chor-Goldreich-Kushilevitz-Sudan) over
// replicated Keccak-256-committed matrices with embedded Merkle branches and
// Byzantine peer fault localization.
//
// Unless all queried peers (typically 4, selected via [peering.SelectDiverse]
// across distinct ASNs/IP prefixes) collude, peers learn strictly zero bits
// about which column was fetched. Server execution is pure memory-bandwidth
// bitwise XOR (`crypto/subtle.XORBytes`) with zero lattice or asymmetric crypto.
package obliviouspull

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"hash"
	"io"
	"math/bits"
	"sync"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/internal/ctxjoin"
	"github.com/ethp2p/ethp2p/schedule"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
	"golang.org/x/crypto/sha3"
)

const (
	// MaxColumns bounds replicated matrix width (bitmask <= 512 bytes).
	MaxColumns = 4096
	// MaxColumnBytes bounds a single column payload (1 MiB).
	MaxColumnBytes = 1 << 20

	// maxBitmaskBytes is the largest legal query bitmask for [MaxColumns].
	maxBitmaskBytes = (MaxColumns + 7) / 8

	defaultTimeout              = 5 * time.Second
	defaultMaxConcurrentPerPeer = 16
	// defaultUrgency aligns unspanned pulls with DAS sampling urgency.
	defaultUrgency = uint8(schedule.ClassDAS)
)

// Domain separators keep leaf, padding, and internal Keccak-256 inputs
// non-confusable across tree positions and heights.
const (
	merkleLeafTag     byte = 0x00
	merkleInternalTag byte = 0x01
)

// Wire response status bytes. They are application data, strictly separate
// from QUIC/wire stream reset codes.
const (
	statusOK       byte = 0
	statusNotFound byte = 1
	statusBadQuery byte = 2
)

var (
	ErrInvalidMatrix   = errors.New("obliviouspull: invalid matrix dimensions")
	ErrTooFewPeers     = errors.New("obliviouspull: need at least 2 distinct peers for XOR-PIR")
	ErrIndexOutOfRange = errors.New("obliviouspull: target column out of range")
	ErrMatrixNotFound  = errors.New("obliviouspull: matrix root not found")
	ErrBadQuery        = errors.New("obliviouspull: malformed PIR query")
	ErrCorruptReply    = errors.New("obliviouspull: reconstructed column failed Keccak Merkle verification")
)

// Matrix stores N equal-sized columns with their pre-embedded Keccak-256 Merkle
// authentication branches so XOR cancellation recovers both the target column
// and its verifiable proof simultaneously.
type Matrix struct {
	root      [32]byte
	numCols   int
	colBytes  int
	depth     int
	cellBytes int
	// cells is a flat [numCols][cellBytes] backing: colData || merkleBranch.
	cells []byte
}

// BuildMatrix constructs an immutable [Matrix] from equal-length non-empty
// columns (1 <= len(columns) <= MaxColumns) and returns it along with its
// canonical Keccak-256 root.
func BuildMatrix(columns [][]byte) (*Matrix, [32]byte, error) {
	n := len(columns)
	if n < 1 || n > MaxColumns {
		return nil, [32]byte{}, ErrInvalidMatrix
	}
	colBytes := len(columns[0])
	if colBytes < 1 || colBytes > MaxColumnBytes {
		return nil, [32]byte{}, ErrInvalidMatrix
	}
	for _, col := range columns {
		if len(col) != colBytes {
			return nil, [32]byte{}, ErrInvalidMatrix
		}
	}

	// Pad the leaf layer to a power of two; depth 0 for a single column.
	depth := bits.Len(uint(n - 1))
	leaves := 1 << depth
	cellBytes := colBytes + depth*32
	nodes := make([][32]byte, 2*leaves)
	h := sha3.NewLegacyKeccak256()
	for i := range leaves {
		if i < n {
			nodes[leaves+i] = leafHash(h, i, columns[i])
		} else {
			// Padded leaves commit to their index only, so the tree shape is
			// unambiguous and cannot collide with a real all-zero column.
			nodes[leaves+i] = leafHash(h, i, nil)
		}
	}
	for i := leaves - 1; i >= 1; i-- {
		nodes[i] = internalHash(h, nodes[2*i], nodes[2*i+1])
	}

	cells := make([]byte, n*cellBytes)
	for i := range n {
		cell := cells[i*cellBytes : (i+1)*cellBytes]
		copy(cell, columns[i])
		off := colBytes
		for lvl, pos := 0, leaves+i; lvl < depth; lvl, pos = lvl+1, pos>>1 {
			sib := nodes[pos^1]
			off += copy(cell[off:], sib[:])
		}
	}
	m := &Matrix{
		root:      nodes[1],
		numCols:   n,
		colBytes:  colBytes,
		depth:     depth,
		cellBytes: cellBytes,
		cells:     cells,
	}
	return m, m.root, nil
}

// Root returns the canonical Keccak-256 Merkle root of m.
func (m *Matrix) Root() [32]byte {
	if m == nil {
		return [32]byte{}
	}
	return m.root
}

// NumColumns returns the logical column count of m.
func (m *Matrix) NumColumns() int {
	if m == nil {
		return 0
	}
	return m.numCols
}

// ColumnBytes returns the byte length of each raw data column in m.
func (m *Matrix) ColumnBytes() int {
	if m == nil {
		return 0
	}
	return m.colBytes
}

// CellBytes returns the byte length of each replicated cell (column + embedded Merkle branch).
func (m *Matrix) CellBytes() int {
	if m == nil {
		return 0
	}
	return m.cellBytes
}

// EvalXOR computes the bitwise XOR of all cells whose bit is 1 in bitmask
// (length == (NumColumns()+7)/8, LSB-first bit i = bitmask[i>>3] & (1<<(i&7))).
func (m *Matrix) EvalXOR(bitmask []byte) ([]byte, error) {
	if m == nil {
		return nil, ErrInvalidMatrix
	}
	if len(bitmask) != (m.numCols+7)/8 {
		return nil, ErrBadQuery
	}
	if err := checkTrailingBits(bitmask, m.numCols); err != nil {
		return nil, err
	}
	out := make([]byte, m.cellBytes)
	for byteIdx := range bitmask {
		sel := bitmask[byteIdx]
		for sel != 0 {
			bit := bits.TrailingZeros8(sel)
			sel &= sel - 1
			idx := byteIdx<<3 + bit
			// Trailing high bits are already validated: idx < numCols always.
			cell := m.cells[idx*m.cellBytes : (idx+1)*m.cellBytes]
			subtle.XORBytes(out, out, cell)
		}
	}
	return out, nil
}

// evalXORBounded runs the same cell XOR as [Matrix.EvalXOR] for server-side
// request handling, checking ctx cancellation and deadline between bounded
// cell/byte batches so abandoned or expired queries cannot monopolize CPU.
func (m *Matrix) evalXORBounded(ctx context.Context, deadline time.Time, bitmask []byte) ([]byte, error) {
	if m == nil {
		return nil, ErrInvalidMatrix
	}
	if len(bitmask) != (m.numCols+7)/8 {
		return nil, ErrBadQuery
	}
	if err := checkTrailingBits(bitmask, m.numCols); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !deadline.IsZero() && time.Now().After(deadline) {
		return nil, context.DeadlineExceeded
	}
	const (
		checkEveryCells = 16
		checkEveryBytes = 256 << 10
	)
	out := make([]byte, m.cellBytes)
	batchCells, batchBytes := 0, 0
	for byteIdx := range bitmask {
		sel := bitmask[byteIdx]
		for sel != 0 {
			if batchCells >= checkEveryCells || batchBytes >= checkEveryBytes {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				if !deadline.IsZero() && time.Now().After(deadline) {
					return nil, context.DeadlineExceeded
				}
				batchCells, batchBytes = 0, 0
			}
			bit := bits.TrailingZeros8(sel)
			sel &= sel - 1
			idx := byteIdx<<3 + bit
			cell := m.cells[idx*m.cellBytes : (idx+1)*m.cellBytes]
			subtle.XORBytes(out, out, cell)
			batchCells++
			batchBytes += m.cellBytes
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !deadline.IsZero() && time.Now().After(deadline) {
		return nil, context.DeadlineExceeded
	}
	return out, nil
}

// VerifyCell splits a reconstructed cell into its raw data column and embedded
// Keccak-256 Merkle branch and verifies inclusion at targetCol against root.
func VerifyCell(root [32]byte, numCols, colBytes, targetCol int, cell []byte) ([]byte, bool) {
	if numCols < 1 || numCols > MaxColumns || colBytes < 1 || colBytes > MaxColumnBytes {
		return nil, false
	}
	if targetCol < 0 || targetCol >= numCols {
		return nil, false
	}
	depth := bits.Len(uint(numCols - 1))
	if len(cell) != colBytes+depth*32 {
		return nil, false
	}
	data := cell[:colBytes]
	h := sha3.NewLegacyKeccak256()
	cur := leafHash(h, targetCol, data)
	branch := cell[colBytes:]
	for lvl := range depth {
		sib := [32]byte(branch[lvl*32 : (lvl+1)*32])
		if (targetCol>>lvl)&1 == 0 {
			cur = internalHash(h, cur, sib)
		} else {
			cur = internalHash(h, sib, cur)
		}
	}
	if cur != root {
		return nil, false
	}
	return data, true
}

// SplitBasis splits the unit basis vector e_{targetCol} of length numCols into
// k cryptographically random XOR shares (q_0 ^ ... ^ q_{k-1} == e_{targetCol}).
func SplitBasis(numCols, targetCol, k int) ([][]byte, error) {
	if numCols < 1 || numCols > MaxColumns {
		return nil, ErrInvalidMatrix
	}
	if targetCol < 0 || targetCol >= numCols {
		return nil, ErrIndexOutOfRange
	}
	if k < 2 {
		return nil, ErrTooFewPeers
	}
	n := (numCols + 7) / 8
	shares := make([][]byte, k)
	acc := make([]byte, n)
	for i := range k - 1 {
		share := make([]byte, n)
		if _, err := rand.Read(share); err != nil {
			return nil, err
		}
		clearTrailingBits(share, numCols)
		for j := range n {
			acc[j] ^= share[j]
		}
		shares[i] = share
	}
	last := make([]byte, n)
	last[targetCol>>3] = 1 << (targetCol & 7)
	for j := range n {
		last[j] ^= acc[j]
	}
	shares[k-1] = last
	return shares, nil
}

// Limits bounds wire query timeouts and per-peer concurrency.
type Limits struct {
	MaxColumnBytes       int           // default MaxColumnBytes
	Timeout              time.Duration // default 5s
	MaxConcurrentPerPeer int           // default 16
}

func (l Limits) withDefaults() Limits {
	if l.MaxColumnBytes <= 0 {
		l.MaxColumnBytes = MaxColumnBytes
	}
	if l.Timeout <= 0 {
		l.Timeout = defaultTimeout
	}
	if l.MaxConcurrentPerPeer <= 0 {
		l.MaxConcurrentPerPeer = defaultMaxConcurrentPerPeer
	}
	return l
}

// MatrixLookup resolves a replicated [Matrix] by its Keccak-256 root.
type MatrixLookup func(root [32]byte) (*Matrix, bool)

// FaultError wraps [ErrCorruptReply] and carries the isolated PeerID(s) of
// Byzantine peer(s) caught by the randomized subspace parity check without
// revealing the requested column index.
type FaultError struct {
	Err     error
	Suspect identity.PeerID // empty if fault localization could not isolate a single liar
}

func (e *FaultError) Error() string { return e.Err.Error() }
func (e *FaultError) Unwrap() error { return e.Err }

// Endpoint serves and issues XOR-PIR column pulls over an [ethp2p.Registration].
// Zero background goroutines or hidden timers exist.
type Endpoint struct {
	reg    *ethp2p.Registration
	limits Limits
}

// New binds a passive XOR-PIR [Endpoint] to reg.
func New(reg *ethp2p.Registration, limits Limits) (*Endpoint, error) {
	if reg == nil {
		return nil, errors.New("obliviouspull: nil registration")
	}
	if limits.MaxColumnBytes < 0 || limits.MaxColumnBytes > MaxColumnBytes {
		return nil, ErrInvalidMatrix
	}
	return &Endpoint{reg: reg, limits: limits.withDefaults()}, nil
}

// ServePeer serves inbound XOR-PIR queries from peer using lookup until ctx or
// peer.Context() ends.
func (e *Endpoint) ServePeer(ctx context.Context, peer *ethp2p.Peer, lookup MatrixLookup) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if peer == nil {
		return errors.New("obliviouspull: nil peer")
	}
	// Join once: per-stream I/O observes either cancellation without spawning a
	// watcher goroutine per stream.
	joined, cleanup := ctxjoin.Join(ctx, peer.Context())
	defer cleanup()

	sem := make(chan struct{}, e.limits.MaxConcurrentPerPeer)
	var handlers sync.WaitGroup
	// Wait for active handlers before returning so callers never observe a
	// handler writing after ServePeer has completed.
	defer handlers.Wait()

	for {
		select {
		case sem <- struct{}{}:
		case <-joined.Done():
			return nil
		}
		s, err := peer.AcceptStream(joined)
		if err != nil {
			<-sem
			if joined.Err() != nil {
				return nil
			}
			return err
		}
		handlers.Go(func() {
			defer func() { <-sem }()
			e.handleStream(joined, s, lookup)
		})
	}
}

func (e *Endpoint) handleStream(ctx context.Context, s *quic.Stream, lookup MatrixLookup) {
	// Per-request context cancels if either ServePeer/peer stops or the client
	// resets the stream while server evaluation is in progress.
	reqCtx, cancelReq := ctxjoin.Join(ctx, s.Context())
	defer cancelReq()

	// A peer/span cancellation must unblock a handler stuck in stream I/O.
	stop := context.AfterFunc(ctx, func() { resetStream(s, wire.Closing) })
	defer stop()

	deadline := deadlineAfter(reqCtx, nil, e.limits.Timeout)
	root, mask, err := e.readQuery(reqCtx, s, deadline)
	if err != nil {
		if errors.Is(err, ErrBadQuery) {
			e.reject(reqCtx, s, statusBadQuery)
			return
		}
		resetStream(s, wire.TimeoutOr(err, wire.Refused))
		return
	}

	var mat *Matrix
	if lookup != nil {
		mat, _ = lookup(root)
	}
	if mat == nil {
		e.reject(reqCtx, s, statusNotFound)
		return
	}
	// Enforce the endpoint's configured MaxColumnBytes on the resolved local
	// matrix before evaluating or replying.
	if mat.colBytes > e.limits.MaxColumnBytes {
		e.reject(reqCtx, s, statusBadQuery)
		return
	}
	// The client's bitmask width is bound to the matrix it named; reject a
	// mismatched or oversized mask before EvalXOR touches the cell backing.
	if len(mask) != (mat.numCols+7)/8 {
		e.reject(reqCtx, s, statusBadQuery)
		return
	}
	cell, err := mat.evalXORBounded(reqCtx, deadline, mask)
	if err != nil {
		if errors.Is(err, ErrBadQuery) {
			e.reject(reqCtx, s, statusBadQuery)
			return
		}
		resetStream(s, wire.TimeoutOr(err, wire.Closing))
		return
	}
	if err := e.reply(reqCtx, s, statusOK, cell); err != nil {
		resetStream(s, wire.TimeoutOr(err, wire.Closing))
	}
}

// readQuery reads the framed request root || uvarint(len) || bitmask. Every
// length is validated against the hard protocol cap before allocating.
func (e *Endpoint) readQuery(ctx context.Context, s *quic.Stream, deadline time.Time) ([32]byte, []byte, error) {
	var root [32]byte
	_ = s.SetReadDeadline(deadline)
	defer func() { _ = s.SetReadDeadline(time.Time{}) }()
	br := bufio.NewReaderSize(s, 64)
	if _, err := io.ReadFull(br, root[:]); err != nil {
		return root, nil, err
	}
	n, err := binary.ReadUvarint(br)
	if err != nil {
		if wire.TimeoutOr(err, wire.Unspecified) == wire.Timeout || ctx.Err() != nil {
			return root, nil, err
		}
		return root, nil, ErrBadQuery
	}
	// Reject before allocating: a hostile length must never size an allocation.
	if n == 0 || n > maxBitmaskBytes {
		return root, nil, ErrBadQuery
	}
	mask := make([]byte, n)
	if _, err := io.ReadFull(br, mask); err != nil {
		return root, nil, err
	}
	// Single-frame request: consume and require EOF within the existing read
	// deadline so trailing bytes are rejected and QUIC releases stream credit.
	var tail [1]byte
	nTail, err := br.Read(tail[:])
	if nTail > 0 {
		return root, nil, ErrBadQuery
	}
	if !errors.Is(err, io.EOF) {
		if wire.TimeoutOr(err, wire.Unspecified) == wire.Timeout || ctx.Err() != nil {
			return root, nil, err
		}
		return root, nil, ErrBadQuery
	}
	return root, mask, nil
}

// reject writes an in-band status byte and releases both stream directions.
func (e *Endpoint) reject(ctx context.Context, s *quic.Stream, st byte) {
	_ = s.SetWriteDeadline(deadlineAfter(ctx, nil, e.limits.Timeout))
	_, err := s.Write([]byte{st})
	_ = s.Close()
	s.CancelRead(quic.StreamErrorCode(wire.Refused.Wire()))
	if err != nil {
		resetStream(s, wire.Refused)
	}
}

// reply writes status || uvarint(len(cell)) || cell and half-closes.
func (e *Endpoint) reply(ctx context.Context, s *quic.Stream, st byte, cell []byte) error {
	frame := make([]byte, 0, 1+uvarintLen(uint64(len(cell)))+len(cell))
	frame = append(frame, st)
	if st == statusOK {
		frame = binary.AppendUvarint(frame, uint64(len(cell)))
		frame = append(frame, cell...)
	}
	_ = s.SetWriteDeadline(deadlineAfter(ctx, nil, e.limits.Timeout))
	if _, err := s.Write(frame); err != nil {
		return err
	}
	return s.Close()
}

// Pull privately retrieves column targetCol from a matrix committed under root
// across peers (k >= 2, typically 4 diverse peers from [peering.SelectDiverse]),
// obeying [schedule.FromContext](ctx) for Budget.Reserve, live RFC 9218 urgency,
// and deadline clamping.
//
// If the reconstructed cell fails Keccak-256 Merkle verification, Pull executes
// a 1-RTT randomized subspace parity check across peers (leaking zero bits of
// targetCol) and returns a [*FaultError] identifying the corrupt peer when isolated.
func (e *Endpoint) Pull(
	ctx context.Context,
	peers []*ethp2p.Peer,
	root [32]byte,
	numCols int,
	colBytes int,
	targetCol int,
) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if numCols < 1 || numCols > MaxColumns || colBytes < 1 || colBytes > e.limits.MaxColumnBytes {
		return nil, ErrInvalidMatrix
	}
	if targetCol < 0 || targetCol >= numCols {
		return nil, ErrIndexOutOfRange
	}
	if err := validatePeers(peers); err != nil {
		return nil, err
	}

	depth := bits.Len(uint(numCols - 1))
	cellBytes := colBytes + depth*32
	maskLen := (numCols + 7) / 8
	span := schedule.FromContext(ctx)

	shares, err := SplitBasis(numCols, targetCol, len(peers))
	if err != nil {
		return nil, err
	}
	if err := reserveRound(ctx, span, len(peers), maskLen, cellBytes); err != nil {
		return nil, err
	}
	replies := e.queryAll(ctx, span, peers, root, shares, cellBytes)
	for i := range replies {
		if replies[i].err != nil {
			return nil, replies[i].err
		}
	}

	cell := make([]byte, cellBytes)
	for i := range replies {
		if len(replies[i].cell) != cellBytes {
			return nil, ErrCorruptReply
		}
		subtle.XORBytes(cell, cell, replies[i].cell)
	}
	if data, ok := VerifyCell(root, numCols, colBytes, targetCol, cell); ok {
		return data, nil
	}

	// One-RTT Byzantine isolation: a single fresh mask, identical for every
	// peer, independent of targetCol, so the probe leaks strictly zero bits.
	probe, err := randomProbeMask(numCols)
	if err != nil {
		return nil, &FaultError{Err: ErrCorruptReply}
	}
	suspect := identity.PeerID("")
	if err := reserveRound(ctx, span, len(peers), maskLen, cellBytes); err != nil {
		return nil, &FaultError{Err: ErrCorruptReply}
	}
	probes := e.queryAll(ctx, span, peers, root, repeatedMask(probe, len(peers)), cellBytes)
	allOK := true
	for i := range probes {
		if probes[i].err != nil {
			allOK = false
			break
		}
	}
	if allOK {
		if idx := isolateLiar(probes); idx >= 0 {
			suspect = peers[idx].ID()
		}
	}
	return nil, &FaultError{Err: ErrCorruptReply, Suspect: suspect}
}

// peerReply is one peer's answer to one query round.
type peerReply struct {
	cell []byte
	err  error
}

// queryAll fans one bitmask per peer out in parallel and joins every goroutine
// before returning, so Pull never leaves a query running behind it.
func (e *Endpoint) queryAll(
	ctx context.Context,
	span *schedule.Span,
	peers []*ethp2p.Peer,
	root [32]byte,
	masks [][]byte,
	cellBytes int,
) []peerReply {
	replies := make([]peerReply, len(peers))
	var wg sync.WaitGroup
	for i := range peers {
		wg.Go(func() {
			replies[i].cell, replies[i].err = e.queryPeer(ctx, span, peers[i], root, masks[i], cellBytes)
		})
	}
	wg.Wait()
	return replies
}

// queryPeer issues one XOR-PIR query on a fresh bidirectional stream and reads
// the authenticated cell reply.
func (e *Endpoint) queryPeer(
	ctx context.Context,
	span *schedule.Span,
	peer *ethp2p.Peer,
	root [32]byte,
	mask []byte,
	cellBytes int,
) ([]byte, error) {
	s, err := peer.OpenStream(ctx)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() {
		resetStream(s, wire.TimeoutOr(ctx.Err(), wire.Closing))
	})
	defer stop()

	completed := false
	defer func() {
		if !completed {
			resetStream(s, wire.Closing)
		}
	}()

	// Non-incremental RFC 9218 stream priority keeps a pull's stream from being
	// interleaved with unrelated transfer payloads on the same connection.
	if span != nil {
		// Subscribe before initial application and serialize reads of the
		// span's current urgency so concurrent flips never install a stale
		// priority.
		var prioMu sync.Mutex
		apply := func(uint8) {
			prioMu.Lock()
			s.SetPriority(int8(min(span.Urgency(), schedule.MaxUrgency)), false)
			prioMu.Unlock()
		}
		defer span.OnUrgencyChange(apply)()
		apply(0)
	} else {
		s.SetPriority(int8(defaultUrgency), false)
	}

	frame := make([]byte, 0, 32+uvarintLen(uint64(len(mask)))+len(mask))
	frame = append(frame, root[:]...)
	frame = binary.AppendUvarint(frame, uint64(len(mask)))
	frame = append(frame, mask...)

	_ = s.SetWriteDeadline(deadlineAfter(ctx, span, e.limits.Timeout))
	_, err = s.Write(frame)
	if err == nil {
		// Clean half-close marks the request complete while keeping reads open.
		err = s.Close()
	}
	if err != nil {
		resetStream(s, wire.TimeoutOr(err, wire.Closing))
		completed = true
		return nil, streamErr(ctx, err)
	}

	br := bufio.NewReaderSize(s, 64)
	_ = s.SetReadDeadline(deadlineAfter(ctx, span, e.limits.Timeout))
	st, err := br.ReadByte()
	if err != nil {
		resetStream(s, wire.TimeoutOr(err, wire.Closing))
		completed = true
		return nil, streamErr(ctx, err)
	}
	switch st {
	case statusOK:
	case statusNotFound:
		resetStream(s, wire.Unspecified)
		completed = true
		return nil, ErrMatrixNotFound
	case statusBadQuery:
		resetStream(s, wire.Refused)
		completed = true
		return nil, ErrBadQuery
	default:
		resetStream(s, wire.Refused)
		completed = true
		return nil, ErrBadQuery
	}
	n, err := binary.ReadUvarint(br)
	if err != nil {
		resetStream(s, wire.TimeoutOr(err, wire.Refused))
		completed = true
		if wire.TimeoutOr(err, wire.Unspecified) == wire.Timeout || ctx.Err() != nil {
			return nil, streamErr(ctx, err)
		}
		return nil, ErrBadQuery
	}
	// Reject before allocating: a hostile length must never size an allocation.
	if n != uint64(cellBytes) {
		resetStream(s, wire.Refused)
		completed = true
		return nil, ErrBadQuery
	}
	cell := make([]byte, n)
	if _, err := io.ReadFull(br, cell); err != nil {
		resetStream(s, wire.TimeoutOr(err, wire.Refused))
		completed = true
		return nil, streamErr(ctx, err)
	}
	// Consume the response FIN so the stream's receive slot is released now
	// instead of lingering until the connection closes.
	var tail [1]byte
	nTail, err := br.Read(tail[:])
	if nTail > 0 {
		resetStream(s, wire.Refused)
		completed = true
		return nil, ErrBadQuery
	}
	if !errors.Is(err, io.EOF) {
		resetStream(s, wire.TimeoutOr(err, wire.Closing))
		completed = true
		return nil, streamErr(ctx, err)
	}
	completed = true
	return cell, nil
}

// validatePeers requires at least two distinct non-nil peer handles: XOR-PIR
// privacy holds only while not every queried peer colludes.
func validatePeers(peers []*ethp2p.Peer) error {
	if len(peers) < 2 {
		return ErrTooFewPeers
	}
	seen := make(map[identity.PeerID]struct{}, len(peers))
	for _, p := range peers {
		if p == nil {
			return ErrTooFewPeers
		}
		id := p.ID()
		if _, dup := seen[id]; dup {
			return ErrTooFewPeers
		}
		seen[id] = struct{}{}
	}
	return nil
}

// reserveRound charges a whole query round (request + expected reply bytes per
// peer) to the span's shared EIP-7870 budget before any stream is opened.
func reserveRound(ctx context.Context, span *schedule.Span, peers, maskLen, cellBytes int) error {
	if span == nil {
		return nil
	}
	budget := span.Budget()
	if budget == nil {
		return nil
	}
	perPeer := 32 + uvarintLen(uint64(maskLen)) + maskLen + 1 + uvarintLen(uint64(cellBytes)) + cellBytes
	return budget.Reserve(ctx, span.Urgency(), perPeer*peers)
}

// isolateLiar returns the index of the sole peer whose probe reply differs
// from the k-1 identical replies, or -1 when no single liar can be isolated.
func isolateLiar(replies []peerReply) int {
	if len(replies) < 3 {
		return -1
	}
	base := replies[0].cell
	same, diff, diffIdx := 0, 0, -1
	for i := 1; i < len(replies); i++ {
		if bytes.Equal(replies[i].cell, base) {
			same++
			continue
		}
		diff++
		diffIdx = i
	}
	switch {
	case diff == 1 && same == len(replies)-2:
		return diffIdx
	case diff == len(replies)-1:
		// replies[0] is the odd one out only if every other reply agrees.
		for i := 2; i < len(replies); i++ {
			if !bytes.Equal(replies[i].cell, replies[1].cell) {
				return -1
			}
		}
		return 0
	default:
		return -1
	}
}

// randomProbeMask draws a fresh mask independent of the target column. The
// number of selected columns is forced odd: with an odd subset any liar that
// offsets every column by the same non-zero value (the canonical
// "shift-everything" corruption) cannot cancel its own error, so the 1-RTT
// probe isolates it deterministically instead of with probability 1/2.
func randomProbeMask(numCols int) ([]byte, error) {
	mask := make([]byte, (numCols+7)/8)
	if _, err := rand.Read(mask); err != nil {
		return nil, err
	}
	clearTrailingBits(mask, numCols)
	ones := 0
	for _, b := range mask {
		ones += bits.OnesCount8(b)
	}
	if ones%2 == 0 {
		mask[0] ^= 0x01
	}
	return mask, nil
}

// repeatedMask returns the same probe bitmask for every peer without copying
// it: the query path treats masks as read-only.
func repeatedMask(mask []byte, peers int) [][]byte {
	masks := make([][]byte, peers)
	for i := range masks {
		masks[i] = mask
	}
	return masks
}

// checkTrailingBits rejects masks with set bits beyond numCols, which would
// otherwise name nonexistent columns.
func checkTrailingBits(mask []byte, numCols int) error {
	if rem := numCols & 7; rem != 0 && mask[len(mask)-1]>>rem != 0 {
		return ErrBadQuery
	}
	return nil
}

// clearTrailingBits zeroes bits beyond numCols in the final mask byte.
func clearTrailingBits(mask []byte, numCols int) {
	if rem := numCols & 7; rem != 0 {
		mask[len(mask)-1] &= 1<<rem - 1
	}
}

func uvarintLen(v uint64) int {
	n := 1
	for v >= 0x80 {
		v >>= 7
		n++
	}
	return n
}

func leafHash(h hash.Hash, idx int, data []byte) [32]byte {
	var pre [1 + 4]byte
	pre[0] = merkleLeafTag
	binary.BigEndian.PutUint32(pre[1:], uint32(idx))
	h.Reset()
	h.Write(pre[:])
	h.Write(data)
	var out [32]byte
	h.Sum(out[:0])
	return out
}

func internalHash(h hash.Hash, left, right [32]byte) [32]byte {
	var buf [1 + 2*32]byte
	buf[0] = merkleInternalTag
	copy(buf[1:], left[:])
	copy(buf[1+32:], right[:])
	h.Reset()
	h.Write(buf[:])
	var out [32]byte
	h.Sum(out[:0])
	return out
}

// deadlineAfter clamps now+timeout to the caller/span deadline, if any.
func deadlineAfter(ctx context.Context, span *schedule.Span, timeout time.Duration) time.Time {
	deadline := time.Now().Add(timeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	if span != nil {
		if d, ok := span.Deadline(); ok && d.Before(deadline) {
			deadline = d
		}
	}
	return deadline
}

// streamErr prefers the caller's cancellation cause over transport noise.
func streamErr(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

func resetStream(s *quic.Stream, code wire.Code) {
	c := quic.StreamErrorCode(code.Wire())
	s.CancelRead(c)
	s.CancelWrite(c)
}
