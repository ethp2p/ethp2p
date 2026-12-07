// Package reconcile implements patent-unencumbered algebraic BCH PinSketch
// set-difference reconciliation over GF(2^64) plus a span-scoped wire exchange
// over [ethp2p.Registration].
//
// Sketch size is strictly 8*Capacity bytes (e.g. 512 bytes for up to 64
// symmetric differences), letting peers reconcile mempool witnesses, DAS
// missing columns, or transaction pools without shipping full inventories or
// periodic 256 KiB proofs under idle load.
package reconcile

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"slices"
	"sync"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/internal/ctxjoin"
	"github.com/ethp2p/ethp2p/schedule"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
	"golang.org/x/crypto/sha3"
)

const (
	// MaxCapacity bounds the maximum symmetric difference capacity per sketch
	// to cap wire size (MaxCapacity * 8 bytes = 8 KiB) and decode CPU.
	MaxCapacity = 1024
)

var (
	ErrInvalidCapacity  = errors.New("reconcile: invalid sketch capacity")
	ErrCapacityMismatch = errors.New("reconcile: sketch capacities differ")
	ErrCapacityExceeded = errors.New("reconcile: symmetric difference exceeds sketch capacity")
	ErrMalformedSketch  = errors.New("reconcile: malformed sketch wire encoding")
	ErrSketchTooLarge   = errors.New("reconcile: sketch exceeds wire cap")
)

// Element is a non-zero 64-bit GF(2^64) set element (e.g., produced by [HashElement]).
type Element uint64

// HashElement derives a deterministic non-zero [Element] from an epoch salt
// and raw item key (e.g. tx hash or witness digest) using Keccak-256, preventing
// trivial cross-epoch mempool scraping. Zero outputs are remapped to 1.
func HashElement(salt [32]byte, item []byte) Element {
	h := sha3.NewLegacyKeccak256()
	_, _ = h.Write(salt[:])
	_, _ = h.Write(item)
	var digest [32]byte
	h.Sum(digest[:0])
	e := binary.LittleEndian.Uint64(digest[:8])
	if e == 0 {
		e = 1
	}
	return Element(e)
}

// Sketch holds the odd power-sum syndromes (s_1, s_3, ..., s_{2t-1}) over
// GF(2^64) for a set of [Element]s with symmetric-difference capacity t.
type Sketch struct {
	syndromes []uint64
}

// NewSketch creates an empty BCH PinSketch with symmetric-difference capacity.
// Returns [ErrInvalidCapacity] if capacity < 1 or capacity > MaxCapacity.
func NewSketch(capacity int) (*Sketch, error) {
	if capacity < 1 || capacity > MaxCapacity {
		return nil, ErrInvalidCapacity
	}
	return &Sketch{syndromes: make([]uint64, capacity)}, nil
}

// Capacity returns the maximum symmetric difference decodable by s.
func (s *Sketch) Capacity() int {
	if s == nil {
		return 0
	}
	return len(s.syndromes)
}

// Add inserts (or removes, since addition is XOR in GF(2^64)) element e.
// Element 0 is ignored.
func (s *Sketch) Add(e Element) {
	if s == nil || e == 0 {
		return
	}
	x := uint64(e)
	// Walk the odd powers x^(2i+1) by multiplying by x^2 each step.
	p, x2 := x, gfSqr(x)
	for i := range s.syndromes {
		s.syndromes[i] ^= p
		p = gfMul(p, x2)
	}
}

// Merge XORs other into s in place, yielding the sketch of their symmetric difference.
// Returns [ErrCapacityMismatch] if capacities differ.
func (s *Sketch) Merge(other *Sketch) error {
	if s == nil || other == nil {
		return ErrInvalidCapacity
	}
	if len(s.syndromes) != len(other.syndromes) {
		return ErrCapacityMismatch
	}
	for i, v := range other.syndromes {
		s.syndromes[i] ^= v
	}
	return nil
}

// Decode recovers the exact sorted set of differing elements encoded in s.
// Returns [ErrCapacityExceeded] if the true symmetric difference exceeds s.Capacity().
//
// Decoding runs Berlekamp-Massey over the 2t syndromes (even syndromes follow
// from Frobenius squaring) and then factors the resulting locator polynomial
// with the Berlekamp trace algorithm. Every candidate root set is confirmed by
// recomputing all capacity odd syndromes, so an inconsistent or over-capacity
// sketch yields ErrCapacityExceeded and never a partially wrong element set.
func (s *Sketch) Decode() ([]Element, error) {
	return s.decodeContext(context.Background())
}

func (s *Sketch) decodeContext(ctx context.Context) ([]Element, error) {
	capacity := s.Capacity()
	if capacity < 1 {
		return nil, ErrInvalidCapacity
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// S_1..S_2t: the wire only carries odd syndromes.
	seq := make([]uint64, 2*capacity)
	var anyNonZero bool
	for k := 1; k <= 2*capacity; k++ {
		if k&1 == 1 {
			seq[k-1] = s.syndromes[k/2]
		} else {
			seq[k-1] = gfSqr(seq[k/2-1])
		}
		anyNonZero = anyNonZero || seq[k-1] != 0
	}
	if !anyNonZero {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return nil, nil
	}

	loc, err := berlekampMasseyContext(ctx, seq)
	if err != nil {
		return nil, err
	}
	degree := polyDeg(loc)
	if degree < 1 || degree > capacity {
		return nil, ErrCapacityExceeded
	}
	for n := degree; n < 2*capacity; n++ {
		if (n-degree)&15 == 15 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		var d uint64
		for i := 0; i <= degree; i++ {
			if c := loc[i]; c != 0 {
				d ^= gfMul(c, seq[n-i])
			}
		}
		if d != 0 {
			return nil, ErrCapacityExceeded
		}
	}

	roots, ok, err := findRootsContext(ctx, loc)
	if err != nil {
		return nil, err
	}
	if !ok || len(roots) != degree {
		return nil, ErrCapacityExceeded
	}
	// Berlekamp-Massey returns Lambda(x) = prod(1 - r_i x), so its roots are
	// the inverses of the differing elements.
	for i, r := range roots {
		roots[i] = gfInv(r)
	}
	slices.Sort(roots)
	for i, r := range roots {
		if r == 0 || (i > 0 && roots[i-1] == r) {
			return nil, ErrCapacityExceeded
		}
	}
	verified, err := verifyOddSyndromesContext(ctx, roots, s.syndromes)
	if err != nil {
		return nil, err
	}
	if !verified {
		return nil, ErrCapacityExceeded
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	diff := make([]Element, len(roots))
	for i, r := range roots {
		diff[i] = Element(r)
	}
	return diff, nil
}

// verifyOddSyndromesContext recomputes s_1, s_3, ..., s_{2t-1} from roots and
// compares them with the stored syndromes, checking ctx between batches.
func verifyOddSyndromesContext(ctx context.Context, roots []uint64, want []uint64) (bool, error) {
	pow := slices.Clone(roots)
	sq := make([]uint64, len(roots))
	for i, r := range roots {
		sq[i] = gfSqr(r)
	}
	for idx, w := range want {
		if idx&15 == 15 {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		var acc uint64
		for i := range pow {
			acc ^= pow[i]
			pow[i] = gfMul(pow[i], sq[i])
		}
		if acc != w {
			return false, nil
		}
	}
	return true, nil
}

// MarshalBinary encodes s into exactly 8*Capacity bytes (little-endian uint64 syndromes).
func (s *Sketch) MarshalBinary() []byte {
	raw := make([]byte, 8*s.Capacity())
	for i, v := range s.syndromes {
		binary.LittleEndian.PutUint64(raw[8*i:], v)
	}
	return raw
}

// UnmarshalSketch decodes a sketch produced by [Sketch.MarshalBinary].
func UnmarshalSketch(raw []byte) (*Sketch, error) {
	if len(raw) == 0 || len(raw)%8 != 0 {
		return nil, ErrMalformedSketch
	}
	if len(raw) > 8*MaxCapacity {
		return nil, ErrSketchTooLarge
	}
	s := &Sketch{syndromes: make([]uint64, len(raw)/8)}
	for i := range s.syndromes {
		s.syndromes[i] = binary.LittleEndian.Uint64(raw[8*i:])
	}
	return s, nil
}

// Limits bounds wire exchange timeouts and sketch capacities.
type Limits struct {
	MaxCapacity          int           // default MaxCapacity
	Timeout              time.Duration // default 5s
	MaxConcurrentPerPeer int           // default 8
}

// SketchProvider returns the local node's current sketch for an inbound
// reconciliation request keyed by caller-defined scope (e.g. epoch/topic ID)
// and requested capacity.
type SketchProvider func(ctx context.Context, scope uint64, capacity int) (*Sketch, error)

// Result summarizes the decoded symmetric difference between local and remote sets.
type Result struct {
	Diff          []Element // all differing elements (sorted)
	LocalMissing  []Element // elements present in Diff that are NOT in localSet
	RemoteMissing []Element // elements present in Diff that ARE in localSet
}

const (
	defaultTimeout              = 5 * time.Second
	defaultMaxConcurrentPerPeer = 8
	defaultUrgency              = 3
)

// Endpoint drives caller-scoped reconciliation exchanges over an [ethp2p.Registration].
// Zero background goroutines or hidden timers exist.
type Endpoint struct {
	reg    *ethp2p.Registration
	limits Limits
}

// New binds a passive reconciliation [Endpoint] to reg.
func New(reg *ethp2p.Registration, limits Limits) (*Endpoint, error) {
	if reg == nil {
		return nil, errors.New("reconcile: nil registration")
	}
	if limits.MaxCapacity == 0 {
		limits.MaxCapacity = MaxCapacity
	}
	if limits.MaxCapacity < 0 || limits.MaxCapacity > MaxCapacity {
		return nil, ErrInvalidCapacity
	}
	if limits.Timeout <= 0 {
		limits.Timeout = defaultTimeout
	}
	if limits.MaxConcurrentPerPeer <= 0 {
		limits.MaxConcurrentPerPeer = defaultMaxConcurrentPerPeer
	}
	return &Endpoint{reg: reg, limits: limits}, nil
}

// ServePeer handles inbound reconciliation requests from peer until ctx or
// peer.Context() ends.
func (e *Endpoint) ServePeer(ctx context.Context, peer *ethp2p.Peer, provider SketchProvider) error {
	if peer == nil {
		return errors.New("reconcile: nil peer")
	}
	if provider == nil {
		return errors.New("reconcile: nil provider")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	// Join once so stream I/O observes either cancellation without a watcher
	// goroutine per stream.
	joined, cleanup := ctxjoin.Join(ctx, peer.Context())
	defer cleanup()

	sem := make(chan struct{}, e.limits.MaxConcurrentPerPeer)
	var handlers sync.WaitGroup
	defer handlers.Wait() // handlers never touch the stream after ServePeer returns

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
			e.serveStream(joined, s, provider)
		})
	}
}

func (e *Endpoint) serveStream(ctx context.Context, s *quic.Stream, provider SketchProvider) {
	// Per-request context observes both peer/ServePeer cancellation and
	// remote stream loss (STOP_SENDING / RESET_STREAM).
	reqCtx, cancelReq := ctxjoin.Join(ctx, s.Context())
	defer cancelReq()

	// A span/peer cancellation must unblock a handler parked in stream I/O.
	stop := context.AfterFunc(ctx, func() { resetStream(s, wire.Closing) })
	defer stop()

	scope, capacity, err := readRequest(reqCtx, s, e.limits)
	if err != nil {
		resetStream(s, wire.TimeoutOr(err, wire.Refused))
		return
	}
	sketch, err := provider(reqCtx, scope, capacity)
	if err != nil || sketch == nil || sketch.Capacity() != capacity {
		resetStream(s, wire.TimeoutOr(err, wire.Refused))
		return
	}
	raw := sketch.MarshalBinary()
	frame := binary.AppendUvarint(make([]byte, 0, uvarintLen(uint64(len(raw)))+len(raw)), uint64(len(raw)))
	frame = append(frame, raw...)
	if err := writeFrame(reqCtx, s, frame, e.limits.Timeout); err != nil {
		resetStream(s, wire.TimeoutOr(err, wire.Closing))
		return
	}
	if err := s.Close(); err != nil {
		resetStream(s, wire.TimeoutOr(err, wire.Closing))
	}
}

func readRequest(ctx context.Context, s *quic.Stream, limits Limits) (uint64, int, error) {
	if err := s.SetReadDeadline(deadlineAfter(ctx, nil, limits.Timeout)); err != nil {
		return 0, 0, err
	}
	defer func() { _ = s.SetReadDeadline(time.Time{}) }()
	br := bufio.NewReaderSize(s, 32)
	scope, err := binary.ReadUvarint(br)
	if err != nil {
		return 0, 0, classifyReadErr(ctx, err)
	}
	rawCapacity, err := binary.ReadUvarint(br)
	if err != nil {
		return 0, 0, classifyReadErr(ctx, err)
	}
	if rawCapacity < 1 || rawCapacity > uint64(limits.MaxCapacity) {
		return 0, 0, ErrInvalidCapacity
	}
	// Single-frame request: consume and require EOF within the existing read
	// deadline so trailing bytes are rejected and QUIC releases stream credit.
	var tail [1]byte
	n, err := br.Read(tail[:])
	if n > 0 {
		return 0, 0, ErrMalformedSketch
	}
	if !errors.Is(err, io.EOF) {
		return 0, 0, classifyReadErr(ctx, err)
	}
	return scope, int(rawCapacity), nil
}

func classifyReadErr(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if wire.TimeoutOr(err, wire.Unspecified) == wire.Timeout {
		return err
	}
	return malformed(err)
}

// Reconcile exchanges localSketch for scope with peer (obeying [schedule.FromContext](ctx)
// for pre-stream Budget.Reserve, live RFC 9218 urgency, and deadline clamping),
// merges the returned remote sketch, decodes the symmetric difference, and
// partitions it against localElements into LocalMissing and RemoteMissing.
func (e *Endpoint) Reconcile(
	ctx context.Context,
	peer *ethp2p.Peer,
	scope uint64,
	localSketch *Sketch,
	localElements map[Element]struct{},
) (Result, error) {
	if peer == nil {
		return Result{}, errors.New("reconcile: nil peer")
	}
	capacity := localSketch.Capacity()
	if capacity < 1 || capacity > MaxCapacity || capacity > e.limits.MaxCapacity {
		return Result{}, ErrInvalidCapacity
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	span := schedule.FromContext(ctx)

	request := binary.AppendUvarint(binary.AppendUvarint(nil, scope), uint64(capacity))
	// Reserve both directions before opening a stream: a preempted or cancelled
	// span must never hold an idle QUIC stream open.
	if span != nil && span.Budget() != nil {
		reserve := len(request) + uvarintLen(uint64(8*capacity)) + 8*capacity
		if err := span.Budget().Reserve(ctx, span.Urgency(), reserve); err != nil {
			return Result{}, err
		}
	}

	s, err := peer.OpenStream(ctx)
	if err != nil {
		return Result{}, err
	}
	remote, err := e.roundTrip(ctx, span, s, request, capacity)
	if err != nil {
		return Result{}, err
	}

	// Merge into a clone: the caller's sketch must never be mutated.
	merged := &Sketch{syndromes: make([]uint64, capacity)}
	for i := range merged.syndromes {
		merged.syndromes[i] = localSketch.syndromes[i] ^ remote[i]
	}
	diff, err := merged.decodeContext(ctx)
	if err != nil {
		return Result{}, err
	}

	res := Result{Diff: diff}
	for _, el := range diff {
		if _, ok := localElements[el]; ok {
			res.RemoteMissing = append(res.RemoteMissing, el)
		} else {
			res.LocalMissing = append(res.LocalMissing, el)
		}
	}
	return res, nil
}

// roundTrip writes the request, reads the single response frame, and returns
// the remote odd syndromes. Both stream halves are cleanly finalized on every
// path (clean FIN/EOF on success, resetStream on any error).
func (e *Endpoint) roundTrip(
	ctx context.Context,
	span *schedule.Span,
	s *quic.Stream,
	request []byte,
	capacity int,
) ([]uint64, error) {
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
	// A cancelled exchange must unblock immediately instead of waiting for the
	// wire timeout to expire.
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

	_ = s.SetWriteDeadline(deadlineAfter(ctx, span, e.limits.Timeout))
	if _, err := s.Write(request); err != nil {
		resetStream(s, wire.TimeoutOr(err, wire.Closing))
		completed = true
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, mapStreamError(err)
	}
	_ = s.SetWriteDeadline(time.Time{})
	// Clean half-close tells the responder the request is complete.
	if err := s.Close(); err != nil {
		resetStream(s, wire.TimeoutOr(err, wire.Closing))
		completed = true
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, mapStreamError(err)
	}

	_ = s.SetReadDeadline(deadlineAfter(ctx, span, e.limits.Timeout))
	br := bufio.NewReaderSize(s, 64)
	rawLen, err := binary.ReadUvarint(br)
	if err != nil {
		resetStream(s, wire.TimeoutOr(err, wire.Refused))
		completed = true
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, mapStreamError(err)
	}
	// Reject before allocating: the declared length must match the capacity
	// both sides agreed on.
	if rawLen != uint64(8*capacity) {
		resetStream(s, wire.Refused)
		completed = true
		return nil, ErrCapacityMismatch
	}
	raw := make([]byte, rawLen)
	if _, err := io.ReadFull(br, raw); err != nil {
		resetStream(s, wire.TimeoutOr(err, wire.Refused))
		completed = true
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, mapStreamError(err)
	}
	// Consume and require EOF within the existing read deadline so trailing
	// garbage is rejected and QUIC releases the receive half cleanly.
	var tail [1]byte
	n, err := br.Read(tail[:])
	if n > 0 {
		resetStream(s, wire.Refused)
		completed = true
		return nil, ErrMalformedSketch
	}
	if !errors.Is(err, io.EOF) {
		resetStream(s, wire.TimeoutOr(err, wire.Closing))
		completed = true
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, mapStreamError(err)
	}
	completed = true
	remote := make([]uint64, capacity)
	for i := range remote {
		remote[i] = binary.LittleEndian.Uint64(raw[8*i:])
	}
	return remote, nil
}

func writeFrame(ctx context.Context, s *quic.Stream, frame []byte, timeout time.Duration) error {
	_ = s.SetWriteDeadline(deadlineAfter(ctx, nil, timeout))
	n, err := s.Write(frame)
	_ = s.SetWriteDeadline(time.Time{})
	if err != nil {
		return err
	}
	if n != len(frame) {
		return io.ErrShortWrite
	}
	return nil
}

// deadlineAfter clamps now+timeout to the caller/span deadline, if any.
func deadlineAfter(ctx context.Context, span *schedule.Span, timeout time.Duration) time.Time {
	deadline := time.Now().Add(timeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	if d, ok := span.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	return deadline
}

func uvarintLen(v uint64) int {
	return max(1, (bits.Len64(v)+6)/7)
}

func malformed(err error) error {
	if errors.Is(err, ErrMalformedSketch) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrMalformedSketch, err)
}

func mapStreamError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return malformed(err)
	}
	if se, ok := errors.AsType[*quic.StreamError](err); ok && se.Remote {
		switch code := wire.ParseCode(uint64(se.ErrorCode)); code {
		case wire.UnsupportedProtocol:
			return ErrUnknownProtocol
		case wire.Timeout:
			return context.DeadlineExceeded
		case wire.Refused:
			return ErrRefused
		}
	}
	return err
}

// ErrUnknownProtocol reports that the peer does not serve reconciliation.
var ErrUnknownProtocol = errors.New("reconcile: peer does not serve reconciliation")

// ErrRefused reports that the peer rejected the reconciliation request.
var ErrRefused = errors.New("reconcile: peer refused reconciliation request")

func resetStream(s *quic.Stream, code wire.Code) {
	c := quic.StreamErrorCode(code.Wire())
	s.CancelRead(c)
	s.CancelWrite(c)
}
