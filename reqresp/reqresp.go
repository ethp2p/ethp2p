// Package reqresp implements zero-negotiation, span-scoped typed
// request/response framing over [ethp2p.Registration] bidirectional streams.
//
// It intentionally excludes Ethereum fork logic, SSZ/Snappy codecs, and peer
// scoring: callers register and unregister method handlers on fork boundaries
// and drive peer loops or use the opt-in [Endpoint.Serve] helper.
package reqresp

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/internal/ctxjoin"
	"github.com/ethp2p/ethp2p/schedule"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

// MethodID identifies an application RPC method without per-stream string negotiation.
type MethodID uint16

// Version identifies the schema version of a [MethodID].
type Version uint8

// StatusCode carries application-level response status bytes strictly separated
// from QUIC/wire stream reset codes.
type StatusCode uint8

const (
	StatusOK                  StatusCode = 0
	StatusInvalidRequest      StatusCode = 1
	StatusServerError         StatusCode = 2
	StatusResourceUnavailable StatusCode = 3
)

var (
	ErrUnknownMethod   = errors.New("reqresp: unknown method or version")
	ErrRequestTooLarge = errors.New("reqresp: request exceeds MaxRequestBytes")
	ErrChunkTooLarge   = errors.New("reqresp: chunk exceeds MaxResponseChunkBytes")
	ErrTooManyChunks   = errors.New("reqresp: response exceeds MaxResponseChunks")
	ErrContextTooLarge = errors.New("reqresp: context bytes exceed limit")
	ErrResponseClosed  = errors.New("reqresp: response closed")
	ErrMalformedFrame  = errors.New("reqresp: malformed wire frame")
)

const (
	defaultMaxRequestBytes       = 1 << 20  // 1 MiB
	defaultMaxResponseChunkBytes = 10 << 20 // 10 MiB
	defaultMaxResponseChunks     = 16384    // matches mainnet PeerDAS column cap
	defaultTTFBTimeout           = 5 * time.Second
	defaultResponseTimeout       = 10 * time.Second
	defaultMaxConcurrentPerPeer  = 16
	maxContextBytes              = 256
	defaultUrgency               = 3
)

// Limits bounds wire allocations, timeouts, and per-peer inbound concurrency.
// Zero fields fall back to safe defaults.
type Limits struct {
	MaxRequestBytes       int
	MaxResponseChunkBytes int
	MaxResponseChunks     int
	TTFBTimeout           time.Duration
	ResponseTimeout       time.Duration
	MaxConcurrentPerPeer  int
}

func (l Limits) withDefaults() Limits {
	if l.MaxRequestBytes <= 0 {
		l.MaxRequestBytes = defaultMaxRequestBytes
	}
	if l.MaxResponseChunkBytes <= 0 {
		l.MaxResponseChunkBytes = defaultMaxResponseChunkBytes
	}
	if l.MaxResponseChunks <= 0 {
		l.MaxResponseChunks = defaultMaxResponseChunks
	}
	if l.TTFBTimeout <= 0 {
		l.TTFBTimeout = defaultTTFBTimeout
	}
	if l.ResponseTimeout <= 0 {
		l.ResponseTimeout = defaultResponseTimeout
	}
	if l.MaxConcurrentPerPeer <= 0 {
		l.MaxConcurrentPerPeer = defaultMaxConcurrentPerPeer
	}
	return l
}

// Request is an inbound RPC delivered to a [Handler].
type Request struct {
	Peer    *ethp2p.Peer
	Method  MethodID
	Version Version
	Body    []byte
}

// Chunk is one framed response item carrying an application [StatusCode],
// optional opaque fork/version context bytes, and payload bytes.
type Chunk struct {
	Status  StatusCode
	Context []byte
	Payload []byte
}

// ResponseWriter streams zero or more response chunks on the inbound stream.
type ResponseWriter interface {
	WriteChunk(status StatusCode, ctxBytes, payload []byte) error
	WriteError(status StatusCode, message string) error
}

// Handler processes one inbound RPC request on the stream goroutine.
type Handler func(ctx context.Context, req Request, w ResponseWriter) error

type handlerKey struct {
	method  MethodID
	version Version
}

// Endpoint manages zero-negotiation RPC framing over an [ethp2p.Registration].
// It spawns zero background goroutines unless the caller invokes [Endpoint.Serve].
type Endpoint struct {
	reg    *ethp2p.Registration
	limits Limits

	mu    sync.RWMutex
	table map[handlerKey]Handler
}

// New binds a passive RPC [Endpoint] to reg without spawning goroutines.
func New(reg *ethp2p.Registration, limits Limits) (*Endpoint, error) {
	if reg == nil {
		return nil, errors.New("reqresp: nil registration")
	}
	return &Endpoint{
		reg:    reg,
		limits: limits.withDefaults(),
		table:  make(map[handlerKey]Handler),
	}, nil
}

// Handle registers or replaces the handler for (method, version). Safe for
// concurrent use during live fork transitions.
func (e *Endpoint) Handle(method MethodID, version Version, h Handler) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if h == nil {
		delete(e.table, handlerKey{method, version})
		return
	}
	e.table[handlerKey{method, version}] = h
}

// Unhandle removes the handler for (method, version).
func (e *Endpoint) Unhandle(method MethodID, version Version) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.table, handlerKey{method, version})
}

func (e *Endpoint) lookup(method MethodID, version Version) Handler {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.table[handlerKey{method, version}]
}

// ServePeer serves inbound bidirectional RPC streams for one admitted peer
// until ctx or peer.Context() is cancelled.
func (e *Endpoint) ServePeer(ctx context.Context, peer *ethp2p.Peer) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if peer == nil {
		return errors.New("reqresp: nil peer")
	}
	// Join once: handlers and stream I/O observe either cancellation without
	// spawning a watcher goroutine per stream.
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
			e.handleStream(joined, peer, s)
		})
	}
}

// Serve is an opt-in helper that accepts peers from reg and runs [Endpoint.ServePeer]
// for each until ctx is cancelled, waiting for all peer loops to exit cleanly.
func (e *Endpoint) Serve(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var peers sync.WaitGroup
	defer peers.Wait()
	for {
		peer, err := e.reg.AcceptPeer(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		peers.Go(func() { _ = e.ServePeer(ctx, peer) })
	}
}

func (e *Endpoint) handleStream(ctx context.Context, peer *ethp2p.Peer, s *quic.Stream) {
	// Per-request context cancels if either the peer/ServePeer ends or the
	// remote cancels the response stream (STOP_SENDING / RESET_STREAM).
	reqCtx, cancelReq := ctxjoin.Join(ctx, s.Context())
	defer cancelReq()

	// A peer/span cancellation must unblock a handler stuck in stream I/O.
	stop := context.AfterFunc(ctx, func() { resetStream(s, wire.Closing) })
	defer stop()

	req, h, err := e.readRequest(reqCtx, peer, s)
	if err != nil {
		switch {
		case errors.Is(err, ErrUnknownMethod):
			// Zero-negotiation rejection: the client maps this reset code to
			// ErrUnknownMethod instead of paying for an in-band error frame.
			resetStream(s, wire.UnsupportedProtocol)
		case wire.TimeoutOr(err, wire.Unspecified) == wire.Timeout:
			resetStream(s, wire.Timeout)
		case ctx.Err() != nil:
			resetStream(s, wire.TimeoutOr(ctx.Err(), wire.Closing))
		default:
			resetStream(s, wire.Refused)
		}
		return
	}

	w := &responseWriter{ctx: reqCtx, stream: s, limits: e.limits}
	if err := h(reqCtx, req, w); err != nil {
		code := wire.TimeoutOr(err, wire.Refused)
		if code == wire.Refused && ctx.Err() != nil {
			code = wire.Closing
		}
		// Never turn a handler error or server chunk-cap overflow into clean
		// FIN: reset unambiguously so the client never mistakes truncation for
		// successful completion.
		resetStream(s, code)
		return
	}
	if err := s.Close(); err != nil {
		resetStream(s, wire.TimeoutOr(err, wire.Closing))
	}
}

func (e *Endpoint) readRequest(ctx context.Context, peer *ethp2p.Peer, s *quic.Stream) (Request, Handler, error) {
	_ = s.SetReadDeadline(deadlineAfter(ctx, nil, e.limits.TTFBTimeout))
	defer func() { _ = s.SetReadDeadline(time.Time{}) }()
	br := bufio.NewReaderSize(s, 512)

	rawMethod, err := binary.ReadUvarint(br)
	if err != nil {
		return Request{}, nil, classifyRequestReadErr(ctx, err)
	}
	if rawMethod > math.MaxUint16 {
		return Request{}, nil, ErrMalformedFrame
	}
	rawVersion, err := binary.ReadUvarint(br)
	if err != nil {
		return Request{}, nil, classifyRequestReadErr(ctx, err)
	}
	if rawVersion > math.MaxUint8 {
		return Request{}, nil, ErrMalformedFrame
	}
	// Resolve the handler before reading the body length or allocating the body
	// so unknown methods pay zero body-allocation cost.
	h := e.lookup(MethodID(rawMethod), Version(rawVersion))
	if h == nil {
		return Request{}, nil, ErrUnknownMethod
	}
	bodyLen, err := binary.ReadUvarint(br)
	if err != nil {
		return Request{}, nil, classifyRequestReadErr(ctx, err)
	}
	// Reject before allocating: a hostile length must never size an allocation.
	if bodyLen > uint64(e.limits.MaxRequestBytes) {
		return Request{}, nil, ErrRequestTooLarge
	}
	body := make([]byte, bodyLen)
	if _, err := io.ReadFull(br, body); err != nil {
		return Request{}, nil, classifyRequestReadErr(ctx, err)
	}
	// Single-frame request: consume and require EOF within the existing read
	// deadline so trailing bytes are rejected and QUIC releases stream credit.
	var tail [1]byte
	n, err := br.Read(tail[:])
	if n > 0 {
		return Request{}, nil, ErrMalformedFrame
	}
	if !errors.Is(err, io.EOF) {
		return Request{}, nil, classifyRequestReadErr(ctx, err)
	}
	return Request{
		Peer:    peer,
		Method:  MethodID(rawMethod),
		Version: Version(rawVersion),
		Body:    body,
	}, h, nil
}

func classifyRequestReadErr(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if wire.TimeoutOr(err, wire.Unspecified) == wire.Timeout {
		return err
	}
	if se, ok := errors.AsType[*quic.StreamError](err); ok && se.Remote {
		return err
	}
	return malformed(err)
}

// responseWriter frames outbound chunks on an inbound stream. The mutex keeps
// the chunk counter and interleaved writes consistent even if a handler
// streams from helper goroutines.
type responseWriter struct {
	ctx    context.Context
	stream *quic.Stream
	limits Limits

	mu     sync.Mutex
	chunks int
}

func (w *responseWriter) WriteChunk(status StatusCode, ctxBytes, payload []byte) error {
	// Reject oversized fields before allocating the frame buffer.
	if len(ctxBytes) > maxContextBytes {
		return ErrContextTooLarge
	}
	if len(payload) > w.limits.MaxResponseChunkBytes {
		return ErrChunkTooLarge
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.chunks >= w.limits.MaxResponseChunks {
		return ErrTooManyChunks
	}
	if err := w.ctx.Err(); err != nil {
		return err
	}

	frame := make([]byte, 0, 1+
		uvarintLen(uint64(len(ctxBytes)))+len(ctxBytes)+
		uvarintLen(uint64(len(payload)))+len(payload))
	frame = append(frame, byte(status))
	frame = binary.AppendUvarint(frame, uint64(len(ctxBytes)))
	frame = append(frame, ctxBytes...)
	frame = binary.AppendUvarint(frame, uint64(len(payload)))
	frame = append(frame, payload...)

	if err := w.write(frame); err != nil {
		return err
	}
	w.chunks++
	return nil
}

func (w *responseWriter) WriteError(status StatusCode, message string) error {
	return w.WriteChunk(status, nil, []byte(message))
}

func (w *responseWriter) write(frame []byte) error {
	_ = w.stream.SetWriteDeadline(deadlineAfter(w.ctx, nil, w.limits.ResponseTimeout))
	_, err := w.stream.Write(frame)
	_ = w.stream.SetWriteDeadline(time.Time{})
	return err
}

// Call opens a bidirectional stream to peer, obeys [schedule.FromContext](ctx)
// (pre-stream Budget.Reserve, live RFC 9218 SetPriority, deadline clamping),
// writes the framed request, half-closes the write side cleanly, and returns a
// pull-based [Response] iterator.
func (e *Endpoint) Call(ctx context.Context, peer *ethp2p.Peer, method MethodID, version Version, body []byte) (*Response, error) {
	if peer == nil {
		return nil, errors.New("reqresp: nil peer")
	}
	if len(body) > e.limits.MaxRequestBytes {
		return nil, ErrRequestTooLarge
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	span := schedule.FromContext(ctx)
	wireLen := requestWireLen(method, version, len(body))
	if span != nil && span.Budget() != nil {
		// Reserve before OpenStream so a preempted or cancelled span never
		// opens a stream it cannot use.
		if err := span.Budget().Reserve(ctx, span.Urgency(), wireLen); err != nil {
			return nil, err
		}
	}

	s, err := peer.OpenStream(ctx)
	if err != nil {
		return nil, err
	}

	// Bind call cancellation to stream I/O for the full request/response
	// lifetime so cancelling ctx interrupts blocked Write or Next immediately.
	stopCancel := context.AfterFunc(ctx, func() {
		resetStream(s, wire.TimeoutOr(ctx.Err(), wire.Closing))
	})

	unregister := func() {}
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
		unregister = span.OnUrgencyChange(apply)
		apply(0)
	} else {
		s.SetPriority(int8(defaultUrgency), false)
	}

	if err := writeRequest(ctx, span, s, encodeRequest(method, version, body), e.limits.TTFBTimeout); err != nil {
		stopCancel()
		unregister()
		resetStream(s, wire.TimeoutOr(err, wire.Closing))
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, mapStreamError(err)
	}
	if err := ctx.Err(); err != nil {
		stopCancel()
		unregister()
		resetStream(s, wire.TimeoutOr(err, wire.Closing))
		return nil, err
	}
	return &Response{
		ctx:        ctx,
		span:       span,
		stream:     s,
		reader:     bufio.NewReaderSize(s, 512),
		limits:     e.limits,
		reqDone:    time.Now(),
		unregister: unregister,
		stopCancel: stopCancel,
	}, nil
}

func writeRequest(ctx context.Context, span *schedule.Span, s *quic.Stream, frame []byte, timeout time.Duration) error {
	_ = s.SetWriteDeadline(deadlineAfter(ctx, span, timeout))
	_, err := s.Write(frame)
	_ = s.SetWriteDeadline(time.Time{})
	if err != nil {
		return err
	}
	// Clean half-close tells the server the request frame is complete.
	return s.Close()
}

func encodeRequest(method MethodID, version Version, body []byte) []byte {
	frame := make([]byte, 0, requestWireLen(method, version, len(body)))
	frame = binary.AppendUvarint(frame, uint64(method))
	frame = binary.AppendUvarint(frame, uint64(version))
	frame = binary.AppendUvarint(frame, uint64(len(body)))
	return append(frame, body...)
}

func requestWireLen(method MethodID, version Version, bodyLen int) int {
	return uvarintLen(uint64(method)) + uvarintLen(uint64(version)) + uvarintLen(uint64(bodyLen)) + bodyLen
}

func uvarintLen(v uint64) int {
	n := 1
	for v >= 0x80 {
		v >>= 7
		n++
	}
	return n
}

// Response reads framed chunks sequentially from an outbound RPC stream.
type Response struct {
	ctx     context.Context
	span    *schedule.Span
	stream  *quic.Stream
	reader  *bufio.Reader
	limits  Limits
	reqDone time.Time

	chunks     int
	termErr    error
	unregister func()
	stopCancel func() bool

	releaseOnce sync.Once
	closed      atomic.Bool
	closeOnce   sync.Once
}

func (r *Response) releaseHooks() {
	r.releaseOnce.Do(func() {
		if r.stopCancel != nil {
			r.stopCancel()
		}
		if r.unregister != nil {
			r.unregister()
		}
	})
}

func (r *Response) fail(err error, code wire.Code) error {
	if r.closed.Load() {
		return ErrResponseClosed
	}
	r.termErr = err
	r.releaseHooks()
	if !errors.Is(err, io.EOF) {
		r.stream.CancelRead(quic.StreamErrorCode(code.Wire()))
	}
	return err
}

func (r *Response) classifyErr(err error, midFrame bool) error {
	if r.closed.Load() {
		return ErrResponseClosed
	}
	if cerr := r.ctx.Err(); cerr != nil {
		return cerr
	}
	if midFrame {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return malformed(io.ErrUnexpectedEOF)
		}
		if se, ok := errors.AsType[*quic.StreamError](err); ok && se.Remote {
			return mapStreamError(err)
		}
		if wire.TimeoutOr(err, wire.Unspecified) == wire.Timeout {
			return err
		}
		return malformed(err)
	}
	return mapStreamError(err)
}

// Next reads the next response chunk, returning io.EOF on clean end of stream.
func (r *Response) Next() (Chunk, error) {
	if r.closed.Load() {
		return Chunk{}, ErrResponseClosed
	}
	if r.termErr != nil {
		return Chunk{}, r.termErr
	}
	if err := r.ctx.Err(); err != nil {
		return Chunk{}, r.fail(err, wire.TimeoutOr(err, wire.Closing))
	}

	var dl time.Time
	if r.chunks == 0 {
		dl = deadlineAt(r.ctx, r.span, r.reqDone.Add(r.limits.TTFBTimeout))
	} else {
		dl = deadlineAfter(r.ctx, r.span, r.limits.ResponseTimeout)
	}
	if err := r.stream.SetReadDeadline(dl); err != nil {
		return Chunk{}, r.fail(r.classifyErr(err, false), wire.TimeoutOr(err, wire.Closing))
	}

	status, err := r.reader.ReadByte()
	if err != nil {
		mapped := r.classifyErr(err, false)
		if errors.Is(mapped, io.EOF) {
			r.termErr = io.EOF
			r.releaseHooks()
			return Chunk{}, io.EOF
		}
		return Chunk{}, r.fail(mapped, wire.TimeoutOr(err, wire.Refused))
	}
	// A legal response of exactly MaxResponseChunks ends with io.EOF above;
	// only a chunk beyond the cap triggers ErrTooManyChunks before allocating.
	if r.chunks >= r.limits.MaxResponseChunks {
		return Chunk{}, r.fail(ErrTooManyChunks, wire.Refused)
	}
	ctxLen, err := binary.ReadUvarint(r.reader)
	if err != nil {
		return Chunk{}, r.fail(r.classifyErr(err, true), wire.TimeoutOr(err, wire.Refused))
	}
	// Reject before allocating: context bytes are capped at 256.
	if ctxLen > maxContextBytes {
		return Chunk{}, r.fail(ErrContextTooLarge, wire.Refused)
	}
	ctxBytes := make([]byte, ctxLen)
	if _, err := io.ReadFull(r.reader, ctxBytes); err != nil {
		return Chunk{}, r.fail(r.classifyErr(err, true), wire.TimeoutOr(err, wire.Refused))
	}
	payloadLen, err := binary.ReadUvarint(r.reader)
	if err != nil {
		return Chunk{}, r.fail(r.classifyErr(err, true), wire.TimeoutOr(err, wire.Refused))
	}
	// Reject before allocating: a hostile length must never size an allocation.
	if payloadLen > uint64(r.limits.MaxResponseChunkBytes) {
		return Chunk{}, r.fail(ErrChunkTooLarge, wire.Refused)
	}
	payload := make([]byte, payloadLen)
	if _, err := io.ReadFull(r.reader, payload); err != nil {
		return Chunk{}, r.fail(r.classifyErr(err, true), wire.TimeoutOr(err, wire.Refused))
	}

	r.chunks++
	return Chunk{Status: StatusCode(status), Context: ctxBytes, Payload: payload}, nil
}

// Close closes and resets the underlying stream cleanly (idempotent).
func (r *Response) Close() error {
	r.closeOnce.Do(func() {
		r.closed.Store(true)
		r.releaseHooks()
		r.stream.CancelRead(quic.StreamErrorCode(wire.Unspecified.Wire()))
		_ = r.stream.Close()
	})
	return nil
}

// deadlineAfter clamps now+timeout to the caller/span deadline, if any.
func deadlineAfter(ctx context.Context, span *schedule.Span, timeout time.Duration) time.Time {
	return deadlineAt(ctx, span, time.Now().Add(timeout))
}

func deadlineAt(ctx context.Context, span *schedule.Span, deadline time.Time) time.Time {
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

func malformed(err error) error {
	if errors.Is(err, ErrMalformedFrame) {
		return err
	}
	// Never wrap raw io.EOF inside ErrMalformedFrame: truncated frames must
	// not match errors.Is(err, io.EOF).
	if errors.Is(err, io.EOF) {
		err = io.ErrUnexpectedEOF
	}
	return fmt.Errorf("%w: %w", ErrMalformedFrame, err)
}

func mapStreamError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, io.EOF) {
		return io.EOF
	}
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return malformed(err)
	}
	if se, ok := errors.AsType[*quic.StreamError](err); ok && se.Remote {
		switch code := wire.ParseCode(uint64(se.ErrorCode)); code {
		case wire.UnsupportedProtocol:
			return ErrUnknownMethod
		case wire.Refused:
			return ErrMalformedFrame
		case wire.Timeout:
			return context.DeadlineExceeded
		}
	}
	return err
}

func resetStream(s *quic.Stream, code wire.Code) {
	c := quic.StreamErrorCode(code.Wire())
	s.CancelRead(c)
	s.CancelWrite(c)
}
