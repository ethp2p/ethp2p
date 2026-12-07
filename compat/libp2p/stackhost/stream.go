package stackhost

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"os"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/internal/ctxjoin"
	"github.com/ethp2p/ethp2p/schedule"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/protocol"
	"github.com/quic-go/quic-go"
)

const (
	maxProtocolLen     = 256
	headerTimeout      = 5 * time.Second
	maxInboundHandlers = 256
)

var errProtocolLength = errors.New("stackhost: protocol ID exceeds 256 bytes")

func appendProtocol(buf []byte, id protocol.ID) []byte {
	return append(binary.AppendUvarint(buf, uint64(len(id))), id...)
}

func readProtocol(r io.Reader) (protocol.ID, error) {
	var prefix [2]byte
	if _, err := io.ReadFull(r, prefix[:1]); err != nil {
		return "", err
	}
	size := int(prefix[0])
	if prefix[0]&0x80 != 0 {
		if _, err := io.ReadFull(r, prefix[1:]); err != nil {
			return "", err
		}
		n, read := binary.Uvarint(prefix[:])
		if read != len(prefix) || n > maxProtocolLen {
			return "", errProtocolLength
		}
		size = int(n)
	}
	var body [maxProtocolLen]byte
	if _, err := io.ReadFull(r, body[:size]); err != nil {
		return "", err
	}
	return protocol.ID(body[:size]), nil
}

func (c *conn) selectProtocol(ids []protocol.ID) (protocol.ID, error) {
	if len(ids) == 0 {
		return "", nil
	}
	c.net.mu.Lock()
	announced := c.announced
	remote := c.announcedIDs
	c.net.mu.Unlock()
	if !announced {
		return ids[0], nil
	}
	for _, id := range ids {
		if slices.Contains(remote, id) {
			return id, nil
		}
	}
	return "", errProtocolNotSupported
}

func (c *conn) open(ctx context.Context, id protocol.ID) (network.Stream, error) {
	ctx, cleanup := ctxjoin.Join(ctx, c.ctx)
	defer cleanup()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var buf [maxProtocolLen + 2]byte
	header := appendProtocol(buf[:0], id)
	span := schedule.FromContext(ctx)
	if span != nil && span.Budget() != nil {
		if err := span.Budget().Reserve(ctx, span.Urgency(), len(header)); err != nil {
			return nil, err
		}
	}
	q, err := c.route.OpenStream(ctx)
	if err != nil {
		return nil, err
	}
	s := c.track(q, network.DirOutbound)
	if s == nil {
		return nil, ethp2p.ErrPeerClosed
	}
	_ = s.SetProtocol(id)
	if span != nil {
		unregister := span.ObserveUrgency(func(u uint8) {
			q.SetPriority(int8(u), false)
		})
		context.AfterFunc(q.Context(), unregister)
	}
	if err := s.writeHeader(ctx, header); err != nil {
		_ = s.Reset()
		return nil, err
	}
	return s, nil
}

func (s *stream) writeHeader(ctx context.Context, header []byte) error {
	deadline := time.Now().Add(headerTimeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = s.SetWriteDeadline(deadline)
	// Cancellation uses a reset on this unpublished stream, so it cannot leave
	// an expired deadline on a stream returned to the caller.
	stop := context.AfterFunc(ctx, func() { _ = s.Reset() })
	_, err := s.Write(header)
	stop()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		return err
	}
	return s.SetWriteDeadline(time.Time{})
}

func (c *conn) acceptStreams() {
	var handlers sync.WaitGroup
	defer handlers.Wait()
	slots := make(chan struct{}, maxInboundHandlers)
	for {
		select {
		case slots <- struct{}{}:
		case <-c.ctx.Done():
			return
		}
		q, err := c.route.AcceptStream(c.ctx)
		if err != nil {
			return
		}
		s := c.track(q, network.DirInbound)
		if s == nil {
			return
		}
		handlers.Go(func() {
			defer func() { <-slots }()
			s.dispatch()
		})
	}
}

func (s *stream) dispatch() {
	_ = s.SetReadDeadline(time.Now().Add(headerTimeout))
	id, err := readProtocol(s)
	if err != nil {
		_ = s.ResetWithError(network.StreamProtocolViolation)
		return
	}
	_ = s.SetReadDeadline(time.Time{})
	_ = s.SetProtocol(id)
	if id == "" {
		if handler := s.conn.net.streamHandler(); handler != nil {
			handler(s)
			return
		}
	} else if handler := s.conn.net.host.mux.handler(id); handler != nil {
		if err := handler(id, s); err != nil {
			_ = s.Reset()
		}
		return
	}
	_ = s.ResetWithError(network.StreamProtocolNegotiationFailed)
}

type stream struct {
	*quic.Stream
	conn *conn
	stat network.Stats

	mu                  sync.Mutex
	pid                 protocol.ID
	readDone, writeDone bool
}

var _ network.Stream = (*stream)(nil)

func (c *conn) track(q *quic.Stream, dir network.Direction) *stream {
	s := &stream{Stream: q, conn: c, stat: network.Stats{Direction: dir, Opened: time.Now()}}
	c.mu.Lock()
	if c.IsClosed() {
		c.mu.Unlock()
		_ = s.Reset()
		return nil
	}
	c.streams[s] = struct{}{}
	c.mu.Unlock()
	context.AfterFunc(q.Context(), func() { s.finish(false, true) })
	return s
}

func (s *stream) ID() string               { return s.conn.ID() + "/" + strconv.FormatInt(int64(s.StreamID()), 10) }
func (s *stream) Conn() network.Conn       { return s.conn }
func (s *stream) Stat() network.Stats      { return s.stat }
func (*stream) Scope() network.StreamScope { return &network.NullScope{} }

func (s *stream) Protocol() protocol.ID {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pid
}

func (s *stream) SetProtocol(id protocol.ID) error {
	s.mu.Lock()
	s.pid = id
	s.mu.Unlock()
	return nil
}

func (s *stream) finish(read, write bool) {
	s.mu.Lock()
	wasDone := s.readDone && s.writeDone
	s.readDone = s.readDone || read
	s.writeDone = s.writeDone || write
	done := s.readDone && s.writeDone
	s.mu.Unlock()
	if done && !wasDone {
		s.conn.mu.Lock()
		delete(s.conn.streams, s)
		s.conn.mu.Unlock()
	}
}

func (s *stream) Read(b []byte) (int, error) {
	n, err := s.Stream.Read(b)
	if err != nil && !errors.Is(err, os.ErrDeadlineExceeded) {
		s.finish(true, false)
	}
	return n, streamError(err)
}

func (s *stream) Write(b []byte) (int, error) {
	n, err := s.Stream.Write(b)
	return n, streamError(err)
}

func (s *stream) CloseRead() error {
	s.CancelRead(0)
	s.finish(true, false)
	return nil
}

func (s *stream) CloseWrite() error {
	err := s.Stream.Close()
	s.finish(false, true)
	return streamError(err)
}

func (s *stream) Close() error {
	_ = s.CloseRead()
	return s.CloseWrite()
}

func (s *stream) Reset() error { return s.ResetWithError(0) }

func (s *stream) ResetWithError(code network.StreamErrorCode) error {
	s.CancelRead(quic.StreamErrorCode(code))
	s.CancelWrite(quic.StreamErrorCode(code))
	s.finish(true, true)
	return nil
}

func streamError(err error) error {
	if se, ok := errors.AsType[*quic.StreamError](err); ok {
		code := network.StreamCodeOutOfRange
		if se.ErrorCode <= math.MaxUint32 {
			code = network.StreamErrorCode(se.ErrorCode)
		}
		return &network.StreamError{ErrorCode: code, Remote: se.Remote, TransportError: se}
	}
	if ae, ok := errors.AsType[*quic.ApplicationError](err); ok {
		code := network.ConnCodeOutOfRange
		if ae.ErrorCode <= math.MaxUint32 {
			code = network.ConnErrorCode(ae.ErrorCode)
		}
		return &network.ConnError{ErrorCode: code, Remote: ae.Remote, TransportError: ae}
	}
	return err
}
