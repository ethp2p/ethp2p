package libp2p

import (
	"errors"
	"math"

	"github.com/libp2p/go-libp2p/core/network"
	"github.com/quic-go/quic-go"
)

const resetCode quic.StreamErrorCode = 0

type stream struct {
	*quic.Stream
}

var _ network.MuxedStream = stream{}

func parseStreamError(err error) error {
	if err == nil {
		return nil
	}
	if se, ok := errors.AsType[*quic.StreamError](err); ok {
		code := network.StreamCodeOutOfRange
		if se.ErrorCode <= math.MaxUint32 {
			code = network.StreamErrorCode(se.ErrorCode)
		}
		return &network.StreamError{
			ErrorCode:      code,
			Remote:         se.Remote,
			TransportError: se,
		}
	}
	if ae, ok := errors.AsType[*quic.ApplicationError](err); ok {
		code := network.ConnCodeOutOfRange
		if ae.ErrorCode <= math.MaxUint32 {
			code = network.ConnErrorCode(ae.ErrorCode)
		}
		return &network.ConnError{
			ErrorCode:      code,
			Remote:         ae.Remote,
			TransportError: ae,
		}
	}
	return err
}

func (s stream) Read(b []byte) (int, error) {
	n, err := s.Stream.Read(b)
	return n, parseStreamError(err)
}

func (s stream) Write(b []byte) (int, error) {
	n, err := s.Stream.Write(b)
	return n, parseStreamError(err)
}

func (s stream) Reset() error {
	return s.ResetWithError(0)
}

func (s stream) ResetWithError(errCode network.StreamErrorCode) error {
	s.Stream.CancelRead(quic.StreamErrorCode(errCode))
	s.Stream.CancelWrite(quic.StreamErrorCode(errCode))
	return nil
}

func (s stream) Close() error {
	s.Stream.CancelRead(resetCode)
	return s.Stream.Close()
}

func (s stream) CloseRead() error {
	s.Stream.CancelRead(resetCode)
	return nil
}

func (s stream) CloseWrite() error {
	return s.Stream.Close()
}
