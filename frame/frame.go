// Package frame is the type-length-payload framing the control and broadcast
// protocols share: a uvarint frame type, a uvarint payload length, then the
// payload. The stack itself never reads a frame; which types a protocol
// accepts and how large each may be is the protocol's to decide.
package frame

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

var (
	// ErrTooLarge indicates that the frame payload exceeds the caller's limit.
	ErrTooLarge = errors.New("frame exceeds maximum length")
	// ErrEncoding indicates a frame type or length that is not a minimal
	// uvarint, or that overflows 64 bits.
	ErrEncoding = errors.New("frame type or length is not a minimal uvarint")
)

// Type numbers a frame type within its protocol: each protocol defines its own
// numbers and the payload limits that go with them.
type Type uint64

// Append appends one frame of type typ containing payload to dst.
func Append(dst []byte, typ Type, payload []byte) []byte {
	return append(AppendHead(dst, typ, len(payload)), payload...)
}

// AppendHead appends the type and length of a frame whose payload of
// length bytes the caller writes next, so a large payload need not be copied.
func AppendHead(dst []byte, typ Type, length int) []byte {
	dst = binary.AppendUvarint(dst, uint64(typ))
	return binary.AppendUvarint(dst, uint64(length))
}

// Read reads one frame without consuming bytes after it. maxLen bounds the
// payload allocation and must not be negative. An EOF before the first byte is
// returned as io.EOF; a truncated type, length or payload returns
// io.ErrUnexpectedEOF; a type or length that is not a minimal uvarint returns
// ErrEncoding. The caller decides which types its protocol accepts.
func Read(r io.Reader, maxLen int) (Type, []byte, error) {
	return ReadLimit(r, func(Type) int { return maxLen })
}

// ReadLimit is Read with the payload limit chosen by frame type,
// which is read before the length, so one read can admit a large frame of
// one type and bound every other type tightly.
func ReadLimit(r io.Reader, maxLen func(Type) int) (Type, []byte, error) {
	typ, err := readMinimalUvarint(r)
	if err != nil {
		return 0, nil, err
	}
	length, err := readMinimalUvarint(r)
	if err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return 0, nil, err
	}
	if length > uint64(maxLen(Type(typ))) {
		return 0, nil, ErrTooLarge
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(r, payload); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return 0, nil, err
	}
	return Type(typ), payload, nil
}

// readMinimalUvarint reads one uvarint a byte at a time, so it never consumes
// past it, and rejects overlong encodings such as 80 00 for 0, which
// ReadUvarint accepts.
func readMinimalUvarint(r io.Reader) (uint64, error) {
	br := &byteReader{Reader: r}
	value, err := binary.ReadUvarint(br)
	if err != nil {
		if br.err == nil {
			// The reader never failed, so ReadUvarint rejected the encoding.
			return 0, fmt.Errorf("%w: %w", ErrEncoding, err)
		}
		return 0, err
	}
	if br.n != len(binary.AppendUvarint(nil, value)) {
		return 0, ErrEncoding
	}
	return value, nil
}

type byteReader struct {
	io.Reader
	n   int
	err error // the last error from Reader
}

func (r *byteReader) ReadByte() (byte, error) {
	var b [1]byte
	_, err := io.ReadFull(r.Reader, b[:])
	if err == nil {
		r.n++
	}
	r.err = err
	return b[0], err
}
