package control

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
)

var (
	// errFrameTooLarge indicates that the frame payload exceeds the caller's limit.
	errFrameTooLarge = errors.New("frame exceeds maximum length")
	// errFrameEncoding indicates a frame type or length that is not a minimal
	// uvarint, or that overflows 64 bits.
	errFrameEncoding = errors.New("frame type or length is not a minimal uvarint")
)

// frameType numbers a frame type within the control protocol.
type frameType uint64

// appendFrame appends one frame of type typ containing payload to dst.
func appendFrame(dst []byte, typ frameType, payload []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(typ))
	dst = binary.AppendUvarint(dst, uint64(len(payload)))
	return append(dst, payload...)
}

// readFrame reads one frame without consuming bytes after it. maxLen bounds the
// payload allocation and must not be negative. An EOF before the first byte is
// returned as io.EOF; a truncated type, length or payload returns
// io.ErrUnexpectedEOF; a type or length that is not a minimal uvarint returns
// errFrameEncoding. The caller decides which types it accepts.
func readFrame(r io.Reader, maxLen int) (frameType, []byte, error) {
	typ, err := readMinimalUvarint(r)
	if err != nil {
		return 0, nil, err
	}
	length, err := readMinimalUvarint(r)
	if err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return 0, nil, err
	}
	if length > uint64(maxLen) {
		return 0, nil, errFrameTooLarge
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(r, payload); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return 0, nil, err
	}
	return frameType(typ), payload, nil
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
			return 0, fmt.Errorf("%w: %w", errFrameEncoding, err)
		}
		return 0, err
	}
	if br.n != len(binary.AppendUvarint(nil, value)) {
		return 0, errFrameEncoding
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
