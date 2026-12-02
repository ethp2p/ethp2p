package wire

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
)

// ReservedProtocol is never assigned: its stream header would begin with 0x13,
// the first byte of every multistream-select header, which is how a receiver
// tells libp2p streams apart.
const ReservedProtocol Protocol = 19

// MaxHeaderLen is the longest stream header: one uvarint of at most 32 bits,
// five bytes.
const MaxHeaderLen = 5

const maxFieldLen = 5

var (
	errInvalidHeader = errors.New("invalid stream header")
)

// Protocol numbers a protocol; it is the whole stream header value.
type Protocol uint32

// Code is a stream outcome, stack or protocol. It is comparable; its
// zero value is [Unspecified].
type Code struct {
	value    uint64
	protocol bool
}

// Shared stack codes may be sent by either endpoint on any stream.
var (
	// Unspecified means no specific reason, including ordinary cancellation.
	Unspecified = Code{}
	// Refused means the receiver will not process this stream.
	Refused = Code{value: 1}
	// Timeout means a deadline expired.
	Timeout = Code{value: 2}

	// BadHeader means the stream header was invalid.
	BadHeader = Code{value: 8}
	// UnsupportedProtocol means the stream's protocol is not shared on the connection.
	UnsupportedProtocol = Code{value: 9}
	// Closing means the stack connection is closing.
	Closing = Code{value: 10}
	// ControlViolation means the control stream protocol was violated.
	ControlViolation = Code{value: 11}
	// NoSharedProtocols means no protocol is shared on the connection, or no local
	// protocol still holds it.
	NoSharedProtocols = Code{value: 12}
	// Duplicate means another connection to the same peer was kept.
	Duplicate = Code{value: 13}
)

var stackCodeNames = map[uint64]string{
	0: "Unspecified", 1: "Refused", 2: "Timeout",
	8: "BadHeader", 9: "UnsupportedProtocol", 10: "Closing",
	11: "ControlViolation", 12: "NoSharedProtocols", 13: "Duplicate",
}

// ProtocolCode returns a protocol-namespace outcome code for value. It
// carries no protocol binding; the stream it is sent on determines where it
// applies.
func ProtocolCode(value uint16) Code {
	return Code{value: uint64(value), protocol: true}
}

// Wire returns the QUIC application error code for c, value<<1 | namespace.
// It is the only encoding.
func (c Code) Wire() uint64 {
	if c.protocol {
		return c.value<<1 | 1
	}
	return c.value << 1
}

// TimeoutOr returns Timeout when err is or wraps a net.Error reporting a
// timeout, and other otherwise. context.DeadlineExceeded,
// os.ErrDeadlineExceeded and QUIC idle and stream deadline errors all are.
func TimeoutOr(err error, other Code) Code {
	if t, ok := errors.AsType[net.Error](err); ok && t.Timeout() {
		return Timeout
	}
	return other
}

// ParseCode decodes a received QUIC application error code.
// Protocol-namespace values are preserved. Unknown stack values decode as
// [Unspecified].
func ParseCode(raw uint64) Code {
	value := raw >> 1
	if raw&1 != 0 {
		return Code{value: value, protocol: true}
	}
	if _, ok := stackCodeNames[value]; !ok {
		return Unspecified
	}
	return Code{value: value}
}

// String formats the outcome for errors and logs.
func (c Code) String() string {
	if c.protocol {
		return fmt.Sprintf("protocol value %d", c.value)
	}
	// Codes are built only from the named values or by ParseCode, which maps
	// unknown stack values to Unspecified, so every stack Code has a name.
	return stackCodeNames[c.value]
}

// AppendHeader appends the stream header for protocol to dst.
func AppendHeader(dst []byte, protocol Protocol) []byte {
	return binary.AppendUvarint(dst, uint64(protocol))
}

// WriteHeader writes one stream header in a single write. The protocol
// applies to the rest of the stream; this function does not close w.
func WriteHeader(w io.Writer, protocol Protocol) error {
	// io.Writer requires a non-nil error on a short write.
	_, err := w.Write(AppendHeader(nil, protocol))
	return err
}

// ParseHeader parses the stream header at the start of b. It returns the
// header's length, or 0 and a nil error when b holds only part of a valid
// header, so a caller can peek one byte more and retry. It rejects a field that
// is not a minimal uvarint or exceeds 32 bits, and protocol 19 as soon as its one
// byte is seen. Whether the protocol is served is the caller's policy.
func ParseHeader(b []byte) (Protocol, int, error) {
	protocol, n, err := parseField(b)
	if n == 0 || err != nil {
		return 0, 0, err
	}
	if Protocol(protocol) == ReservedProtocol {
		return 0, 0, fmt.Errorf("%w: protocol %d is reserved", errInvalidHeader, ReservedProtocol)
	}
	return Protocol(protocol), n, nil
}

// parseField parses one header field: a minimal uvarint of at most 32 bits.
// It returns 0 and a nil error when b ends inside a field that is valid so far.
func parseField(b []byte) (uint32, int, error) {
	var value uint64
	for i := range min(len(b), maxFieldLen) {
		value |= uint64(b[i]&0x7f) << (7 * i)
		if b[i] < 0x80 {
			if i > 0 && b[i] == 0 {
				return 0, 0, fmt.Errorf("%w: field is not a minimal uvarint", errInvalidHeader)
			}
			if value > math.MaxUint32 {
				return 0, 0, fmt.Errorf("%w: field exceeds 32 bits", errInvalidHeader)
			}
			return uint32(value), i + 1, nil
		}
	}
	if len(b) >= maxFieldLen {
		return 0, 0, fmt.Errorf("%w: field exceeds 32 bits", errInvalidHeader)
	}
	return 0, 0, nil
}

// ReadHeader reads one stream header a byte at a time, so it never consumes
// past it. An EOF before the first byte is returned as io.EOF and a truncated
// header as io.ErrUnexpectedEOF.
func ReadHeader(r io.Reader) (Protocol, error) {
	var head [MaxHeaderLen]byte
	for i := range head {
		if _, err := io.ReadFull(r, head[i:i+1]); err != nil {
			if errors.Is(err, io.EOF) && i > 0 {
				err = io.ErrUnexpectedEOF
			}
			return 0, err
		}
		protocol, n, err := ParseHeader(head[:i+1])
		if err != nil || n != 0 {
			return protocol, err
		}
	}
	// One complete field fits in MaxHeaderLen bytes, so ParseHeader has
	// returned a header or an error before the loop ends.
	panic("unreachable")
}
