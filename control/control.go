// Package control implements the ethp2p control protocol: the HELLO frame
// exchanged on each connection's first unidirectional stream, closed with FIN
// immediately after HELLO. The frame codec is bytes-in/values-out; Control
// reads and writes it on a transport.Conn.
package control

import (
	"errors"
	"fmt"
	"io"

	"github.com/ethp2p/ethp2p/frame"
	"github.com/ethp2p/ethp2p/wire"
	"google.golang.org/protobuf/proto"
)

// ControlProtocol is the protocol of the control protocol. Every connection shares it,
// and no Hello announces it.
const ControlProtocol wire.Protocol = 0

// MaxProtocols bounds the number of protocols in one Hello.
const MaxProtocols = 1024

var errInvalidProtocols = errors.New("invalid protocol list")

// ValidateProtocols requires a strictly ascending list of at most MaxProtocols
// protocols, none of them the control protocol or the reserved protocol.
func ValidateProtocols(protocols []wire.Protocol) error {
	if len(protocols) > MaxProtocols {
		return fmt.Errorf("%w: maximum is %d", errInvalidProtocols, MaxProtocols)
	}
	for i, protocol := range protocols {
		if protocol == ControlProtocol || protocol == wire.ReservedProtocol {
			return fmt.Errorf("%w: protocol %d is never announced", errInvalidProtocols, protocol)
		}
		if i > 0 && protocol <= protocols[i-1] {
			return fmt.Errorf("%w: protocols must be strictly ascending", errInvalidProtocols)
		}
	}
	return nil
}

// maxControlFrame is MAX_CONTROL_FRAME, the payload limit of a control frame.
const maxControlFrame = 16 << 10

const helloFrame frame.Type = 0

var (
	errUnexpectedControlFrame = errors.New("control frame type not allowed here")
	errUnknownControlField    = errors.New("control message has unknown fields")
	errNotControlStream       = errors.New("first unidirectional stream is not the control stream")
)

// PeerHello is a peer's decoded HELLO.
type PeerHello struct {
	Protocols []wire.Protocol // strictly ascending; see ValidateProtocols
	Record    []byte          // empty, or an EIP-778 encoding the supervisor checks
}

// HelloBytes returns our control stream's first write: its stream header and
// HELLO frame. It fails when the HELLO exceeds MAX_CONTROL_FRAME.
func HelloBytes(protocols []wire.Protocol, record []byte) ([]byte, error) {
	msg := &Hello{Protocols: make([]uint32, len(protocols)), Record: record}
	for i, protocol := range protocols {
		msg.Protocols[i] = uint32(protocol)
	}
	raw, err := proto.Marshal(msg)
	if err != nil {
		return nil, err
	}
	if len(raw) > maxControlFrame {
		return nil, frame.ErrTooLarge
	}
	return frame.Append(wire.AppendHeader(nil, ControlProtocol), helloFrame, raw), nil
}

// ReadHello reads a control stream's header and HELLO frame from in and
// returns the decoded Hello. The stream must be the peer's first
// unidirectional stream: any other protocol is an error.
func ReadHello(in io.Reader) (PeerHello, error) {
	protocol, err := wire.ReadHeader(in)
	if err != nil {
		return PeerHello{}, err
	}
	if protocol != ControlProtocol {
		return PeerHello{}, errNotControlStream
	}
	typ, raw, err := frame.Read(in, maxControlFrame)
	if err != nil {
		return PeerHello{}, err
	}
	if typ != helloFrame {
		return PeerHello{}, errUnexpectedControlFrame
	}
	msg := new(Hello)
	if err := proto.Unmarshal(raw, msg); err != nil {
		return PeerHello{}, err
	}
	if len(msg.ProtoReflect().GetUnknown()) != 0 {
		return PeerHello{}, errUnknownControlField
	}
	h := PeerHello{Protocols: make([]wire.Protocol, len(msg.Protocols)), Record: msg.Record}
	for i, protocol := range msg.Protocols {
		h.Protocols[i] = wire.Protocol(protocol)
	}
	if err := ValidateProtocols(h.Protocols); err != nil {
		return PeerHello{}, err
	}
	return h, nil
}
