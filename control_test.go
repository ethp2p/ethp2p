package ethp2p

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p/control"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/transport/transporttest"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
	"google.golang.org/protobuf/proto"
)

// helloFrame and maxControlFrame are mirrored from package control so the raw
// peer below can speak the protocol by hand.
const helloFrame uint64 = 0

const maxControlFrame = 16 << 10

// rawControlPeer speaks the control protocol by hand through quic-go against a
// stack serving protocol 1. The stack's endpoint keeps the QUIC connection's
// libp2p listener open to verify asymmetric fate-sharing.
type rawControlPeer struct {
	stack        *Stack
	prot         *Registration
	raw          *quic.Conn
	out          *quic.SendStream // our control stream, header written; nil without one
	stackControl *quic.ReceiveStream
	peer         *Peer // set once the stack admitted the connection
}

func newRawControlPeer(t *testing.T) rawControlPeer {
	return startRawControlPeer(t, true, &quic.Config{}, true)
}

// startRawControlPeer dials a fresh stack with protocol 1 and no extra protocols.
// It reads the stack's HELLO and opens our control stream as requested.
func startRawControlPeer(t *testing.T, openControl bool, config *quic.Config, readHello bool) rawControlPeer {
	t.Helper()
	return startRawControlPeerWith(t, openControl, config, readHello, 0)
}

// startRawControlPeerWith dials a fresh stack. It reads the stack's header,
// HELLO, and FIN when readHello is set, and opens our control stream with its
// header when openControl is set; it sends no HELLO. Extra protocols use codes
// above the reserved protocol 19, so a large HELLO can exceed quic-go's write
// buffer without changing the advertised receive window or making the HELLO
// invalid.
func startRawControlPeerWith(t *testing.T, openControl bool, config *quic.Config, readHello bool, extraProtocols int) rawControlPeer {
	t.Helper()
	ctx := transporttest.Context(t)
	epCfg := transport.Interop()
	if pendingHeaderTimeout != 0 {
		epCfg = epCfg.WithClassifyTimeout(pendingHeaderTimeout)
	}
	server := transporttest.NewEndpointWithConfig(t, epCfg)
	keepLibp2p(t, server)
	s := newTestStack(t, server)
	prot := registerTestProtocol(t, s, 1)
	for i := range extraProtocols {
		registerTestProtocol(t, s, wire.Protocol(20+i))
	}
	startTestStack(t, s)
	raw, err := transporttest.DialRaw(t, ctx, server.Endpoint.Addr(), server.Endpoint.PeerID(), config)
	if err != nil {
		t.Fatal(err)
	}
	in, err := raw.AcceptUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if in.StreamID() != 3 {
		t.Fatalf("control stream ID = %d, want first server uni stream 3", in.StreamID())
	}
	if readHello {
		if protocol, err := wire.ReadHeader(in); err != nil || protocol != control.ControlProtocol {
			t.Fatalf("stack control protocol = %d, %v", protocol, err)
		}
		if message, err := readTestFrame(in, helloFrame, new(control.Hello)); err != nil {
			t.Fatalf("stack HELLO = %v, %v", message, err)
		}
		var extra [1]byte
		if n, err := in.Read(extra[:]); n != 0 || !errors.Is(err, io.EOF) {
			t.Fatalf("after stack HELLO = (%d, %v), want (0, io.EOF)", n, err)
		}
	}
	var out *quic.SendStream
	if openControl {
		out, err = raw.OpenUniStream()
		if err != nil {
			t.Fatal(err)
		}
		if err := wire.WriteHeader(out, control.ControlProtocol); err != nil {
			t.Fatal(err)
		}
	}
	return rawControlPeer{stack: s, prot: prot, raw: raw, out: out, stackControl: in}
}

// newHelloedRawControlPeer sends a valid HELLO + FIN for protocol 1 and returns
// once the stack admitted the connection.
func newHelloedRawControlPeer(t *testing.T) rawControlPeer {
	t.Helper()
	p := newRawControlPeer(t)
	p.write(t, helloFrame, helloMsg(1))
	if err := p.out.Close(); err != nil {
		t.Fatal(err)
	}
	p.peer = awaitPeer(t, p.prot)
	return p
}

// appendFrame and readFrame speak control frames independently of package
// control, so the raw peer checks the stack's encoding: a uvarint type, a
// uvarint payload length, then the payload.
func appendFrame(dst []byte, typ uint64, payload []byte) []byte {
	dst = binary.AppendUvarint(dst, typ)
	dst = binary.AppendUvarint(dst, uint64(len(payload)))
	return append(dst, payload...)
}

// readFrame reads one frame without consuming bytes after it: io.EOF before
// the first byte, io.ErrUnexpectedEOF inside a frame, an error above maxLen.
func readFrame(r io.Reader, maxLen int) (uint64, []byte, error) {
	typ, err := binary.ReadUvarint(oneByteReader{r})
	if err != nil {
		return 0, nil, err
	}
	length, err := binary.ReadUvarint(oneByteReader{r})
	if err != nil {
		return 0, nil, unexpectedEOF(err)
	}
	if length > uint64(maxLen) {
		return 0, nil, fmt.Errorf("frame of %d bytes exceeds %d", length, maxLen)
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(r, payload); err != nil {
		return 0, nil, unexpectedEOF(err)
	}
	return typ, payload, nil
}

func unexpectedEOF(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

// oneByteReader lets ReadUvarint read a stream without buffering past it.
type oneByteReader struct{ io.Reader }

func (r oneByteReader) ReadByte() (byte, error) {
	var b [1]byte
	_, err := io.ReadFull(r.Reader, b[:])
	return b[0], err
}

func (p rawControlPeer) write(t *testing.T, typ uint64, message proto.Message) {
	t.Helper()
	if _, err := p.out.Write(controlWire(t, typ, message)); err != nil {
		t.Fatal(err)
	}
}

func (p rawControlPeer) writeViolation(t *testing.T, raw []byte) {
	t.Helper()
	// The stack can reject the frame's length prefix before Write has
	// buffered its body, closing the stream or connection with ControlViolation.
	_, err := p.out.Write(raw)
	if err != nil {
		assertRemoteWireOrConnClose(t, err, wire.ControlViolation, "invalid frame write")
	}
}

func (p rawControlPeer) assertNoEvent(t *testing.T) {
	t.Helper()
	assertNoPeer(t, p.prot)
}

func (p rawControlPeer) awaitDown(t *testing.T, code wire.Code) {
	t.Helper()
	awaitPeerDown(t, p.peer, code)
}

func helloMsg(protocols ...uint32) *control.Hello {
	return &control.Hello{Protocols: protocols}
}

func controlWire(t *testing.T, typ uint64, message proto.Message) []byte {
	t.Helper()
	raw, err := proto.Marshal(message)
	if err != nil {
		t.Fatal(err)
	}
	return appendFrame(nil, typ, raw)
}

func assertRawConnClosed(t *testing.T, raw *quic.Conn, want wire.Code) {
	t.Helper()
	assertRawConnClosedWithin(t, raw, want, 2*time.Second)
}

func assertRawConnClosedWithin(t *testing.T, raw *quic.Conn, want wire.Code, d time.Duration) {
	t.Helper()
	select {
	case <-raw.Context().Done():
	case <-time.After(d):
		t.Fatalf("raw connection did not close within %s (want remote wire %d)", d, want.Wire())
	}
	cause := context.Cause(raw.Context())
	app, ok := errors.AsType[*quic.ApplicationError](cause)
	if !ok || !app.Remote || uint64(app.ErrorCode) != want.Wire() {
		t.Fatalf("raw connection close cause = %v, want remote ApplicationError wire %d (%s)", cause, want.Wire(), want)
	}
}

func assertRemoteWireOrConnClose(t *testing.T, err error, want wire.Code, label string) {
	t.Helper()
	if reset, ok := errors.AsType[*quic.StreamError](err); ok {
		if !reset.Remote || uint64(reset.ErrorCode) != want.Wire() {
			t.Fatalf("%s = %v, want remote wire %d", label, err, want.Wire())
		}
		return
	}
	if app, ok := errors.AsType[*quic.ApplicationError](err); ok {
		if !app.Remote || uint64(app.ErrorCode) != want.Wire() {
			t.Fatalf("%s = %v, want remote wire %d", label, err, want.Wire())
		}
		return
	}
	t.Fatalf("%s = %v, want remote wire %d", label, err, want.Wire())
}

func assertRawReadCancel(t *testing.T, out *quic.SendStream, code wire.Code) {
	t.Helper()
	assertRawReadCancelWithin(t, out, code, time.Second)
}

func assertRawReadCancelWithin(t *testing.T, out *quic.SendStream, code wire.Code, d time.Duration) {
	t.Helper()
	_ = out.SetWriteDeadline(time.Now().Add(d))
	_, err := out.Write(bytes.Repeat([]byte{0x42}, 1<<20))
	assertRemoteWireOrConnClose(t, err, code, "control read cancellation")
}

func shortenHelloTimeout(t *testing.T, timeout time.Duration) {
	t.Helper()
	pendingHelloTimeout = timeout
}

func TestControlViolations(t *testing.T) {
	tooMany := make([]uint32, control.MaxProtocols+1)
	for i := range tooMany {
		tooMany[i] = uint32(i + 20)
	}
	tests := []struct {
		name      string
		helloed   bool
		closesOut bool
		wire      []byte
		send      func(*testing.T, rawControlPeer)
	}{
		{name: "descending", wire: controlWire(t, helloFrame, helloMsg(2, 1))},
		{name: "control protocol", wire: controlWire(t, helloFrame, helloMsg(0))},
		{name: "reserved protocol", wire: controlWire(t, helloFrame, helloMsg(19))},
		{name: "too many", wire: controlWire(t, helloFrame, helloMsg(tooMany...))},
		{name: "oversize", wire: appendFrame(nil, helloFrame, bytes.Repeat([]byte{0}, maxControlFrame+1))},
		{name: "malformed protobuf", wire: appendFrame(nil, helloFrame, []byte{0xff})},
		{name: "unknown field", wire: appendFrame(nil, helloFrame, []byte{0x1a, 0})},
		{name: "non-hello frame first", wire: appendFrame(nil, 1, nil)},
		{name: "unknown type before HELLO", wire: appendFrame(nil, 2, nil)},
		{name: "non-minimal type", wire: []byte{0x80, 0x00, 0x00}},
		{name: "trailing byte after HELLO", wire: append(controlWire(t, helloFrame, helloMsg(1)), 0x99)},
		{
			name:      "trailing bytes after HELLO with FIN",
			closesOut: true,
			send: func(t *testing.T, p rawControlPeer) {
				p.writeViolation(t, append(controlWire(t, helloFrame, helloMsg(1)), 0x01, 0x02))
				_ = p.out.Close()
			},
		},
		{
			name:      "second HELLO before FIN",
			closesOut: true,
			send: func(t *testing.T, p rawControlPeer) {
				p.write(t, helloFrame, helloMsg(1))
				p.writeViolation(t, controlWire(t, helloFrame, helloMsg(1)))
				_ = p.out.Close()
			},
		},
		{
			name:    "second control",
			helloed: true,
			send: func(t *testing.T, p rawControlPeer) {
				other, err := p.raw.OpenUniStream()
				if err != nil {
					t.Fatal(err)
				}
				if err := wire.WriteHeader(other, control.ControlProtocol); err != nil {
					t.Fatal(err)
				}
				assertRawReadCancel(t, other, wire.ControlViolation)
			},
		},
		{
			name:    "bidirectional control",
			helloed: true,
			send: func(t *testing.T, p rawControlPeer) {
				stream, err := p.raw.OpenStreamSync(transporttest.Context(t))
				if err != nil {
					t.Fatal(err)
				}
				if err := wire.WriteHeader(stream, control.ControlProtocol); err != nil {
					t.Fatal(err)
				}
				_ = stream.SetReadDeadline(time.Now().Add(time.Second))
				_, err = stream.Read(make([]byte, 1))
				assertRemoteWireOrConnClose(t, err, wire.ControlViolation, "bidi reset")
				_ = stream.SetWriteDeadline(time.Now().Add(time.Second))
				_, err = stream.Write(make([]byte, 1<<20))
				assertRemoteWireOrConnClose(t, err, wire.ControlViolation, "bidi read cancellation")
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var p rawControlPeer
			if test.helloed {
				p = newHelloedRawControlPeer(t)
			} else {
				p = newRawControlPeer(t)
			}
			if test.send != nil {
				test.send(t, p)
			} else {
				p.writeViolation(t, test.wire)
			}
			assertRawConnClosed(t, p.raw, wire.ControlViolation)
			if !test.helloed && !test.closesOut {
				assertRawReadCancel(t, p.out, wire.ControlViolation)
			}
			if test.helloed {
				p.awaitDown(t, wire.ControlViolation)
			} else {
				p.assertNoEvent(t)
			}
		})
	}
}

func TestControlTimeoutAndPeerClosure(t *testing.T) {
	for _, tc := range []struct {
		name        string
		openControl bool
		sendHello   bool
	}{
		{name: "no stream", openControl: false},
		{name: "empty stream", openControl: true},
		{name: "missing FIN", openControl: true, sendHello: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shortenHelloTimeout(t, 100*time.Millisecond)
			p := startRawControlPeer(t, tc.openControl, &quic.Config{}, true)
			if tc.sendHello {
				p.write(t, helloFrame, helloMsg(1))
			}
			assertRawConnClosedWithin(t, p.raw, wire.ControlViolation, 2*time.Second)
			if p.out != nil {
				assertRawReadCancel(t, p.out, wire.ControlViolation)
			}
			p.assertNoEvent(t)
		})
	}
	for _, tc := range []struct {
		name      string
		resetCode quic.StreamErrorCode
		want      wire.Code
	}{
		{name: "stack reset before HELLO", resetCode: quic.StreamErrorCode(wire.Duplicate.Wire()), want: wire.Duplicate},
		{name: "protocol reset before HELLO", resetCode: 23, want: wire.ControlViolation},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newRawControlPeer(t)
			p.out.CancelWrite(tc.resetCode)
			assertRawConnClosed(t, p.raw, tc.want)
			p.assertNoEvent(t)
		})
	}
	for _, tc := range []struct {
		name string
		code wire.Code
	}{
		{name: "peer close with Refused", code: wire.Refused},
		{name: "peer close with Unspecified", code: wire.Unspecified},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newHelloedRawControlPeer(t)
			_ = p.raw.CloseWithError(quic.ApplicationErrorCode(tc.code.Wire()), tc.code.String())
			p.awaitDown(t, tc.code)
		})
	}
}

func TestControlHelloTimeoutWhileOutboundWriteBlocked(t *testing.T) {
	shortenHelloTimeout(t, 100*time.Millisecond)
	// The peer reads nothing and sends no HELLO. The small outbound HELLO
	// can be buffered, so the handshake must still close the connection within
	// HELLO_TIMEOUT.
	p := startRawControlPeer(t, true, &quic.Config{InitialStreamReceiveWindow: 1, MaxStreamReceiveWindow: 1}, false)
	assertRawConnClosedWithin(t, p.raw, wire.ControlViolation, 2*time.Second)
	p.assertNoEvent(t)
}

func TestControlHelloWriteFailureClosesConnection(t *testing.T) {
	// A HELLO spanning several packets cannot fit in quic-go's write buffer
	// while the peer's one-byte window stays exhausted. STOP_SENDING must
	// therefore fail the pending write and close the connection before its deadline.
	p := startRawControlPeerWith(t, true, &quic.Config{InitialStreamReceiveWindow: 1, MaxStreamReceiveWindow: 1}, false, 1023)
	CancelRead(p.stackControl, wire.Refused)
	assertRawConnClosed(t, p.raw, wire.Unspecified)
	p.assertNoEvent(t)
}

func TestControlHelloWriteTimeout(t *testing.T) {
	shortenHelloTimeout(t, 100*time.Millisecond)
	p := startRawControlPeerWith(t, true, &quic.Config{InitialStreamReceiveWindow: 1, MaxStreamReceiveWindow: 1}, false, 1023)
	// Reading only after release keeps the peer's one-byte window exhausted
	// for the whole write and prevents a read from completing the HELLO.
	assertRawConnClosedWithin(t, p.raw, wire.Timeout, 2*time.Second)
	_ = p.stackControl.SetReadDeadline(time.Now().Add(time.Second))
	_, err := io.ReadAll(p.stackControl)
	assertRemoteWireOrConnClose(t, err, wire.Timeout, "HELLO write reset")
	p.assertNoEvent(t)
}

func TestControlEarlyStreamWaitsForHello(t *testing.T) {
	p := newRawControlPeer(t)
	ctx := transporttest.Context(t)
	bi, err := p.raw.OpenStreamSync(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := wire.WriteHeader(bi, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := bi.Write([]byte("early bidi")); err != nil {
		t.Fatal(err)
	}
	_ = bi.Close()
	out, err := p.raw.OpenUniStream()
	if err != nil {
		t.Fatal(err)
	}
	if err := wire.WriteHeader(out, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := out.Write([]byte("before HELLO")); err != nil {
		t.Fatal(err)
	}
	_ = out.Close()
	// The connection is not admitted before HELLO + FIN arrives.
	time.Sleep(30 * time.Millisecond)
	assertNoPeer(t, p.prot)

	p.write(t, helloFrame, helloMsg(1))
	if err := p.out.Close(); err != nil {
		t.Fatal(err)
	}
	peer := awaitPeer(t, p.prot)

	uniPayload, err := io.ReadAll(awaitUniStream(t, peer))
	if err != nil {
		t.Fatal(err)
	}
	biPayload, err := io.ReadAll(awaitBidiStream(t, peer))
	if err != nil {
		t.Fatal(err)
	}
	if string(uniPayload) != "before HELLO" || string(biPayload) != "early bidi" {
		t.Fatalf("early streams = uni %q, bi %q", uniPayload, biPayload)
	}
}

// Disconnect closes the underlying QUIC connection with wire.Closing.
func TestDisconnectClosesConnection(t *testing.T) {
	p := newHelloedRawControlPeer(t)
	disconnectTest(t, p.stack, p.peer.ID())
	assertRawConnClosed(t, p.raw, wire.Closing)
	p.awaitDown(t, wire.Closing)
}

func readTestFrame[M proto.Message](in *quic.ReceiveStream, want uint64, message M) (M, error) {
	typ, raw, err := readFrame(in, maxControlFrame)
	if err != nil {
		return message, err
	}
	if typ != want {
		return message, errors.New("unexpected control frame type")
	}
	return message, proto.Unmarshal(raw, message)
}
