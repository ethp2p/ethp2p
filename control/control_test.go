package control

import (
	"bytes"
	"context"
	"errors"
	"math"
	"net"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p/frame"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
	"google.golang.org/protobuf/proto"
)

func TestValidateProtocols(t *testing.T) {
	if err := ValidateProtocols([]wire.Protocol{1, 2, 18, 20, math.MaxUint32}); err != nil {
		t.Fatal(err)
	}
	if err := ValidateProtocols(nil); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name    string
		entries []wire.Protocol
	}{
		{name: "non-ascending", entries: []wire.Protocol{2, 1}},
		{name: "duplicate", entries: []wire.Protocol{3, 3}},
		{name: "control protocol", entries: []wire.Protocol{ControlProtocol}},
		{name: "reserved protocol", entries: []wire.Protocol{1, wire.ReservedProtocol}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := ValidateProtocols(test.entries); !errors.Is(err, errInvalidProtocols) {
				t.Fatalf("ValidateProtocols error = %v, want %v", err, errInvalidProtocols)
			}
		})
	}
	protocols := make([]wire.Protocol, MaxProtocols)
	for i := range protocols {
		protocols[i] = wire.Protocol(i + 1000)
	}
	if err := ValidateProtocols(protocols); err != nil {
		t.Fatalf("ValidateProtocols(%d protocols): %v", MaxProtocols, err)
	}
	if err := ValidateProtocols(append(protocols, 2024)); !errors.Is(err, errInvalidProtocols) {
		t.Fatalf("ValidateProtocols too many = %v", err)
	}
}

func TestHelloRoundTrip(t *testing.T) {
	raw, err := HelloBytes([]wire.Protocol{1, 7, 20}, []byte{0xaa, 0xbb})
	if err != nil {
		t.Fatal(err)
	}
	h, err := ReadHello(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if len(h.Protocols) != 3 || h.Protocols[0] != 1 || h.Protocols[1] != 7 || h.Protocols[2] != 20 {
		t.Fatalf("protocols = %v", h.Protocols)
	}
	if !bytes.Equal(h.Record, []byte{0xaa, 0xbb}) {
		t.Fatalf("record = %x", h.Record)
	}
}

func TestReadHelloRejectsNonControlStream(t *testing.T) {
	msg, err := proto.Marshal(&Hello{Protocols: []uint32{1}})
	if err != nil {
		t.Fatal(err)
	}
	raw := frame.Append(wire.AppendHeader(nil, 9), helloFrame, msg)
	if _, err := ReadHello(bytes.NewReader(raw)); !errors.Is(err, errNotControlStream) {
		t.Fatalf("ReadHello error = %v, want %v", err, errNotControlStream)
	}
}

func newTestPair(t *testing.T) (client, server *transport.Conn) {
	t.Helper()
	newEP := func() (*transport.Endpoint, *transport.Ethp2pTransport) {
		key, err := identity.GenPrivKey()
		if err != nil {
			t.Fatal(err)
		}
		pc, err := net.ListenPacket("udp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = pc.Close() })
		ep, err := transport.NewEndpoint(key, pc, transport.Interop())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ep.Close() })
		eth := ep.Ethp2p()
		if err := ep.Start(); err != nil {
			t.Fatal(err)
		}
		return ep, eth
	}

	_, clientEth := newEP()
	serverEP, serverEth := newEP()

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	type acceptRes struct {
		conn *transport.Conn
		err  error
	}
	accepted := make(chan acceptRes, 1)
	go func() {
		c, err := serverEth.Accept(ctx)
		accepted <- acceptRes{c, err}
	}()

	cConn, err := clientEth.Dial(ctx, serverEP.Addr(), serverEP.PeerID())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cConn.Close)
	res := <-accepted
	if res.err != nil {
		t.Fatal(res.err)
	}
	t.Cleanup(res.conn.Close)
	return cConn, res.conn
}

func assertConnClosed(t *testing.T, err error, wantCode wire.Code, wantRemote bool) {
	t.Helper()
	closed, ok := errors.AsType[*transport.ConnClosedError](err)
	if !ok {
		t.Fatalf("error = %T (%v), want *transport.ConnClosedError", err, err)
	}
	if closed.Code != wantCode || closed.Remote != wantRemote {
		t.Fatalf("ConnClosedError = %+v, want {Code:%v Remote:%v}", *closed, wantCode, wantRemote)
	}
}

func TestHandshakeSuccess(t *testing.T) {
	clientConn, serverConn := newTestPair(t)
	clientCtl, err := New([]wire.Protocol{1, 7}, []byte{0x01, 0x02}, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	serverCtl, err := New([]wire.Protocol{2, 20}, []byte{0x03}, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	type res struct {
		hello PeerHello
		err   error
	}
	serverRes := make(chan res, 1)
	go func() {
		h, err := serverCtl.Handshake(t.Context(), serverConn)
		serverRes <- res{h, err}
	}()

	peerServerHello, err := clientCtl.Handshake(t.Context(), clientConn)
	if err != nil {
		t.Fatalf("client Handshake: %v", err)
	}
	sr := <-serverRes
	if sr.err != nil {
		t.Fatalf("server Handshake: %v", sr.err)
	}
	if len(peerServerHello.Protocols) != 2 || peerServerHello.Protocols[0] != 2 || peerServerHello.Protocols[1] != 20 {
		t.Fatalf("client got protocols = %v", peerServerHello.Protocols)
	}
	if !bytes.Equal(peerServerHello.Record, []byte{0x03}) {
		t.Fatalf("client got record = %x", peerServerHello.Record)
	}
	if len(sr.hello.Protocols) != 2 || sr.hello.Protocols[0] != 1 || sr.hello.Protocols[1] != 7 {
		t.Fatalf("server got protocols = %v", sr.hello.Protocols)
	}
	if !bytes.Equal(sr.hello.Record, []byte{0x01, 0x02}) {
		t.Fatalf("server got record = %x", sr.hello.Record)
	}
}

func TestHandshakeRejections(t *testing.T) {
	helloPayload, err := HelloBytes([]wire.Protocol{2}, nil)
	if err != nil {
		t.Fatal(err)
	}
	holdOpen := make(chan struct{})
	t.Cleanup(func() { close(holdOpen) })

	for _, tc := range []struct {
		name       string
		timeout    time.Duration
		send       func(*quic.SendStream)
		wantCode   wire.Code
		wantRemote bool
	}{
		{
			name:    "trailing bytes",
			timeout: 2 * time.Second,
			send: func(out *quic.SendStream) {
				_, _ = out.Write(append(helloPayload, 0x99))
				_ = out.Close()
			},
			wantCode: wire.ControlViolation,
		},
		{
			name:    "missing FIN timeout",
			timeout: 150 * time.Millisecond,
			send: func(out *quic.SendStream) {
				_, _ = out.Write(helloPayload)
				<-holdOpen
			},
			wantCode: wire.ControlViolation,
		},
		{
			name:       "even stack reset code",
			timeout:    2 * time.Second,
			send:       func(out *quic.SendStream) { out.CancelWrite(quic.StreamErrorCode(wire.Closing.Wire())) },
			wantCode:   wire.Closing,
			wantRemote: true,
		},
		{
			name:     "odd protocol reset code",
			timeout:  2 * time.Second,
			send:     func(out *quic.SendStream) { out.CancelWrite(1) },
			wantCode: wire.ControlViolation,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clientConn, serverConn := newTestPair(t)
			clientCtl, err := New([]wire.Protocol{1}, nil, tc.timeout)
			if err != nil {
				t.Fatal(err)
			}
			go func() {
				out, err := serverConn.OpenUniStream(t.Context())
				if err != nil {
					return
				}
				tc.send(out)
			}()
			_, err = clientCtl.Handshake(t.Context(), clientConn)
			assertConnClosed(t, err, tc.wantCode, tc.wantRemote)
		})
	}
}

func TestHandshakeCallerCancel(t *testing.T) {
	clientConn, serverConn := newTestPair(t)
	clientCtl, err := New([]wire.Protocol{1}, nil, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	go func() {
		in, err := serverConn.AcceptUniStream(t.Context())
		if err != nil {
			return
		}
		_, _ = ReadHello(in)
		cancel()
	}()

	_, err = clientCtl.Handshake(ctx, clientConn)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Handshake error = %v, want context.Canceled", err)
	}
}
