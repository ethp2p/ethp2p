package ethp2p

import (
	"cmp"
	"context"
	"errors"
	"io"
	"math"
	"time"

	"github.com/ethp2p/ethp2p/enr"
	"github.com/ethp2p/ethp2p/frame"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	controlProtocol wire.Protocol = 0
	helloFrameType  frame.Type    = 1
	maxHelloFrame                 = 16 << 10
	maxProtocols                  = 1024
)

var errControlViolation = errors.New("ethp2p: HELLO control violation")

// exchangeHello concurrently sends and receives the HELLO + FIN exchange on
// each peer's first unidirectional stream (protocol 0).
func exchangeHello(
	ctx context.Context,
	conn *transport.Conn,
	localProtos []wire.Protocol,
	localRec *enr.Record,
	timeout time.Duration,
) ([]wire.Protocol, *enr.Record, wire.Code, error) {
	payload, err := encodeHello(localProtos, localRec)
	if err != nil {
		return nil, nil, wire.Closing, err
	}
	timeoutCtx, cancelTimeout := context.WithTimeout(ctx, timeout)
	defer cancelTimeout()
	helloCtx, cancel := context.WithCancelCause(timeoutCtx)
	defer cancel(nil)

	sendDone := make(chan error, 1)
	go func() {
		serr := sendHello(helloCtx, conn, payload)
		if serr != nil {
			cancel(serr)
		}
		sendDone <- serr
	}()

	remoteProtos, remoteRec, recvErr := recvHello(helloCtx, conn)
	if recvErr != nil {
		cancel(recvErr)
	}
	sendErr := <-sendDone

	if recvErr == nil && sendErr == nil {
		shared := intersectProtocols(localProtos, remoteProtos)
		if len(shared) == 0 {
			return nil, nil, wire.NoSharedProtocols, &transport.ConnClosedError{Code: wire.NoSharedProtocols}
		}
		return shared, remoteRec, wire.Unspecified, nil
	}
	if errors.Is(recvErr, errControlViolation) {
		return nil, nil, wire.ControlViolation, &transport.ConnClosedError{Code: wire.ControlViolation}
	}
	if conn.Context().Err() != nil {
		return nil, nil, wire.Unspecified, context.Cause(conn.Context())
	}
	for _, e := range []error{recvErr, sendErr} {
		if e == nil {
			continue
		}
		if _, ok := errors.AsType[*transport.ConnClosedError](e); ok {
			return nil, nil, wire.Unspecified, e
		}
		if transport.ConnectionClosed(e) {
			return nil, nil, wire.Unspecified, transport.ConnError(e)
		}
	}
	if ctx.Err() != nil {
		return nil, nil, wire.TimeoutOr(ctx.Err(), wire.Closing), ctx.Err()
	}
	if timeoutCtx.Err() != nil {
		return nil, nil, wire.Timeout, &transport.ConnClosedError{Code: wire.Timeout}
	}
	code := wire.TimeoutOr(cmp.Or(recvErr, sendErr), wire.ControlViolation)
	return nil, nil, code, &transport.ConnClosedError{Code: code}
}

func sendHello(ctx context.Context, conn *transport.Conn, payload []byte) error {
	ws, err := conn.OpenUniStream(ctx)
	if err != nil {
		return err
	}
	if err := withDeadlineCancel(ctx, ws.SetWriteDeadline, func() error {
		_, werr := ws.Write(payload)
		return werr
	}); err != nil {
		ws.CancelWrite(quicCode(wire.TimeoutOr(err, wire.Closing)))
		return err
	}
	return ws.Close()
}

func recvHello(ctx context.Context, conn *transport.Conn) (protos []wire.Protocol, rec *enr.Record, err error) {
	rs, err := conn.AcceptUniStream(ctx)
	if err != nil {
		return nil, nil, err
	}
	err = withDeadlineCancel(ctx, rs.SetReadDeadline, func() error {
		proto, rerr := wire.ReadHeader(rs)
		if rerr != nil {
			return rerr
		}
		if proto != controlProtocol {
			return errControlViolation
		}
		typ, raw, rerr := frame.Read(rs, maxHelloFrame)
		if rerr != nil {
			return rerr
		}
		if typ != helloFrameType {
			return errControlViolation
		}
		var rawRec []byte
		if protos, rawRec, rerr = decodeHello(raw); rerr != nil {
			return errControlViolation
		}
		if len(rawRec) > 0 {
			if rec, rerr = enr.Decode(rawRec); rerr != nil || rec.PeerID() != conn.RemotePeer() {
				return errControlViolation
			}
		}
		var trailing [1]byte
		for {
			n, rerr := rs.Read(trailing[:])
			if n > 0 {
				return errControlViolation
			}
			if errors.Is(rerr, io.EOF) {
				return nil
			}
			if rerr != nil {
				return rerr
			}
		}
	})
	return protos, rec, err
}

func encodeHello(protocols []wire.Protocol, rec *enr.Record) ([]byte, error) {
	var msg []byte
	if len(protocols) > 0 {
		var packed []byte
		for _, p := range protocols {
			packed = protowire.AppendVarint(packed, uint64(p))
		}
		msg = protowire.AppendBytes(protowire.AppendTag(msg, 1, protowire.BytesType), packed)
	}
	if rec != nil {
		msg = protowire.AppendBytes(protowire.AppendTag(msg, 2, protowire.BytesType), rec.Encode())
	}
	if len(msg) > maxHelloFrame {
		return nil, frame.ErrTooLarge
	}
	return frame.Append(wire.AppendHeader(nil, controlProtocol), helloFrameType, msg), nil
}

func decodeHello(b []byte) (protocols []wire.Protocol, record []byte, err error) {
	addProto := func(v uint64) error {
		p := wire.Protocol(v)
		if v > math.MaxUint32 || p == controlProtocol || p == wire.ReservedProtocol || len(protocols) >= maxProtocols {
			return errControlViolation
		}
		if len(protocols) > 0 && p <= protocols[len(protocols)-1] {
			return errControlViolation
		}
		protocols = append(protocols, p)
		return nil
	}
	for len(b) > 0 {
		num, wtype, n := protowire.ConsumeTag(b)
		if n < 0 {
			return nil, nil, protowire.ParseError(n)
		}
		b = b[n:]
		var m int
		switch {
		case num == 1 && wtype == protowire.BytesType:
			var packed []byte
			packed, m = protowire.ConsumeBytes(b)
			for m >= 0 && len(packed) > 0 {
				v, k := protowire.ConsumeVarint(packed)
				if k < 0 {
					return nil, nil, protowire.ParseError(k)
				}
				if err := addProto(v); err != nil {
					return nil, nil, err
				}
				packed = packed[k:]
			}
		case num == 1 && wtype == protowire.VarintType:
			var v uint64
			v, m = protowire.ConsumeVarint(b)
			if m >= 0 {
				if err := addProto(v); err != nil {
					return nil, nil, err
				}
			}
		case num == 2 && wtype == protowire.BytesType:
			record, m = protowire.ConsumeBytes(b)
			if m >= 0 && len(record) > enr.MaxRecordSize {
				return nil, nil, errControlViolation
			}
		default:
			m = protowire.ConsumeFieldValue(num, wtype, b)
		}
		if m < 0 {
			return nil, nil, protowire.ParseError(m)
		}
		b = b[m:]
	}
	return protocols, record, nil
}

func intersectProtocols(a, b []wire.Protocol) []wire.Protocol {
	var shared []wire.Protocol
	for i, j := 0, 0; i < len(a) && j < len(b); {
		if a[i] < b[j] {
			i++
		} else if a[i] > b[j] {
			j++
		} else {
			shared = append(shared, a[i])
			i++
			j++
		}
	}
	return shared
}
