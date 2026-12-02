package ethp2p

import (
	"context"
	"errors"

	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

const datagramRingSize = 128

// readDatagrams demultiplexes incoming RFC 9221 QUIC datagrams by their leading
// protocol uvarint into the matching peer's bounded ring without ever blocking.
func (pc *peerConn) readDatagrams() {
	for {
		raw, err := pc.conn.ReceiveDatagram(pc.ctx)
		if err != nil {
			return
		}
		proto, n, err := wire.ParseHeader(raw)
		if err != nil || n == 0 || proto == controlProtocol {
			continue
		}
		peer, ok := pc.routes[proto]
		if !ok {
			continue
		}
		peer.dgrams.push(raw[n:])
	}
}

// MaxDatagramSize returns the maximum payload size accepted by [Peer.SendDatagram],
// or 0 if datagrams were not negotiated on the underlying connection.
func (p *Peer) MaxDatagramSize() int {
	maxFrame := p.pc.conn.MaxDatagramSize()
	if maxFrame <= len(p.header) {
		return 0
	}
	return maxFrame - len(p.header)
}

// SendDatagram sends payload as a protocol-prefixed RFC 9221 QUIC datagram.
func (p *Peer) SendDatagram(payload []byte) error {
	if p.ctx.Err() != nil {
		return p.closedErr()
	}
	maxSize := p.MaxDatagramSize()
	if maxSize == 0 {
		return ErrDatagramsDisabled
	}
	if len(payload) > maxSize {
		return ErrDatagramTooLarge
	}
	buf := make([]byte, len(p.header)+len(payload))
	copy(buf, p.header)
	copy(buf[len(p.header):], payload)
	if err := p.pc.conn.SendDatagram(buf); err != nil {
		if _, ok := errors.AsType[*quic.DatagramTooLargeError](err); ok {
			return ErrDatagramTooLarge
		}
		return p.streamErr(context.Background(), err)
	}
	return nil
}

// ReceiveDatagram waits for the next protocol-prefixed datagram payload from p.
func (p *Peer) ReceiveDatagram(ctx context.Context) ([]byte, error) {
	return p.dgrams.pop(ctx, p.ctx, p.closedErr)
}
