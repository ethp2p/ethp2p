package ethp2p

import (
	"context"

	"github.com/ethp2p/ethp2p/wire"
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

// SendDatagram queues a protocol-prefixed RFC 9221 datagram for best-effort
// delivery. It copies payload and drops the datagram if the connection's send
// queue is full.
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
	p.pc.queueDatagram(outboundDatagram{route: p.ctx, data: buf})
	return nil
}

type outboundDatagram struct {
	route context.Context
	data  []byte
}

func (pc *peerConn) queueDatagram(d outboundDatagram) {
	pc.datagramMu.Lock()
	defer pc.datagramMu.Unlock()
	if pc.ctx.Err() != nil {
		return
	}
	if pc.datagramOut == nil {
		pc.datagramOut = make(chan outboundDatagram, datagramRingSize)
	}
	select {
	case pc.datagramOut <- d:
	default:
		return
	}
	if !pc.datagramRunning {
		pc.datagramRunning = true
		pc.datagramWG.Go(pc.writeDatagrams)
	}
}

func (pc *peerConn) writeDatagrams() {
	for {
		pc.datagramMu.Lock()
		if pc.ctx.Err() == nil {
			select {
			case d := <-pc.datagramOut:
				pc.datagramMu.Unlock()
				if d.route.Err() == nil {
					_ = pc.conn.SendDatagram(d.data)
				}
				continue
			default:
			}
		}
		pc.datagramRunning = false
		pc.datagramMu.Unlock()
		return
	}
}

// ReceiveDatagram waits for the next protocol-prefixed datagram payload from p.
func (p *Peer) ReceiveDatagram(ctx context.Context) ([]byte, error) {
	return p.dgrams.pop(ctx, p.ctx, p.closedErr)
}
