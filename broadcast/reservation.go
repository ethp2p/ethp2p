package broadcast

import (
	"io"
	"sync/atomic"
	"time"

	"github.com/ethp2p/ethp2p/wire"
)

const pieceReaderLease = 300 * time.Millisecond

// Pointer identity fences cleanup and verification after a reader is displaced.
type pieceReader struct {
	index    int
	cancel   func(wire.Code)
	wake     chan struct{}
	progress atomic.Int64
	rate     atomic.Pointer[pieceRate]
}

type pieceRate struct {
	size, quantum int64
}

func (r *pieceReader) setRate(size int64, window time.Duration) {
	window = max(window, pieceReaderLease)
	quantum := (size*int64(pieceReaderLease) + int64(window) - 1) / int64(window)
	r.rate.Store(&pieceRate{size: size, quantum: quantum})
}

type pieceBodyReader struct {
	io.Reader
	tracker *pieceReader
}

func (r pieceBodyReader) Read(buf []byte) (int, error) {
	n, err := r.Reader.Read(buf)
	if n > 0 {
		r.tracker.progress.Add(int64(n))
	}
	return n, err
}

type pieceReservation struct {
	owner, alternate *pieceReader
	until            time.Time
	received         int64
}

func (t *Topic) acceptReader(sess *objSession, header []byte, reader *pieceReader) inboundCheck {
	chk := inboundCheck{action: inActionAccept, sessID: sess.id, verifier: sess.schemeSess, serveUntil: sess.serveUntil}
	reader.index = -1
	if routing, ok := sess.schemeSess.(PieceRouting); ok {
		if index, valid := routing.PieceIndex(header); valid {
			reader.index = index
			if hold := sess.readers[index]; hold != nil {
				if hold.alternate != nil {
					return inboundCheck{action: inActionReject, code: wire.Closing}
				}
				reader.wake = make(chan struct{})
				hold.alternate = reader
				if now := time.Now(); !now.Before(hold.until) {
					hold.received = hold.owner.progress.Load()
					hold.until = now.Add(pieceReaderLease)
				}
				chk.waitCh, chk.leaseUntil = reader.wake, hold.until
			} else {
				if sess.readers == nil {
					sess.readers = make(map[int]*pieceReservation)
				}
				sess.readers[index] = &pieceReservation{owner: reader, until: time.Now().Add(pieceReaderLease)}
				routing.SetPieceBusy(index, true)
				t.advertiseRouting(sess)
			}
		}
	}
	sess.inFlightReaders++
	return chk
}

func (t *Topic) startAlternate(id ObjectID, sessID uint64, reader *pieceReader) (bool, time.Time) {
	sess := t.sessions[id]
	if sess == nil || sess.id != sessID {
		return false, time.Time{}
	}
	hold := sess.readers[reader.index]
	if hold == nil {
		return false, time.Time{}
	}
	if hold.alternate == reader {
		now := time.Now()
		if now.Before(hold.until) {
			return false, hold.until
		}
		for {
			received := hold.owner.progress.Load()
			if rate := hold.owner.rate.Load(); rate != nil {
				need := min(rate.quantum, rate.size-hold.received)
				if need > 0 && received-hold.received >= need {
					hold.received, hold.until = received, now.Add(pieceReaderLease)
					return false, hold.until
				}
			}
			// Recheck the byte floor if a read completed concurrently.
			if hold.owner.progress.CompareAndSwap(received, -1) {
				break
			}
		}
		hold.owner.cancel(wire.Closing)
		sess.inFlightReaders--
		hold.promote()
	}
	return hold.owner == reader, time.Time{}
}

func (hold *pieceReservation) promote() {
	hold.owner, hold.alternate = hold.alternate, nil
	hold.until = time.Now().Add(pieceReaderLease)
	hold.received = 0
	close(hold.owner.wake)
}

func (sess *objSession) ownsReader(reader *pieceReader) bool {
	if reader.index < 0 {
		return true
	}
	hold := sess.readers[reader.index]
	return hold != nil && hold.owner == reader
}

func (t *Topic) releaseReader(sess *objSession, reader *pieceReader, committed bool) {
	if reader.index < 0 {
		sess.inFlightReaders--
		return
	}
	hold := sess.readers[reader.index]
	if hold == nil {
		return
	}
	switch reader {
	case hold.alternate:
		sess.inFlightReaders--
		hold.alternate = nil
	case hold.owner:
		sess.inFlightReaders--
		if alt := hold.alternate; alt != nil {
			if !committed {
				hold.promote()
				return
			}
			alt.cancel(Redundant)
			close(alt.wake)
			sess.inFlightReaders--
		}
		delete(sess.readers, reader.index)
		sess.schemeSess.(PieceRouting).SetPieceBusy(reader.index, false)
		t.advertiseRouting(sess)
	}
}

func (t *Topic) cancelPieceReaders(sess *objSession) {
	for index, hold := range sess.readers {
		hold.owner.cancel(wire.Closing)
		sess.inFlightReaders--
		if alt := hold.alternate; alt != nil {
			alt.cancel(wire.Closing)
			close(alt.wake)
			sess.inFlightReaders--
		}
		sess.schemeSess.(PieceRouting).SetPieceBusy(index, false)
		delete(sess.readers, index)
	}
}

func (t *Topic) advertiseRouting(sess *objSession) {
	if routing, ok := sess.schemeSess.(Routing); ok {
		if snapshot := routing.Snapshot(); len(snapshot) > 0 && len(snapshot) <= maxRoutingSnapshot {
			for _, p := range t.members {
				p.queueRouting(t.id, sess.objID, snapshot)
			}
		}
	}
}

func (t *Topic) observeRouting(p *peer, id ObjectID, snapshot []byte) {
	sess := t.sessions[id]
	if sess == nil || t.members[p.key] != p || sess.peerDone[p.key] {
		return
	}
	if routing, ok := sess.schemeSess.(Routing); ok {
		changed, err := routing.Observe(p.key, snapshot)
		if err != nil || !changed || !sess.serveable {
			return
		}
		if pieces, ok := routing.(PieceRouting); ok {
			p.cancelInflight(func(e inflightEntry) bool {
				return e.topic == t.id && e.obj == id && e.sessID == sess.id && e.index >= 0 &&
					pieces.PeerVerified(p.key, e.index)
			}, SendCancelled, Redundant, false)
		}
		p.notifyTopicReady(t)
	}
}
