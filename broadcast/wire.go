package broadcast

import (
	"cmp"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"time"

	"github.com/ethp2p/ethp2p/frame"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

// Protocol is the ethp2p stream and datagram protocol ID for broadcast.
const Protocol wire.Protocol = 1

var (
	// Redundant signals that a piece or object is already known or no longer needed.
	Redundant = wire.ProtocolCode(1)
	// NotInterested signals that the receiver is not subscribed or does not want the offer.
	NotInterested = wire.ProtocolCode(2)
)

const (
	maxTopicIDLen               = 128
	maxEvidenceLen              = 16 << 10
	maxShardHeadFrame           = 32 << 10
	defaultMaxObjectSize        = 16 << 20
	defaultOutboundSlotsPerPeer = 8
	defaultMaxActivePerTopic    = 256
	defaultMaxPending           = 32
	defaultMaxBytes             = 64 << 20
	maxShardBodySlack           = 4096

	wholeSchemeID uint8 = 1

	wireKindControl    wire.Protocol = 0
	wireKindObject     wire.Protocol = 1
	wireKindShard      wire.Protocol = 2
	wireKindEnough     uint64        = 3
	wireKindRouting    uint64        = 4
	maxRoutingSnapshot int           = 256

	frameControlSub   frame.Type = 1
	frameControlUnsub frame.Type = 2
	frameDataHead     frame.Type = 1
)

var (
	errMalformedWire = errors.New("broadcast: malformed wire frame")
	errBodyTooLarge  = errors.New("broadcast: payload exceeds limit")
)

func quicCode(c wire.Code) quic.StreamErrorCode { return quic.StreamErrorCode(c.Wire()) }

type inboundHead struct {
	kind        wire.Protocol
	topic       TopicID
	manifest    Manifest
	evidence    []byte
	pieceHeader []byte
}

func shouldUseWholeWire(m Manifest, pieceHeader, pieceBody []byte) bool {
	return m.SchemeID == wholeSchemeID && len(m.Params) == 0 && len(pieceHeader) == 0 &&
		uint64(len(pieceBody)) == uint64(m.ObjectLength) && m.Commitment == m.ObjectID
}

func appendControlFrame(dst []byte, sub bool, topic TopicID) []byte {
	typ := frameControlUnsub
	if sub {
		typ = frameControlSub
	}
	return frame.Append(dst, typ, []byte(topic))
}

func readControlFrame(r io.Reader) (bool, TopicID, error) {
	typ, payload, err := frame.Read(r, maxTopicIDLen)
	if err != nil {
		return false, "", err
	}
	if len(payload) == 0 || len(payload) > maxTopicIDLen {
		return false, "", fmt.Errorf("%w: topic length %d", errMalformedWire, len(payload))
	}
	switch typ {
	case frameControlSub:
		return true, TopicID(payload), nil
	case frameControlUnsub:
		return false, TopicID(payload), nil
	default:
		return false, "", fmt.Errorf("%w: control frame %d", errMalformedWire, typ)
	}
}

func appendPieceStreamHead(dst []byte, topic TopicID, m Manifest, evidence, pieceHeader, pieceBody []byte) []byte {
	body := appendLenBytes(nil, []byte(topic))
	body = append(body, m.ObjectID[:]...)
	if shouldUseWholeWire(m, pieceHeader, pieceBody) {
		body = binary.AppendUvarint(body, uint64(m.ObjectLength))
		body = appendLenBytes(body, evidence)
		return frame.Append(wire.AppendHeader(dst, wireKindObject), frameDataHead, body)
	}
	body = append(body, m.Commitment[:]...)
	body = append(body, m.SchemeID)
	body = binary.AppendUvarint(body, uint64(m.ObjectLength))
	body = appendLenBytes(body, m.Params)
	body = appendLenBytes(body, evidence)
	body = appendLenBytes(body, pieceHeader)
	return frame.Append(wire.AppendHeader(dst, wireKindShard), frameDataHead, body)
}

func readPieceHead(r io.Reader, kind wire.Protocol, maxObjectSize int) (inboundHead, error) {
	typ, payload, err := frame.Read(r, maxShardHeadFrame)
	if err != nil {
		return inboundHead{}, err
	}
	if typ != frameDataHead {
		return inboundHead{}, errMalformedWire
	}
	rd := wireReader{b: payload}
	topicBytes := rd.bytes(maxTopicIDLen)
	if len(topicBytes) == 0 {
		return inboundHead{}, errMalformedWire
	}
	objID := rd.fixed32()
	h := inboundHead{kind: kind, topic: TopicID(topicBytes), manifest: Manifest{ObjectID: objID}}
	if rd.err != nil {
		return h, rd.err
	}

	comm, schemeID := objID, wholeSchemeID
	if kind == wireKindShard {
		comm = rd.fixed32()
		schemeID = rd.byte()
	}
	objLen := rd.uvarint()
	if rd.err != nil {
		return h, rd.err
	}
	if objLen > math.MaxUint32 || objLen > uint64(maxObjectSize) {
		return h, errBodyTooLarge
	}
	var params, pieceHeader []byte
	if kind == wireKindShard {
		params = rd.bytes(maxShardHeadFrame)
	}
	ev := rd.bytes(maxEvidenceLen)
	if kind == wireKindShard {
		pieceHeader = rd.bytes(maxShardHeadFrame)
	}
	if rd.err != nil || len(rd.b) != 0 {
		return h, cmp.Or(rd.err, errMalformedWire)
	}
	h.manifest = Manifest{ObjectID: objID, Commitment: comm, SchemeID: schemeID, ObjectLength: uint32(objLen), Params: params}
	h.evidence, h.pieceHeader = ev, pieceHeader
	return h, nil
}

func appendEnoughDatagram(dst []byte, topic TopicID, id ObjectID) []byte {
	dst = binary.AppendUvarint(dst, wireKindEnough)
	dst = appendLenBytes(dst, []byte(topic))
	return append(dst, id[:]...)
}

func decodeEnoughDatagram(b []byte) (TopicID, ObjectID, bool) {
	rd := wireReader{b: b}
	kind := rd.uvarint()
	topicBytes := rd.bytes(maxTopicIDLen)
	id := rd.fixed32()
	if rd.err != nil || kind != wireKindEnough || len(topicBytes) == 0 || len(rd.b) != 0 {
		return "", ObjectID{}, false
	}
	return TopicID(topicBytes), id, true
}

func appendRoutingDatagram(topic TopicID, id ObjectID, snapshot []byte) []byte {
	dst := binary.AppendUvarint(nil, wireKindRouting)
	dst = appendLenBytes(dst, []byte(topic))
	dst = append(dst, id[:]...)
	return append(dst, snapshot...)
}

func decodeRoutingDatagram(b []byte) (TopicID, ObjectID, []byte, bool) {
	rd := wireReader{b: b}
	if rd.uvarint() != wireKindRouting {
		return "", ObjectID{}, nil, false
	}
	topic := rd.bytes(maxTopicIDLen)
	id := rd.fixed32()
	if rd.err != nil || len(topic) == 0 || len(rd.b) == 0 || len(rd.b) > maxRoutingSnapshot {
		return "", ObjectID{}, nil, false
	}
	return TopicID(topic), id, rd.b, true
}

func readExact(r io.Reader, size int) ([]byte, error) {
	buf := make([]byte, size)
	if _, err := io.ReadFull(r, buf); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, fmt.Errorf("%w: truncated body (want %d bytes)", errMalformedWire, size)
		}
		return nil, err
	}
	var extra [1]byte
	n, err := r.Read(extra[:])
	if n > 0 {
		return nil, errBodyTooLarge
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	return buf, nil
}

func readBounded(r io.Reader, limit int64) ([]byte, error) {
	body, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > limit {
		return nil, errBodyTooLarge
	}
	return body, nil
}

func appendLenBytes(dst, b []byte) []byte {
	return append(binary.AppendUvarint(dst, uint64(len(b))), b...)
}

type wireReader struct {
	b   []byte
	err error
}

func (r *wireReader) uvarint() uint64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Uvarint(r.b)
	if n <= 0 || n != len(binary.AppendUvarint(nil, v)) {
		r.err = errMalformedWire
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *wireReader) bytes(maxLen int) []byte {
	n := r.uvarint()
	if r.err != nil || n > uint64(maxLen) || n > uint64(len(r.b)) {
		r.err = cmp.Or(r.err, errMalformedWire)
		return nil
	}
	out := r.b[:n]
	r.b = r.b[n:]
	return out
}

func (r *wireReader) fixed32() [32]byte {
	var out [32]byte
	if r.err != nil || len(r.b) < len(out) {
		r.err = cmp.Or(r.err, errMalformedWire)
		return out
	}
	copy(out[:], r.b[:len(out)])
	r.b = r.b[len(out):]
	return out
}

func (r *wireReader) byte() byte {
	if r.err != nil || len(r.b) < 1 {
		r.err = cmp.Or(r.err, errMalformedWire)
		return 0
	}
	v := r.b[0]
	r.b = r.b[1:]
	return v
}

func evictOldest[K comparable](m map[K]time.Time, limit int, ttl time.Duration, now time.Time) {
	if len(m) < limit {
		return
	}
	var oldestK K
	var oldestT time.Time
	first := true
	for k, ts := range m {
		if ttl > 0 && now.Sub(ts) >= ttl {
			delete(m, k)
			continue
		}
		if first || ts.Before(oldestT) {
			oldestK, oldestT, first = k, ts, false
		}
	}
	if len(m) >= limit && !first {
		delete(m, oldestK)
	}
}
