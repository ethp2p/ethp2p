package broadcast_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/frame"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/schedule"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
)

// --- Minimal in-package test schemes (no broadcast/whole or broadcast/rs imports) ---

// testWholeScheme is a minimal 1-piece whole-object scheme (SchemeID = 1).
type testWholeScheme struct {
	hashCommitment bool // when true, Commitment = sha256(data); when false, Commitment = id
}

func (s testWholeScheme) ID() uint8 { return 1 }

func (s testWholeScheme) Encode(id broadcast.ObjectID, data []byte) (broadcast.Manifest, broadcast.Session, error) {
	comm := id
	if s.hashCommitment {
		comm = sha256.Sum256(data)
	}
	m := broadcast.Manifest{
		ObjectID:     id,
		Commitment:   comm,
		SchemeID:     1,
		ObjectLength: uint32(len(data)),
	}
	sess := &testWholeSession{
		m:        m,
		data:     bytes.Clone(data),
		have:     true,
		peerSent: make(map[broadcast.PeerKey]bool),
		inflight: make(map[broadcast.PeerKey]bool),
	}
	return m, sess, nil
}

func (s testWholeScheme) Open(m broadcast.Manifest) (broadcast.Session, error) {
	if m.SchemeID != 1 || len(m.Params) != 0 {
		return nil, errors.New("testWhole: invalid manifest")
	}
	return &testWholeSession{
		m:        m,
		peerSent: make(map[broadcast.PeerKey]bool),
		inflight: make(map[broadcast.PeerKey]bool),
	}, nil
}

type testWholeSession struct {
	m        broadcast.Manifest
	data     []byte
	have     bool
	peerSent map[broadcast.PeerKey]bool
	inflight map[broadcast.PeerKey]bool
}

func (s *testWholeSession) Verify(header, body []byte) (broadcast.Piece, error) {
	if len(header) != 0 || uint32(len(body)) != s.m.ObjectLength {
		return broadcast.Piece{}, errors.New("testWhole: bad length")
	}
	if sum := sha256.Sum256(body); sum != s.m.Commitment {
		return broadcast.Piece{}, errors.New("testWhole: hash mismatch")
	}
	return broadcast.Piece{Body: body}, nil
}

func (s *testWholeSession) Wants([]byte) bool { return !s.have }

func (s *testWholeSession) Add(from broadcast.PeerKey, p broadcast.Piece) (broadcast.Verdict, bool) {
	s.peerSent[from] = true
	if s.have {
		return broadcast.VerdictRedundant, false
	}
	s.data = p.Body
	s.have = true
	return broadcast.VerdictAccepted, true
}

func (s *testWholeSession) Next(to broadcast.PeerKey) ([]byte, []byte, bool) {
	if !s.have || s.peerSent[to] || s.inflight[to] {
		return nil, nil, false
	}
	s.inflight[to] = true
	return nil, s.data, true
}

func (s *testWholeSession) Sent(to broadcast.PeerKey, _ []byte, r broadcast.SendResult) {
	delete(s.inflight, to)
	if r.Outcome == broadcast.SendWritten || r.Outcome == broadcast.SendRemoteRedundant {
		s.peerSent[to] = true
	}
}

func (s *testWholeSession) Detach(k broadcast.PeerKey) {
	delete(s.peerSent, k)
	delete(s.inflight, k)
}

func (s *testWholeSession) Decode(context.Context) ([]byte, error) {
	return s.data, nil
}

// testCodedScheme is a minimal k-of-n multi-piece scheme (SchemeID = 2) where
// pieces 0..k-1 are raw equal-sized slices of data and pieces k..n-1 repeat
// slices with tag; every piece carries a commitment-bound SHA-256 proof.
// Commitment = SHA256(pieceHash[0] || ... || pieceHash[n-1]) and pieceHeader
// carries idx(u16) || all n hashes so Verify is pure over immutable Manifest.
type testCodedScheme struct {
	k int
	n int
}

func (s testCodedScheme) ID() uint8 { return 2 }

func codedCommitment(hashes [][32]byte) [32]byte {
	h := sha256.New()
	for _, x := range hashes {
		h.Write(x[:])
	}
	return [32]byte(h.Sum(nil))
}

func codedPieceHash(idx int, body []byte) [32]byte {
	h := sha256.New()
	var buf [2]byte
	binary.BigEndian.PutUint16(buf[:], uint16(idx))
	h.Write(buf[:])
	h.Write(body)
	return [32]byte(h.Sum(nil))
}

func (s testCodedScheme) Encode(id broadcast.ObjectID, data []byte) (broadcast.Manifest, broadcast.Session, error) {
	if s.k <= 0 || s.n < s.k {
		return broadcast.Manifest{}, nil, errors.New("testCoded: invalid k/n")
	}
	shardLen := max((len(data)+s.k-1)/s.k, 1)
	bodies := make([][]byte, s.n)
	hashes := make([][32]byte, s.n)
	for i := range s.n {
		srcIdx := i % s.k
		start := srcIdx * shardLen
		buf := make([]byte, shardLen)
		if start < len(data) {
			copy(buf, data[start:min(start+shardLen, len(data))])
		}
		bodies[i] = buf
		hashes[i] = codedPieceHash(i, buf)
	}
	comm := codedCommitment(hashes)
	params := make([]byte, 4)
	binary.BigEndian.PutUint16(params[0:2], uint16(s.k))
	binary.BigEndian.PutUint16(params[2:4], uint16(s.n))

	headers := make([][]byte, s.n)
	for i := range s.n {
		hdr := make([]byte, 2+32*s.n)
		binary.BigEndian.PutUint16(hdr[:2], uint16(i))
		for j, h := range hashes {
			copy(hdr[2+32*j:], h[:])
		}
		headers[i] = hdr
	}
	m := broadcast.Manifest{
		ObjectID:     id,
		Commitment:   comm,
		SchemeID:     2,
		ObjectLength: uint32(len(data)),
		Params:       params,
	}
	sess := &testCodedSession{
		m:        m,
		k:        s.k,
		n:        s.n,
		shardLen: shardLen,
		bodies:   bodies,
		headers:  headers,
		haveData: s.k,
		peerHas:  make(map[broadcast.PeerKey][]bool),
		inflight: make(map[broadcast.PeerKey][]bool),
	}
	return m, sess, nil
}

func (s testCodedScheme) Open(m broadcast.Manifest) (broadcast.Session, error) {
	if m.SchemeID != 2 || len(m.Params) != 4 {
		return nil, errors.New("testCoded: bad params")
	}
	k := int(binary.BigEndian.Uint16(m.Params[0:2]))
	n := int(binary.BigEndian.Uint16(m.Params[2:4]))
	if k <= 0 || n < k || n > 64 {
		return nil, fmt.Errorf("testCoded: invalid geometry k=%d n=%d", k, n)
	}
	shardLen := max((int(m.ObjectLength)+k-1)/k, 1)
	return &testCodedSession{
		m:        m,
		k:        k,
		n:        n,
		shardLen: shardLen,
		bodies:   make([][]byte, n),
		headers:  make([][]byte, n),
		peerHas:  make(map[broadcast.PeerKey][]bool),
		inflight: make(map[broadcast.PeerKey][]bool),
	}, nil
}

type testCodedSession struct {
	m        broadcast.Manifest
	k, n     int
	shardLen int
	bodies   [][]byte
	headers  [][]byte
	haveData int
	peerHas  map[broadcast.PeerKey][]bool
	inflight map[broadcast.PeerKey][]bool
}

func (s *testCodedSession) Verify(header, body []byte) (broadcast.Piece, error) {
	if len(header) != 2+32*s.n {
		return broadcast.Piece{}, errors.New("testCoded: bad header len")
	}
	idx := int(binary.BigEndian.Uint16(header[:2]))
	if idx < 0 || idx >= s.n || len(body) != s.shardLen {
		return broadcast.Piece{}, errors.New("testCoded: bad index or body len")
	}
	hashes := make([][32]byte, s.n)
	for j := range s.n {
		copy(hashes[j][:], header[2+32*j:2+32*(j+1)])
	}
	if codedCommitment(hashes) != s.m.Commitment {
		return broadcast.Piece{}, errors.New("testCoded: bad commitment proof")
	}
	if codedPieceHash(idx, body) != hashes[idx] {
		return broadcast.Piece{}, errors.New("testCoded: shard hash mismatch")
	}
	return broadcast.Piece{Header: bytes.Clone(header), Body: body}, nil
}

func (s *testCodedSession) Wants(header []byte) bool {
	if len(header) < 2 {
		return true
	}
	idx := int(binary.BigEndian.Uint16(header[:2]))
	if idx < 0 || idx >= s.n {
		return true
	}
	return s.bodies[idx] == nil
}

func (s *testCodedSession) peerBits(m map[broadcast.PeerKey][]bool, k broadcast.PeerKey) []bool {
	bits := m[k]
	if bits == nil {
		bits = make([]bool, s.n)
		m[k] = bits
	}
	return bits
}

func (s *testCodedSession) Add(from broadcast.PeerKey, p broadcast.Piece) (broadcast.Verdict, bool) {
	idx := int(binary.BigEndian.Uint16(p.Header[:2]))
	s.peerBits(s.peerHas, from)[idx] = true
	if s.bodies[idx] != nil {
		return broadcast.VerdictRedundant, false
	}
	s.bodies[idx] = p.Body
	s.headers[idx] = p.Header
	// Check if every data slot 0..k-1 is now covered by some i % k.
	covered := 0
	for d := range s.k {
		for i := d; i < s.n; i += s.k {
			if s.bodies[i] != nil {
				covered++
				break
			}
		}
	}
	prev := s.haveData
	s.haveData = covered
	return broadcast.VerdictAccepted, prev < s.k && covered == s.k
}

func (s *testCodedSession) Next(to broadcast.PeerKey) ([]byte, []byte, bool) {
	has := s.peerBits(s.peerHas, to)
	inf := s.peerBits(s.inflight, to)
	for i := range s.n {
		if s.bodies[i] != nil && !has[i] && !inf[i] {
			inf[i] = true
			return s.headers[i], s.bodies[i], true
		}
	}
	return nil, nil, false
}

func (s *testCodedSession) Sent(to broadcast.PeerKey, header []byte, r broadcast.SendResult) {
	idx := int(binary.BigEndian.Uint16(header[:2]))
	if inf := s.inflight[to]; inf != nil {
		inf[idx] = false
	}
	if r.Outcome == broadcast.SendWritten || r.Outcome == broadcast.SendRemoteRedundant {
		s.peerBits(s.peerHas, to)[idx] = true
	}
}

func (s *testCodedSession) Detach(k broadcast.PeerKey) {
	delete(s.peerHas, k)
	delete(s.inflight, k)
}

func (s *testCodedSession) Decode(context.Context) ([]byte, error) {
	out := make([]byte, 0, s.k*s.shardLen)
	for d := range s.k {
		var chunk []byte
		for i := d; i < s.n; i += s.k {
			if s.bodies[i] != nil {
				chunk = s.bodies[i]
				break
			}
		}
		if chunk == nil {
			return nil, errors.New("testCoded: missing data slice")
		}
		out = append(out, chunk...)
	}
	return out[:s.m.ObjectLength], nil
}

// --- Test harness helpers (channel & barrier synchronization) ---

type sentEvent struct {
	topic   broadcast.TopicID
	id      broadcast.ObjectID
	to      identity.PeerID
	outcome broadcast.SendOutcome
	bytes   int
}

type recvEvent struct {
	topic   broadcast.TopicID
	id      broadcast.ObjectID
	from    identity.PeerID
	verdict broadcast.Verdict
	bytes   int
}

type decodedEvent struct {
	topic broadcast.TopicID
	id    broadcast.ObjectID
	size  int
}

type testObserver struct {
	sentCh    chan sentEvent
	recvCh    chan recvEvent
	decodedCh chan decodedEvent

	mu   sync.Mutex
	sent []sentEvent
	recv []recvEvent
}

func newTestObserver() *testObserver {
	return &testObserver{
		sentCh:    make(chan sentEvent, 512),
		recvCh:    make(chan recvEvent, 512),
		decodedCh: make(chan decodedEvent, 512),
	}
}

func (o *testObserver) OnPublish(broadcast.TopicID, broadcast.ObjectID, int) {}

func (o *testObserver) OnPieceRecv(topic broadcast.TopicID, id broadcast.ObjectID, from identity.PeerID, v broadcast.Verdict, n int) {
	ev := recvEvent{topic: topic, id: id, from: from, verdict: v, bytes: n}
	o.mu.Lock()
	o.recv = append(o.recv, ev)
	o.mu.Unlock()
	select {
	case o.recvCh <- ev:
	default:
	}
}

func (o *testObserver) OnPieceSent(topic broadcast.TopicID, id broadcast.ObjectID, to identity.PeerID, out broadcast.SendOutcome, n int) {
	ev := sentEvent{topic: topic, id: id, to: to, outcome: out, bytes: n}
	o.mu.Lock()
	o.sent = append(o.sent, ev)
	o.mu.Unlock()
	select {
	case o.sentCh <- ev:
	default:
	}
}

func (o *testObserver) OnDecoded(topic broadcast.TopicID, id broadcast.ObjectID, size int) {
	select {
	case o.decodedCh <- decodedEvent{topic: topic, id: id, size: size}:
	default:
	}
}

func (o *testObserver) sentCount(topic broadcast.TopicID, id broadcast.ObjectID) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	c := 0
	for _, ev := range o.sent {
		if ev.topic == topic && ev.id == id {
			c++
		}
	}
	return c
}

func (o *testObserver) outcomeCount(topic broadcast.TopicID, id broadcast.ObjectID, outcome broadcast.SendOutcome) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	c := 0
	for _, ev := range o.sent {
		if ev.topic == topic && ev.id == id && ev.outcome == outcome {
			c++
		}
	}
	return c
}

type testNode struct {
	key       *identity.PrivKey
	pc        net.PacketConn
	ep        *transport.Endpoint
	stack     *ethp2p.Stack
	eng       *broadcast.Engine
	obs       *testObserver
	addr      netip.AddrPort
	serveStop context.CancelFunc
	serveDone chan struct{}
	closeOnce sync.Once
}

func newTestNode(t *testing.T, limits broadcast.Limits) *testNode {
	t.Helper()
	return newTestNodeWithRoute(t, limits, nil, nil)
}

func newTestNodeWithRoute(t *testing.T, limits broadcast.Limits, wrap func(net.PacketConn) net.PacketConn, register func(*ethp2p.Stack)) *testNode {
	t.Helper()
	key, err := identity.GenPrivKey()
	if err != nil {
		t.Fatal(err)
	}
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if wrap != nil {
		pc = wrap(pc)
	}
	ep, err := transport.NewEndpoint(key, pc, transport.Interop())
	if err != nil {
		_ = pc.Close()
		t.Fatal(err)
	}
	if err := ep.Start(); err != nil {
		_ = ep.Close()
		_ = pc.Close()
		t.Fatal(err)
	}
	st, err := ethp2p.NewStack(ep, ethp2p.Config{PrivKey: key})
	if err != nil {
		_ = ep.Close()
		_ = pc.Close()
		t.Fatal(err)
	}
	obs := newTestObserver()
	if limits.Observer == nil {
		limits.Observer = obs
	}
	eng, err := broadcast.New(st, limits)
	if err != nil {
		_ = st.Close()
		_ = ep.Close()
		_ = pc.Close()
		t.Fatal(err)
	}
	if register != nil {
		register(st)
	}
	serveCtx, serveCancel := context.WithCancel(t.Context())
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = ethp2p.Serve(serveCtx, st, ethp2p.ServeOptions{})
	}()

	n := &testNode{
		key:       key,
		pc:        pc,
		ep:        ep,
		stack:     st,
		eng:       eng,
		obs:       obs,
		addr:      pc.LocalAddr().(*net.UDPAddr).AddrPort(),
		serveStop: serveCancel,
		serveDone: serveDone,
	}
	t.Cleanup(func() { n.close(false) })
	return n
}

func (n *testNode) close(stackFirst bool) {
	n.closeOnce.Do(func() {
		n.serveStop()
		if stackFirst {
			_ = n.stack.Close()
			<-n.serveDone
			_ = n.eng.Close()
		} else {
			_ = n.eng.Close()
			_ = n.stack.Close()
			<-n.serveDone
		}
		_ = n.ep.Close()
		_ = n.pc.Close()
	})
}

func connectNodes(t *testing.T, ctx context.Context, a, b *testNode) ethp2p.PeerInfo {
	t.Helper()
	info, err := a.stack.Dial(ctx, b.addr, b.stack.PeerID())
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	return info
}

func waitUntil(t *testing.T, ctx context.Context, desc string, pred func() bool) {
	t.Helper()
	if pred() {
		return
	}
	tk := time.NewTicker(2 * time.Millisecond)
	defer tk.Stop()
	for {
		select {
		case <-tk.C:
			if pred() {
				return
			}
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s", desc)
		}
	}
}

func waitPeers(t *testing.T, ctx context.Context, topic *broadcast.Topic, count int) {
	t.Helper()
	waitUntil(t, ctx, fmt.Sprintf("topic %q peers >= %d", topic.ID(), count), func() bool {
		return len(topic.Peers()) >= count
	})
}

func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func makePayload(seed byte, n int) (broadcast.ObjectID, []byte) {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*31 + int(seed))
	}
	return sha256.Sum256(b), b
}

// --- Required Tests ---

func TestWholeObjectPublishReceiveAndRetire(t *testing.T) {
	ctx := testCtx(t)
	a := newTestNode(t, broadcast.Limits{})
	b := newTestNode(t, broadcast.Limits{})
	c := newTestNode(t, broadcast.Limits{})

	var gotEvidence atomic.Value
	var gotScheme atomic.Uint32
	tA, err := a.eng.Join("blocks", broadcast.TopicConfig{Scheme: testWholeScheme{hashCommitment: true}})
	if err != nil {
		t.Fatal(err)
	}
	tB, err := b.eng.Join("blocks", broadcast.TopicConfig{
		Scheme: testWholeScheme{hashCommitment: true},
		Admit: func(_ context.Context, off broadcast.Offer) (time.Time, error) {
			gotEvidence.Store(bytes.Clone(off.Evidence))
			gotScheme.Store(uint32(off.SchemeID))
			return time.Now().Add(10 * time.Second), nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	connectNodes(t, ctx, a, b)
	waitPeers(t, ctx, tA, 1)
	waitPeers(t, ctx, tB, 1)

	id, orig := makePayload(7, 4096)
	callerBuf := bytes.Clone(orig)
	wantEv := []byte("signed-manifest-attestation")
	if err := tA.Publish(ctx, broadcast.Object{ID: id, Data: callerBuf}, broadcast.PublishOptions{
		Attest: func(_ context.Context, m broadcast.Manifest) ([]byte, error) {
			if m.ObjectID != id || m.Commitment != id || m.ObjectLength != uint32(len(orig)) {
				return nil, fmt.Errorf("unexpected manifest: %+v", m)
			}
			return wantEv, nil
		},
	}); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	// Mutate caller slice immediately; Publish must have cloned it.
	for i := range callerBuf {
		callerBuf[i] ^= 0xff
	}

	// Idempotent re-publish with identical (ID, Commitment) returns nil.
	if err := tA.Publish(ctx, broadcast.Object{ID: id, Data: orig}, broadcast.PublishOptions{}); err != nil {
		t.Fatalf("idempotent Publish: %v", err)
	}
	// Conflicting commitment for same ID fails.
	other := bytes.Clone(orig)
	other[0] ^= 1
	if err := tA.Publish(ctx, broadcast.Object{ID: id, Data: other}, broadcast.PublishOptions{}); err == nil {
		t.Fatalf("expected error on conflicting commitment publish")
	}

	// No local echo on A.
	shortCtx, cancelShort := context.WithTimeout(ctx, 20*time.Millisecond)
	_, echoErr := tA.Receive(shortCtx)
	cancelShort()
	if !errors.Is(echoErr, context.DeadlineExceeded) {
		t.Fatalf("expected no local echo, got %v", echoErr)
	}

	d, err := tB.Receive(ctx)
	if err != nil {
		t.Fatalf("Receive: %v", err)
	}
	if d.ID != id || !bytes.Equal(d.Data, orig) {
		t.Fatalf("received payload mismatch")
	}
	if ev, _ := gotEvidence.Load().([]byte); !bytes.Equal(ev, wantEv) {
		t.Fatalf("evidence mismatch: got %q want %q", ev, wantEv)
	}
	if gotScheme.Load() != 1 {
		t.Fatalf("Offer.SchemeID = %d, want 1", gotScheme.Load())
	}
	if err := d.Accept(); err != nil {
		t.Fatalf("Accept: %v", err)
	}

	// Retire on A and connect latecomer C; C must NOT receive the retired object.
	tA.Retire(id)
	if st := tA.Stats(); st.ActiveSessions != 0 {
		t.Fatalf("ActiveSessions after Retire = %d, want 0", st.ActiveSessions)
	}
	tC, err := c.eng.Join("blocks", broadcast.TopicConfig{Scheme: testWholeScheme{hashCommitment: true}})
	if err != nil {
		t.Fatal(err)
	}
	connectNodes(t, ctx, a, c)
	waitPeers(t, ctx, tA, 2)
	waitPeers(t, ctx, tC, 1)

	// Publish a second object so we have a barrier proving A->C is live.
	id2, data2 := makePayload(9, 1024)
	if err := tA.Publish(ctx, broadcast.Object{ID: id2, Data: data2}, broadcast.PublishOptions{}); err != nil {
		t.Fatalf("Publish id2: %v", err)
	}
	dC, err := tC.Receive(ctx)
	if err != nil {
		t.Fatalf("Receive C: %v", err)
	}
	if dC.ID != id2 || !bytes.Equal(dC.Data, data2) {
		t.Fatalf("latecomer C received unexpected object %x instead of %x", dC.ID[:4], id2[:4])
	}
	if a.obs.sentCount("blocks", id) > 1 {
		t.Fatalf("retired object should not have been sent to C (sentCount=%d)", a.obs.sentCount("blocks", id))
	}
}

func TestAfterValidationBlocksForwardingUntilAccept(t *testing.T) {
	ctx := testCtx(t)
	a := newTestNode(t, broadcast.Limits{})
	b := newTestNode(t, broadcast.Limits{})
	c := newTestNode(t, broadcast.Limits{})

	scheme := testCodedScheme{k: 4, n: 6}
	tA, _ := a.eng.Join("chain", broadcast.TopicConfig{Scheme: scheme, Relay: broadcast.AfterValidation})
	tB, _ := b.eng.Join("chain", broadcast.TopicConfig{Scheme: scheme, Relay: broadcast.AfterValidation})
	var cAdmits atomic.Int32
	tC, _ := c.eng.Join("chain", broadcast.TopicConfig{
		Scheme: scheme,
		Relay:  broadcast.AfterValidation,
		Admit: func(context.Context, broadcast.Offer) (time.Time, error) {
			cAdmits.Add(1)
			return time.Now().Add(10 * time.Second), nil
		},
	})
	// Probe topic on B->C proves link liveness deterministically.
	pB, _ := b.eng.Join("probe", broadcast.TopicConfig{Scheme: testWholeScheme{hashCommitment: true}})
	pC, _ := c.eng.Join("probe", broadcast.TopicConfig{Scheme: testWholeScheme{hashCommitment: true}})

	connectNodes(t, ctx, a, b)
	connectNodes(t, ctx, b, c)
	waitPeers(t, ctx, tA, 1)
	waitPeers(t, ctx, tB, 2)
	waitPeers(t, ctx, tC, 1)
	waitPeers(t, ctx, pB, 1)
	waitPeers(t, ctx, pC, 1)

	id, data := makePayload(11, 8192)
	if err := tA.Publish(ctx, broadcast.Object{ID: id, Data: data}, broadcast.PublishOptions{}); err != nil {
		t.Fatal(err)
	}

	dB, err := tB.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if dB.ID != id || !bytes.Equal(dB.Data, data) {
		t.Fatalf("B payload mismatch")
	}

	// Flush a probe object B->C while dB is held unresolved.
	pid, pdata := makePayload(12, 128)
	if err := pB.Publish(ctx, broadcast.Object{ID: pid, Data: pdata}, broadcast.PublishOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := pC.Receive(ctx); err != nil {
		t.Fatal(err)
	}

	// G9: zero outbound data streams on "chain" may leave B before Accept.
	if b.obs.sentCount("chain", id) != 0 {
		t.Fatalf("B forwarded %d pieces before Accept()", b.obs.sentCount("chain", id))
	}
	if tB.Stats().PayloadBytesSent != 0 || cAdmits.Load() != 0 {
		t.Fatalf("B leaked data before Accept(): sent=%d cAdmits=%d", tB.Stats().PayloadBytesSent, cAdmits.Load())
	}

	// Now accept on B -> C must receive exact data.
	if err := dB.Accept(); err != nil {
		t.Fatalf("Accept: %v", err)
	}
	dC, err := tC.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if dC.ID != id || !bytes.Equal(dC.Data, data) {
		t.Fatalf("C payload mismatch after Accept")
	}
}

func TestVerifiedCutThroughForwardsValidShardsAndRejectsTamperedShard(t *testing.T) {
	ctx := testCtx(t)
	b := newTestNode(t, broadcast.Limits{})
	c := newTestNode(t, broadcast.Limits{})
	rawA, rawPeer := newRawBroadcastPeer(t, ctx, b)

	scheme := testCodedScheme{k: 4, n: 6}
	faultCh := make(chan broadcast.Fault, 8)
	cutAdmit := func(_ context.Context, off broadcast.Offer) (time.Time, error) {
		if off.SchemeID != 2 || len(off.Params) != 4 || !bytes.Equal(off.Evidence, off.Commitment[:]) {
			return time.Time{}, broadcast.Invalid(errors.New("unauthenticated offer"))
		}
		return time.Now().Add(10 * time.Second), nil
	}
	tB, err := b.eng.Join("cut", broadcast.TopicConfig{
		Scheme:  scheme,
		Relay:   broadcast.VerifiedCutThrough,
		Admit:   cutAdmit,
		OnFault: func(f broadcast.Fault) { faultCh <- f },
	})
	if err != nil {
		t.Fatal(err)
	}
	tC, err := c.eng.Join("cut", broadcast.TopicConfig{
		Scheme: scheme,
		Relay:  broadcast.VerifiedCutThrough,
		Admit:  cutAdmit,
	})
	if err != nil {
		t.Fatal(err)
	}
	connectNodes(t, ctx, b, c)
	subscribeRawPeer(t, ctx, rawPeer, "cut")
	waitPeers(t, ctx, tB, 2)
	waitPeers(t, ctx, tC, 1)

	id, data := makePayload(21, 4096)
	m, encSess, err := scheme.Encode(id, data)
	if err != nil {
		t.Fatal(err)
	}
	// Pull all 4 data shards from encSess.
	type rawPiece struct{ hdr, body []byte }
	pieces := make([]rawPiece, 4)
	for i := range 4 {
		hdr, body, ok := encSess.Next(999)
		if !ok {
			t.Fatalf("missing shard %d", i)
		}
		pieces[i] = rawPiece{hdr: hdr, body: body}
	}

	// 1) Send ONLY shard 0 to B (not decodable yet). B must cut-through shard 0 to C!
	evBytes := m.Commitment[:]
	sendRawShard(t, ctx, rawPeer, "cut", m, evBytes, pieces[0].hdr, pieces[0].body)
	ev := waitRecvEvent(t, ctx, c.obs.recvCh, "cut", id)
	if ev.verdict != broadcast.VerdictAccepted {
		t.Fatalf("C expected accepted cut-through shard, got verdict %d", ev.verdict)
	}
	if st := tB.Stats(); st.PendingDeliveries != 0 || st.Delivered != 0 {
		t.Fatalf("B should not have decoded from 1/4 shards: %+v", st)
	}

	// 2) Send a TAMPERED shard 1 to B. B must reject it, emit FaultBadPieceProof, and never forward it.
	tampered := bytes.Clone(pieces[1].body)
	tampered[0] ^= 0xaa
	sendRawShard(t, ctx, rawPeer, "cut", m, evBytes, pieces[1].hdr, tampered)
	select {
	case f := <-faultCh:
		if f.Kind != broadcast.FaultBadPieceProof || f.Peer != rawA.PeerID() || f.Object != id {
			t.Fatalf("unexpected fault: %+v", f)
		}
	case <-ctx.Done():
		t.Fatalf("timed out waiting for FaultBadPieceProof")
	}

	// 3) Send valid shards 1, 2, 3 -> both B and C reconstruct exact payload cleanly.
	for i := 1; i < 4; i++ {
		sendRawShard(t, ctx, rawPeer, "cut", m, evBytes, pieces[i].hdr, pieces[i].body)
	}
	dB, err := tB.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	dC, err := tC.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(dB.Data, data) || !bytes.Equal(dC.Data, data) {
		t.Fatalf("reconstructed payload mismatch")
	}
	// Confirm C never saw an invalid shard from B.
	c.obs.mu.Lock()
	for _, r := range c.obs.recv {
		if r.topic == "cut" && r.verdict == broadcast.VerdictInvalid {
			c.obs.mu.Unlock()
			t.Fatalf("C received invalid shard forwarded by B")
		}
	}
	c.obs.mu.Unlock()
}

func TestDeliveryBackpressureNeverDropsSilently(t *testing.T) {
	ctx := testCtx(t)

	t.Run("MaxPending", func(t *testing.T) {
		a := newTestNode(t, broadcast.Limits{})
		b := newTestNode(t, broadcast.Limits{})
		tA, _ := a.eng.Join("bp", broadcast.TopicConfig{Scheme: testWholeScheme{hashCommitment: true}})
		tB, _ := b.eng.Join("bp", broadcast.TopicConfig{
			Scheme:     testWholeScheme{hashCommitment: true},
			MaxPending: 2,
		})
		connectNodes(t, ctx, a, b)
		waitPeers(t, ctx, tA, 1)
		waitPeers(t, ctx, tB, 1)

		id1, d1 := makePayload(1, 512)
		id2, d2 := makePayload(2, 512)
		id3, d3 := makePayload(3, 512)

		if err := tA.Publish(ctx, broadcast.Object{ID: id1, Data: d1}, broadcast.PublishOptions{}); err != nil {
			t.Fatal(err)
		}
		if err := tA.Publish(ctx, broadcast.Object{ID: id2, Data: d2}, broadcast.PublishOptions{}); err != nil {
			t.Fatal(err)
		}
		waitUntil(t, ctx, "2 pending deliveries", func() bool {
			return tB.Stats().PendingDeliveries == 2
		})

		// Queue is full; third object must be refused observably without dropping id1/id2.
		if err := tA.Publish(ctx, broadcast.Object{ID: id3, Data: d3}, broadcast.PublishOptions{}); err != nil {
			t.Fatal(err)
		}
		waitUntil(t, ctx, "RefusedOverloaded >= 1", func() bool {
			return tB.Stats().RefusedOverloaded >= 1
		})

		got := make(map[broadcast.ObjectID][]byte)
		for range 2 {
			del, err := tB.Receive(ctx)
			if err != nil {
				t.Fatal(err)
			}
			got[del.ID] = del.Data
			_ = del.Accept()
		}
		if !bytes.Equal(got[id1], d1) || !bytes.Equal(got[id2], d2) {
			t.Fatalf("queued objects were corrupted or dropped: got keys %v", len(got))
		}
	})

	t.Run("MaxBytes", func(t *testing.T) {
		a := newTestNode(t, broadcast.Limits{})
		b := newTestNode(t, broadcast.Limits{})
		tA, _ := a.eng.Join("bpb", broadcast.TopicConfig{Scheme: testWholeScheme{hashCommitment: true}})
		tB, _ := b.eng.Join("bpb", broadcast.TopicConfig{
			Scheme:     testWholeScheme{hashCommitment: true},
			MaxPending: 8,
			MaxBytes:   1500,
		})
		connectNodes(t, ctx, a, b)
		waitPeers(t, ctx, tA, 1)
		waitPeers(t, ctx, tB, 1)

		id1, d1 := makePayload(4, 1000)
		id2, d2 := makePayload(5, 1000)
		_ = tA.Publish(ctx, broadcast.Object{ID: id1, Data: d1}, broadcast.PublishOptions{})
		waitUntil(t, ctx, "1 pending delivery", func() bool { return tB.Stats().PendingDeliveries == 1 })

		_ = tA.Publish(ctx, broadcast.Object{ID: id2, Data: d2}, broadcast.PublishOptions{})
		waitUntil(t, ctx, "MaxBytes RefusedOverloaded >= 1", func() bool {
			return tB.Stats().RefusedOverloaded >= 1
		})
		del, err := tB.Receive(ctx)
		if err != nil || del.ID != id1 || !bytes.Equal(del.Data, d1) {
			t.Fatalf("expected id1 intact, got %v err=%v", del, err)
		}
	})
}

func TestReceiveCancelPreservesQueuedDelivery(t *testing.T) {
	ctx := testCtx(t)
	a := newTestNode(t, broadcast.Limits{})
	b := newTestNode(t, broadcast.Limits{})
	tA, _ := a.eng.Join("rc", broadcast.TopicConfig{Scheme: testWholeScheme{hashCommitment: true}})
	tB, _ := b.eng.Join("rc", broadcast.TopicConfig{Scheme: testWholeScheme{hashCommitment: true}})
	connectNodes(t, ctx, a, b)
	waitPeers(t, ctx, tA, 1)
	waitPeers(t, ctx, tB, 1)

	// Cancel a waiting Receive before any object arrives.
	waitCtx, cancelWait := context.WithCancel(ctx)
	cancelWait()
	if d, err := tB.Receive(waitCtx); !errors.Is(err, context.Canceled) || d != nil {
		t.Fatalf("expected context.Canceled, got d=%v err=%v", d, err)
	}

	id, data := makePayload(31, 1024)
	if err := tA.Publish(ctx, broadcast.Object{ID: id, Data: data}, broadcast.PublishOptions{}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, ctx, "delivery queued on B", func() bool { return tB.Stats().PendingDeliveries == 1 })

	// Calling Receive with an already-cancelled context must preserve the queued delivery.
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if d, err := tB.Receive(canceledCtx); !errors.Is(err, context.Canceled) || d != nil {
		t.Fatalf("expected context.Canceled on pre-canceled ctx, got d=%v err=%v", d, err)
	}
	if st := tB.Stats(); st.PendingDeliveries != 1 {
		t.Fatalf("PendingDeliveries dropped after cancelled Receive: got %d want 1", st.PendingDeliveries)
	}

	// Subsequent Receive gets the exact queued delivery.
	d, err := tB.Receive(ctx)
	if err != nil {
		t.Fatalf("Receive: %v", err)
	}
	if d.ID != id || !bytes.Equal(d.Data, data) {
		t.Fatalf("queued delivery mismatch")
	}
}

func TestDeliveryVerdictsAcceptRejectIgnoreAndLateExpiry(t *testing.T) {
	ctx := testCtx(t)
	a := newTestNode(t, broadcast.Limits{})
	b := newTestNode(t, broadcast.Limits{})
	c := newTestNode(t, broadcast.Limits{})

	faultCh := make(chan broadcast.Fault, 8)
	var shortExpiryID broadcast.ObjectID
	var shortMu sync.Mutex

	tA, _ := a.eng.Join("verdicts", broadcast.TopicConfig{Scheme: testWholeScheme{hashCommitment: true}})
	tB, _ := b.eng.Join("verdicts", broadcast.TopicConfig{
		Scheme:  testWholeScheme{hashCommitment: true},
		Relay:   broadcast.AfterValidation,
		OnFault: func(f broadcast.Fault) { faultCh <- f },
		Admit: func(_ context.Context, off broadcast.Offer) (time.Time, error) {
			shortMu.Lock()
			isShort := off.ID == shortExpiryID
			shortMu.Unlock()
			if isShort {
				return time.Now().Add(40 * time.Millisecond), nil
			}
			return time.Now().Add(15 * time.Second), nil
		},
	})
	tC, _ := c.eng.Join("verdicts", broadcast.TopicConfig{Scheme: testWholeScheme{hashCommitment: true}})
	pB, _ := b.eng.Join("vprobe", broadcast.TopicConfig{Scheme: testWholeScheme{hashCommitment: true}})
	pC, _ := c.eng.Join("vprobe", broadcast.TopicConfig{Scheme: testWholeScheme{hashCommitment: true}})

	connectNodes(t, ctx, a, b)
	connectNodes(t, ctx, b, c)
	waitPeers(t, ctx, tA, 1)
	waitPeers(t, ctx, tB, 2)
	waitPeers(t, ctx, tC, 1)
	waitPeers(t, ctx, pB, 1)
	waitPeers(t, ctx, pC, 1)

	flushProbe := func(seed byte) {
		pid, pdata := makePayload(seed, 64)
		if err := pB.Publish(ctx, broadcast.Object{ID: pid, Data: pdata}, broadcast.PublishOptions{}); err != nil {
			t.Fatal(err)
		}
		if _, err := pC.Receive(ctx); err != nil {
			t.Fatal(err)
		}
	}

	// 1) Accept + idempotent subsequent Reject/Ignore (first verdict wins).
	idAcc, dataAcc := makePayload(41, 256)
	_ = tA.Publish(ctx, broadcast.Object{ID: idAcc, Data: dataAcc}, broadcast.PublishOptions{})
	dAcc, err := tB.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := dAcc.Accept(); err != nil {
		t.Fatalf("Accept: %v", err)
	}
	dAcc.Reject(errors.New("ignored second verdict"))
	dAcc.Ignore()
	dC, err := tC.Receive(ctx)
	if err != nil || dC.ID != idAcc {
		t.Fatalf("C did not receive accepted object: d=%v err=%v", dC, err)
	}

	// 2) Reject emits FaultInvalidObject for single supplier and blocks subsequent Accept.
	idRej, dataRej := makePayload(42, 256)
	_ = tA.Publish(ctx, broadcast.Object{ID: idRej, Data: dataRej}, broadcast.PublishOptions{})
	dRej, err := tB.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rejectErr := errors.New("invalid state transition")
	dRej.Reject(rejectErr)
	_ = dRej.Accept() // must be no-op
	select {
	case f := <-faultCh:
		if f.Kind != broadcast.FaultInvalidObject || f.Peer != a.stack.PeerID() || f.Object != idRej || !errors.Is(f.Err, rejectErr) {
			t.Fatalf("unexpected Reject fault: %+v", f)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for FaultInvalidObject")
	}

	// 3) Ignore drops candidate with NO fault and blocks subsequent Accept.
	idIgn, dataIgn := makePayload(43, 256)
	_ = tA.Publish(ctx, broadcast.Object{ID: idIgn, Data: dataIgn}, broadcast.PublishOptions{})
	dIgn, err := tB.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	dIgn.Ignore()
	_ = dIgn.Accept() // no-op

	// 4) Retire before Accept returns ErrRetired and does not forward.
	idRet, dataRet := makePayload(44, 256)
	_ = tA.Publish(ctx, broadcast.Object{ID: idRet, Data: dataRet}, broadcast.PublishOptions{})
	dRet, err := tB.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tB.Retire(idRet)
	if err := dRet.Accept(); !errors.Is(err, broadcast.ErrRetired) {
		t.Fatalf("Accept after Retire = %v, want ErrRetired", err)
	}
	if !bytes.Equal(dRet.Data, dataRet) {
		t.Fatalf("Data must stay valid after ErrRetired")
	}

	// 5) Late expiry increments ExpiredUnresolved once and Accept returns ErrExpired.
	idExp, dataExp := makePayload(45, 256)
	shortMu.Lock()
	shortExpiryID = idExp
	shortMu.Unlock()
	_ = tA.Publish(ctx, broadcast.Object{ID: idExp, Data: dataExp}, broadcast.PublishOptions{})
	dExp, err := tB.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, ctx, "ExpiredUnresolved == 1", func() bool {
		return tB.Stats().ExpiredUnresolved == 1
	})
	if err := dExp.Accept(); !errors.Is(err, broadcast.ErrExpired) {
		t.Fatalf("late Accept = %v, want ErrExpired", err)
	}
	if st := tB.Stats(); st.ExpiredUnresolved != 1 || st.UnresolvedDeliveries != 0 {
		t.Fatalf("unexpected expiry stats: %+v", st)
	}
	if !bytes.Equal(dExp.Data, dataExp) {
		t.Fatalf("Data must stay valid after ErrExpired")
	}

	flushProbe(99)
	if b.obs.sentCount("verdicts", idRej) != 0 ||
		b.obs.sentCount("verdicts", idIgn) != 0 ||
		b.obs.sentCount("verdicts", idRet) != 0 ||
		b.obs.sentCount("verdicts", idExp) != 0 {
		t.Fatalf("rejected/ignored/retired/expired object was forwarded to C")
	}
	select {
	case f := <-faultCh:
		t.Fatalf("unexpected extra fault: %+v", f)
	default:
	}
}

func TestAdmitRejectsOversizedOrUnwantedBeforeReadingBody(t *testing.T) {
	ctx := testCtx(t)
	b := newTestNode(t, broadcast.Limits{MaxObjectSize: 1024})
	_, rawPeer := newRawBroadcastPeer(t, ctx, b)

	faultCh := make(chan broadcast.Fault, 8)
	var admitCalls atomic.Int32
	unwantedID := broadcast.ObjectID{1}
	badOfferID := broadcast.ObjectID{2}

	_, err := b.eng.Join("guard", broadcast.TopicConfig{
		Scheme:  testCodedScheme{k: 2, n: 4},
		OnFault: func(f broadcast.Fault) { faultCh <- f },
		Admit: func(_ context.Context, off broadcast.Offer) (time.Time, error) {
			admitCalls.Add(1)
			switch off.ID {
			case unwantedID:
				return time.Time{}, broadcast.ErrNotWanted
			case badOfferID:
				return time.Time{}, broadcast.Invalid(errors.New("forged signature"))
			default:
				return time.Now().Add(5 * time.Second), nil
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	openAndExpectReset := func(name string, head []byte, wantCode wire.Code) {
		t.Helper()
		s, err := rawPeer.OpenUniStream(ctx)
		if err != nil {
			t.Fatalf("%s OpenUniStream: %v", name, err)
		}
		if _, err := s.Write(head); err != nil {
			t.Fatalf("%s Write header: %v", name, err)
		}
		// Never close stream or write body; receiver must reset before reading body!
		// In quic-go, s.Context() cancels with *quic.StreamError when peer sends STOP_SENDING.
		select {
		case <-s.Context().Done():
			cause := context.Cause(s.Context())
			se, ok := errors.AsType[*quic.StreamError](cause)
			if !ok {
				t.Fatalf("%s: expected *quic.StreamError, got %T (%v)", name, cause, cause)
			}
			if got := wire.ParseCode(uint64(se.ErrorCode)); got != wantCode {
				t.Fatalf("%s: reset code = %v, want %v", name, got, wantCode)
			}
		case <-ctx.Done():
			t.Fatalf("%s: receiver did not reset stream before reading body", name)
		}
	}

	validParams := []byte{0, 2, 0, 4}
	badParams := []byte{0, 0, 0, 4} // k=0 invalid geometry

	// 1) Oversized objLen (> MaxObjectSize=1024): rejected before Admit and before body!
	openAndExpectReset("oversized",
		encodeRawShardHead("guard", broadcast.ObjectID{9}, [32]byte{}, 2, 4096, validParams, nil, []byte{0, 0}),
		wire.Refused)
	if f := waitFault(t, ctx, faultCh); f.Kind != broadcast.FaultMalformedWire {
		t.Fatalf("oversized fault = %v, want FaultMalformedWire", f.Kind)
	}
	if admitCalls.Load() != 0 {
		t.Fatalf("Admit called on oversized object")
	}

	// 2) Unknown topic: reset with NotInterested before body!
	openAndExpectReset("unknown-topic",
		encodeRawShardHead("unknown", broadcast.ObjectID{8}, [32]byte{}, 2, 64, validParams, nil, []byte{0, 0}),
		broadcast.NotInterested)
	if admitCalls.Load() != 0 {
		t.Fatalf("Admit called on unknown topic")
	}

	// 3) Invalid shard geometry (k=0): Scheme.Open rejects before Admit and before body!
	openAndExpectReset("bad-geometry",
		encodeRawShardHead("guard", broadcast.ObjectID{7}, [32]byte{}, 2, 64, badParams, nil, []byte{0, 0}),
		wire.Refused)
	if f := waitFault(t, ctx, faultCh); f.Kind != broadcast.FaultMalformedWire {
		t.Fatalf("bad geometry fault = %v, want FaultMalformedWire", f.Kind)
	}
	if admitCalls.Load() != 0 {
		t.Fatalf("Admit called on invalid shard geometry")
	}

	// 4) Admit returns ErrNotWanted: reset with NotInterested before body, ZERO fault!
	openAndExpectReset("unwanted",
		encodeRawShardHead("guard", unwantedID, [32]byte{}, 2, 64, validParams, nil, []byte{0, 0}),
		broadcast.NotInterested)

	// 5) Admit returns Invalid(err): reset with Refused before body, FaultBadOffer emitted!
	openAndExpectReset("bad-offer",
		encodeRawShardHead("guard", badOfferID, [32]byte{}, 2, 64, validParams, nil, []byte{0, 0}),
		wire.Refused)
	if f := waitFault(t, ctx, faultCh); f.Kind != broadcast.FaultBadOffer || f.Object != badOfferID {
		t.Fatalf("bad offer fault = %+v, want FaultBadOffer for badOfferID", f)
	}
	if admitCalls.Load() != 2 {
		t.Fatalf("admitCalls = %d, want 2", admitCalls.Load())
	}
}

func TestTopicPriorityPreemptsLowerPriorityOnBusyPeer(t *testing.T) {
	ctx := testCtx(t)
	// Serialize outbound streams per peer (1 slot) so strict Topic.Priority
	// scheduling is 100% deterministic even on fast loopback links.
	a := newTestNode(t, broadcast.Limits{MaxOutboundPerPeer: 1})
	b := newTestNode(t, broadcast.Limits{})

	lowScheme := testCodedScheme{k: 16, n: 24}
	highScheme := testWholeScheme{hashCommitment: true}

	tLowA, _ := a.eng.Join("low", broadcast.TopicConfig{Scheme: lowScheme, Priority: 0})
	tLowB, _ := b.eng.Join("low", broadcast.TopicConfig{Scheme: lowScheme, Priority: 0})
	tHighA, _ := a.eng.Join("high", broadcast.TopicConfig{Scheme: highScheme, Priority: 10})
	tHighB, _ := b.eng.Join("high", broadcast.TopicConfig{Scheme: highScheme, Priority: 10})

	connectNodes(t, ctx, a, b)
	waitPeers(t, ctx, tLowA, 1)
	waitPeers(t, ctx, tLowB, 1)
	waitPeers(t, ctx, tHighA, 1)
	waitPeers(t, ctx, tHighB, 1)

	// Flood low-priority topic with several multi-piece objects (each has 24 pieces).
	for i := range 3 {
		id, data := makePayload(byte(60+i), 16*1024)
		if err := tLowA.Publish(ctx, broadcast.Object{ID: id, Data: data}, broadcast.PublishOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	// Wait until low-priority starts sending, then publish high-priority object!
	select {
	case <-a.obs.sentCh:
	case <-ctx.Done():
		t.Fatal("timed out waiting for first low-priority send")
	}

	highID, highData := makePayload(99, 1024)
	if err := tHighA.Publish(ctx, broadcast.Object{ID: highID, Data: highData}, broadcast.PublishOptions{}); err != nil {
		t.Fatal(err)
	}
	dHigh, err := tHighB.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if dHigh.ID != highID || !bytes.Equal(dHigh.Data, highData) {
		t.Fatalf("high-priority payload mismatch")
	}

	// Verify high-priority piece was sent before the remaining low-priority backlog finished!
	a.obs.mu.Lock()
	highPos, lowAfter := -1, 0
	for i, ev := range a.obs.sent {
		if ev.topic == "high" && ev.id == highID && highPos < 0 {
			highPos = i
		} else if highPos >= 0 && ev.topic == "low" {
			lowAfter++
		}
	}
	a.obs.mu.Unlock()

	if highPos < 0 {
		t.Fatalf("high-priority send not observed")
	}
	// Wait for at least one low-priority send after high (since 3*24=72 pieces were queued).
	waitUntil(t, ctx, "low-priority continues after high preemption", func() bool {
		a.obs.mu.Lock()
		defer a.obs.mu.Unlock()
		after := 0
		for i := highPos + 1; i < len(a.obs.sent); i++ {
			if a.obs.sent[i].topic == "low" {
				after++
			}
		}
		return after >= 10
	})
}

func TestDatagramEnoughSuppressesTailSendsAndRemembersEarlyEnough(t *testing.T) {
	ctx := testCtx(t)
	a := newTestNode(t, broadcast.Limits{MaxOutboundPerPeer: 1})
	_, rawPeer := newRawBroadcastPeer(t, ctx, a)

	// Subscribe rawPeer to topic "coded".
	ctrl, err := rawPeer.OpenUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ctrlBuf := wire.AppendHeader(nil, 0) // kind=0 Control
	ctrlBuf = frame.Append(ctrlBuf, 1, []byte("coded"))
	if _, err := ctrl.Write(ctrlBuf); err != nil {
		t.Fatal(err)
	}

	scheme := testCodedScheme{k: 2, n: 12}
	tA, err := a.eng.Join("coded", broadcast.TopicConfig{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	waitPeers(t, ctx, tA, 1)

	// Part 1: Early ENOUGH sent BEFORE A even publishes futureID.
	futureID, futureData := makePayload(71, 2048)
	sendRawEnough(t, rawPeer, "coded", futureID)

	// Part 2: Publish probeID under a budget whose burst admits strictly 1 shard
	// (4096 B body + ~476 B header < 5000 B burst) and gates shard 2 in Reserve.
	// That makes tail suppression deterministic: shard 1 is delivered, shard 2
	// parks on the budget, ENOUGH arrives and cancels shard 2, and shards 3..12
	// are never even scheduled.
	probeBudget := schedule.NewBudget(8, 5000)
	probeSpan := schedule.New(ctx, schedule.Options{
		Slot:   1,
		Class:  schedule.ClassDAS,
		Budget: probeBudget,
	})
	defer probeSpan.Cancel()

	probeID, probeData := makePayload(72, 8192)
	if err := tA.Publish(probeSpan.Context(), broadcast.Object{ID: probeID, Data: probeData}, broadcast.PublishOptions{}); err != nil {
		t.Fatal(err)
	}
	// Accept A's control stream first (ignore) and wait for first data shard of probeID.
	gotProbeShard := false
	for !gotProbeShard {
		rs, err := rawPeer.AcceptUniStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		kind, err := wire.ReadHeader(rs)
		if err != nil {
			t.Fatal(err)
		}
		if kind == 0 {
			continue // A's control stream
		}
		_, _ = io.ReadAll(rs)
		gotProbeShard = true
	}
	// Wait until the second shard of probeID is parked in Budget.Reserve so
	// remaining shards (2..11) are provably unscheduled when ENOUGH arrives.
	waitUntil(t, ctx, "second shard of probeID gated on budget", func() bool {
		return probeBudget.Stats().Queued == 1
	})

	// Send ENOUGH for probeID and wait until A has processed it and cancelled
	// the gated shard (which also proves A's readDatagrams loop processed the
	// earlier futureID ENOUGH datagram).
	sendRawEnough(t, rawPeer, "coded", probeID)
	waitUntil(t, ctx, "ENOUGH cancels gated shard of probeID", func() bool {
		return probeBudget.Stats().Cancelled >= 1 &&
			a.obs.outcomeCount("coded", probeID, broadcast.SendCancelled) >= 1
	})

	// Now publish futureID (which received early ENOUGH!) and a fresh marker object.
	if err := tA.Publish(ctx, broadcast.Object{ID: futureID, Data: futureData}, broadcast.PublishOptions{}); err != nil {
		t.Fatal(err)
	}
	markerID, markerData := makePayload(73, 2048)
	if err := tA.Publish(ctx, broadcast.Object{ID: markerID, Data: markerData}, broadcast.PublishOptions{}); err != nil {
		t.Fatal(err)
	}

	// Wait for markerID to be sent to rawPeer; confirm zero shards of futureID
	// were sent and probeID wrote strictly 1 shard with zero further attempts.
	waitUntil(t, ctx, "markerID sent to rawPeer", func() bool {
		return a.obs.sentCount("coded", markerID) >= 1
	})
	if c := a.obs.sentCount("coded", futureID); c != 0 {
		t.Fatalf("early ENOUGH failed: sent %d shards of futureID, want 0", c)
	}
	if w := a.obs.outcomeCount("coded", probeID, broadcast.SendWritten); w != 1 {
		t.Fatalf("ENOUGH tail suppression failed: wrote %d shards of probeID, want 1", w)
	}
	if c := a.obs.sentCount("coded", probeID); c >= 12 {
		t.Fatalf("ENOUGH did not suppress tail sends: sent %d/12 shards", c)
	}
	if st := probeBudget.Stats(); st.Queued != 0 || st.Waits != 0 || st.Cancelled != 1 {
		t.Fatalf("remaining shards were scheduled after ENOUGH: budget stats = %+v, want Queued=0 Waits=0 Cancelled=1", st)
	}
}

func TestPeerReconnectDuringServingWindowReceivesObject(t *testing.T) {
	ctx := testCtx(t)
	a := newTestNode(t, broadcast.Limits{})
	b := newTestNode(t, broadcast.Limits{})

	tA, _ := a.eng.Join("reconn", broadcast.TopicConfig{Scheme: testWholeScheme{hashCommitment: true}})
	tB, _ := b.eng.Join("reconn", broadcast.TopicConfig{Scheme: testWholeScheme{hashCommitment: true}})

	info := connectNodes(t, ctx, a, b)
	waitPeers(t, ctx, tA, 1)
	waitPeers(t, ctx, tB, 1)

	// Disconnect B before publishing.
	if !a.stack.Disconnect(info.ID, info.Conn) {
		t.Fatalf("Disconnect returned false")
	}
	waitUntil(t, ctx, "A drops disconnected peer", func() bool { return len(tA.Peers()) == 0 })
	waitUntil(t, ctx, "B drops disconnected peer", func() bool { return len(tB.Peers()) == 0 })

	// Publish on A while B is disconnected, with a serving window.
	id, data := makePayload(81, 2048)
	if err := tA.Publish(ctx, broadcast.Object{ID: id, Data: data}, broadcast.PublishOptions{
		ServeUntil: time.Now().Add(10 * time.Second),
	}); err != nil {
		t.Fatal(err)
	}

	// Reconnect B during the serving window -> B must receive the object!
	connectNodes(t, ctx, b, a)
	d, err := tB.Receive(ctx)
	if err != nil {
		t.Fatalf("Receive after reconnect: %v", err)
	}
	if d.ID != id || !bytes.Equal(d.Data, data) {
		t.Fatalf("payload mismatch after reconnect")
	}
}

func TestEngineAndStackCloseBothOrdersNoLeak(t *testing.T) {
	for _, stackFirst := range []bool{false, true} {
		name := "EngineBeforeStack"
		if stackFirst {
			name = "StackBeforeEngine"
		}
		t.Run(name, func(t *testing.T) {
			runtime.GC()
			base := runtime.NumGoroutine()

			ctx := testCtx(t)
			a := newTestNode(t, broadcast.Limits{})
			b := newTestNode(t, broadcast.Limits{})
			tA, _ := a.eng.Join("shut", broadcast.TopicConfig{Scheme: testWholeScheme{hashCommitment: true}})
			tB, _ := b.eng.Join("shut", broadcast.TopicConfig{Scheme: testWholeScheme{hashCommitment: true}})
			connectNodes(t, ctx, a, b)
			waitPeers(t, ctx, tA, 1)
			waitPeers(t, ctx, tB, 1)

			id, data := makePayload(91, 512)
			if err := tA.Publish(ctx, broadcast.Object{ID: id, Data: data}, broadcast.PublishOptions{}); err != nil {
				t.Fatal(err)
			}
			d, err := tB.Receive(ctx)
			if err != nil {
				t.Fatal(err)
			}
			_ = d.Accept()

			// Leave a Receive goroutine blocked on tB to verify shutdown unblocks it cleanly.
			recvDone := make(chan error, 1)
			go func() {
				_, err := tB.Receive(ctx)
				recvDone <- err
			}()

			a.close(stackFirst)
			b.close(stackFirst)

			select {
			case err := <-recvDone:
				if !errors.Is(err, broadcast.ErrClosed) {
					t.Fatalf("blocked Receive returned %v, want ErrClosed", err)
				}
			case <-ctx.Done():
				t.Fatal("blocked Receive did not unblock on close")
			}

			waitUntil(t, ctx, "goroutines return to baseline", func() bool {
				runtime.GC()
				return runtime.NumGoroutine() <= base+2
			})
		})
	}
}

// --- Raw wire helpers for adversarial / protocol-level tests ---

func newRawBroadcastPeer(t *testing.T, ctx context.Context, target *testNode) (*ethp2p.Stack, *ethp2p.Peer) {
	t.Helper()
	key, err := identity.GenPrivKey()
	if err != nil {
		t.Fatal(err)
	}
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ep, err := transport.NewEndpoint(key, pc, transport.Interop())
	if err != nil {
		_ = pc.Close()
		t.Fatal(err)
	}
	if err := ep.Start(); err != nil {
		_ = ep.Close()
		_ = pc.Close()
		t.Fatal(err)
	}
	st, err := ethp2p.NewStack(ep, ethp2p.Config{PrivKey: key})
	if err != nil {
		_ = ep.Close()
		_ = pc.Close()
		t.Fatal(err)
	}
	reg, err := st.Register(broadcast.Protocol)
	if err != nil {
		_ = st.Close()
		_ = ep.Close()
		_ = pc.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = st.Close()
		_ = ep.Close()
		_ = pc.Close()
	})
	if _, err := st.Dial(ctx, target.addr, target.stack.PeerID()); err != nil {
		t.Fatalf("raw Dial: %v", err)
	}
	peer, err := reg.AcceptPeer(ctx)
	if err != nil {
		t.Fatalf("raw AcceptPeer: %v", err)
	}
	return st, peer
}

func encodeRawShardHead(topic broadcast.TopicID, objID broadcast.ObjectID, comm [32]byte, schemeID uint8, objLen uint64, params, ev, pieceHdr []byte) []byte {
	var body []byte
	appendB := func(b []byte) {
		body = binary.AppendUvarint(body, uint64(len(b)))
		body = append(body, b...)
	}
	appendB([]byte(topic))
	body = append(body, objID[:]...)
	body = append(body, comm[:]...)
	body = append(body, schemeID)
	body = binary.AppendUvarint(body, objLen)
	appendB(params)
	appendB(ev)
	appendB(pieceHdr)
	return frame.Append(wire.AppendHeader(nil, 2), 1, body)
}

func sendRawShard(t *testing.T, ctx context.Context, p *ethp2p.Peer, topic broadcast.TopicID, m broadcast.Manifest, ev, pieceHdr, pieceBody []byte) {
	t.Helper()
	s, err := p.OpenUniStream(ctx)
	if err != nil {
		t.Fatalf("OpenUniStream: %v", err)
	}
	head := encodeRawShardHead(topic, m.ObjectID, m.Commitment, m.SchemeID, uint64(m.ObjectLength), m.Params, ev, pieceHdr)
	if _, err := s.Write(head); err != nil {
		t.Fatalf("Write head: %v", err)
	}
	if _, err := s.Write(pieceBody); err != nil {
		t.Fatalf("Write body: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close stream: %v", err)
	}
}

func sendRawEnough(t *testing.T, p *ethp2p.Peer, topic broadcast.TopicID, id broadcast.ObjectID) {
	t.Helper()
	var buf []byte
	buf = binary.AppendUvarint(buf, 3)
	buf = binary.AppendUvarint(buf, uint64(len(topic)))
	buf = append(buf, topic...)
	buf = append(buf, id[:]...)
	if err := p.SendDatagram(buf); err != nil {
		t.Fatalf("SendDatagram ENOUGH: %v", err)
	}
}

func waitRecvEvent(t *testing.T, ctx context.Context, ch <-chan recvEvent, topic broadcast.TopicID, id broadcast.ObjectID) recvEvent {
	t.Helper()
	for {
		select {
		case ev := <-ch:
			if ev.topic == topic && ev.id == id {
				return ev
			}
		case <-ctx.Done():
			t.Fatalf("timed out waiting for recvEvent %q/%x", topic, id[:4])
		}
	}
}

func waitFault(t *testing.T, ctx context.Context, ch <-chan broadcast.Fault) broadcast.Fault {
	t.Helper()
	select {
	case f := <-ch:
		return f
	case <-ctx.Done():
		t.Fatalf("timed out waiting for fault")
		return broadcast.Fault{}
	}
}

func TestTopicCloseUnsubscribesAndAllowsRejoin(t *testing.T) {
	ctx := testCtx(t)
	a := newTestNode(t, broadcast.Limits{})
	b := newTestNode(t, broadcast.Limits{})

	tA, err := a.eng.Join("ephemeral", broadcast.TopicConfig{Scheme: testWholeScheme{hashCommitment: true}})
	if err != nil {
		t.Fatal(err)
	}
	tB, err := b.eng.Join("ephemeral", broadcast.TopicConfig{Scheme: testWholeScheme{hashCommitment: true}})
	if err != nil {
		t.Fatal(err)
	}
	// Duplicate Join returns ErrDuplicate.
	if _, err := b.eng.Join("ephemeral", broadcast.TopicConfig{Scheme: testWholeScheme{hashCommitment: true}}); !errors.Is(err, broadcast.ErrDuplicate) {
		t.Fatalf("duplicate Join = %v, want ErrDuplicate", err)
	}

	connectNodes(t, ctx, a, b)
	waitPeers(t, ctx, tA, 1)
	waitPeers(t, ctx, tB, 1)

	if err := tB.Close(); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, ctx, "A observes B Unsub", func() bool { return len(tA.Peers()) == 0 })

	// Rejoin same topic ID on B cleanly.
	tB2, err := b.eng.Join("ephemeral", broadcast.TopicConfig{Scheme: testWholeScheme{hashCommitment: true}})
	if err != nil {
		t.Fatalf("rejoin after Close: %v", err)
	}
	waitPeers(t, ctx, tA, 1)
	waitPeers(t, ctx, tB2, 1)

	id, data := makePayload(105, 512)
	if err := tA.Publish(ctx, broadcast.Object{ID: id, Data: data}, broadcast.PublishOptions{}); err != nil {
		t.Fatal(err)
	}
	d, err := tB2.Receive(ctx)
	if err != nil || d.ID != id || !bytes.Equal(d.Data, data) {
		t.Fatalf("Receive after rejoin failed: d=%v err=%v", d, err)
	}
}

func TestEnoughCooldownAndMalformedWireFrames(t *testing.T) {
	ctx := testCtx(t)
	b := newTestNode(t, broadcast.Limits{})
	_, rawPeer := newRawBroadcastPeer(t, ctx, b)

	scheme := testCodedScheme{k: 2, n: 6}
	tB, err := b.eng.Join("cool", broadcast.TopicConfig{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}

	// Open raw control stream and subscribe to "cool".
	ctrl1, err := rawPeer.OpenUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ctrl1.Write(frame.Append(wire.AppendHeader(nil, 0), 1, []byte("cool"))); err != nil {
		t.Fatal(err)
	}
	waitPeers(t, ctx, tB, 1)

	// Duplicate control stream must be reset with wire.ControlViolation.
	ctrl2, err := rawPeer.OpenUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ctrl2.Write(wire.AppendHeader(nil, 0)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ctrl2.Context().Done():
		se, ok := errors.AsType[*quic.StreamError](context.Cause(ctrl2.Context()))
		if !ok || wire.ParseCode(uint64(se.ErrorCode)) != wire.ControlViolation {
			t.Fatalf("duplicate control reset = %v, want ControlViolation", context.Cause(ctrl2.Context()))
		}
	case <-ctx.Done():
		t.Fatal("duplicate control stream was not reset")
	}

	// Unknown stream kind must be reset with wire.BadHeader.
	badKind, err := rawPeer.OpenUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := badKind.Write(wire.AppendHeader(nil, 99)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-badKind.Context().Done():
		se, ok := errors.AsType[*quic.StreamError](context.Cause(badKind.Context()))
		if !ok || wire.ParseCode(uint64(se.ErrorCode)) != wire.BadHeader {
			t.Fatalf("unknown kind reset = %v, want BadHeader", context.Cause(badKind.Context()))
		}
	case <-ctx.Done():
		t.Fatal("unknown kind stream was not reset")
	}

	// Oversized ShardHead (> 32 KiB) must be reset before reading payload.
	bigHead, err := rawPeer.OpenUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	headPrefix := frame.AppendHead(wire.AppendHeader(nil, 2), 1, (32<<10)+1)
	if _, err := bigHead.Write(headPrefix); err != nil {
		t.Fatal(err)
	}
	select {
	case <-bigHead.Context().Done():
		se, ok := errors.AsType[*quic.StreamError](context.Cause(bigHead.Context()))
		if !ok || wire.ParseCode(uint64(se.ErrorCode)) != wire.Refused {
			t.Fatalf("oversized head reset = %v, want Refused", context.Cause(bigHead.Context()))
		}
	case <-ctx.Done():
		t.Fatal("oversized ShardHead was not reset")
	}

	// ENOUGH cooldown test: send shards 0 and 1 -> B immediately sends 1 ENOUGH datagram.
	id, data := makePayload(111, 2048)
	m, encSess, err := scheme.Encode(id, data)
	if err != nil {
		t.Fatal(err)
	}
	type rawPiece struct{ hdr, body []byte }
	pieces := make([]rawPiece, 6)
	for i := range 6 {
		hdr, body, ok := encSess.Next(888)
		if !ok {
			t.Fatalf("missing shard %d", i)
		}
		pieces[i] = rawPiece{hdr: hdr, body: body}
	}
	sendRawShard(t, ctx, rawPeer, "cool", m, nil, pieces[0].hdr, pieces[0].body)
	sendRawShard(t, ctx, rawPeer, "cool", m, nil, pieces[1].hdr, pieces[1].body)

	// Receive first ENOUGH datagram.
	dg, err := rawPeer.ReceiveDatagram(ctx)
	if err != nil {
		t.Fatalf("ReceiveDatagram initial ENOUGH: %v", err)
	}
	var wantDG []byte
	wantDG = binary.AppendUvarint(wantDG, 3)
	wantDG = binary.AppendUvarint(wantDG, uint64(len("cool")))
	wantDG = append(wantDG, "cool"...)
	wantDG = append(wantDG, id[:]...)
	if !bytes.Equal(dg, wantDG) {
		t.Fatalf("initial ENOUGH datagram mismatch: got %x want %x", dg, wantDG)
	}

	// Send 3 late shards immediately within 100ms cooldown -> zero extra ENOUGH datagrams.
	for i := 2; i < 5; i++ {
		sendRawShard(t, ctx, rawPeer, "cool", m, nil, pieces[i].hdr, pieces[i].body)
	}
	cdCtx, cancelCD := context.WithTimeout(ctx, 40*time.Millisecond)
	if extra, err := rawPeer.ReceiveDatagram(cdCtx); err == nil {
		cancelCD()
		t.Fatalf("unexpected ENOUGH during 100ms cooldown: %x", extra)
	}
	cancelCD()

	// Wait past the 100ms cooldown and send shard 5 -> B fires a re-hint ENOUGH!
	timer := time.NewTimer(80 * time.Millisecond)
	select {
	case <-timer.C:
	case <-ctx.Done():
		timer.Stop()
		t.Fatal(ctx.Err())
	}
	sendRawShard(t, ctx, rawPeer, "cool", m, nil, pieces[5].hdr, pieces[5].body)
	dg2, err := rawPeer.ReceiveDatagram(ctx)
	if err != nil {
		t.Fatalf("ReceiveDatagram re-hint ENOUGH after cooldown: %v", err)
	}
	if !bytes.Equal(dg2, wantDG) {
		t.Fatalf("re-hint ENOUGH datagram mismatch")
	}
}

func TestLocalPublishUpgradesInProgressReceive(t *testing.T) {
	ctx := testCtx(t)
	b := newTestNode(t, broadcast.Limits{})
	c := newTestNode(t, broadcast.Limits{})
	_, rawPeer := newRawBroadcastPeer(t, ctx, b)

	scheme := testCodedScheme{k: 4, n: 6}
	tB, _ := b.eng.Join("upg", broadcast.TopicConfig{Scheme: scheme, Relay: broadcast.AfterValidation})
	tC, _ := c.eng.Join("upg", broadcast.TopicConfig{Scheme: scheme, Relay: broadcast.AfterValidation})
	connectNodes(t, ctx, b, c)
	subscribeRawPeer(t, ctx, rawPeer, "upg")
	waitPeers(t, ctx, tB, 2)
	waitPeers(t, ctx, tC, 1)

	id, data := makePayload(121, 4096)
	m, encSess, err := scheme.Encode(id, data)
	if err != nil {
		t.Fatal(err)
	}
	hdr0, body0, _ := encSess.Next(777)

	// Send only 1/4 shard to B so B has an in-progress sessReceiving session.
	sendRawShard(t, ctx, rawPeer, "upg", m, nil, hdr0, body0)
	waitRecvEvent(t, ctx, b.obs.recvCh, "upg", id)

	// Local app now publishes the full object with matching (ID, Commitment) on B.
	if err := tB.Publish(ctx, broadcast.Object{ID: id, Data: data}, broadcast.PublishOptions{}); err != nil {
		t.Fatalf("Publish upgrade: %v", err)
	}
	// C must receive all shards and reconstruct the full object from B!
	dC, err := tC.Receive(ctx)
	if err != nil {
		t.Fatalf("Receive C after Publish upgrade: %v", err)
	}
	if dC.ID != id || !bytes.Equal(dC.Data, data) {
		t.Fatalf("C payload mismatch after Publish upgrade")
	}
}

func subscribeRawPeer(t *testing.T, ctx context.Context, p *ethp2p.Peer, topics ...broadcast.TopicID) *quic.SendStream {
	t.Helper()
	ctrl, err := p.OpenUniStream(ctx)
	if err != nil {
		t.Fatalf("open raw control stream: %v", err)
	}
	buf := wire.AppendHeader(nil, 0)
	for _, topic := range topics {
		buf = frame.Append(buf, 1, []byte(topic))
	}
	if _, err := ctrl.Write(buf); err != nil {
		t.Fatalf("write raw SUB frames: %v", err)
	}
	return ctrl
}

func TestJoinRejectsVerifiedCutThroughWithNilAdmit(t *testing.T) {
	a := newTestNode(t, broadcast.Limits{})
	if _, err := a.eng.Join("cut-nil", broadcast.TopicConfig{
		Scheme: testCodedScheme{k: 2, n: 4},
		Relay:  broadcast.VerifiedCutThrough,
	}); err == nil {
		t.Fatal("Join succeeded for VerifiedCutThrough with nil Admit, want error")
	}
	// AfterValidation with nil Admit still succeeds (default 30s TTL).
	if _, err := a.eng.Join("av-nil", broadcast.TopicConfig{
		Scheme: testWholeScheme{hashCommitment: true},
		Relay:  broadcast.AfterValidation,
	}); err != nil {
		t.Fatalf("Join AfterValidation with nil Admit: %v", err)
	}
}

func TestExpiredAndRetiredDeliveriesReleaseActorReference(t *testing.T) {
	ctx := testCtx(t)
	a := newTestNode(t, broadcast.Limits{})
	b := newTestNode(t, broadcast.Limits{})

	var shortID broadcast.ObjectID
	var idMu sync.Mutex
	tA, _ := a.eng.Join("rel", broadcast.TopicConfig{Scheme: testWholeScheme{hashCommitment: true}})
	tB, _ := b.eng.Join("rel", broadcast.TopicConfig{
		Scheme: testWholeScheme{hashCommitment: true},
		Admit: func(_ context.Context, off broadcast.Offer) (time.Time, error) {
			idMu.Lock()
			isShort := off.ID == shortID
			idMu.Unlock()
			if isShort {
				return time.Now().Add(40 * time.Millisecond), nil
			}
			return time.Now().Add(15 * time.Second), nil
		},
	})
	connectNodes(t, ctx, a, b)
	waitPeers(t, ctx, tA, 1)
	waitPeers(t, ctx, tB, 1)

	// 1) Dropped expired Delivery must be GC-collectible immediately after expiry.
	idDrop, dataDrop := makePayload(131, 64<<10)
	idMu.Lock()
	shortID = idDrop
	idMu.Unlock()
	if err := tA.Publish(ctx, broadcast.Object{ID: idDrop, Data: dataDrop}, broadcast.PublishOptions{}); err != nil {
		t.Fatal(err)
	}
	var wp weak.Pointer[byte]
	func() {
		d, err := tB.Receive(ctx)
		if err != nil {
			t.Fatal(err)
		}
		wp = weak.Make(&d.Data[0])
	}()
	waitUntil(t, ctx, "dropped delivery expired", func() bool {
		return tB.Stats().ExpiredUnresolved == 1 && tB.Stats().UnresolvedDeliveries == 0
	})
	waitUntil(t, ctx, "expired delivery payload reclaimed by GC", func() bool {
		runtime.GC()
		return wp.Value() == nil
	})

	// 2) Retired Delivery still reports ErrRetired on Accept and keeps Data intact for caller.
	idRet, dataRet := makePayload(132, 64<<10)
	if err := tA.Publish(ctx, broadcast.Object{ID: idRet, Data: dataRet}, broadcast.PublishOptions{}); err != nil {
		t.Fatal(err)
	}
	dRet, err := tB.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	tB.Retire(idRet)
	if st := tB.Stats(); st.UnresolvedDeliveries != 0 || st.ActiveSessions != 0 {
		t.Fatalf("unexpected stats after Retire: %+v", st)
	}
	if err := dRet.Accept(); !errors.Is(err, broadcast.ErrRetired) {
		t.Fatalf("Accept after Retire = %v, want ErrRetired", err)
	}
	if !bytes.Equal(dRet.Data, dataRet) {
		t.Fatal("retired delivery Data corrupted")
	}
}

func TestReceiveCancelRaceNeverExceedsMaxPendingOrMaxBytes(t *testing.T) {
	ctx := testCtx(t)
	a := newTestNode(t, broadcast.Limits{})
	b := newTestNode(t, broadcast.Limits{})

	const objSize = 1024
	tA, _ := a.eng.Join("racebp", broadcast.TopicConfig{Scheme: testWholeScheme{hashCommitment: true}})
	tB, _ := b.eng.Join("racebp", broadcast.TopicConfig{
		Scheme:     testWholeScheme{hashCommitment: true},
		MaxPending: 1,
		MaxBytes:   objSize,
	})
	connectNodes(t, ctx, a, b)
	waitPeers(t, ctx, tA, 1)
	waitPeers(t, ctx, tB, 1)

	for iter := range 25 {
		rctx, rcancel := context.WithCancel(ctx)
		recvDone := make(chan *broadcast.Delivery, 1)
		go func() {
			d, err := tB.Receive(rctx)
			if err != nil {
				recvDone <- nil
				return
			}
			recvDone <- d
		}()

		id1, d1 := makePayload(byte(iter*2+1), objSize)
		id2, d2 := makePayload(byte(iter*2+2), objSize)
		if err := tA.Publish(ctx, broadcast.Object{ID: id1, Data: d1}, broadcast.PublishOptions{}); err != nil {
			t.Fatal(err)
		}
		rcancel()
		if err := tA.Publish(ctx, broadcast.Object{ID: id2, Data: d2}, broadcast.PublishOptions{}); err != nil {
			t.Fatal(err)
		}

		got := <-recvDone
		for range 5 {
			st := tB.Stats()
			if st.PendingDeliveries > 1 || st.PendingBytes > objSize {
				t.Fatalf("iter %d over-admitted: PendingDeliveries=%d PendingBytes=%d", iter, st.PendingDeliveries, st.PendingBytes)
			}
		}

		if got != nil {
			got.Ignore()
		}
		waitUntil(t, ctx, "at least one delivery processed or pending", func() bool {
			return got != nil || tB.Stats().PendingDeliveries > 0
		})
		for tB.Stats().PendingDeliveries > 0 {
			d, err := tB.Receive(ctx)
			if err != nil {
				t.Fatal(err)
			}
			d.Ignore()
		}
		tA.Retire(id1)
		tA.Retire(id2)
		tB.Retire(id1)
		tB.Retire(id2)
	}
}

func TestBodyReadDeadlineAndTopicCloseCancelsStalledStream(t *testing.T) {
	t.Run("ServeUntilBoundsBodyDeadline", func(t *testing.T) {
		ctx := testCtx(t)
		b := newTestNode(t, broadcast.Limits{})
		_, rawPeer := newRawBroadcastPeer(t, ctx, b)

		tB, err := b.eng.Join("dl", broadcast.TopicConfig{
			Scheme: testWholeScheme{hashCommitment: true},
			Admit: func(context.Context, broadcast.Offer) (time.Time, error) {
				return time.Now().Add(60 * time.Millisecond), nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		subscribeRawPeer(t, ctx, rawPeer, "dl")
		waitPeers(t, ctx, tB, 1)

		id, data := makePayload(141, 4096)
		s, err := rawPeer.OpenUniStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var body []byte
		body = binary.AppendUvarint(body, uint64(len("dl")))
		body = append(body, "dl"...)
		body = append(body, id[:]...)
		body = binary.AppendUvarint(body, uint64(len(data)))
		body = binary.AppendUvarint(body, 0)
		head := frame.Append(wire.AppendHeader(nil, 1), 1, body)
		if _, err := s.Write(head); err != nil {
			t.Fatal(err)
		}

		dlCtx, dlCancel := context.WithTimeout(ctx, 2*time.Second)
		defer dlCancel()
		select {
		case <-s.Context().Done():
			se, ok := errors.AsType[*quic.StreamError](context.Cause(s.Context()))
			if !ok || wire.ParseCode(uint64(se.ErrorCode)) != wire.Timeout {
				t.Fatalf("stalled body cancel = %v, want wire.Timeout", context.Cause(s.Context()))
			}
		case <-dlCtx.Done():
			t.Fatal("stalled body stream did not time out at serveUntil")
		}
	})

	t.Run("TopicCloseCancelsStalledBodyRead", func(t *testing.T) {
		ctx := testCtx(t)
		b := newTestNode(t, broadcast.Limits{})
		_, rawPeer := newRawBroadcastPeer(t, ctx, b)

		admitEntered := make(chan struct{}, 1)
		tB, err := b.eng.Join("dlclose", broadcast.TopicConfig{
			Scheme: testWholeScheme{hashCommitment: true},
			Admit: func(context.Context, broadcast.Offer) (time.Time, error) {
				select {
				case admitEntered <- struct{}{}:
				default:
				}
				return time.Now().Add(30 * time.Second), nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		subscribeRawPeer(t, ctx, rawPeer, "dlclose")
		waitPeers(t, ctx, tB, 1)

		id, data := makePayload(142, 4096)
		s, err := rawPeer.OpenUniStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var body []byte
		body = binary.AppendUvarint(body, uint64(len("dlclose")))
		body = append(body, "dlclose"...)
		body = append(body, id[:]...)
		body = binary.AppendUvarint(body, uint64(len(data)))
		body = binary.AppendUvarint(body, 0)
		head := frame.Append(wire.AppendHeader(nil, 1), 1, body)
		if _, err := s.Write(head); err != nil {
			t.Fatal(err)
		}
		<-admitEntered

		if err := tB.Close(); err != nil {
			t.Fatal(err)
		}
		select {
		case <-s.Context().Done():
			se, ok := errors.AsType[*quic.StreamError](context.Cause(s.Context()))
			if !ok || wire.ParseCode(uint64(se.ErrorCode)) != broadcast.NotInterested {
				t.Fatalf("Topic.Close body cancel = %v, want NotInterested", context.Cause(s.Context()))
			}
		case <-ctx.Done():
			t.Fatal("Topic.Close did not cancel stalled body stream")
		}
	})
}

type gatedVerifyScheme struct {
	base     testWholeScheme
	entered  chan struct{}
	release  chan struct{}
	addCalls *atomic.Int32
}

func (s gatedVerifyScheme) ID() uint8 { return s.base.ID() }
func (s gatedVerifyScheme) Encode(id broadcast.ObjectID, data []byte) (broadcast.Manifest, broadcast.Session, error) {
	return s.base.Encode(id, data)
}
func (s gatedVerifyScheme) Open(m broadcast.Manifest) (broadcast.Session, error) {
	inner, err := s.base.Open(m)
	if err != nil {
		return nil, err
	}
	return &gatedVerifySession{Session: inner, entered: s.entered, release: s.release, addCalls: s.addCalls}, nil
}

type gatedVerifySession struct {
	broadcast.Session
	entered  chan struct{}
	release  chan struct{}
	addCalls *atomic.Int32
}

func (s *gatedVerifySession) Verify(header, body []byte) (broadcast.Piece, error) {
	select {
	case s.entered <- struct{}{}:
	default:
	}
	<-s.release
	return s.Session.Verify(header, body)
}

func (s *gatedVerifySession) Add(from broadcast.PeerKey, p broadcast.Piece) (broadcast.Verdict, bool) {
	s.addCalls.Add(1)
	return s.Session.Add(from, p)
}

func TestStaleInboundAdmitAndVerifyFencedOnPeerDisconnect(t *testing.T) {
	t.Run("StaleAdmitDropsAndReleasesReservation", func(t *testing.T) {
		ctx := testCtx(t)
		b := newTestNode(t, broadcast.Limits{})
		a := newTestNode(t, broadcast.Limits{})
		rawStack, rawPeer := newRawBroadcastPeer(t, ctx, b)

		admitEntered := make(chan struct{}, 1)
		admitRelease := make(chan struct{})
		rawID := rawStack.PeerID()

		tB, err := b.eng.Join("fence", broadcast.TopicConfig{
			Scheme:     testWholeScheme{hashCommitment: true},
			MaxPending: 1,
			Admit: func(_ context.Context, off broadcast.Offer) (time.Time, error) {
				if off.From == rawID {
					admitEntered <- struct{}{}
					<-admitRelease
				}
				return time.Now().Add(10 * time.Second), nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		subscribeRawPeer(t, ctx, rawPeer, "fence")
		waitPeers(t, ctx, tB, 1)

		idStale, dataStale := makePayload(151, 512)
		s, err := rawPeer.OpenUniStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var body []byte
		body = binary.AppendUvarint(body, uint64(len("fence")))
		body = append(body, "fence"...)
		body = append(body, idStale[:]...)
		body = binary.AppendUvarint(body, uint64(len(dataStale)))
		body = binary.AppendUvarint(body, 0)
		if _, err := s.Write(frame.Append(wire.AppendHeader(nil, 1), 1, body)); err != nil {
			t.Fatal(err)
		}
		<-admitEntered

		_ = rawStack.Close()
		waitUntil(t, ctx, "rawPeer disconnected on B", func() bool {
			return len(b.stack.Peers()) == 0
		})
		close(admitRelease)

		tA, _ := a.eng.Join("fence", broadcast.TopicConfig{Scheme: testWholeScheme{hashCommitment: true}})
		connectNodes(t, ctx, a, b)
		waitPeers(t, ctx, tA, 1)
		waitPeers(t, ctx, tB, 1)

		idGood, dataGood := makePayload(152, 512)
		if err := tA.Publish(ctx, broadcast.Object{ID: idGood, Data: dataGood}, broadcast.PublishOptions{}); err != nil {
			t.Fatal(err)
		}
		d, err := tB.Receive(ctx)
		if err != nil || d.ID != idGood || !bytes.Equal(d.Data, dataGood) {
			t.Fatalf("expected healthy delivery after stale Admit fenced: d=%v err=%v", d, err)
		}
		if st := tB.Stats(); st.RefusedOverloaded != 0 {
			t.Fatalf("stale Admit leaked reservation: RefusedOverloaded=%d", st.RefusedOverloaded)
		}
	})

	t.Run("StaleVerifySkipsSessionAdd", func(t *testing.T) {
		ctx := testCtx(t)
		b := newTestNode(t, broadcast.Limits{})
		rawStack, rawPeer := newRawBroadcastPeer(t, ctx, b)

		entered := make(chan struct{}, 1)
		release := make(chan struct{})
		var addCalls atomic.Int32
		sc := gatedVerifyScheme{
			base:     testWholeScheme{hashCommitment: true},
			entered:  entered,
			release:  release,
			addCalls: &addCalls,
		}
		tB, err := b.eng.Join("fencev", broadcast.TopicConfig{Scheme: sc})
		if err != nil {
			t.Fatal(err)
		}
		subscribeRawPeer(t, ctx, rawPeer, "fencev")
		waitPeers(t, ctx, tB, 1)

		id, data := makePayload(153, 512)
		s, err := rawPeer.OpenUniStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var body []byte
		body = binary.AppendUvarint(body, uint64(len("fencev")))
		body = append(body, "fencev"...)
		body = append(body, id[:]...)
		body = binary.AppendUvarint(body, uint64(len(data)))
		body = binary.AppendUvarint(body, 0)
		if _, err := s.Write(frame.Append(wire.AppendHeader(nil, 1), 1, body)); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Write(data); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}

		<-entered
		_ = rawStack.Close()
		waitUntil(t, ctx, "rawPeer connection closed on B", func() bool {
			return len(b.stack.Peers()) == 0
		})
		close(release)

		waitUntil(t, ctx, "B drops stale peer", func() bool {
			return len(tB.Peers()) == 0
		})
		_ = tB.Stats()
		if n := addCalls.Load(); n != 0 {
			t.Fatalf("stale Verify called Session.Add %d times, want 0", n)
		}
	})
}

func TestInboundPieceBeforeRemoteSubscribeDelivered(t *testing.T) {
	ctx := testCtx(t)
	b := newTestNode(t, broadcast.Limits{})
	_, rawPeer := newRawBroadcastPeer(t, ctx, b)

	tB, err := b.eng.Join("unsub-in", broadcast.TopicConfig{Scheme: testWholeScheme{hashCommitment: true}})
	if err != nil {
		t.Fatal(err)
	}
	// Do NOT send SUBSCRIBE from rawPeer: in QUIC, data uni streams can arrive
	// before the remote peer's SUBSCRIBE control frame is processed.
	id, data := makePayload(154, 512)
	s, err := rawPeer.OpenUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var body []byte
	body = binary.AppendUvarint(body, uint64(len("unsub-in")))
	body = append(body, "unsub-in"...)
	body = append(body, id[:]...)
	body = binary.AppendUvarint(body, uint64(len(data)))
	body = binary.AppendUvarint(body, 0)
	if _, err := s.Write(frame.Append(wire.AppendHeader(nil, 1), 1, body)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	d, err := tB.Receive(ctx)
	if err != nil {
		t.Fatalf("Receive from peer before SUBSCRIBE failed: %v", err)
	}
	if d.ID != id || !bytes.Equal(d.Data, data) {
		t.Fatalf("payload mismatch")
	}
	if err := d.Accept(); err != nil {
		t.Fatalf("Accept: %v", err)
	}
}

func TestStopSendingNotInterestedSuppressesRetriesAndEnoughReportsCancelled(t *testing.T) {
	t.Run("NotInterestedSuppressesObject", func(t *testing.T) {
		ctx := testCtx(t)
		a := newTestNode(t, broadcast.Limits{MaxOutboundPerPeer: 1})
		_, rawPeer := newRawBroadcastPeer(t, ctx, a)

		scheme := testCodedScheme{k: 4, n: 12}
		tA, err := a.eng.Join("ni", broadcast.TopicConfig{Scheme: scheme})
		if err != nil {
			t.Fatal(err)
		}
		subscribeRawPeer(t, ctx, rawPeer, "ni")
		waitPeers(t, ctx, tA, 1)

		declinedID, declinedData := makePayload(161, 4*(128<<10))
		if err := tA.Publish(ctx, broadcast.Object{ID: declinedID, Data: declinedData}, broadcast.PublishOptions{}); err != nil {
			t.Fatal(err)
		}

		acceptedData := make(chan struct{}, 16)
		go func() {
			for {
				rs, err := rawPeer.AcceptUniStream(ctx)
				if err != nil {
					return
				}
				kind, err := wire.ReadHeader(rs)
				if err != nil {
					continue
				}
				if kind == 0 {
					continue
				}
				rs.CancelRead(quic.StreamErrorCode(broadcast.NotInterested.Wire()))
				select {
				case acceptedData <- struct{}{}:
				default:
				}
			}
		}()

		select {
		case <-acceptedData:
		case <-ctx.Done():
			t.Fatal("timed out waiting for first shard")
		}
		waitUntil(t, ctx, "A observes SendCancelled from NotInterested", func() bool {
			a.obs.mu.Lock()
			defer a.obs.mu.Unlock()
			for _, ev := range a.obs.sent {
				if ev.topic == "ni" && ev.id == declinedID && ev.outcome == broadcast.SendCancelled {
					return true
				}
			}
			return false
		})

		markerID, markerData := makePayload(162, 1024)
		if err := tA.Publish(ctx, broadcast.Object{ID: markerID, Data: markerData}, broadcast.PublishOptions{}); err != nil {
			t.Fatal(err)
		}
		waitUntil(t, ctx, "markerID sent", func() bool {
			return a.obs.sentCount("ni", markerID) >= 1
		})
		if c := a.obs.sentCount("ni", declinedID); c >= 6 {
			t.Fatalf("sender kept retrying after STOP_SENDING(NotInterested): sent %d/12 shards", c)
		}
	})

	t.Run("EnoughReportsSendCancelled", func(t *testing.T) {
		ctx := testCtx(t)
		a := newTestNode(t, broadcast.Limits{MaxOutboundPerPeer: 1})
		_, rawPeer := newRawBroadcastPeer(t, ctx, a)

		scheme := testCodedScheme{k: 4, n: 12}
		tA, err := a.eng.Join("en", broadcast.TopicConfig{Scheme: scheme})
		if err != nil {
			t.Fatal(err)
		}
		subscribeRawPeer(t, ctx, rawPeer, "en")
		waitPeers(t, ctx, tA, 1)

		objID, objData := makePayload(163, 4*(512<<10))
		if err := tA.Publish(ctx, broadcast.Object{ID: objID, Data: objData}, broadcast.PublishOptions{}); err != nil {
			t.Fatal(err)
		}
		for {
			rs, err := rawPeer.AcceptUniStream(ctx)
			if err != nil {
				t.Fatal(err)
			}
			kind, err := wire.ReadHeader(rs)
			if err != nil {
				t.Fatal(err)
			}
			if kind != 0 {
				break
			}
		}
		sendRawEnough(t, rawPeer, "en", objID)

		waitUntil(t, ctx, "ENOUGH cancels in-flight send as SendCancelled", func() bool {
			a.obs.mu.Lock()
			defer a.obs.mu.Unlock()
			for _, ev := range a.obs.sent {
				if ev.topic == "en" && ev.id == objID {
					if ev.outcome == broadcast.SendRemoteRedundant {
						t.Errorf("ENOUGH reported SendRemoteRedundant, want SendCancelled")
					}
					if ev.outcome == broadcast.SendCancelled {
						return true
					}
				}
			}
			return false
		})
	})
}

func TestTopicCloseDrainsQueuedFaults(t *testing.T) {
	ctx := testCtx(t)
	b := newTestNode(t, broadcast.Limits{})
	_, rawPeer := newRawBroadcastPeer(t, ctx, b)

	firstEntered := make(chan struct{}, 1)
	release := make(chan struct{})
	var faultCount atomic.Int32
	tB, err := b.eng.Join("fdrain", broadcast.TopicConfig{
		Scheme: testWholeScheme{hashCommitment: true},
		OnFault: func(broadcast.Fault) {
			if faultCount.Add(1) == 1 {
				firstEntered <- struct{}{}
				<-release
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	subscribeRawPeer(t, ctx, rawPeer, "fdrain")
	waitPeers(t, ctx, tB, 1)

	for i := range 3 {
		s, err := rawPeer.OpenUniStream(ctx)
		if err != nil {
			t.Fatal(err)
		}
		head := encodeRawShardHead("fdrain", broadcast.ObjectID{byte(i + 1)}, [32]byte{}, 99, 64, nil, nil, nil)
		if _, err := s.Write(head); err != nil {
			t.Fatal(err)
		}
		select {
		case <-s.Context().Done():
		case <-ctx.Done():
			t.Fatalf("fault stream %d not reset", i)
		}
	}
	<-firstEntered

	closeDone := make(chan error, 1)
	go func() { closeDone <- tB.Close() }()
	close(release)
	if err := <-closeDone; err != nil {
		t.Fatal(err)
	}
	if got := faultCount.Load(); got != 3 {
		t.Fatalf("Close drained %d faults, want 3", got)
	}
}

func TestHeaderFloodCannotStarveHonestDeliveryOrVerifyWorkers(t *testing.T) {
	for _, subscribed := range []bool{false, true} {
		name := "UnsubscribedAttacker"
		wantCap := 1
		if subscribed {
			name = "SubscribedAttacker"
			wantCap = 4
		}
		t.Run(name, func(t *testing.T) {
			ctx := testCtx(t)
			target := newTestNode(t, broadcast.Limits{MaxVerifyWorkers: 4})
			honest := newTestNode(t, broadcast.Limits{})
			_, attacker := newRawBroadcastPeer(t, ctx, target)

			const topicID broadcast.TopicID = "flood"
			tTarget, err := target.eng.Join(topicID, broadcast.TopicConfig{
				Scheme:     testWholeScheme{hashCommitment: true},
				MaxPending: 32,
				MaxBytes:   4 << 20,
			})
			if err != nil {
				t.Fatal(err)
			}
			tHonest, err := honest.eng.Join(topicID, broadcast.TopicConfig{
				Scheme: testWholeScheme{hashCommitment: true},
			})
			if err != nil {
				t.Fatal(err)
			}
			connectNodes(t, ctx, honest, target)
			if subscribed {
				subscribeRawPeer(t, ctx, attacker, topicID)
				waitPeers(t, ctx, tTarget, 2)
			} else {
				waitPeers(t, ctx, tTarget, 1)
			}
			waitPeers(t, ctx, tHonest, 1)

			// Attacker opens 30 header-only streams (small declared body, never sends body).
			stalled := make([]*quic.SendStream, 0, 30)
			for i := range 30 {
				s, err := attacker.OpenUniStream(ctx)
				if err != nil {
					t.Fatal(err)
				}
				var objID broadcast.ObjectID
				objID[0] = byte(i + 1)
				objID[31] = 0xEE
				var body []byte
				body = binary.AppendUvarint(body, uint64(len(topicID)))
				body = append(body, topicID...)
				body = append(body, objID[:]...)
				body = binary.AppendUvarint(body, 128)
				body = binary.AppendUvarint(body, 0)
				if _, err := s.Write(frame.Append(wire.AppendHeader(nil, 1), 1, body)); err != nil {
					t.Fatal(err)
				}
				stalled = append(stalled, s)
			}

			// Excess streams beyond the per-peer unverified cap must be refused quickly.
			waitUntil(t, ctx, "excess attacker header-only streams refused", func() bool {
				return tTarget.Stats().RefusedOverloaded >= uint64(30-wantCap)
			})
			if active := tTarget.Stats().ActiveSessions; active > wantCap {
				t.Fatalf("attacker squatted %d ActiveSessions, want <= %d", active, wantCap)
			}

			// Honest publisher must deliver rapidly despite attacker's stalled bodies
			// holding all wantCap slots (proves verifySem is not held across body reads
			// and MaxPending is not exhausted).
			id, data := makePayload(181, 2048)
			if err := tHonest.Publish(ctx, broadcast.Object{ID: id, Data: data}, broadcast.PublishOptions{}); err != nil {
				t.Fatal(err)
			}
			recvCtx, cancelRecv := context.WithTimeout(ctx, 2*time.Second)
			defer cancelRecv()
			d, err := tTarget.Receive(recvCtx)
			if err != nil {
				t.Fatalf("honest Receive starved by header flood: %v", err)
			}
			if d.ID != id || !bytes.Equal(d.Data, data) {
				t.Fatalf("honest payload mismatch")
			}
			if err := d.Accept(); err != nil {
				t.Fatalf("honest Accept: %v", err)
			}

			// Aborting attacker's stalled streams must drop its zero-supplier sessions immediately.
			for _, s := range stalled {
				s.CancelWrite(1)
			}
			waitUntil(t, ctx, "aborted attacker sessions released immediately", func() bool {
				// Only the honest accepted session should remain active.
				return tTarget.Stats().ActiveSessions == 1
			})
		})
	}
}

func TestRemoteEngineCloseDetachesPeerWithoutOutboundSpin(t *testing.T) {
	t.Run("EngineCloseDetachesCleanly", func(t *testing.T) {
		ctx := testCtx(t)
		a := newTestNode(t, broadcast.Limits{})
		b := newTestNode(t, broadcast.Limits{})

		tA, err := a.eng.Join("spin", broadcast.TopicConfig{Scheme: testCodedScheme{k: 4, n: 12}})
		if err != nil {
			t.Fatal(err)
		}
		tB, err := b.eng.Join("spin", broadcast.TopicConfig{Scheme: testCodedScheme{k: 4, n: 12}})
		if err != nil {
			t.Fatal(err)
		}
		connectNodes(t, ctx, a, b)
		waitPeers(t, ctx, tA, 1)
		waitPeers(t, ctx, tB, 1)

		// Close B's broadcast engine while leaving B's Stack/QUIC connection alive.
		if err := b.eng.Close(); err != nil {
			t.Fatalf("b.eng.Close: %v", err)
		}
		waitUntil(t, ctx, "A detaches peer whose broadcast engine closed", func() bool {
			return len(tA.Peers()) == 0
		})
		if len(a.stack.Peers()) != 1 {
			t.Fatalf("underlying stack connection closed unexpectedly: peers=%d", len(a.stack.Peers()))
		}

		// Publishing on A must not spin outbound sends to B.
		id, data := makePayload(191, 4*(64<<10))
		if err := tA.Publish(ctx, broadcast.Object{ID: id, Data: data}, broadcast.PublishOptions{}); err != nil {
			t.Fatal(err)
		}
		if got := a.obs.sentCount("spin", id); got != 0 {
			t.Fatalf("sent %d pieces to detached peer, want 0", got)
		}
	})

	for _, code := range []wire.Code{wire.Refused, wire.Closing} {
		t.Run("RepeatedSendFailedBacksOff/"+fmt.Sprint(code), func(t *testing.T) {
			ctx := testCtx(t)
			a := newTestNode(t, broadcast.Limits{MaxOutboundPerPeer: 1})
			_, rawPeer := newRawBroadcastPeer(t, ctx, a)

			tA, err := a.eng.Join("backoff", broadcast.TopicConfig{Scheme: testCodedScheme{k: 4, n: 12}})
			if err != nil {
				t.Fatal(err)
			}
			subscribeRawPeer(t, ctx, rawPeer, "backoff")
			waitPeers(t, ctx, tA, 1)

			// Keep the control stream open while refusing each data stream.
			go func() {
				for {
					s, err := rawPeer.AcceptUniStream(ctx)
					if err != nil {
						return
					}
					kind, err := wire.ReadHeader(s)
					if err != nil {
						continue
					}
					if kind == 0 {
						continue
					}
					s.CancelRead(quic.StreamErrorCode(code.Wire()))
				}
			}()

			id, data := makePayload(192, 4*(256<<10))
			if err := tA.Publish(ctx, broadcast.Object{ID: id, Data: data}, broadcast.PublishOptions{}); err != nil {
				t.Fatal(err)
			}

			// Wait until at least 3 failed attempts occur, then confirm exponential backoff prevents spinning.
			waitUntil(t, ctx, "observe initial SendFailed outcomes", func() bool {
				return a.obs.sentCount("backoff", id) >= 3
			})
			before := a.obs.sentCount("backoff", id)
			timer := time.NewTimer(150 * time.Millisecond)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				t.Fatal(ctx.Err())
			}
			after := a.obs.sentCount("backoff", id)
			if delta := after - before; delta > 10 {
				t.Fatalf("outbound SendFailed busy-looped: %d sends in 150ms (want <= 10 with backoff)", delta)
			}
		})
	}
}
