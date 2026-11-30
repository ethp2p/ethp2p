package broadcast

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	ethp2p "github.com/ethp2p/ethp2p"
	bcastpb "github.com/ethp2p/ethp2p/broadcast/pb"
	"github.com/ethp2p/ethp2p/frame"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/transport/transporttest"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
	"google.golang.org/protobuf/proto"
)

// Frame types from the broadcast spec, written out here so the tests check
// the wire numbers rather than the package's constants.
const (
	testHandshakeType   frame.Type = 0
	testSubscribeType   frame.Type = 1
	testUnsubscribeType frame.Type = 2
	testOpenType        frame.Type = 3
	testPreambleType    frame.Type = 4
	testUpdateType      frame.Type = 5
	testHeaderType      frame.Type = 6
	testDataType        frame.Type = 7
)

var _ ethp2p.Stream = (*testStream)(nil)

type stalledSessionOpener struct {
	entered chan struct{}
	once    sync.Once
}

func (*stalledSessionOpener) Close(wire.Code) {}

func (s *stalledSessionOpener) OpenUniStream(ctx context.Context) (ethp2p.SendStream, error) {
	s.once.Do(func() { close(s.entered) })
	<-ctx.Done()
	return nil, ctx.Err()
}

func (*stalledSessionOpener) AcceptUniStream(ctx context.Context) (ethp2p.ReceiveStream, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func (*stalledSessionOpener) Context() context.Context { return context.Background() }

// goneObserver records OnPeerGone. The tests that use it call the engine's
// handlers from their own goroutine, which is the only one that reports.
type goneObserver struct {
	NoOpObserver
	gone chan identity.PeerID
}

func (o *goneObserver) OnPeerGone(id identity.PeerID, _ error) { o.gone <- id }

// fakeReceiveStream wraps a bytes.Reader to satisfy ethp2p.ReceiveStream
// in tests. CancelRead and SetReadDeadline are no-ops.
type fakeReceiveStream struct {
	*bytes.Reader
}

func (f *fakeReceiveStream) CancelRead(wire.Code) {}

func (f *fakeReceiveStream) SetReadDeadline(time.Time) error { return nil }

type sessionDisposedEvent struct {
	channelID ChannelID
	messageID MessageID
	reason    string
}

type sessionDisposedObserver struct {
	NoOpObserver
	disposed chan sessionDisposedEvent
}

func (o *sessionDisposedObserver) OnSessionDisposed(channelID ChannelID, messageID MessageID, reason string) {
	o.disposed <- sessionDisposedEvent{channelID: channelID, messageID: messageID, reason: reason}
}

type recordingObserver struct {
	NoOpObserver
	attached chan error
}

func (o *recordingObserver) OnChannelAttached(_ ChannelID, err error) {
	o.attached <- err
}

// decodeOnTakeStrategy is a relay strategy mock that publishes a decode
// task on the first TakeChunk call, simulating single-chunk decode.
type decodeOnTakeStrategy struct {
	mockStrategy
	decoded bool
}

func (ds *decodeOnTakeStrategy) TakeChunk(peer identity.PeerID, chunk *testChunk, data []byte, dedup *DedupCancel) (Verdict, bool, error) {
	if ds.decoded {
		return VerdictRedundant, false, nil
	}
	v, _, err := ds.mockStrategy.TakeChunk(peer, chunk, data, dedup)
	ds.decoded = true
	ds.mockStrategy.decodeResult = append([]byte(nil), data...)
	return v, true, err
}

// openingObserver records the binding events the opening-message tests wait on.
type openingObserver struct {
	NoOpObserver
	handshook chan []ChannelID
	gone      chan error
	preamble  chan MessageID
	chunk     chan Verdict
}

func (o *openingObserver) OnPeerHandshook(_ identity.PeerID, channels []ChannelID) {
	o.handshook <- channels
}

func (o *openingObserver) OnPeerGone(_ identity.PeerID, err error) { o.gone <- err }

func (o *openingObserver) OnPreambleOpened(_ identity.PeerID, _ ChannelID, id MessageID) {
	o.preamble <- id
}

func (o *openingObserver) OnChunkRcvd(_ identity.PeerID, _ ChannelID, _ MessageID, v Verdict) {
	o.chunk <- v
}

// rawBroadcastPeer is a remote peer that speaks broadcast by hand to a real
// Stack serving a real Engine, so a test controls every byte of every stream.
type rawBroadcastPeer struct {
	ctx    context.Context
	engine *Engine
	stack  *ethp2p.Stack
	raw    *transporttest.RawPeer
	obs    *openingObserver
}

// open opens a broadcast stream and writes frames on it, leaving it open.
func (r *rawBroadcastPeer) open(t *testing.T, frames ...[]byte) *quic.SendStream {
	t.Helper()
	out, err := transporttest.OpenUniStream(r.ctx, r.raw.Conn, Protocol)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := out.Write(bytes.Join(frames, nil)); err != nil {
		t.Fatal(err)
	}
	return out
}

func (r *rawBroadcastPeer) handshake(t *testing.T, channels ...string) {
	t.Helper()
	r.open(t, testFrame(t, testHandshakeType, &bcastpb.Bcast_Handshake{Channels: channels}))
	select {
	case <-r.obs.handshook:
	case err := <-r.obs.gone:
		t.Fatalf("binding ended before the handshake: %v", err)
	case <-r.ctx.Done():
		t.Fatal("handshake did not complete")
	}
}

func (r *rawBroadcastPeer) awaitGone(t *testing.T) error {
	t.Helper()
	select {
	case err := <-r.obs.gone:
		return err
	case <-r.ctx.Done():
		t.Fatal("binding did not end")
		return nil
	}
}

// awaitRelease waits for the server to release the connection: with broadcast the
// only protocol, a closed handle leaves no protocol holding it.
func (r *rawBroadcastPeer) awaitRelease(t *testing.T) {
	t.Helper()
	_ = r.raw.PeerControl.SetReadDeadline(time.Now().Add(5 * time.Second))
	code, err := r.raw.ReadGoAway()
	if err != nil || code != wire.NoSharedProtocols {
		t.Fatalf("GOAWAY = %v, %v; want NoSharedProtocols", code, err)
	}
}

// codeStream is a receive stream whose peer never sends: Read blocks until
// the read deadline, or forever when none is set.
type codeStream struct {
	deadline time.Time
	codes    []wire.Code
}

func (s *codeStream) Read([]byte) (int, error) {
	if s.deadline.IsZero() {
		select {}
	}
	time.Sleep(time.Until(s.deadline))
	return 0, os.ErrDeadlineExceeded
}

func (s *codeStream) CancelRead(code wire.Code) { s.codes = append(s.codes, code) }

func (s *codeStream) SetReadDeadline(t time.Time) error {
	s.deadline = t
	return nil
}

type recordingReceiveStream struct {
	*bytes.Reader
	codes []wire.Code
}

func (s *recordingReceiveStream) CancelRead(code wire.Code) { s.codes = append(s.codes, code) }

func (*recordingReceiveStream) SetReadDeadline(time.Time) error { return nil }

func (s *recordingReceiveStream) CancelReadCodes() []uint64 {
	codes := make([]uint64, len(s.codes))
	for i, code := range s.codes {
		codes[i] = code.Wire()
	}
	return codes
}

type outcomeFixture struct {
	ctx  context.Context
	conn *transport.Conn
	peer *ethp2p.Peer
	reg  *ethp2p.Registration
}

func (f *outcomeFixture) openIncoming(t *testing.T, payload []byte) *wireReceiveProbe {
	t.Helper()
	out, err := transporttest.OpenUniStream(f.ctx, f.conn, Protocol)
	if err != nil {
		t.Fatal(err)
	}
	if len(payload) != 0 {
		if _, err := out.Write(payload); err != nil {
			t.Fatal(err)
		}
	}
	return &wireReceiveProbe{out: out}
}

func (f *outcomeFixture) incoming(t *testing.T, reader io.Reader) (*wireReceiveProbe, ethp2p.ReceiveStream) {
	t.Helper()
	var payload []byte
	if reader != nil {
		var err error
		payload, err = io.ReadAll(reader)
		if err != nil {
			t.Fatal(err)
		}
	}
	raw := f.openIncoming(t, payload)
	stream, err := f.peer.AcceptUniStream(f.ctx)
	if err != nil {
		t.Fatalf("AcceptUniStream: %v", err)
	}
	return raw, stream
}

// These probes observe actual numeric reset codes on the remote QUIC endpoint.
type wireReceiveProbe struct {
	out   *quic.SendStream
	once  sync.Once
	codes []uint64
}

func (p *wireReceiveProbe) CancelReadCodes() []uint64 {
	p.once.Do(func() {
		_ = p.out.SetWriteDeadline(time.Now().Add(5 * time.Second))
		chunk := make([]byte, 64<<10)
		for range 512 {
			_, err := p.out.Write(chunk)
			if err != nil {
				if reset, ok := errors.AsType[*quic.StreamError](err); ok && reset.Remote {
					p.codes = []uint64{uint64(reset.ErrorCode)}
				}
				return
			}
		}
	})
	return p.codes
}

type wireSendProbe struct{ in *quic.ReceiveStream }

func (p *wireSendProbe) CancelWriteCodes() []uint64 {
	_ = p.in.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, err := p.in.Read(make([]byte, 1))
	if reset, ok := errors.AsType[*quic.StreamError](err); ok {
		return []uint64{uint64(reset.ErrorCode)}
	}
	return nil
}

// testChunk is the canonical chunk type for all core tests.
type testChunk struct {
	ID   int
	Data []byte
}

func (c testChunk) Marshal() ([]byte, error) {
	return c.Data, nil
}

func (c *testChunk) Unmarshal(data []byte) error {
	c.Data = data
	return nil
}

func (c *testChunk) Handle() ChunkHandle {
	if c == nil {
		return 0
	}
	return ChunkHandle(c.ID)
}

// testRouting is the canonical routing type for all core tests.
type testRouting []byte

func (r testRouting) Marshal() ([]byte, error) { return []byte(r), nil }

func (r *testRouting) Unmarshal(data []byte) error { *r = testRouting(data); return nil }

// testPreamble is the canonical preamble type for all core tests.
type testPreamble []byte

func (p testPreamble) Marshal() ([]byte, error) { return []byte(p), nil }

func (p *testPreamble) Unmarshal(data []byte) error { *p = testPreamble(data); return nil }

type mockTakeCall struct {
	peer    identity.PeerID
	chunk   *testChunk
	verdict Verdict
}

type mockDetachCall struct {
	peer      identity.PeerID
	completed bool
}

type mockRoutingCall struct {
	peer   identity.PeerID
	update *testRouting
}

type mockSentCall struct {
	peer identity.PeerID
	ok   bool
}

type mockAttachCall struct {
	peer identity.PeerID
}

type mockStrategy struct {
	attachCalls  []mockAttachCall
	detachCalls  []mockDetachCall
	takeCalls    []mockTakeCall
	routingCalls []mockRoutingCall
	sentCalls    []mockSentCall
	pollCalled   int
	closed       bool

	takeVerdict   Verdict
	verifyVerdict Verdict // defaults to VerdictAccepted (zero value maps to it)
	takeErr       error
	pollResults   []ChunkDispatch[*testChunk]
	pollIdx       int
	verifiedCh    chan VerifyResult[*testChunk]
	haveChunk     bool
	dedupKeyFn    func(*testChunk) []byte
	decodeResult  []byte
	decodeErr     error
}

func (ms *mockStrategy) HaveChunk(_ *testChunk) bool { return ms.haveChunk }

func (ms *mockStrategy) VerifyChunk(_ identity.PeerID, _ *testChunk, _ []byte) Verdict {
	return ms.verifyVerdict
}

func (ms *mockStrategy) Verified() <-chan VerifyResult[*testChunk] {
	return ms.verifiedCh
}

func (ms *mockStrategy) DedupKey(chunkID *testChunk) []byte {
	if ms.dedupKeyFn != nil {
		return ms.dedupKeyFn(chunkID)
	}
	return nil
}

func (ms *mockStrategy) AttachPeer(peer identity.PeerID) {
	ms.attachCalls = append(ms.attachCalls, mockAttachCall{peer: peer})
}

func (ms *mockStrategy) DetachPeer(peer identity.PeerID, completed bool) {
	ms.detachCalls = append(ms.detachCalls, mockDetachCall{peer: peer, completed: completed})
}

func (ms *mockStrategy) TakeChunk(peer identity.PeerID, chunk *testChunk, data []byte, dedup *DedupCancel) (Verdict, bool, error) {
	ms.takeCalls = append(ms.takeCalls, mockTakeCall{
		peer:    peer,
		chunk:   &testChunk{ID: chunk.ID, Data: append([]byte(nil), data...)},
		verdict: ms.takeVerdict,
	})
	if ms.takeVerdict == VerdictAccepted {
		dedup.Cancel()
	}
	return ms.takeVerdict, ms.decodeResult != nil, ms.takeErr
}

func (ms *mockStrategy) Decode() ([]byte, error) {
	return ms.decodeResult, ms.decodeErr
}

func (ms *mockStrategy) RoutingUpdate(peer identity.PeerID, update *testRouting) ([]ChunkHandle, error) {
	ms.routingCalls = append(ms.routingCalls, mockRoutingCall{peer: peer, update: update})
	return nil, nil
}

func (ms *mockStrategy) PollChunks() []ChunkDispatch[*testChunk] {
	ms.pollCalled++
	if ms.pollIdx >= len(ms.pollResults) {
		return nil
	}
	chunks := ms.pollResults[ms.pollIdx:]
	ms.pollIdx = len(ms.pollResults)
	return chunks
}

func (ms *mockStrategy) PollRouting(force bool) (*testRouting, bool) {
	return nil, false
}

func (ms *mockStrategy) ChunkSent(peer identity.PeerID, _ ChunkHandle, err error) {
	ms.sentCalls = append(ms.sentCalls, mockSentCall{peer: peer, ok: err == nil})
}

func (ms *mockStrategy) Progress() (have, need int) { return 0, 0 }

func (ms *mockStrategy) Close() error {
	ms.closed = true
	return nil
}

// testTransport provides in-process unidirectional streams for peer tests.
type testTransport struct {
	streamSend chan []byte
	streamRecv chan []byte
	ctx        context.Context
}

func (t *testTransport) OpenUniStream(ctx context.Context) (ethp2p.SendStream, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	stream := &testStream{send: t.streamSend, recv: t.streamRecv, ctx: t.ctx}
	if err := wire.WriteHeader(stream, Protocol); err != nil {
		stream.CancelWrite(wire.Unspecified)
		return nil, err
	}
	return stream, nil
}

func (*testTransport) Close(wire.Code) {}

func (t *testTransport) AcceptUniStream(context.Context) (ethp2p.ReceiveStream, error) {
	return &testStream{send: t.streamSend, recv: t.streamRecv, ctx: t.ctx}, nil
}

func (t *testTransport) Context() context.Context { return t.ctx }

// testStream implements ethp2p.Stream for in-process broadcast testing.
type testStream struct {
	send   chan []byte
	recv   chan []byte
	ctx    context.Context
	buf    []byte
	closed bool
}

func (s *testStream) Read(p []byte) (int, error) {
	if s.closed {
		return 0, io.EOF
	}
	if len(s.buf) > 0 {
		n := copy(p, s.buf)
		s.buf = s.buf[n:]
		return n, nil
	}
	select {
	case data := <-s.recv:
		n := copy(p, data)
		if n < len(data) {
			s.buf = data[n:]
		}
		return n, nil
	case <-s.ctx.Done():
		return 0, s.ctx.Err()
	}
}

func (s *testStream) Write(p []byte) (int, error) {
	if s.closed {
		return 0, io.ErrClosedPipe
	}
	cp := bytes.Clone(p)
	select {
	case s.send <- cp:
		return len(p), nil
	case <-s.ctx.Done():
		return 0, s.ctx.Err()
	}
}

func (s *testStream) Close() error {
	s.closed = true
	return nil
}

func (s *testStream) CancelRead(wire.Code) {}

func (s *testStream) CancelWrite(wire.Code) {}

func (s *testStream) SetDeadline(t time.Time) error { return nil }

func (s *testStream) SetReadDeadline(t time.Time) error { return nil }

func (s *testStream) SetWriteDeadline(t time.Time) error { return nil }

func capacityTake[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(3 * time.Second):
		t.Fatal("capacity progress timeout")
		var zero T
		return zero
	}
}

// newFakeChunk builds a channelChunkStream with a fakeReceiveStream backed by
// the given payload. Convenience helper for tests that need to send
// inbound chunks through the channel inbox.
func newFakeChunk(peer identity.PeerID, msgID MessageID, payload []byte) channelChunkStream {
	return channelChunkStream{
		peerID: peer,
		frame: &bcastpb.Chunk_Header{
			ObjectId:   string(msgID),
			ChunkId:    append([]byte(nil), payload...),
			DataLength: uint32(len(payload)),
		},
		stream: &fakeReceiveStream{bytes.NewReader(frame.Append(nil, dataFrame, payload))},
	}
}

// newMockScheme returns a Scheme factory that creates mockStrategy
// instances for both origin and relay sessions. The relay coder
// decodes on first receive by default.
func newMockScheme() Scheme[*testChunk, *testRouting, *testPreamble] {
	return newMockSchemeWithFactories(nil, nil)
}

func newMockSchemeWithFactories(
	originHook func(MessageID, []byte) (Strategy[*testChunk, *testRouting], *testPreamble, error),
	relayHook func(MessageID, *testPreamble) (Strategy[*testChunk, *testRouting], error),
) Scheme[*testChunk, *testRouting, *testPreamble] {
	return Scheme[*testChunk, *testRouting, *testPreamble]{
		NewOrigin: func(msgID MessageID, payload []byte) (Strategy[*testChunk, *testRouting], *testPreamble, error) {
			if originHook != nil {
				return originHook(msgID, payload)
			}
			ms := newMockStrategy()
			p := testPreamble("mock-preamble")
			return ms, &p, nil
		},
		NewRelay: func(msgID MessageID, preamble *testPreamble) (Strategy[*testChunk, *testRouting], error) {
			if relayHook != nil {
				return relayHook(msgID, preamble)
			}
			return newMockStrategy(), nil
		},
		NewCI: func() *testChunk { return &testChunk{} },
		NewR:  func() *testRouting { r := testRouting{}; return &r },
		NewP:  func() *testPreamble { p := testPreamble{}; return &p },
	}
}

func newDecodeOnTakeStrategy() *decodeOnTakeStrategy {
	return &decodeOnTakeStrategy{
		mockStrategy: mockStrategy{
			takeVerdict: VerdictAccepted,
		},
	}
}

func testFrame(t *testing.T, typ frame.Type, msg proto.Message) []byte {
	t.Helper()
	raw, err := proto.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	return frame.Append(nil, typ, raw)
}

func nextCtrlEvent(t *testing.T, state *ctrlOutState) peerCtrlEvent {
	t.Helper()
	event, ok := state.next()
	if !ok {
		t.Fatal("control state has no next event")
	}
	return event
}

func ctrlStateCounts(state *ctrlOutState) (channels, sessions int) {
	return len(state.channels), len(state.sessions)
}

func newOpeningObserver() *openingObserver {
	return &openingObserver{
		handshook: make(chan []ChannelID, 4),
		gone:      make(chan error, 4),
		preamble:  make(chan MessageID, 4),
		chunk:     make(chan Verdict, 4),
	}
}

func newRawBroadcastPeer(t *testing.T, attach func(*Engine)) *rawBroadcastPeer {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	client, server := transporttest.NewEndpoint(t), transporttest.NewEndpoint(t)
	stack, err := ethp2p.NewStack(server.Eth, ethp2p.Config{})
	if err != nil {
		t.Fatal(err)
	}
	reg, err := stack.Register(Protocol)
	if err != nil {
		t.Fatal(err)
	}
	obs := newOpeningObserver()
	engine := NewEngine(EngineConfig{Observer: obs})
	if attach != nil {
		attach(engine)
	}
	if err := stack.Start(); err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan struct{})
	engineDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = ethp2p.Serve(ctx, stack, nil)
	}()
	go func() {
		defer close(engineDone)
		_ = engine.Serve(ctx, reg)
	}()
	t.Cleanup(func() {
		cancel()
		_ = stack.Close()
		_ = engine.Close()
		<-serveDone
		<-engineDone
	})
	raw, err := transporttest.DialHello(ctx, client, server, transporttest.Hello{Protocols: []wire.Protocol{Protocol}})
	if err != nil {
		t.Fatal(err)
	}
	return &rawBroadcastPeer{ctx: ctx, engine: engine, stack: stack, raw: raw, obs: obs}
}

func requireViolation(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, ErrPeerViolation) {
		t.Fatalf("OnPeerGone cause = %v, want ErrPeerViolation", err)
	}
}

// awaitHeld waits until the sole binding holds n openings read before its
// handshake, so the test's HANDSHAKE stream is the last to be read.
func awaitHeld(t *testing.T, r *rawBroadcastPeer, n int) {
	t.Helper()
	for {
		peersReply := make(chan []*PeerConn, 1)
		if !r.engine.sendCmd(r.ctx.Done(), cmdInspectPeers{reply: peersReply}) {
			t.Fatalf("binding did not hold %d openings", n)
		}
		var peers []*PeerConn
		select {
		case peers = <-peersReply:
		case <-r.ctx.Done():
			t.Fatalf("binding did not hold %d openings", n)
		}
		count := 0
		for _, p := range peers {
			heldReply := make(chan int, 1)
			if p.sendCmd(r.ctx.Done(), cmdInspectHeldCount{reply: heldReply}) {
				select {
				case c := <-heldReply:
					count += c
				case <-r.ctx.Done():
					t.Fatalf("binding did not hold %d openings", n)
				}
			}
		}
		if count == n {
			return
		}
		select {
		case <-time.After(time.Millisecond):
		case <-r.ctx.Done():
			t.Fatalf("binding did not hold %d openings", n)
		}
	}
}

func newOutcomeFixture(t *testing.T) *outcomeFixture {
	t.Helper()
	client, server := transporttest.NewEndpoint(t), transporttest.NewEndpoint(t)
	stack, err := ethp2p.NewStack(server.Eth, ethp2p.Config{})
	if err != nil {
		t.Fatal(err)
	}
	reg, err := stack.Register(Protocol)
	if err != nil {
		t.Fatal(err)
	}
	if err := stack.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stack.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)

	dialCh := make(chan *transporttest.RawPeer, 1)
	dialErr := make(chan error, 1)
	go func() {
		raw, err := transporttest.DialHello(ctx, client, server, transporttest.Hello{Protocols: []wire.Protocol{Protocol}})
		dialErr <- err
		dialCh <- raw
	}()
	pending, err := stack.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := pending.Admit(); err != nil {
		t.Fatal(err)
	}
	if err := <-dialErr; err != nil {
		t.Fatal(err)
	}
	raw := <-dialCh
	peer, err := reg.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return &outcomeFixture{ctx: ctx, conn: raw.Conn, peer: peer, reg: reg}
}

// requireCode fails unless the transport saw exactly one cancellation, with want.
func requireCode(t *testing.T, got []uint64, want uint64) {
	t.Helper()
	if len(got) != 1 || got[0] != want {
		t.Fatalf("transport cancellation codes = %v, want exactly [%d]", got, want)
	}
}

func newMockStrategy() *mockStrategy {
	return &mockStrategy{
		takeVerdict: VerdictAccepted,
	}
}

func testPeer(peerID identity.PeerID) *PeerConn {
	ctx, cancel := context.WithCancelCause(context.Background())
	return &PeerConn{
		id:     peerID,
		handle: newHighCapTransport(ctx),
		cmds:   make(chan peerCmd, peerInboxCap),
		events: make(chan peerEvent, peerInboxCap),
		ctx:    ctx,
		cancel: cancel,
	}
}

// startActorWriters starts PeerConn's cmd/event actor loop with ctrl and chunk
// writers already handshook (skipping network handshake) for unit tests.
func startActorWriters(t *testing.T, p *PeerConn, ctrlOut ethp2p.SendStream) <-chan struct{} {
	t.Helper()
	st := newPeerLoopState(p.ctx)
	st.handshook = true
	st.loopsStarted = true
	st.ctrlOut = ctrlOut
	done := make(chan struct{})
	p.done = done
	p.wg.Go(func() { p.runCtrlWriter(ctrlOut, st.ctrlTx) })
	p.wg.Go(func() { p.runChunkWriter(st.chunkTx) })
	go func() {
		defer close(done)
		timer := time.NewTimer(time.Hour)
		defer timer.Stop()
		timer.Stop()
		defer func() {
			p.cancel(nil)
			p.wg.Wait()
		}()
		for {
			select {
			case <-p.ctx.Done():
				return
			case cmd := <-p.cmds:
				p.handleCmd(st, cmd)
			case evt := <-p.events:
				p.handleEvent(st, evt, func() {}, timer)
			}
		}
	}()
	return done
}

func newTestChannel(inbox chan channelEvent) *Channel[*testChunk, *testRouting, *testPreamble] {
	return &Channel[*testChunk, *testRouting, *testPreamble]{
		engine: &Engine{config: EngineConfig{Observer: NoOpObserver{}}},
		id:     "test-channel",
		scheme: Scheme[*testChunk, *testRouting, *testPreamble]{
			NewCI: func() *testChunk { return &testChunk{} },
			NewR:  func() *testRouting { r := testRouting{}; return &r },
		},
		inbox: inbox,
		ctx:   context.Background(),
	}
}

func newTestSession(strat *mockStrategy, inbox chan channelEvent) *session[*testChunk, *testRouting] {
	return newTestSessionWithRole(strat, inbox, false)
}

func newTestSessionWithRole(strat *mockStrategy, inbox chan channelEvent, isOrigin bool) *session[*testChunk, *testRouting] {
	tr := newTestChannel(inbox)
	return tr.newSession("msg1", []byte("preamble"), isOrigin, strat)
}

func newHighCapTransport(ctx context.Context) *testTransport {
	return &testTransport{
		streamSend: make(chan []byte, 4096),
		streamRecv: make(chan []byte, 4096),
		ctx:        ctx,
	}
}

// newTestBcastStreams returns a pair of streams suitable for use as ctrlOut/ctrlIn
// in tests where no real control I/O is needed.
func newTestBcastStreams(ctx context.Context) (ethp2p.SendStream, ethp2p.ReceiveStream) {
	ch := make(chan []byte, 256)
	out := &testStream{send: ch, recv: ch, ctx: ctx}
	in := &testStream{send: ch, recv: ch, ctx: ctx}
	return out, in
}
