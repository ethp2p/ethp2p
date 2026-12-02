package e2e_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/broadcast/rs"
	"github.com/ethp2p/ethp2p/enr"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
)

const defaultTimeout = 15 * time.Second

func testCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), defaultTimeout)
	t.Cleanup(cancel)
	return ctx
}

type sentRecord struct {
	topic   broadcast.TopicID
	id      broadcast.ObjectID
	to      identity.PeerID
	outcome broadcast.SendOutcome
	bytes   int
}

type recvRecord struct {
	topic   broadcast.TopicID
	id      broadcast.ObjectID
	from    identity.PeerID
	verdict broadcast.Verdict
	bytes   int
}

type eventObserver struct {
	mu      sync.Mutex
	sent    []sentRecord
	recv    []recvRecord
	decoded map[broadcast.TopicID]map[broadcast.ObjectID]int
	wake    chan struct{}
}

func newEventObserver() *eventObserver {
	return &eventObserver{
		decoded: make(map[broadcast.TopicID]map[broadcast.ObjectID]int),
		wake:    make(chan struct{}, 1),
	}
}

func (o *eventObserver) notify() {
	select {
	case o.wake <- struct{}{}:
	default:
	}
}

func (o *eventObserver) OnPublish(broadcast.TopicID, broadcast.ObjectID, int) {}

func (o *eventObserver) OnPieceRecv(topic broadcast.TopicID, id broadcast.ObjectID, from identity.PeerID, verdict broadcast.Verdict, n int) {
	o.mu.Lock()
	o.recv = append(o.recv, recvRecord{topic: topic, id: id, from: from, verdict: verdict, bytes: n})
	o.mu.Unlock()
	o.notify()
}

func (o *eventObserver) OnPieceSent(topic broadcast.TopicID, id broadcast.ObjectID, to identity.PeerID, outcome broadcast.SendOutcome, n int) {
	o.mu.Lock()
	o.sent = append(o.sent, sentRecord{topic: topic, id: id, to: to, outcome: outcome, bytes: n})
	o.mu.Unlock()
	o.notify()
}

func (o *eventObserver) OnDecoded(topic broadcast.TopicID, id broadcast.ObjectID, size int) {
	o.mu.Lock()
	if o.decoded[topic] == nil {
		o.decoded[topic] = make(map[broadcast.ObjectID]int)
	}
	o.decoded[topic][id]++
	o.mu.Unlock()
	o.notify()
}

func (o *eventObserver) recvCount(topic broadcast.TopicID, id broadcast.ObjectID) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	var n int
	for _, r := range o.recv {
		if r.topic == topic && r.id == id {
			n++
		}
	}
	return n
}

func (o *eventObserver) recvAccepted(topic broadcast.TopicID, id broadcast.ObjectID) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	var n int
	for _, r := range o.recv {
		if r.topic == topic && r.id == id && r.verdict == broadcast.VerdictAccepted {
			n++
		}
	}
	return n
}

func (o *eventObserver) sentCount(topic broadcast.TopicID, id broadcast.ObjectID) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	var n int
	for _, s := range o.sent {
		if s.topic == topic && s.id == id {
			n++
		}
	}
	return n
}

func (o *eventObserver) sentWithOutcome(topic broadcast.TopicID, id broadcast.ObjectID, outcome broadcast.SendOutcome) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	var n int
	for _, s := range o.sent {
		if s.topic == topic && s.id == id && s.outcome == outcome {
			n++
		}
	}
	return n
}

func (o *eventObserver) decodedCount(topic broadcast.TopicID, id broadcast.ObjectID) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.decoded[topic][id]
}

type nodeOptions struct {
	transportCfg transport.Config
	enableLibp2p bool
	limits       broadcast.Limits
	serveOpts    ethp2p.ServeOptions
	protocols    []struct {
		id  wire.Protocol
		dst **ethp2p.Registration
	}
	noCleanup bool
}

type nodeOption func(*nodeOptions)

func withProfiles(profiles ...transport.Profile) nodeOption {
	return func(o *nodeOptions) {
		o.transportCfg = o.transportCfg.WithProfiles(profiles...)
	}
}

func withLibp2p() nodeOption {
	return func(o *nodeOptions) {
		o.enableLibp2p = true
	}
}

func withLimits(limits broadcast.Limits) nodeOption {
	return func(o *nodeOptions) {
		o.limits = limits
	}
}

func withServeOptions(opts ethp2p.ServeOptions) nodeOption {
	return func(o *nodeOptions) {
		o.serveOpts = opts
	}
}

func withProtocol(id wire.Protocol, dst **ethp2p.Registration) nodeOption {
	return func(o *nodeOptions) {
		o.protocols = append(o.protocols, struct {
			id  wire.Protocol
			dst **ethp2p.Registration
		}{id: id, dst: dst})
	}
}

func withManualClose() nodeOption {
	return func(o *nodeOptions) {
		o.noCleanup = true
	}
}

type e2eNode struct {
	id    identity.PeerID
	key   *identity.PrivKey
	pc    net.PacketConn
	ep    *transport.Endpoint
	lib   *transport.Libp2pTransport
	libLn transport.Libp2pListener
	stack *ethp2p.Stack
	eng   *broadcast.Engine
	obs   *eventObserver
	addr  netip.AddrPort
	rec   *enr.Record

	serveCancel context.CancelFunc
	serveDone   chan error
	closeOnce   sync.Once
}

func newNode(t *testing.T, opts ...nodeOption) *e2eNode {
	t.Helper()
	cfg := nodeOptions{transportCfg: transport.Interop()}
	for _, opt := range opts {
		opt(&cfg)
	}

	key, err := identity.GenPrivKey()
	if err != nil {
		t.Fatalf("GenPrivKey: %v", err)
	}
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("ListenPacket: %v", err)
	}
	ep, err := transport.NewEndpoint(key, pc, cfg.transportCfg)
	if err != nil {
		_ = pc.Close()
		t.Fatalf("NewEndpoint: %v", err)
	}

	var lib *transport.Libp2pTransport
	var libLn transport.Libp2pListener
	if cfg.enableLibp2p {
		lib = ep.EnableLibp2p()
		libLn, err = lib.Listen()
		if err != nil {
			_ = ep.Close()
			_ = pc.Close()
			t.Fatalf("lib.Listen: %v", err)
		}
	}

	addr := pc.LocalAddr().(*net.UDPAddr).AddrPort()
	var caps enr.EntryEthp2p
	for _, p := range cfg.transportCfg.Profiles() {
		switch p {
		case transport.ProfilePrefix:
			caps |= enr.Ethp2pCapPrefix
		case transport.ProfileDirection:
			caps |= enr.Ethp2pCapDirection
		}
	}
	entries := enr.EndpointEntries(addr)
	if caps != 0 {
		entries = append(entries, caps)
	}
	rec, err := enr.Sign(key, 1, entries...)
	if err != nil {
		if libLn != nil {
			_ = libLn.Close()
		}
		_ = ep.Close()
		_ = pc.Close()
		t.Fatalf("enr.Sign: %v", err)
	}

	stack, err := ethp2p.NewStack(ep, ethp2p.Config{LocalRecord: rec})
	if err != nil {
		if libLn != nil {
			_ = libLn.Close()
		}
		_ = ep.Close()
		_ = pc.Close()
		t.Fatalf("NewStack: %v", err)
	}
	for _, p := range cfg.protocols {
		reg, err := stack.Register(p.id)
		if err != nil {
			_ = stack.Close()
			if libLn != nil {
				_ = libLn.Close()
			}
			_ = ep.Close()
			_ = pc.Close()
			t.Fatalf("stack.Register(%d): %v", p.id, err)
		}
		*p.dst = reg
	}

	obs := newEventObserver()
	limits := cfg.limits
	if limits.Observer == nil {
		limits.Observer = obs
	}
	eng, err := broadcast.New(stack, limits)
	if err != nil {
		_ = stack.Close()
		if libLn != nil {
			_ = libLn.Close()
		}
		_ = ep.Close()
		_ = pc.Close()
		t.Fatalf("broadcast.New: %v", err)
	}

	if err := ep.Start(); err != nil {
		_ = eng.Close()
		_ = stack.Close()
		if libLn != nil {
			_ = libLn.Close()
		}
		_ = ep.Close()
		_ = pc.Close()
		t.Fatalf("ep.Start: %v", err)
	}

	serveCtx, serveCancel := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- ethp2p.Serve(serveCtx, stack, cfg.serveOpts)
	}()

	n := &e2eNode{
		id:          ep.PeerID(),
		key:         key,
		pc:          pc,
		ep:          ep,
		lib:         lib,
		libLn:       libLn,
		stack:       stack,
		eng:         eng,
		obs:         obs,
		addr:        addr,
		rec:         rec,
		serveCancel: serveCancel,
		serveDone:   serveDone,
	}
	if !cfg.noCleanup {
		t.Cleanup(func() { n.close(false) })
	}
	return n
}

func (n *e2eNode) close(stackFirst bool) {
	n.closeOnce.Do(func() {
		n.serveCancel()
		if stackFirst {
			_ = n.stack.Close()
			_ = n.eng.Close()
		} else {
			_ = n.eng.Close()
			_ = n.stack.Close()
		}
		if n.libLn != nil {
			_ = n.libLn.Close()
		}
		_ = n.ep.Close()
		_ = n.pc.Close()
		<-n.serveDone
	})
}

func connect(t *testing.T, ctx context.Context, a, b *e2eNode) ethp2p.PeerInfo {
	t.Helper()
	info, err := ethp2p.DialRecord(ctx, a.stack, b.rec)
	if err != nil {
		t.Fatalf("DialRecord(%s -> %s): %v", a.id[:6], b.id[:6], err)
	}
	waitUntil(t, ctx, "remote peer registered on acceptor", func() bool {
		for _, p := range b.stack.Peers() {
			if p.ID == a.id {
				return true
			}
		}
		return false
	})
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
			t.Fatalf("timed out waiting for %s: %v", desc, ctx.Err())
		}
	}
}

func waitTopicPeers(t *testing.T, ctx context.Context, topic *broadcast.Topic, want ...identity.PeerID) {
	t.Helper()
	waitUntil(t, ctx, fmt.Sprintf("topic %q peers (%d)", topic.ID(), len(want)), func() bool {
		got := topic.Peers()
		if len(got) != len(want) {
			return false
		}
		for _, id := range want {
			if !slices.Contains(got, id) {
				return false
			}
		}
		return true
	})
}

func makeObject(seed uint64, size int) (broadcast.ObjectID, []byte) {
	data := make([]byte, size)
	for i := range data {
		data[i] = byte((uint64(i)*31 + seed*17 + 7) % 251)
	}
	var hdr [8]byte
	binary.BigEndian.PutUint64(hdr[:], seed)
	h := sha256.New()
	h.Write(hdr[:])
	h.Write(data)
	return broadcast.ObjectID(h.Sum(nil)), data
}

func mustRSScheme(t *testing.T, dataShards, parityShards int) broadcast.Scheme {
	t.Helper()
	cfg := rs.DefaultConfig()
	cfg.DataShards = dataShards
	cfg.ParityShards = parityShards
	s, err := rs.NewScheme(cfg)
	if err != nil {
		t.Fatalf("rs.NewScheme(%d,%d): %v", dataShards, parityShards, err)
	}
	return s
}

func receiveExact(t *testing.T, ctx context.Context, topic *broadcast.Topic, wantID broadcast.ObjectID, wantData []byte) *broadcast.Delivery {
	t.Helper()
	d, err := topic.Receive(ctx)
	if err != nil {
		t.Fatalf("topic %q Receive: %v", topic.ID(), err)
	}
	if d.ID != wantID {
		t.Fatalf("topic %q received ID %x, want %x", topic.ID(), d.ID[:4], wantID[:4])
	}
	if !bytes.Equal(d.Data, wantData) {
		t.Fatalf("topic %q payload mismatch (got %d bytes, want %d bytes)", topic.ID(), len(d.Data), len(wantData))
	}
	return d
}

func signedAttest(signer *identity.PrivKey) func(context.Context, broadcast.Manifest) ([]byte, error) {
	return func(_ context.Context, m broadcast.Manifest) ([]byte, error) {
		return signer.Sign(m.Commitment[:]), nil
	}
}

func verifyAdmit(signerPub *identity.PubKey, ttl time.Duration) func(context.Context, broadcast.Offer) (time.Time, error) {
	return func(_ context.Context, offer broadcast.Offer) (time.Time, error) {
		if len(offer.Evidence) == 0 || !signerPub.Verify(offer.Commitment[:], offer.Evidence) {
			return time.Time{}, broadcast.Invalid(errors.New("invalid commitment signature"))
		}
		return time.Now().Add(ttl), nil
	}
}
