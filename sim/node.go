package sim

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
)

const warmupProtocol wire.Protocol = 2

// Node defines the interface for network simulation nodes.
type Node interface {
	Start(ctx context.Context)
	Publish(messageID string, data []byte)
	Receive(ctx context.Context) (messageID string, data []byte, err error)
	DialPeer(ctx context.Context, nodeNum int, addr net.Addr) error
	AwaitReady(ctx context.Context, peers []int) error
	WarmupPeer(ctx context.Context, nodeNum int, byteCount int) error
	AwaitWarmup(ctx context.Context, peers []int) error
	BandwidthStats() (sent, received int)
	ResetBandwidthStats() (sent, received int)
	Addr() net.Addr
	NodeNum() int
	Close() error
}

// BroadcastNode owns a pure-ethp2p v2 QUIC endpoint, stack, broadcast engine,
// joined topic, and Serve goroutines.
//
// Peer identity comes from the transport's authenticated handshake rather than
// from the topology.
type BroadcastNode struct {
	num      int
	endpoint *transport.Endpoint
	packet   net.PacketConn
	stack    *ethp2p.Stack
	engine   *broadcast.Engine
	topic    *broadcast.Topic
	logger   *slog.Logger

	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	mu        sync.Mutex
	closeOnce sync.Once
	closeErr  error
	baseSent  int // cumulative baseline for ResetBandwidthStats
	baseRecv  int

	warmup      warmupTracker
	warmupPeers map[identity.PeerID]*ethp2p.Peer
	warmupCh    chan struct{}
}

func (n *BroadcastNode) NodeNum() int {
	return n.num
}

func (n *BroadcastNode) Addr() net.Addr {
	return n.packet.LocalAddr()
}

// Start satisfies Node; construction already starts the endpoint and Serve loops.
func (n *BroadcastNode) Start(context.Context) {}

func (n *BroadcastNode) Close() error {
	n.closeOnce.Do(func() {
		n.cancel()
		topicErr := n.topic.Close()
		engineErr := n.engine.Close()
		stackErr := n.stack.Close()
		endpointErr := n.endpoint.Close()
		packetErr := n.packet.Close()
		n.wg.Wait()
		n.closeErr = errors.Join(topicErr, engineErr, stackErr, endpointErr, packetErr)
	})
	return n.closeErr
}

func (n *BroadcastNode) Publish(messageID string, data []byte) {
	id := objectIDFromMessageID(messageID)
	err := n.topic.Publish(n.ctx, broadcast.Object{ID: id, Data: data}, broadcast.PublishOptions{
		ServeUntil: time.Now().Add(defaultBroadcastServeTTL),
	})
	if err != nil && n.logger != nil {
		n.logger.Error("failed to publish message", "message-id", messageID, "err", err)
	}
}

func (n *BroadcastNode) Receive(ctx context.Context) (string, []byte, error) {
	d, err := n.topic.Receive(ctx)
	if err != nil {
		return "", nil, err
	}
	if err := d.Accept(); err != nil && !errors.Is(err, broadcast.ErrExpired) && !errors.Is(err, broadcast.ErrRetired) {
		return "", nil, err
	}
	return messageIDFromObjectID(d.ID), d.Data, nil
}

func (n *BroadcastNode) DialPeer(ctx context.Context, p int, addr net.Addr) error {
	rec, err := nodeRecord(p, addr)
	if err != nil {
		return err
	}
	_, err = ethp2p.DialRecord(ctx, n.stack, rec)
	return err
}

func (n *BroadcastNode) AwaitReady(ctx context.Context, peers []int) error {
	return awaitTopicPeers(ctx, n.topic, peers)
}

func (n *BroadcastNode) WarmupPeer(ctx context.Context, p int, byteCount int) error {
	_, pid, err := nodeIdentity(p)
	if err != nil {
		return err
	}
	peer, err := n.awaitWarmupPeer(ctx, pid)
	if err != nil {
		return err
	}
	s, err := peer.OpenStream(ctx)
	if err != nil {
		return err
	}
	defer s.Close()
	return runWarmupInitiator(s, n.num, byteCount)
}

func (n *BroadcastNode) AwaitWarmup(ctx context.Context, peers []int) error {
	return n.warmup.awaitIncoming(ctx, n.num, peers)
}

func (n *BroadcastNode) awaitWarmupPeer(ctx context.Context, pid identity.PeerID) (*ethp2p.Peer, error) {
	for {
		n.mu.Lock()
		peer := n.warmupPeers[pid]
		ch := n.warmupCh
		n.mu.Unlock()
		if peer != nil {
			return peer, nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-n.ctx.Done():
			return nil, n.ctx.Err()
		}
	}
}

func (n *BroadcastNode) serveWarmup(ctx context.Context, reg *ethp2p.Registration) {
	for {
		peer, err := reg.AcceptPeer(ctx)
		if err != nil {
			return
		}
		n.mu.Lock()
		n.warmupPeers[peer.ID()] = peer
		close(n.warmupCh)
		n.warmupCh = make(chan struct{})
		n.mu.Unlock()

		n.wg.Go(func() { n.acceptWarmupStreams(ctx, peer) })
	}
}

func (n *BroadcastNode) acceptWarmupStreams(ctx context.Context, peer *ethp2p.Peer) {
	for {
		s, err := peer.AcceptStream(ctx)
		if err != nil {
			return
		}
		peerNum, err := runWarmupResponder(s)
		if err == nil {
			n.warmup.mark(peerNum)
		}
		_ = s.Close()
	}
}

func (n *BroadcastNode) BandwidthStats() (bytesSent, bytesReceived int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	sent, recv := n.rawBandwidth()
	return sent - n.baseSent, recv - n.baseRecv
}

func (n *BroadcastNode) rawBandwidth() (sent, received int) {
	tx, rx := n.stack.Stats().Totals()
	return int(tx), int(rx)
}

// ResetBandwidthStats returns bytes sent/received since the last reset
// and advances the baseline.
func (n *BroadcastNode) ResetBandwidthStats() (bytesSent, bytesReceived int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	sent, recv := n.rawBandwidth()
	ds, dr := sent-n.baseSent, recv-n.baseRecv
	n.baseSent, n.baseRecv = sent, recv
	return ds, dr
}

func newParticipant(s Strategy, nodeNum int, conn net.PacketConn, logger *slog.Logger, obs broadcast.Observer, tw *TraceWriter) (Node, error) {
	switch s.Name {
	case "RS", "Whole":
		return newBroadcastNode(s, conn, nodeNum, logger, obs)
	case "gossipsub":
		return NewGossipsubNode(conn, nodeNum, logger, tw)
	default:
		return nil, fmt.Errorf("unknown strategy: %s", s.Name)
	}
}

// newBroadcastNode builds a pure-ethp2p v2 endpoint and stack, creates the
// broadcast engine, joins the configured topic, and starts Serve loops.
// The returned node owns their shutdown and conn; on failure, the caller owns
// conn.
func newBroadcastNode(
	s Strategy,
	conn net.PacketConn,
	nodeNum int,
	logger *slog.Logger,
	obs broadcast.Observer,
) (*BroadcastNode, error) {
	scheme, err := s.BuildScheme()
	if err != nil {
		return nil, err
	}
	relayMode, err := s.ParseRelayMode()
	if err != nil {
		return nil, err
	}
	key, _, err := nodeIdentity(nodeNum)
	if err != nil {
		return nil, err
	}
	endpoint, err := transport.NewEndpoint(key, conn, transport.Shadow())
	if err != nil {
		return nil, fmt.Errorf("create endpoint: %w", err)
	}
	ok := false
	var (
		stack  *ethp2p.Stack
		engine *broadcast.Engine
		topic  *broadcast.Topic
	)
	defer func() {
		if ok {
			return
		}
		if topic != nil {
			_ = topic.Close()
		}
		if engine != nil {
			_ = engine.Close()
		}
		if stack != nil {
			_ = stack.Close()
		}
		_ = endpoint.Close()
	}()

	stack, err = ethp2p.NewStack(endpoint, ethp2p.Config{PrivKey: key})
	if err != nil {
		return nil, err
	}
	engine, err = broadcast.New(stack, broadcast.Limits{Observer: obs})
	if err != nil {
		return nil, err
	}
	warmupReg, err := stack.Register(warmupProtocol)
	if err != nil {
		return nil, err
	}
	topic, err = engine.Join(broadcastTopicID, broadcast.TopicConfig{
		Scheme: scheme,
		Relay:  relayMode,
		Admit: func(context.Context, broadcast.Offer) (time.Time, error) {
			return time.Now().Add(defaultBroadcastServeTTL), nil
		},
	})
	if err != nil {
		return nil, err
	}
	if err := endpoint.Start(); err != nil {
		return nil, err
	}
	ok = true

	ctx, cancel := context.WithCancel(context.Background())
	n := &BroadcastNode{
		num:         nodeNum,
		endpoint:    endpoint,
		packet:      conn,
		stack:       stack,
		engine:      engine,
		topic:       topic,
		logger:      logger,
		ctx:         ctx,
		cancel:      cancel,
		warmupPeers: make(map[identity.PeerID]*ethp2p.Peer),
		warmupCh:    make(chan struct{}),
	}
	n.wg.Go(func() { _ = ethp2p.Serve(ctx, stack, ethp2p.ServeOptions{}) })
	n.wg.Go(func() { n.serveWarmup(ctx, warmupReg) })
	return n, nil
}
