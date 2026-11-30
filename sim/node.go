package sim

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/broadcast/rs"
	"github.com/ethp2p/ethp2p/transport"
)

// Node defines the interface for network simulation nodes.
type Node interface {
	Start(ctx context.Context)
	Publish(messageID string, data []byte)
	Receive(ctx context.Context) (messageID string, data []byte, err error)
	DialPeer(ctx context.Context, nodeNum int, addr net.Addr) error
	BandwidthStats() (sent, received int)
	ResetBandwidthStats() (sent, received int)
	Addr() net.Addr
	NodeNum() int
	Close() error
}

// BroadcastNode owns a pure-ethp2p QUIC endpoint, stack, RS engine, channel,
// message subscription, and Serve goroutines.
//
// Peer identity comes from the transport's authenticated handshake rather than
// from the topology.
type BroadcastNode struct {
	num      int
	endpoint *transport.Endpoint
	packet   net.PacketConn
	stack    *ethp2p.Stack
	engine   *broadcast.Engine

	channel *broadcast.Channel[*rs.ChunkIdent, *rs.Bitmap]
	recvCh  chan broadcast.FullMessage

	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	mu        sync.Mutex
	closeOnce sync.Once
	closeErr  error
	baseSent  int // cumulative baseline for ResetBandwidthStats
	baseRecv  int
}

func (n *BroadcastNode) NodeNum() int {
	return n.num
}

func (n *BroadcastNode) Addr() net.Addr {
	return n.packet.LocalAddr()
}

// Start satisfies Node; construction already starts the stack and Serve loops.
func (n *BroadcastNode) Start(context.Context) {}

func (n *BroadcastNode) Close() error {
	n.closeOnce.Do(func() {
		n.cancel()
		stackErr := n.stack.Close()
		n.channel.Stop()
		engineErr := n.engine.Close()
		endpointErr := n.endpoint.Close()
		packetErr := n.packet.Close()
		n.wg.Wait()
		n.closeErr = errors.Join(stackErr, engineErr, endpointErr, packetErr)
	})
	return n.closeErr
}

func (n *BroadcastNode) Publish(messageID string, data []byte) {
	_ = n.channel.Publish(broadcast.MessageID(messageID), data)
}

func (n *BroadcastNode) Receive(ctx context.Context) (string, []byte, error) {
	select {
	case msg, ok := <-n.recvCh:
		if !ok {
			return "", nil, errors.New("subscription closed")
		}
		return string(msg.MessageID), msg.Data, nil
	case <-ctx.Done():
		return "", nil, ctx.Err()
	}
}

func (n *BroadcastNode) DialPeer(ctx context.Context, p int, addr net.Addr) error {
	rec, err := nodeRecord(p, addr)
	if err != nil {
		return err
	}
	return n.stack.Dial(ctx, rec)
}

func (n *BroadcastNode) BandwidthStats() (bytesSent, bytesReceived int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.rawBandwidth()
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
	case "RS":
		return newBroadcastNode(s.RS, conn, nodeNum, obs)
	case "gossipsub":
		return NewGossipsubNode(conn, nodeNum, logger, tw)
	default:
		return nil, fmt.Errorf("unknown strategy: %s", s.Name)
	}
}

// newBroadcastNode builds a pure-ethp2p endpoint and stack, registers broadcast,
// attaches and subscribes the RS channel, starts the stack and Serve loops.
// The returned node owns their shutdown and conn; on failure, the caller owns
// conn.
func newBroadcastNode(
	cfg rs.Config,
	conn net.PacketConn,
	nodeNum int,
	obs broadcast.Observer,
) (*BroadcastNode, error) {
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
		stack   *ethp2p.Stack
		engine  *broadcast.Engine
		channel *broadcast.Channel[*rs.ChunkIdent, *rs.Bitmap]
	)
	defer func() {
		if ok {
			return
		}
		if stack != nil {
			_ = stack.Close()
		}
		if channel != nil {
			channel.Stop()
		}
		if engine != nil {
			_ = engine.Close()
		}
		_ = endpoint.Close()
	}()

	stack, err = ethp2p.NewStack(endpoint.Ethp2p(), ethp2p.Config{PrivKey: key})
	if err != nil {
		return nil, err
	}
	bcastReg, err := stack.Register(broadcast.Protocol)
	if err != nil {
		return nil, err
	}
	if err := endpoint.Start(); err != nil {
		return nil, err
	}
	if err := stack.Start(); err != nil {
		return nil, err
	}
	engine = broadcast.NewEngine(broadcast.EngineConfig{Observer: obs})
	channel, err = broadcast.AttachChannel(engine, "broadcast", rs.NewScheme(cfg))
	if err != nil {
		return nil, err
	}
	recvCh := make(chan broadcast.FullMessage, 64)
	if err := channel.Subscribe(recvCh); err != nil {
		return nil, fmt.Errorf("failed to subscribe: %w", err)
	}
	ok = true

	ctx, cancel := context.WithCancel(context.Background())
	n := &BroadcastNode{
		num:      nodeNum,
		endpoint: endpoint,
		packet:   conn,
		stack:    stack,
		engine:   engine,
		channel:  channel,
		recvCh:   recvCh,
		ctx:      ctx,
		cancel:   cancel,
	}
	n.wg.Go(func() { _ = ethp2p.Serve(ctx, stack, nil) })
	n.wg.Go(func() { _ = engine.Serve(ctx, bcastReg) })
	return n, nil
}
