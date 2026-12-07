package sim

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/broadcast/rs"
	"github.com/ethp2p/ethp2p/compat/libp2p/stackhost"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	pubsubpb "github.com/libp2p/go-libp2p-pubsub/pb"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"
)

type stackHostTrace struct {
	grafts chan peer.ID
	reject chan string
}

type stackHostPacketConn struct {
	net.PacketConn
	dropNext atomic.Bool
	dropped  chan struct{}
}

func (c *stackHostPacketConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	if len(p) >= 1000 && c.dropNext.CompareAndSwap(true, false) {
		close(c.dropped)
		return len(p), nil
	}
	return c.PacketConn.WriteTo(p, addr)
}

func (tr *stackHostTrace) Trace(e *pubsubpb.TraceEvent) {
	switch e.GetType() {
	case pubsubpb.TraceEvent_GRAFT:
		select {
		case tr.grafts <- peer.ID(e.GetGraft().GetPeerID()):
		default:
		}
	case pubsubpb.TraceEvent_REJECT_MESSAGE:
		select {
		case tr.reject <- e.GetRejectMessage().GetReason():
		default:
		}
	}
}

func TestStackHostGossipSub(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	t.Cleanup(func() {
		// PubSub cancels its workers through context and has no join API.
		deadline, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		stacks := make([]byte, 1<<20)
		for {
			n := runtime.Stack(stacks, true)
			var leaked []string
			for s := range strings.SplitSeq(string(stacks[:n]), "\n\n") {
				if strings.Contains(s, "github.com/libp2p/go-libp2p-pubsub.") ||
					strings.Contains(s, "compat/libp2p/stackhost.") ||
					strings.Contains(s, "pstoremem.(*memoryAddrBook).background") ||
					strings.Contains(s, "github.com/quic-go/quic-go.") ||
					strings.Contains(s, "ethp2p/broadcast.") ||
					strings.Contains(s, "ethp2p/transport.") {
					leaked = append(leaked, s)
				}
			}
			if len(leaked) == 0 {
				return
			}
			select {
			case <-tick.C:
			case <-deadline.Done():
				t.Fatalf("workers still running after shutdown:\n%s", strings.Join(leaked, "\n\n"))
			}
		}
	})
	const topicName = "stackhost-live"
	const invalid, valid = "invalid", "valid"
	scheme, err := rs.NewScheme(rs.DefaultConfig())
	require.NoError(t, err)
	var nodes [4]struct {
		host    *stackhost.Host
		topic   *pubsub.Topic
		sub     *pubsub.Subscription
		rsTopic *broadcast.Topic
		trace   *stackHostTrace
	}
	var serve sync.WaitGroup
	t.Cleanup(func() { cancel(); serve.Wait() })
	loss := &stackHostPacketConn{dropped: make(chan struct{})}
	for i := range nodes {
		n := &nodes[i]
		key, err := identity.GenPrivKey()
		require.NoError(t, err)
		pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { _ = pc.Close() })
		if i == 0 {
			loss.PacketConn = pc
			pc = loss
		}
		ep, err := transport.NewEndpoint(key, pc, transport.Interop().WithProfiles(transport.ProfilePrefix))
		require.NoError(t, err)
		t.Cleanup(func() { _ = ep.Close() })
		require.NoError(t, ep.Start())
		stack, err := ethp2p.NewStack(ep, ethp2p.Config{PrivKey: key, EnableEvents: true})
		require.NoError(t, err)
		t.Cleanup(func() { _ = stack.Close() })
		n.host, err = stackhost.New(stack, 20)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, n.host.Close()) })
		engine, err := broadcast.New(stack, broadcast.Limits{})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, engine.Close()) })
		n.rsTopic, err = engine.Join(topicName, broadcast.TopicConfig{Scheme: scheme})
		require.NoError(t, err)
		n.trace = &stackHostTrace{grafts: make(chan peer.ID, 8), reject: make(chan string, 8)}
		psCtx, stopPS := context.WithCancel(ctx)
		t.Cleanup(stopPS)
		ps, err := pubsub.NewGossipSub(psCtx, n.host,
			pubsub.WithNoAuthor(),
			pubsub.WithMessageIdFn(func(m *pubsubpb.Message) string {
				hash := sha256.Sum256(m.GetData())
				return string(hash[:])
			}),
			pubsub.WithEventTracer(n.trace),
		)
		require.NoError(t, err)
		require.NoError(t, ps.RegisterTopicValidator(topicName, pubsub.ValidatorEx(func(_ context.Context, from peer.ID, m *pubsub.Message) pubsub.ValidationResult {
			// A permissive sender lets the invalid message reach the remote validators.
			if string(m.Data) == valid || from == n.host.ID() {
				return pubsub.ValidationAccept
			}
			return pubsub.ValidationReject
		})))
		n.topic, err = ps.Join(topicName)
		require.NoError(t, err)
		n.sub, err = n.topic.Subscribe()
		require.NoError(t, err)
		t.Cleanup(func() { n.sub.Cancel(); _ = n.topic.Close() })
		require.NoError(t, n.host.Start(ctx))
		serve.Go(func() { _ = ethp2p.Serve(ctx, stack, ethp2p.ServeOptions{}) })
	}

	for i := range nodes {
		for _, remote := range nodes[i+1:] {
			require.NoError(t, nodes[i].host.Connect(ctx, peer.AddrInfo{ID: remote.host.ID(), Addrs: remote.host.Addrs()}))
		}
	}
	grafted := make(map[peer.ID]bool)
	for len(grafted) < len(nodes)-1 {
		select {
		case id := <-nodes[0].trace.grafts:
			grafted[id] = true
		case <-ctx.Done():
			t.Fatalf("GossipSub mesh contains %d neighbors: %v", len(grafted), ctx.Err())
		}
	}
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for len(nodes[0].rsTopic.Peers()) != len(nodes)-1 {
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}

	payload := bytes.Repeat([]byte{0xd3, 0x8e, 0xf2, 0x45}, 64<<10)
	object := broadcast.Object{ID: sha256.Sum256(payload), Data: payload}
	loss.dropNext.Store(true)
	require.NoError(t, nodes[0].rsTopic.Publish(ctx, object, broadcast.PublishOptions{}))
	require.NoError(t, nodes[0].topic.Publish(ctx, []byte(invalid)))
	for i, n := range nodes[1:] {
		select {
		case reason := <-n.trace.reject:
			require.Equal(t, pubsub.RejectValidationFailed, reason, "node %d", i+1)
		case <-ctx.Done():
			t.Fatalf("node %d did not reject invalid message: %v", i+1, ctx.Err())
		}
	}
	require.NoError(t, nodes[0].topic.Publish(ctx, []byte(valid)))
	for _, n := range nodes[1:] {
		msg, err := n.sub.Next(ctx)
		require.NoError(t, err)
		require.Equal(t, valid, string(msg.Data))
		delivery, err := n.rsTopic.Receive(ctx)
		require.NoError(t, err)
		require.Equal(t, object.ID, delivery.ID)
		require.True(t, bytes.Equal(payload, delivery.Data))
		require.NoError(t, delivery.Accept())
	}
	for _, n := range nodes {
		require.Len(t, n.host.Network().Conns(), 3)
	}
	select {
	case <-loss.dropped:
	default:
		t.Fatal("configured UDP loss was never exercised")
	}
	receipt := fmt.Sprintf("4 nodes, 6 native QUIC links, 1 dropped UDP datagram, 3 valid deliveries, 3 validator rejections, 3 RS deliveries of %d bytes (SHA-256 %x)\n", len(payload), object.ID)
	require.NoError(t, os.WriteFile(filepath.Join(t.ArtifactDir(), "mesh.txt"), []byte(receipt), 0o600))
	t.Log(strings.TrimSpace(receipt))
}
