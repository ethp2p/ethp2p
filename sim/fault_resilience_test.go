package sim

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/frame"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/marcopolo/simnet"
	"github.com/quic-go/quic-go"
)

const (
	meshSlow    = 1
	meshCorrupt = 2
	meshNoisy   = 3
)

func TestFaultyMeshResilience(t *testing.T) {
	testFaultyMesh(t, 1, false)
}

func TestFaultyMeshResilienceMatrix(t *testing.T) {
	if !*runV2Bench {
		t.Skip("pass -v2.bench to run three faulty-mesh repetitions per payload")
	}
	testFaultyMesh(t, 3, true)
}

func testFaultyMesh(t *testing.T, reps int, include2MiB bool) {
	t.Helper()
	topo := verifyRegularMeshTopology(20, 6, 25, 80, 25, 202699)
	// Choose a first-hop healthy relay so churn happens during dissemination.
	originPeers := topo.EdgesMap()[0]
	slices.Sort(originPeers)
	churn := originPeers[slices.IndexFunc(originPeers, func(num int) bool { return !meshFaulty(num) })]
	t.Log("| Payload | Rep | Healthy delivered/eligible | Hit % | p50 | p95 | p99 | Total QUIC B | Invalid shards | Bad proof B / healthy |")
	t.Log("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
	cells := []struct {
		name     string
		size     int
		deadline time.Duration
	}{
		{"256 KiB", 256 << 10, 2 * time.Second},
	}
	if include2MiB {
		cells = append(cells, struct {
			name     string
			size     int
			deadline time.Duration
		}{"2 MiB", 2 << 20, 4 * time.Second})
	}
	for _, cell := range cells {
		for rep := range reps {
			t.Run(fmt.Sprintf("%s/rep-%d", cell.name, rep), func(t *testing.T) {
				r := runFaultyMesh(t, topo, cell.size, cell.deadline, churn, rep)
				slices.Sort(r.latencies)
				hit := 100 * float64(len(r.latencies)) / float64(r.eligible)
				t.Logf("| %s | %d | %d/%d | %.1f%% | %s | %s | %s | %d | %d | %d / %d |",
					cell.name, rep, len(r.latencies), r.eligible, hit,
					fmtVerifyDur(verifyPercentile(r.latencies, r.eligible, .50)),
					fmtVerifyDur(verifyPercentile(r.latencies, r.eligible, .95)),
					fmtVerifyDur(verifyPercentile(r.latencies, r.eligible, .99)),
					r.bytes, r.rejected, r.badProof, r.healthyProof)
				t.Logf("UDP loss %d/%d (%.3f%%), stall bytes %d, lease cancellations before healthy delivery %d, noise datagrams queued %d, relay %d disconnected at %s, misses %v",
					r.dropped, r.packets, 100*float64(r.dropped)/float64(r.packets),
					r.dripped, r.evictions, r.noise, churn, fmtVerifyDur(r.churnAt), r.misses)
				if hit < 98 {
					t.Errorf("healthy delivery: %d/%d (%.1f%%) by %s, want >=98%%", len(r.latencies), r.eligible, hit, cell.deadline)
				}
				if r.rejected == 0 || r.badProof == 0 || r.healthyProof != 0 {
					t.Errorf("invalid shards rejected=%d, bad proof faults B=%d healthy=%d, want >=1, >=1, 0",
						r.rejected, r.badProof, r.healthyProof)
				}
				if r.dropped == 0 || r.dripped == 0 || r.noise == 0 {
					t.Errorf("fault coverage: packet drops=%d, stall bytes=%d, noise datagrams=%d, want each >0",
						r.dropped, r.dripped, r.noise)
				}
				// The larger transfer leaves time for an alternate to outlast a
				// lease while the destination is still collecting shards.
				if cell.size == 2<<20 && r.evictions == 0 {
					t.Error("no slow reader was displaced before its destination decoded")
				}
			})
		}
	}
}

func meshFaulty(num int) bool { return num >= meshSlow && num <= meshNoisy }

type faultyMeshResult struct {
	latencies                 []time.Duration
	misses                    []int
	eligible, rejected        int
	badProof, healthyProof    int
	bytes, packets, dropped   int
	dripped, evictions, noise int
	churnAt                   time.Duration
}

// Each directed link has its own seeded phase. It loses one out of every
// 200 sends regardless of how writes on different connections interleave.
type faultyMeshLink struct {
	seq       atomic.Uint64
	dropPhase uint64
}

type faultyMeshConn struct {
	net.PacketConn
	active                  atomic.Bool
	links                   map[string]*faultyMeshLink
	bytes, packets, dropped atomic.Int64
}

func (c *faultyMeshConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	if c.active.Load() {
		c.bytes.Add(int64(len(p)))
		c.packets.Add(1)
		link := c.links[addr.(*net.UDPAddr).IP.String()]
		if link.seq.Add(1)%200 == link.dropPhase {
			c.dropped.Add(1)
			return len(p), nil
		}
	}
	return c.PacketConn.WriteTo(p, addr)
}

type faultyMeshObserver struct {
	corrupt                              identity.PeerID
	active                               chan struct{}
	decoded                              atomic.Bool
	rejected, acceptedCorrupt, evictions atomic.Int64
}

func (*faultyMeshObserver) OnPublish(broadcast.TopicID, broadcast.ObjectID, int) {}
func (*faultyMeshObserver) OnPieceSent(broadcast.TopicID, broadcast.ObjectID, identity.PeerID, broadcast.SendOutcome, int) {
}

func (o *faultyMeshObserver) OnDecoded(broadcast.TopicID, broadcast.ObjectID, int) {
	o.decoded.Store(true)
}

func (o *faultyMeshObserver) OnPieceRecv(_ broadcast.TopicID, _ broadcast.ObjectID, from identity.PeerID, verdict broadcast.Verdict, _ int) {
	switch verdict {
	case broadcast.VerdictInvalid:
		if from == o.corrupt {
			o.rejected.Add(1)
		}
	case broadcast.VerdictAccepted:
		if from == o.corrupt {
			o.acceptedCorrupt.Add(1)
		}
		if o.active != nil {
			select {
			case o.active <- struct{}{}:
			default:
			}
		}
	}
}

type faultyMeshNode struct {
	*BroadcastNode
	raw   *ethp2p.Registration
	peers map[int]*ethp2p.Peer
}

func (n *faultyMeshNode) close() error {
	if n.raw == nil {
		return n.Close()
	}
	n.cancel()
	err := errors.Join(n.stack.Close(), n.endpoint.Close(), n.packet.Close())
	n.wg.Wait()
	return err
}

func startFaultyMeshNode(t *testing.T, num int, conn net.PacketConn, strategy Strategy, obs *faultyMeshObserver, onFault func(broadcast.Fault)) *faultyMeshNode {
	t.Helper()
	t.Cleanup(func() { _ = conn.Close() })
	key, _, err := nodeIdentity(num)
	if err != nil {
		t.Fatal(err)
	}
	endpoint, err := transport.NewEndpoint(key, conn, transport.Shadow())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = endpoint.Close() })
	stack, err := ethp2p.NewStack(endpoint, ethp2p.Config{PrivKey: key})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stack.Close() })
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	n := &faultyMeshNode{
		BroadcastNode: &BroadcastNode{
			num: num, endpoint: endpoint, stack: stack, packet: conn, ctx: ctx, cancel: cancel,
			warmupPeers: make(map[identity.PeerID]*ethp2p.Peer), warmupCh: make(chan struct{}),
		},
	}
	warmup, err := stack.Register(warmupProtocol)
	if err != nil {
		t.Fatal(err)
	}
	if meshFaulty(num) {
		n.raw, err = stack.Register(broadcast.Protocol)
		if err != nil {
			t.Fatal(err)
		}
	} else {
		scheme, err := strategy.BuildScheme()
		if err != nil {
			t.Fatal(err)
		}
		n.engine, err = broadcast.New(stack, broadcast.Limits{Observer: obs})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = n.engine.Close() })
		n.topic, err = n.engine.Join(broadcastTopicID, broadcast.TopicConfig{
			Scheme: scheme, Relay: broadcast.VerifiedCutThrough, OnFault: onFault,
			Admit: func(context.Context, broadcast.Offer) (time.Time, error) {
				return time.Now().Add(defaultBroadcastServeTTL), nil
			},
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := endpoint.Start(); err != nil {
		t.Fatal(err)
	}
	n.wg.Go(func() { _ = ethp2p.Serve(ctx, stack, ethp2p.ServeOptions{}) })
	n.wg.Go(func() { n.serveWarmup(ctx, warmup) })
	t.Cleanup(func() {
		if err := n.close(); err != nil {
			t.Errorf("close node %d: %v", num, err)
		}
	})
	return n
}

func prepareFaultyMesh(t *testing.T, topo Topology, nodes []*faultyMeshNode, size int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	peers := topo.EdgesMap()
	peerNums := make(map[identity.PeerID]int, len(nodes))
	for num, node := range nodes {
		peerNums[node.stack.PeerID()] = num
	}
	var wg sync.WaitGroup
	for _, e := range topo.Edges {
		wg.Go(func() {
			if err := nodes[e.Source].DialPeer(ctx, e.Target, nodes[e.Target].Addr()); err != nil {
				t.Errorf("dial %d->%d: %v", e.Source, e.Target, err)
			}
		})
	}
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}
	for _, node := range nodes {
		wg.Go(func() {
			if node.raw == nil {
				if err := node.AwaitReady(ctx, peers[node.num]); err != nil {
					t.Errorf("ready %d: %v", node.num, err)
				}
				return
			}
			node.peers = make(map[int]*ethp2p.Peer)
			sub := frame.Append(wire.AppendHeader(nil, 0), 1, []byte(broadcastTopicID))
			for range peers[node.num] {
				p, err := node.raw.AcceptPeer(ctx)
				if err != nil {
					t.Errorf("raw peer %d: %v", node.num, err)
					return
				}
				s, err := p.OpenUniStream(ctx)
				if err == nil {
					// Leave SUB open for the life of the connection.
					_, err = s.Write(sub)
				}
				if err != nil {
					t.Errorf("raw SUB %d->%d: %v", node.num, peerNums[p.ID()], err)
					return
				}
				node.peers[peerNums[p.ID()]] = p
			}
		})
	}
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}
	warmupBytes := AutoWarmupBytes(topo, size)
	for _, e := range topo.Edges {
		wg.Go(func() {
			if err := nodes[e.Source].WarmupPeer(ctx, e.Target, warmupBytes[e.Source][e.Target]); err != nil {
				t.Errorf("warmup %d->%d: %v", e.Source, e.Target, err)
			}
		})
	}
	wg.Wait()
	for _, node := range nodes {
		if err := node.AwaitWarmup(ctx, peers[node.num]); err != nil {
			t.Fatalf("await warmup %d: %v", node.num, err)
		}
	}
	if t.Failed() {
		t.FailNow()
	}
}

func runFaultyMesh(t *testing.T, topo Topology, size int, deadline time.Duration, churn, rep int) (out faultyMeshResult) {
	t.Helper()
	// The bubble requires every goroutine it starts to exit after cleanup.
	synctest.Test(t, func(t *testing.T) {
		drv := &SimnetDriver{Topology: topo}
		drv.init()
		t.Cleanup(func() { _ = drv.Close() })
		peers := topo.EdgesMap()
		ids := make(map[identity.PeerID]int, len(topo.Nodes))
		for _, spec := range topo.Nodes {
			_, pid, err := nodeIdentity(spec.Num)
			if err != nil {
				t.Fatal(err)
			}
			ids[pid] = spec.Num
			drv.ipToNode[simnet.IntToPublicIPv4(spec.Num).String()] = spec.Num
		}
		_, corrupt, err := nodeIdentity(meshCorrupt)
		if err != nil {
			t.Fatal(err)
		}
		var badProof, healthyProof atomic.Int64
		payload := makeVerifyPayload(size, uint64(rep+1)*0x517CC1B727220A95^uint64(size))
		hash := sha256.Sum256(payload)
		id := broadcast.ObjectID(hash)
		onFault := func(f broadcast.Fault) {
			if f.Kind != broadcast.FaultBadPieceProof {
				return
			}
			num := ids[f.Peer]
			switch {
			case num == meshCorrupt && f.Object == id && f.Topic == broadcastTopicID:
				badProof.Add(1)
			case !meshFaulty(num):
				healthyProof.Add(1)
				t.Errorf("bad proof attributed to healthy node %d: %+v", num, f)
			default:
				t.Errorf("unexpected bad proof: %+v", f)
			}
		}
		strategy := Strategy{Name: "RS", DataShards: 16, ParityShards: 16, ForwardMultiplier: 4}
		nodes := make([]*faultyMeshNode, len(topo.Nodes))
		conns := make([]*faultyMeshConn, len(nodes))
		observers := make([]faultyMeshObserver, len(nodes))
		activeRelay := make(chan struct{}, 1)
		observers[churn].active = activeRelay
		for _, spec := range topo.Nodes {
			num := spec.Num
			ip := simnet.IntToPublicIPv4(num).To4()
			raw := drv.simnet.NewEndpoint(&net.UDPAddr{IP: ip, Port: DefaultListenPort}, simnet.NodeBiDiLinkSettings{
				Uplink:   simnet.LinkSettings{BitsPerSecond: spec.UploadBWMbps * simnet.Mibps},
				Downlink: simnet.LinkSettings{BitsPerSecond: spec.DownloadBWMbps * simnet.Mibps},
			})
			conn := &faultyMeshConn{PacketConn: canonicalSimnetConn{raw}, links: make(map[string]*faultyMeshLink)}
			for _, peer := range peers[num] {
				rng := rand.NewPCG(uint64(rep+1)*20+uint64(num), uint64(peer))
				conn.links[simnet.IntToPublicIPv4(peer).String()] = &faultyMeshLink{dropPhase: rng.Uint64() % 200}
			}
			conns[num] = conn
			observers[num].corrupt = corrupt
			nodes[num] = startFaultyMeshNode(t, num, conn, strategy, &observers[num], onFault)
		}
		drv.Start()
		prepareFaultyMesh(t, topo, nodes, size)
		// Exclude warmup recovery traffic using the same measurement window as the matrix.
		<-time.After(500 * time.Millisecond)
		synctest.Wait()
		start := time.Now()
		ctx, cancel := context.WithDeadline(t.Context(), start.Add(deadline+500*time.Millisecond))
		defer cancel()
		arrivals := make([]time.Duration, len(nodes))
		var wg sync.WaitGroup
		var activity faultyMeshActivity
		for _, n := range nodes {
			switch {
			case n.raw != nil:
				wg.Go(func() { n.injectMeshFaults(t, ctx, id, int64(size/16), churn, observers, &activity) })
			default:
				wg.Go(func() {
					for {
						d, err := n.topic.Receive(ctx)
						if err != nil {
							if ctx.Err() == nil && (n.num != churn || !errors.Is(err, broadcast.ErrClosed)) {
								t.Errorf("receive node %d: %v", n.num, err)
							}
							return
						}
						at := time.Since(start)
						if d.ID != id || sha256.Sum256(d.Data) != hash {
							t.Errorf("node %d decoded corrupted object %x (%d bytes)", n.num, d.ID, len(d.Data))
							d.Reject(errors.New("wrong object"))
							continue
						}
						if err := d.Accept(); err != nil {
							t.Errorf("accept node %d: %v", n.num, err)
							continue
						}
						if arrivals[n.num] == 0 {
							arrivals[n.num] = at
						}
					}
				})
			}
		}
		wg.Go(func() {
			select {
			case <-activeRelay:
				out.churnAt = time.Since(start)
			case <-ctx.Done():
				t.Errorf("relay %d saw no shard before disconnect", churn)
			}
			if err := nodes[churn].close(); err != nil {
				t.Errorf("disconnect relay %d: %v", churn, err)
			}
		})
		for _, conn := range conns {
			conn.active.Store(true)
		}
		if err := nodes[0].topic.Publish(ctx, broadcast.Object{ID: id, Data: payload}, broadcast.PublishOptions{
			ServeUntil: start.Add(defaultBroadcastServeTTL),
		}); err != nil {
			t.Errorf("publish: %v", err)
			cancel()
		}
		wg.Wait()
		synctest.Wait()
		for num, at := range arrivals {
			conns[num].active.Store(false)
			out.bytes += int(conns[num].bytes.Load())
			out.packets += int(conns[num].packets.Load())
			out.dropped += int(conns[num].dropped.Load())
			out.rejected += int(observers[num].rejected.Load())
			if accepted := observers[num].acceptedCorrupt.Load(); accepted != 0 {
				t.Errorf("healthy node %d accepted %d corrupt shards from Node B", num, accepted)
			}
			if num == 0 || num == churn || meshFaulty(num) {
				continue
			}
			out.eligible++
			if at > 0 && at <= deadline {
				out.latencies = append(out.latencies, at)
				out.evictions += int(observers[num].evictions.Load())
			} else {
				out.misses = append(out.misses, num)
			}
		}
		out.dripped, out.noise = int(activity.dripped.Load()), int(activity.noise.Load())
		// Close drains OnFault before reading the final attribution counters.
		for _, n := range nodes {
			if n.raw == nil {
				if err := n.close(); err != nil {
					t.Errorf("close node %d: %v", n.num, err)
				}
			}
		}
		out.badProof, out.healthyProof = int(badProof.Load()), int(healthyProof.Load())
	})
	return out
}

type faultyMeshActivity struct {
	dripped, noise atomic.Int64
}

func (n *faultyMeshNode) injectMeshFaults(t *testing.T, ctx context.Context, id broadcast.ObjectID, bodySize int64, churn int, observers []faultyMeshObserver, activity *faultyMeshActivity) {
	var read, inject sync.WaitGroup
	var seen sync.Map
	var noise sync.Once
	for from, p := range n.peers {
		read.Go(func() {
			for {
				s, err := p.AcceptUniStream(ctx)
				if err != nil {
					return
				}
				if deadline, ok := ctx.Deadline(); ok {
					_ = s.SetReadDeadline(deadline)
				}
				kind, err := wire.ReadHeader(s)
				if err == nil && kind == 0 {
					continue
				}
				if err != nil || kind != 2 {
					s.CancelRead(quic.StreamErrorCode(wire.Closing.Wire()))
					continue
				}
				typ, head, err := frame.Read(s, 32<<10)
				if err != nil {
					continue
				}
				// For this 32-leaf RS tree, the 162-byte header ends in five hashes.
				idx := binary.BigEndian.Uint16(head[len(head)-162:])
				if _, loaded := seen.LoadOrStore(idx, struct{}{}); loaded {
					s.CancelRead(quic.StreamErrorCode(broadcast.Redundant.Wire()))
					continue
				}
				streamHead := frame.Append(wire.AppendHeader(nil, kind), typ, head)
				if n.num == meshNoisy {
					s.CancelRead(quic.StreamErrorCode(broadcast.Redundant.Wire()))
					noise.Do(func() {
						for to, peer := range n.peers {
							if !meshFaulty(to) && to != churn {
								inject.Go(func() { sendFaultyMeshHints(t, ctx, peer, id, activity) })
							}
						}
					})
					continue
				}
				var body []byte
				if n.num == meshCorrupt {
					body, err = io.ReadAll(io.LimitReader(s, bodySize+1))
					if err != nil {
						continue
					}
					if int64(len(body)) != bodySize {
						t.Errorf("corruption fixture read %d shard bytes, want %d", len(body), bodySize)
						continue
					}
					body[0] ^= 0x80
					// Target an alternate shard index so fast neighbors that already
					// hold idx still receive and verify a corrupted shard from meshCorrupt.
					altHead := append([]byte(nil), head...)
					binary.BigEndian.PutUint16(altHead[len(altHead)-162:], (idx+16)%32)
					streamHead = frame.Append(wire.AppendHeader(nil, kind), typ, altHead)
				} else {
					s.CancelRead(quic.StreamErrorCode(broadcast.Redundant.Wire()))
				}
				for to, peer := range n.peers {
					if to == from || to == 0 || to == churn || meshFaulty(to) {
						continue
					}
					inject.Go(func() { sendFaultyMeshShard(t, ctx, peer, streamHead, body, &observers[to], activity) })
				}
			}
		})
	}
	read.Wait()
	inject.Wait()
}

func sendFaultyMeshShard(t *testing.T, ctx context.Context, peer *ethp2p.Peer, head, body []byte, target *faultyMeshObserver, activity *faultyMeshActivity) {
	s, err := peer.OpenUniStream(ctx)
	if err != nil {
		if ctx.Err() == nil {
			t.Errorf("open faulty shard stream to %s: %v", peer.ID(), err)
		}
		return
	}
	closed := false
	defer func() {
		if !closed {
			s.CancelWrite(quic.StreamErrorCode(wire.Closing.Wire()))
		}
	}()
	end, _ := ctx.Deadline()
	_ = s.SetWriteDeadline(end)
	started := time.Now()
	if _, err := s.Write(head); err != nil {
		return
	}
	if body != nil {
		if _, err := s.Write(body); err == nil {
			closed = s.Close() == nil
		}
		return
	}
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.Context().Done():
			reset, ok := errors.AsType[*quic.StreamError](context.Cause(s.Context()))
			if ok && reset.Remote && reset.ErrorCode == quic.StreamErrorCode(wire.Closing.Wire()) &&
				time.Since(started) >= 300*time.Millisecond && !target.decoded.Load() {
				target.evictions.Add(1)
			}
			return
		case <-tick.C:
			if count, err := s.Write([]byte{0}); err == nil {
				activity.dripped.Add(int64(count))
			}
		}
	}
}

func sendFaultyMeshHints(t *testing.T, ctx context.Context, p *ethp2p.Peer, id broadcast.ObjectID, activity *faultyMeshActivity) {
	prefix := func(kind byte, object broadcast.ObjectID) []byte {
		return append(append([]byte{kind, byte(len(broadcastTopicID))}, broadcastTopicID...), object[:]...)
	}
	hint := func(object broadcast.ObjectID, epoch, seq, have, busy uint64) []byte {
		b := binary.LittleEndian.AppendUint64(prefix(4, object), epoch)
		b = binary.LittleEndian.AppendUint64(b, seq)
		b = binary.LittleEndian.AppendUint64(b, have)
		return binary.LittleEndian.AppendUint64(b, busy)
	}
	unknown := id
	unknown[0] ^= 1
	ones := ^uint64(0)
	invalid := hint(id, 2, 1, ones, ones)
	packets := [][]byte{
		invalid[:50], invalid, hint(unknown, 2, 1, 0xffffffff, 0),
		hint(id, 2, 1, 0, 0xffffffff), hint(id, 1, 2, 0xffffffff, 0),
		prefix(3, id),
	}
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		for _, b := range packets {
			if err := p.SendDatagram(b); err != nil {
				t.Errorf("queue faulty datagram to %s: %v", p.ID(), err)
				return
			}
			activity.noise.Add(1)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}
