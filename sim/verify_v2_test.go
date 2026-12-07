package sim

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	json "encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	mrand "math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/broadcast/rs"
	"github.com/ethp2p/ethp2p/frame"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/marcopolo/simnet"
	"github.com/quic-go/quic-go"
)

var runV2Bench = flag.Bool("v2.bench", false, "run production v2 Simnet verification benchmarks (Checks A & B)")

// --- Deterministic topologies matching Phase 1 sim/BAKEOFF.md ---

func verifyChainTopology(n, latencyMs, bwMbps int) Topology {
	nodes := make([]NodeSpec, n)
	for i := range n {
		nodes[i] = NodeSpec{Num: i, UploadBWMbps: bwMbps, DownloadBWMbps: bwMbps}
	}
	edges := make([]EdgeSpec, 0, n-1)
	for i := range n - 1 {
		edges = append(edges, EdgeSpec{Source: i, Target: i + 1, LatencyMs: latencyMs})
	}
	return Topology{Nodes: nodes, Edges: edges}
}

func verifyRegularMeshTopology(n, d, minLatMs, maxLatMs, bwMbps int, seed uint64) Topology {
	rng := mrand.New(mrand.NewPCG(seed, seed^0x9E3779B97F4A7C15))
	nodes := make([]NodeSpec, n)
	for i := range n {
		nodes[i] = NodeSpec{Num: i, UploadBWMbps: bwMbps, DownloadBWMbps: bwMbps}
	}
	adj := make([]map[int]bool, n)
	for i := range n {
		adj[i] = make(map[int]bool)
	}
	half := d / 2
	for i := range n {
		for step := 1; step <= half; step++ {
			j := (i + step) % n
			adj[i][j] = true
			adj[j][i] = true
		}
	}
	for range n * d * 8 {
		u := rng.IntN(n)
		v := rng.IntN(n)
		if u == v || !adj[u][v] {
			continue
		}
		x := rng.IntN(n)
		y := rng.IntN(n)
		if x == y || !adj[x][y] || x == u || x == v || y == u || y == v {
			continue
		}
		if adj[u][x] || adj[v][y] {
			continue
		}
		delete(adj[u], v)
		delete(adj[v], u)
		delete(adj[x], y)
		delete(adj[y], x)
		adj[u][x] = true
		adj[x][u] = true
		adj[v][y] = true
		adj[y][v] = true
		if !verifyGraphConnected(adj) {
			delete(adj[u], x)
			delete(adj[x], u)
			delete(adj[v], y)
			delete(adj[y], v)
			adj[u][v] = true
			adj[v][u] = true
			adj[x][y] = true
			adj[y][x] = true
		}
	}
	var edges []EdgeSpec
	for u := range n {
		for v := u + 1; v < n; v++ {
			if adj[u][v] {
				lat := minLatMs + rng.IntN(maxLatMs-minLatMs+1)
				edges = append(edges, EdgeSpec{Source: u, Target: v, LatencyMs: lat})
			}
		}
	}
	return Topology{Nodes: nodes, Edges: edges}
}

func verifyGraphConnected(adj []map[int]bool) bool {
	visited := make([]bool, len(adj))
	q := []int{0}
	visited[0] = true
	seen := 0
	for len(q) > 0 {
		cur := q[0]
		q = q[1:]
		seen++
		for nxt := range adj[cur] {
			if !visited[nxt] {
				visited[nxt] = true
				q = append(q, nxt)
			}
		}
	}
	return seen == len(adj)
}

func verifyDiamondTopology() Topology {
	nodes := make([]NodeSpec, 12)
	nodes[0] = NodeSpec{Num: 0, UploadBWMbps: 10, DownloadBWMbps: 25}
	for i := 1; i < 12; i++ {
		nodes[i] = NodeSpec{Num: i, UploadBWMbps: 25, DownloadBWMbps: 25}
	}
	edges := []EdgeSpec{
		{Source: 0, Target: 1, LatencyMs: 25},
		{Source: 0, Target: 2, LatencyMs: 25},
		{Source: 0, Target: 3, LatencyMs: 25},
		{Source: 0, Target: 4, LatencyMs: 25},
		{Source: 1, Target: 2, LatencyMs: 25},
		{Source: 2, Target: 3, LatencyMs: 25},
		{Source: 3, Target: 4, LatencyMs: 25},
		{Source: 4, Target: 1, LatencyMs: 25},
		{Source: 1, Target: 5, LatencyMs: 30},
		{Source: 1, Target: 6, LatencyMs: 30},
		{Source: 2, Target: 6, LatencyMs: 30},
		{Source: 2, Target: 7, LatencyMs: 30},
		{Source: 3, Target: 7, LatencyMs: 30},
		{Source: 3, Target: 8, LatencyMs: 30},
		{Source: 4, Target: 8, LatencyMs: 30},
		{Source: 4, Target: 5, LatencyMs: 30},
		{Source: 5, Target: 6, LatencyMs: 25},
		{Source: 6, Target: 7, LatencyMs: 25},
		{Source: 7, Target: 8, LatencyMs: 25},
		{Source: 8, Target: 5, LatencyMs: 25},
		{Source: 5, Target: 9, LatencyMs: 35},
		{Source: 5, Target: 10, LatencyMs: 35},
		{Source: 6, Target: 9, LatencyMs: 35},
		{Source: 6, Target: 11, LatencyMs: 35},
		{Source: 7, Target: 10, LatencyMs: 35},
		{Source: 7, Target: 11, LatencyMs: 35},
		{Source: 8, Target: 9, LatencyMs: 35},
		{Source: 8, Target: 10, LatencyMs: 35},
		{Source: 8, Target: 11, LatencyMs: 35},
		{Source: 9, Target: 10, LatencyMs: 25},
		{Source: 10, Target: 11, LatencyMs: 25},
		{Source: 11, Target: 9, LatencyMs: 25},
	}
	return Topology{Nodes: nodes, Edges: edges}
}

func makeVerifyPayload(size int, seed uint64) []byte {
	var key [32]byte
	binary.BigEndian.PutUint64(key[0:8], seed)
	binary.BigEndian.PutUint64(key[8:16], uint64(size))
	buf := make([]byte, size)
	_, _ = mrand.NewChaCha8(key).Read(buf)
	return buf
}

func verifyPercentile(sorted []time.Duration, eligible int, q float64) time.Duration {
	if eligible == 0 {
		return 0
	}
	rank := max(min(int(float64(eligible)*q+0.999999)-1, eligible-1), 0)
	if rank >= len(sorted) {
		return -1
	}
	return sorted[rank]
}

func fmtVerifyDur(d time.Duration) string {
	if d < 0 {
		return "MISS"
	}
	return fmt.Sprintf("%.1fms", float64(d)/float64(time.Millisecond))
}

func fmtVerifyBytes(b uint64) string {
	switch {
	case b >= 1<<20:
		return fmt.Sprintf("%.2f MiB", float64(b)/(1<<20))
	case b >= 1<<10:
		return fmt.Sprintf("%.1f KiB", float64(b)/(1<<10))
	default:
		return fmt.Sprintf("%d B", b)
	}
}

type verifyRepMetrics struct {
	Delivered      int
	Eligible       int
	P50            time.Duration
	P99            time.Duration
	OriginBytes    uint64
	TotalQUICBytes uint64
}

func medianVerifyMetrics(reps []verifyRepMetrics) verifyRepMetrics {
	mid := len(reps) / 2
	deliv := 0
	elig := 0
	p50s := make([]time.Duration, len(reps))
	p99s := make([]time.Duration, len(reps))
	origs := make([]uint64, len(reps))
	totals := make([]uint64, len(reps))
	for i, r := range reps {
		deliv += r.Delivered
		elig += r.Eligible
		p50s[i] = r.P50
		p99s[i] = r.P99
		origs[i] = r.OriginBytes
		totals[i] = r.TotalQUICBytes
	}
	sortDur := func(s []time.Duration) {
		slices.SortFunc(s, func(a, b time.Duration) int {
			// Treat <0 (MISS) as +infinity.
			if a < 0 && b < 0 {
				return 0
			}
			if a < 0 {
				return 1
			}
			if b < 0 {
				return -1
			}
			return cmp.Compare(a, b)
		})
	}
	sortDur(p50s)
	sortDur(p99s)
	slices.Sort(origs)
	slices.Sort(totals)
	return verifyRepMetrics{
		Delivered:      deliv,
		Eligible:       elig,
		P50:            p50s[mid],
		P99:            p99s[mid],
		OriginBytes:    origs[mid],
		TotalQUICBytes: totals[mid],
	}
}

// --- Check B: Production v2 broadcast/rs & broadcast/whole Simnet matrix ---

func prepareVerifyV2(t *testing.T, topo Topology, nodes map[int]*BroadcastNode, payloadSize int) {
	t.Helper()
	peers := topo.EdgesMap()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	for _, ns := range topo.Nodes {
		for _, v := range peers[ns.Num] {
			if ns.Num < v {
				wg.Go(func() {
					if err := nodes[ns.Num].DialPeer(ctx, v, nodes[v].Addr()); err != nil {
						t.Errorf("dial %d->%d: %v", ns.Num, v, err)
					}
				})
			}
		}
	}
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}
	for _, ns := range topo.Nodes {
		wg.Go(func() {
			if err := nodes[ns.Num].AwaitReady(ctx, peers[ns.Num]); err != nil {
				t.Errorf("ready %d: %v", ns.Num, err)
			}
		})
	}
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}

	warmupBytes := AutoWarmupBytes(topo, payloadSize)
	for _, ns := range topo.Nodes {
		wg.Go(func() {
			u := ns.Num
			var outgoing sync.WaitGroup
			for _, v := range peers[u] {
				if u < v {
					outgoing.Go(func() {
						if err := nodes[u].WarmupPeer(ctx, v, warmupBytes[u][v]); err != nil {
							t.Errorf("warmup %d->%d: %v", u, v, err)
						}
					})
				}
			}
			outgoing.Wait()
			if err := nodes[u].AwaitWarmup(ctx, peers[u]); err != nil {
				t.Errorf("await warmup %d: %v", u, err)
			}
		})
	}
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}
	<-time.After(500 * time.Millisecond)
}

func runProductionV2Cell(t *testing.T, topo Topology, strat Strategy, payloadSize int, deadline time.Duration, rep int) verifyRepMetrics {
	t.Helper()
	var out verifyRepMetrics

	synctest.Test(t, func(t *testing.T) {
		drv := &SimnetDriver{Strategy: strat, Topology: topo}
		nodes := make(map[int]*BroadcastNode, len(topo.Nodes))
		for _, ns := range topo.Nodes {
			nd, err := drv.NewNode(ns.Num, nil)
			if err != nil {
				t.Fatalf("new node %d: %v", ns.Num, err)
			}
			nodes[ns.Num] = nd.(*BroadcastNode)
		}
		defer func() {
			for _, nd := range nodes {
				_ = nd.Close()
			}
			_ = drv.Close()
		}()

		drv.Start()
		prepareVerifyV2(t, topo, nodes, payloadSize)
		for _, nd := range nodes {
			nd.ResetBandwidthStats()
		}

		payloadSeed := uint64(rep+1)*0x517CC1B727220A95 ^ uint64(payloadSize)
		payload := makeVerifyPayload(payloadSize, payloadSeed)
		wantHash := sha256.Sum256(payload)
		wantID := broadcast.ObjectID(wantHash)
		wantHex := hex.EncodeToString(wantHash[:])

		eligible := len(topo.Nodes) - 1
		recvCtx, cancelRecv := context.WithTimeout(t.Context(), deadline)
		defer cancelRecv()

		var (
			latMu     sync.Mutex
			latencies []time.Duration
			recvWg    sync.WaitGroup
		)
		t0 := time.Now()
		for _, ns := range topo.Nodes {
			if ns.Num == 0 {
				continue
			}
			u := ns.Num
			recvWg.Go(func() {
				gotID, gotData, err := nodes[u].Receive(recvCtx)
				if err != nil {
					return
				}
				if gotID != wantHex {
					t.Errorf("node %d: got id %q, want %q", u, gotID, wantHex)
					return
				}
				if sha256.Sum256(gotData) != wantHash {
					t.Errorf("node %d: payload hash mismatch", u)
					return
				}
				lat := time.Since(t0)
				latMu.Lock()
				latencies = append(latencies, lat)
				latMu.Unlock()
			})
		}

		// Publish directly with SHA-256 ObjectID so Whole exercises wireKindObject
		// and RS exercises wireKindShard on the production v2 Topic.
		if err := nodes[0].topic.Publish(nodes[0].ctx, broadcast.Object{ID: wantID, Data: payload}, broadcast.PublishOptions{
			ServeUntil: time.Now().Add(defaultBroadcastServeTTL),
		}); err != nil {
			t.Fatalf("publish: %v", err)
		}

		allDone := make(chan struct{})
		go func() {
			recvWg.Wait()
			close(allDone)
		}()
		select {
		case <-allDone:
		case <-recvCtx.Done():
		}
		cancelRecv()
		recvWg.Wait()

		// 500ms virtual-time tail quiescence window (identical to Phase 1).
		time.Sleep(500 * time.Millisecond)

		var originBytes, totalBytes uint64
		for _, ns := range topo.Nodes {
			sent, _ := nodes[ns.Num].BandwidthStats()
			if ns.Num == 0 {
				originBytes = uint64(sent)
			}
			totalBytes += uint64(sent)
		}

		slices.Sort(latencies)
		out = verifyRepMetrics{
			Delivered:      len(latencies),
			Eligible:       eligible,
			P50:            verifyPercentile(latencies, eligible, 0.50),
			P99:            verifyPercentile(latencies, eligible, 0.99),
			OriginBytes:    originBytes,
			TotalQUICBytes: totalBytes,
		}
	})
	return out
}

func TestVerifyV2Matrix(t *testing.T) {
	if !*runV2Bench {
		t.Skip("pass -v2.bench to run production v2 Simnet matrix verification")
	}
	topos := []struct {
		name string
		topo Topology
	}{
		{"chain-8", verifyChainTopology(8, 25, 25)},
		{"mesh-20-deg6", verifyRegularMeshTopology(20, 6, 25, 80, 25, 202601)},
		{"diamond-12-10mbps", verifyDiamondTopology()},
	}
	payloads := []struct {
		name     string
		size     int
		deadline time.Duration
	}{
		{"64KiB", 64 << 10, 1 * time.Second},
		{"256KiB", 256 << 10, 2 * time.Second},
		{"2MiB", 2 << 20, 4 * time.Second},
	}
	strategies := []struct {
		name  string
		strat Strategy
	}{
		{"rs-cut", Strategy{Name: "RS", RelayMode: "VerifiedCutThrough", DataShards: 16, ParityShards: 16, ForwardMultiplier: 4}},
		{"rs-afterval", Strategy{Name: "RS", RelayMode: "AfterValidation", DataShards: 16, ParityShards: 16, ForwardMultiplier: 4}},
		{"whole-afterval", Strategy{Name: "Whole", RelayMode: "AfterValidation"}},
	}

	const numReps = 3
	t.Logf("| Topo | Payload | Strategy | Deliv/Elig | Hit %% | p50 | p99 | Origin B | Total QUIC B |")
	t.Logf("|---|---|---|---:|---:|---:|---:|---:|---:|")
	for _, tp := range topos {
		for _, pl := range payloads {
			for _, st := range strategies {
				reps := make([]verifyRepMetrics, numReps)
				for rep := range numReps {
					reps[rep] = runProductionV2Cell(t, tp.topo, st.strat, pl.size, pl.deadline, rep)
				}
				med := medianVerifyMetrics(reps)
				hit := 100.0 * float64(med.Delivered) / float64(med.Eligible)
				t.Logf("| `%s` | `%s` | `%s` | %d/%d | %.1f%% | %s | %s | %s | %s |",
					tp.name, pl.name, st.name, med.Delivered, med.Eligible, hit,
					fmtVerifyDur(med.P50), fmtVerifyDur(med.P99),
					fmtVerifyBytes(med.OriginBytes), fmtVerifyBytes(med.TotalQUICBytes))
			}
		}
	}
}

func TestVerifyV2ChurnBaseline(t *testing.T) {
	if !*runV2Bench {
		t.Skip("pass -v2.bench to run production v2 loss and churn verification")
	}
	topo := verifyRegularMeshTopology(12, 4, 25, 60, 25, 202604)
	degrees := verifyChurnDegrees(t, topo)
	t.Log("| Payload | Delivered/Elig | Hit % | p50 | p95 | p99 | Origin B | Total QUIC B | Wasted/Reset B | Redundant Streams | ENOUGH Sent/Recv |")
	t.Log("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
	summary := make([]string, 0, 3)
	var anatomy verifyChurnRep
	for _, cell := range []struct {
		name                string
		size                int
		deadline, firstLoss time.Duration
	}{
		{"64 KiB", 64 << 10, time.Second, 30 * time.Millisecond},
		{"256 KiB", 256 << 10, 2 * time.Second, 60 * time.Millisecond},
		{"2 MiB", 2 << 20, 4 * time.Second, 120 * time.Millisecond},
	} {
		var reps [3]verifyChurnRep
		for rep := range reps {
			reps[rep] = runVerifyChurnRep(t, topo, cell.size, cell.deadline, cell.firstLoss, rep)
			if t.Failed() {
				t.FailNow()
			}
		}
		summary = append(summary, verifyChurnSummary(cell.name, cell.deadline, reps))
		if cell.size == 2<<20 {
			anatomy = reps[0]
		}
	}
	for _, row := range summary {
		t.Log(row)
	}
	t.Log("Percentiles treat misses as above deadline before taking the median across reps. Wire counters are per-rep medians.")
	logVerifyChurnAnatomy(t, anatomy, degrees)
}

const (
	verifyChurnClose     = 3
	verifyChurnBlackhole = 7
	verifyChurnData      = 16
)

func verifyChurned(num int) bool { return num == verifyChurnClose || num == verifyChurnBlackhole }

func verifyChurnDegrees(t *testing.T, topo Topology) [][2]int {
	t.Helper()
	peers := topo.EdgesMap()
	degrees := make([][2]int, len(topo.Nodes))
	for num, adj := range peers {
		degrees[num][0] = len(adj)
		if len(adj) != 4 {
			t.Fatalf("node %d has degree %d, want 4", num, len(adj))
		}
		for _, peer := range adj {
			if !verifyChurned(num) && !verifyChurned(peer) {
				degrees[num][1]++
			}
		}
	}
	seen := map[int]bool{0: true}
	queue := []int{0}
	for len(queue) > 0 {
		num := queue[0]
		queue = queue[1:]
		for _, peer := range peers[num] {
			if !verifyChurned(peer) && !seen[peer] {
				seen[peer] = true
				queue = append(queue, peer)
			}
		}
	}
	if len(seen) != len(topo.Nodes)-2 {
		t.Fatalf("origin reaches %d nodes after churn, want %d", len(seen), len(topo.Nodes)-2)
	}
	return degrees
}

type verifyChurnConn struct {
	net.PacketConn
	active, blackhole atomic.Bool
	mu                sync.Mutex
	rng               *mrand.Rand
	packets, dropped  int
	initials          map[string]string // original destination connection ID -> dialed IP
}

func (c *verifyChurnConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	if c.blackhole.Load() {
		return len(p), nil
	}
	c.mu.Lock()
	drop := false
	if c.active.Load() {
		c.packets++
		drop = c.rng.Float64() < 0.02
		if drop {
			c.dropped++
		}
	} else if len(p) > 6 && p[0]&0xf0 == 0xc0 && binary.BigEndian.Uint32(p[1:5]) == 1 {
		// Shadow uses QUIC v1. The client's Initial DCID is the qlog group ID.
		end := 6 + int(p[5])
		if end <= len(p) {
			c.initials[hex.EncodeToString(p[6:end])] = addr.(*net.UDPAddr).IP.String()
		}
	}
	c.mu.Unlock()
	if drop {
		return len(p), nil
	}
	return c.PacketConn.WriteTo(p, addr)
}

func (c *verifyChurnConn) ReadFrom(p []byte) (int, net.Addr, error) {
	for {
		n, addr, err := c.PacketConn.ReadFrom(p)
		if err != nil || !c.blackhole.Load() {
			return n, addr, err
		}
	}
}

type verifyChurnNode struct {
	accepted, acceptedBytes, redundant, tailAccepted int
	fromOrigin                                       int
	first, last, delivered                           time.Duration
	outcomes                                         [4]int
	incomplete, lost, stopped                        int
	sentBytes                                        int
}

type verifyChurnObserver struct {
	mu     sync.Mutex
	origin identity.PeerID
	start  time.Time
	counts verifyChurnNode
}

func (*verifyChurnObserver) OnPublish(broadcast.TopicID, broadcast.ObjectID, int) {}
func (*verifyChurnObserver) OnDecoded(broadcast.TopicID, broadcast.ObjectID, int) {}

func (o *verifyChurnObserver) OnPieceRecv(_ broadcast.TopicID, _ broadcast.ObjectID, from identity.PeerID, verdict broadcast.Verdict, bodyBytes int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	switch verdict {
	case broadcast.VerdictAccepted:
		o.counts.last = time.Since(o.start)
		if o.counts.accepted == 0 {
			o.counts.first = o.counts.last
		}
		o.counts.accepted++
		o.counts.acceptedBytes += bodyBytes
		if from == o.origin {
			o.counts.fromOrigin++
		}
	case broadcast.VerdictRedundant:
		o.counts.redundant++
	}
}

func (o *verifyChurnObserver) OnPieceSent(_ broadcast.TopicID, _ broadcast.ObjectID, _ identity.PeerID, outcome broadcast.SendOutcome, _ int) {
	o.mu.Lock()
	o.counts.outcomes[outcome]++
	o.mu.Unlock()
}

func (o *verifyChurnObserver) snapshot() verifyChurnNode {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.counts
}

type verifyChurnRep struct {
	latencies                       []time.Duration
	nodes                           []verifyChurnNode
	eligible, origin, total, waste  int
	redundant, enoughSent, enoughRx int
	packets, dropped                int
}

func runVerifyChurnRep(t *testing.T, topo Topology, size int, deadline, closeAt time.Duration, rep int) verifyChurnRep {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("QLOGDIR", dir)
	out := verifyChurnRep{nodes: make([]verifyChurnNode, len(topo.Nodes)), eligible: len(topo.Nodes) - 3}
	blackholeAt := closeAt + 15*time.Millisecond
	strategy := Strategy{Name: "RS", RelayMode: "VerifiedCutThrough", DataShards: verifyChurnData, ParityShards: 16, ForwardMultiplier: 4}
	drv := &SimnetDriver{Topology: topo}
	nodes := make(map[int]*BroadcastNode, len(topo.Nodes))
	conns := make([]*verifyChurnConn, len(topo.Nodes))
	observers := make([]verifyChurnObserver, len(topo.Nodes))
	var start, tail time.Time
	_, origin, err := nodeIdentity(0)
	if err != nil {
		t.Fatal(err)
	}

	synctest.Test(t, func(t *testing.T) {
		drv.init()
		defer drv.Close()
		for _, ns := range topo.Nodes {
			num := ns.Num
			ip := simnet.IntToPublicIPv4(num).To4()
			drv.ipToNode[ip.String()] = num
			raw := drv.simnet.NewEndpoint(&net.UDPAddr{IP: ip, Port: DefaultListenPort}, simnet.NodeBiDiLinkSettings{
				Uplink:   simnet.LinkSettings{BitsPerSecond: ns.UploadBWMbps * simnet.Mibps},
				Downlink: simnet.LinkSettings{BitsPerSecond: ns.DownloadBWMbps * simnet.Mibps},
			})
			seed := uint64(rep+1)*1_000_003 + uint64(num)*97 + uint64(size)
			conn := &verifyChurnConn{
				PacketConn: canonicalSimnetConn{raw},
				rng:        mrand.New(mrand.NewPCG(seed, seed^0xA5A5A5A5A5A5A5A5)),
				initials:   make(map[string]string),
			}
			conns[num] = conn
			observers[num].origin = origin
			node, err := newBroadcastNode(strategy, conn, num, nil, &observers[num])
			if err != nil {
				_ = conn.Close()
				t.Fatalf("new node %d: %v", num, err)
			}
			defer func() {
				if err := node.Close(); err != nil {
					t.Errorf("close node %d: %v", num, err)
				}
			}()
			nodes[num] = node
		}
		drv.Start()
		prepareVerifyV2(t, topo, nodes, size)
		for _, ns := range topo.Nodes {
			nodes[ns.Num].ResetBandwidthStats()
		}
		payload := makeVerifyPayload(size, uint64(rep+1)*0x517CC1B727220A95^uint64(size))
		hash := sha256.Sum256(payload)
		id, wantHex := broadcast.ObjectID(hash), hex.EncodeToString(hash[:])
		delivered := make([]time.Duration, len(nodes))
		sentOnChurn := make([]int, len(nodes))
		var recv, churn sync.WaitGroup

		start = time.Now()
		recvCtx, cancel := context.WithDeadline(t.Context(), start.Add(deadline))
		defer cancel()
		blackholeCtx, cancelBlackhole := context.WithCancel(recvCtx)
		defer cancelBlackhole()
		for _, ns := range topo.Nodes {
			num := ns.Num
			observers[num].start = start
			if num == 0 {
				continue
			}
			recv.Go(func() {
				ctx := recvCtx
				if num == verifyChurnBlackhole {
					ctx = blackholeCtx
				}
				gotID, data, err := nodes[num].Receive(ctx)
				if err != nil {
					if ctx.Err() == nil && num != verifyChurnClose {
						t.Errorf("receive node %d: %v", num, err)
					}
					return
				}
				at := time.Since(start)
				if gotID != wantHex || sha256.Sum256(data) != hash {
					t.Errorf("node %d: wrong delivery, ID %s", num, gotID)
					return
				}
				if at <= deadline {
					delivered[num] = at
				}
			})
		}
		churn.Go(func() {
			<-time.After(time.Until(start.Add(closeAt)))
			sentOnChurn[verifyChurnClose], _ = nodes[verifyChurnClose].BandwidthStats()
			if err := nodes[verifyChurnClose].Close(); err != nil {
				t.Errorf("graceful churn: %v", err)
			}
		})
		churn.Go(func() {
			<-time.After(time.Until(start.Add(blackholeAt)))
			sentOnChurn[verifyChurnBlackhole], _ = nodes[verifyChurnBlackhole].BandwidthStats()
			conns[verifyChurnBlackhole].blackhole.Store(true)
			cancelBlackhole()
		})
		for _, conn := range conns {
			conn.active.Store(true)
		}
		if err := nodes[0].topic.Publish(recvCtx, broadcast.Object{ID: id, Data: payload}, broadcast.PublishOptions{
			ServeUntil: start.Add(defaultBroadcastServeTTL),
		}); err != nil {
			t.Fatalf("publish: %v", err)
		}
		recv.Wait()
		churn.Wait()
		synctest.Wait()
		for num, at := range delivered {
			out.nodes[num] = observers[num].snapshot()
			out.nodes[num].delivered = at
			if num != 0 && !verifyChurned(num) && at > 0 {
				out.latencies = append(out.latencies, at)
			}
		}
		slices.Sort(out.latencies)

		<-time.After(500 * time.Millisecond)
		synctest.Wait()
		tail = time.Now()
		acceptedWire, headSize := 0, verifyChurnPieceHeadSize(size)
		for _, ns := range topo.Nodes {
			num := ns.Num
			sent, _ := nodes[num].BandwidthStats()
			if verifyChurned(num) {
				sent = sentOnChurn[num]
			}
			out.nodes[num].sentBytes = sent
			out.total += sent
			counts := observers[num].snapshot()
			out.nodes[num].tailAccepted = counts.accepted
			acceptedWire += counts.acceptedBytes + counts.accepted*headSize
			out.redundant += counts.redundant
			conn := conns[num]
			conn.mu.Lock()
			out.packets += conn.packets
			out.dropped += conn.dropped
			conn.mu.Unlock()
		}
		out.origin = out.nodes[0].sentBytes
		out.waste = max(0, out.total-acceptedWire)
	})
	if !t.Failed() {
		if out.dropped == 0 {
			t.Fatalf("loss injector dropped no packets out of %d after publish", out.packets)
		}
		pieceSize := size/verifyChurnData + verifyChurnPieceHeadSize(size)
		out.readQlog(t, dir, conns, drv.ipToNode, start, tail, deadline, closeAt, blackholeAt, pieceSize)
		t.Logf("%d B rep %d: %d/%d delivered, %d/%d UDP packets dropped (%.2f%%)", size, rep,
			len(out.latencies), out.eligible, out.dropped, out.packets, 100*float64(out.dropped)/float64(out.packets))
	}
	return out
}

// The observer reports body bytes. Match the production SHARD envelope so the
// Phase 1 subtraction includes the ethp2p prefix, frame header and Merkle proof.
func verifyChurnPieceHeadSize(size int) int {
	head := binary.AppendUvarint(nil, uint64(len(broadcastTopicID)))
	head = append(head, broadcastTopicID...)
	head = append(head, make([]byte, 2*sha256.Size+1)...) // ID, commitment, scheme
	head = binary.AppendUvarint(head, uint64(size))
	head = append(head, 4, 0, 0, 0, 0, 0) // length-prefixed RS params and empty evidence
	proofHeader := 2 + 5*sha256.Size      // shard index and 32-leaf Merkle proof
	head = binary.AppendUvarint(head, uint64(proofHeader))
	head = append(head, make([]byte, proofHeader)...)
	prefix := wire.AppendHeader(nil, broadcast.Protocol)
	return len(frame.Append(wire.AppendHeader(prefix, 2), 1, head))
}

type verifyChurnQlogEvent struct {
	Time float64 `json:"time"`
	Name string  `json:"name"`
	Data struct {
		Frames []struct {
			Kind   string `json:"frame_type"`
			Stream int    `json:"stream_id"`
			Code   uint64 `json:"error_code"`
			Offset int    `json:"offset"`
			Length int    `json:"length"`
			Fin    bool   `json:"fin"`
		} `json:"frames"`
	} `json:"data"`
}

type verifyChurnStream struct {
	ranges     [][2]int
	fin        int
	terminated bool
}

func (s *verifyChurnStream) incomplete() bool {
	if s.terminated || len(s.ranges) == 0 {
		return false
	}
	if s.fin == 0 {
		return true
	}
	slices.SortFunc(s.ranges, func(a, b [2]int) int { return cmp.Compare(a[0], b[0]) })
	end := 0
	for _, r := range s.ranges {
		if r[0] > end {
			return true
		}
		end = max(end, r[1])
	}
	return end < s.fin
}

func (r *verifyChurnRep) readQlog(t *testing.T, dir string, conns []*verifyChurnConn, ipToNode map[string]int, start, tail time.Time, deadline, closeAt, blackholeAt time.Duration, pieceSize int) {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(dir, "*.sqlog"))
	if err != nil {
		t.Fatal(err)
	}
	edges := make(map[string][2]int)
	for num, conn := range conns {
		for cid, ip := range conn.initials {
			edges[cid] = [2]int{num, ipToNode[ip]}
		}
	}
	if len(paths) != 48 {
		t.Fatalf("got %d qlog traces, want both sides of 24 connections", len(paths))
	}
	for _, path := range paths {
		cid, side, _ := strings.Cut(filepath.Base(path), "_")
		edge, ok := edges[cid]
		if !ok {
			t.Fatalf("missing Initial for %s", path)
		}
		local, remote := edge[0], edge[1]
		if side == "server.sqlog" {
			local, remote = remote, local
		}
		cutoff := tail
		switch local {
		case verifyChurnClose:
			cutoff = start.Add(closeAt)
		case verifyChurnBlackhole:
			cutoff = start.Add(blackholeAt)
		}
		traceDeadline := start.Add(deadline)
		if cutoff.Before(traceDeadline) {
			traceDeadline = cutoff
		}
		if err := r.readQlogConnection(path, local, remote, start, traceDeadline, cutoff, pieceSize); err != nil {
			t.Fatalf("read QUIC trace %s: %v", path, err)
		}
	}
}

func (r *verifyChurnRep) readQlogConnection(path string, local, remote int, start, deadline, cutoff time.Time, pieceSize int) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	s := bufio.NewScanner(f)
	if !s.Scan() {
		return cmp.Or(s.Err(), io.ErrUnexpectedEOF)
	}
	var header struct {
		Trace struct {
			Common struct {
				Ref struct {
					Wall time.Time `json:"wall_clock_time"`
				} `json:"reference_time"`
			} `json:"common_fields"`
		} `json:"trace"`
	}
	if err := json.Unmarshal(bytes.TrimPrefix(s.Bytes(), []byte{0x1e}), &header); err != nil {
		return err
	}
	ref := header.Trace.Common.Ref.Wall
	if ref.IsZero() {
		return errors.New("qlog has no time reference")
	}
	old := make(map[int]bool)
	stopped := make(map[int]bool)
	streams := make(map[int]*verifyChurnStream)
	for s.Scan() {
		var event verifyChurnQlogEvent
		if err := json.Unmarshal(bytes.TrimPrefix(s.Bytes(), []byte{0x1e}), &event); err != nil {
			return err
		}
		at := ref.Add(time.Duration(math.Round(event.Time * float64(time.Millisecond))))
		if at.After(cutoff) {
			continue
		}
		tx := event.Name == "transport:packet_sent"
		rx := event.Name == "transport:packet_received"
		if event.Name == "recovery:packet_lost" && !at.Before(start) && !at.After(deadline) {
			r.nodes[remote].lost++ // peer-side loss on this node's ingress links
		}
		for _, f := range event.Data.Frames {
			if at.Before(start) {
				if rx && f.Kind == "stream" {
					old[f.Stream] = true
				}
				continue
			}
			switch {
			case tx && f.Kind == "datagram":
				r.enoughSent++
			case rx && f.Kind == "datagram":
				r.enoughRx++
			case tx && f.Kind == "stop_sending" && f.Code == broadcast.Redundant.Wire():
				// One redundant stream can produce several retransmitted STOP_SENDINGs.
				if !stopped[f.Stream] {
					r.redundant++
					stopped[f.Stream] = true
					if !at.After(deadline) {
						r.nodes[local].stopped++
					}
				}
			}
			if at.After(deadline) || f.Stream&2 == 0 || old[f.Stream] {
				continue
			}
			if (!rx || (f.Kind != "stream" && f.Kind != "reset_stream")) && (!tx || f.Kind != "stop_sending") {
				continue
			}
			stream := streams[f.Stream]
			if stream == nil {
				stream = &verifyChurnStream{}
				streams[f.Stream] = stream
			}
			if f.Kind == "stream" {
				end := f.Offset + f.Length
				stream.ranges = append(stream.ranges, [2]int{f.Offset, end})
				if f.Fin {
					stream.fin = end
				}
			} else {
				stream.terminated = true
			}
		}
	}
	for id, stream := range streams {
		if stream.fin > 0 && stream.fin != pieceSize {
			return fmt.Errorf("stream %d finished at offset %d, want shard wire size %d", id, stream.fin, pieceSize)
		}
		if stream.incomplete() {
			r.nodes[local].incomplete++
		}
	}
	return s.Err()
}

func verifyChurnSummary(name string, deadline time.Duration, reps [3]verifyChurnRep) string {
	delivered, eligible := 0, 0
	for _, rep := range reps {
		delivered += len(rep.latencies)
		eligible += rep.eligible
	}
	percentile := func(q float64) string {
		var values [3]time.Duration
		for i, rep := range reps {
			values[i] = verifyPercentile(rep.latencies, rep.eligible, q)
			if values[i] < 0 {
				values[i] = deadline + time.Nanosecond
			}
		}
		slices.Sort(values[:])
		if values[1] > deadline {
			return fmt.Sprintf(">%dms (MISS)", deadline.Milliseconds())
		}
		return fmtVerifyDur(values[1])
	}
	median := func(read func(verifyChurnRep) int) int {
		values := [3]int{read(reps[0]), read(reps[1]), read(reps[2])}
		slices.Sort(values[:])
		return values[1]
	}
	return fmt.Sprintf("| %s | %d/%d | %.1f%% | %s | %s | %s | %d | %d | %d | %d | %d/%d |",
		name, delivered, eligible, 100*float64(delivered)/float64(eligible), percentile(.50), percentile(.95), percentile(.99),
		median(func(r verifyChurnRep) int { return r.origin }), median(func(r verifyChurnRep) int { return r.total }),
		median(func(r verifyChurnRep) int { return r.waste }), median(func(r verifyChurnRep) int { return r.redundant }),
		median(func(r verifyChurnRep) int { return r.enoughSent }), median(func(r verifyChurnRep) int { return r.enoughRx }))
}

func logVerifyChurnAnatomy(t *testing.T, rep verifyChurnRep, degrees [][2]int) {
	t.Helper()
	t.Log("2 MiB rep 0 through the delivery deadline. Unique includes the count from origin in parentheses. Rx redundant counts verified bodies plus wire STOP_SENDING. Tx is written/cancelled/failed/remote redundant.")
	t.Log("| Node | Degree | Delivered | Unique | Rx redundant | First–last shard | Tx | Stall evidence |")
	t.Log("|---:|---:|---|---:|---:|---|---|---|")
	for num, n := range rep.nodes {
		got, arrival, stall := "MISS", "—", "—"
		switch {
		case num == 0:
			got = "Origin"
		case n.delivered > 0:
			got = fmtVerifyDur(n.delivered)
		case num == verifyChurnClose:
			got, stall = "Excluded", "closed at 120ms"
		case num == verifyChurnBlackhole:
			got, stall = "Excluded", "blackholed at 135ms"
		case n.accepted == verifyChurnData:
			stall = "all shards accepted; delivery unfinished"
		default:
			deficit := verifyChurnData - n.accepted
			stall = fmt.Sprintf("short %d, %d unfinished, ≥%d unsupplied, %d ingress losses, +%d unique by tail",
				deficit, n.incomplete, max(0, deficit-n.incomplete), n.lost, n.tailAccepted-n.accepted)
		}
		if n.accepted > 0 {
			arrival = fmtVerifyDur(n.first) + "–" + fmtVerifyDur(n.last)
		}
		t.Logf("| %d | %d→%d | %s | %d/%d (%d) | %d+%d | %s | %d/%d/%d/%d | %s |",
			num, degrees[num][0], degrees[num][1], got, n.accepted, verifyChurnData, n.fromOrigin, n.redundant, n.stopped, arrival,
			n.outcomes[broadcast.SendWritten], n.outcomes[broadcast.SendCancelled], n.outcomes[broadcast.SendFailed],
			n.outcomes[broadcast.SendRemoteRedundant], stall)
	}
}

// --- Check A: Paired RFC 9218 SetPriority(urgency, false) vs default (incremental=true) on quic-go v0.64.1 ---

const (
	prioProto         wire.Protocol = 3
	prioOutboundSlots int           = 8
)

// prioRelayNode runs an RS VerifiedCutThrough shard relay directly on v2
// transport + ethp2p.Stack + broadcast/rs with a single toggle controlling
// whether outbound shard uni streams call SetPriority(3, false) or keep the
// quic-go v0.64.1 default (urgency 3, incremental=true).
type prioRelayNode struct {
	num            int
	nonIncremental bool
	endpoint       *transport.Endpoint
	packet         net.PacketConn
	stack          *ethp2p.Stack
	scheme         broadcast.Scheme

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu          sync.Mutex
	peers       map[broadcast.PeerKey]*prioPeer
	sess        broadcast.Session
	manifest    broadcast.Manifest
	decoded     bool
	recvCh      chan []byte
	warmup      warmupTracker
	warmupPeers map[identity.PeerID]*ethp2p.Peer
	warmupCh    chan struct{}
	baseSent    int
}

type prioPeer struct {
	key  broadcast.PeerKey
	ep   *ethp2p.Peer
	wake chan struct{}
	done atomic.Bool
}

func newPrioRelayNode(num int, conn net.PacketConn, nonIncremental bool) (*prioRelayNode, error) {
	key, _, err := nodeIdentity(num)
	if err != nil {
		return nil, err
	}
	scheme, err := rs.NewScheme(rs.DefaultConfig())
	if err != nil {
		return nil, err
	}
	ep, err := transport.NewEndpoint(key, conn, transport.Shadow())
	if err != nil {
		return nil, err
	}
	stack, err := ethp2p.NewStack(ep, ethp2p.Config{PrivKey: key})
	if err != nil {
		_ = ep.Close()
		return nil, err
	}
	reg, err := stack.Register(prioProto)
	if err != nil {
		_ = stack.Close()
		_ = ep.Close()
		return nil, err
	}
	warmupReg, err := stack.Register(warmupProtocol)
	if err != nil {
		_ = stack.Close()
		_ = ep.Close()
		return nil, err
	}
	if err := ep.Start(); err != nil {
		_ = stack.Close()
		_ = ep.Close()
		return nil, err
	}

	ctx, cancel := context.WithCancel(context.Background())
	n := &prioRelayNode{
		num:            num,
		nonIncremental: nonIncremental,
		endpoint:       ep,
		packet:         conn,
		stack:          stack,
		scheme:         scheme,
		ctx:            ctx,
		cancel:         cancel,
		peers:          make(map[broadcast.PeerKey]*prioPeer),
		recvCh:         make(chan []byte, 1),
		warmupPeers:    make(map[identity.PeerID]*ethp2p.Peer),
		warmupCh:       make(chan struct{}),
	}
	n.wg.Go(func() { _ = ethp2p.Serve(ctx, stack, ethp2p.ServeOptions{}) })
	n.wg.Go(func() { n.acceptPeers(reg) })
	n.wg.Go(func() { n.serveWarmup(warmupReg) })
	return n, nil
}

func (n *prioRelayNode) close() {
	n.cancel()
	_ = n.stack.Close()
	_ = n.endpoint.Close()
	_ = n.packet.Close()
	n.wg.Wait()
}

func (n *prioRelayNode) dial(ctx context.Context, p int, addr net.Addr) error {
	rec, err := nodeRecord(p, addr)
	if err != nil {
		return err
	}
	_, err = ethp2p.DialRecord(ctx, n.stack, rec)
	return err
}

func (n *prioRelayNode) awaitPeers(ctx context.Context, want int) error {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		n.mu.Lock()
		got := len(n.peers)
		n.mu.Unlock()
		if got >= want {
			return nil
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (n *prioRelayNode) serveWarmup(reg *ethp2p.Registration) {
	for {
		p, err := reg.AcceptPeer(n.ctx)
		if err != nil {
			return
		}
		n.mu.Lock()
		n.warmupPeers[p.ID()] = p
		close(n.warmupCh)
		n.warmupCh = make(chan struct{})
		n.mu.Unlock()
		n.wg.Go(func() {
			for {
				s, err := p.AcceptStream(n.ctx)
				if err != nil {
					return
				}
				if peerNum, err := runWarmupResponder(s); err == nil {
					n.warmup.mark(peerNum)
				}
				_ = s.Close()
			}
		})
	}
}

func (n *prioRelayNode) warmupPeer(ctx context.Context, p, byteCount int) error {
	_, pid, err := nodeIdentity(p)
	if err != nil {
		return err
	}
	for {
		n.mu.Lock()
		wp := n.warmupPeers[pid]
		ch := n.warmupCh
		n.mu.Unlock()
		if wp != nil {
			s, err := wp.OpenStream(ctx)
			if err != nil {
				return err
			}
			defer s.Close()
			return runWarmupInitiator(s, n.num, byteCount)
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (n *prioRelayNode) resetSent() {
	tx, _ := n.stack.Stats().Totals()
	n.baseSent = int(tx)
}

func (n *prioRelayNode) sentBytes() uint64 {
	tx, _ := n.stack.Stats().Totals()
	return uint64(int(tx) - n.baseSent)
}

func (n *prioRelayNode) publish(id broadcast.ObjectID, data []byte) error {
	m, sess, err := n.scheme.Encode(id, data)
	if err != nil {
		return err
	}
	n.mu.Lock()
	n.manifest = m
	n.sess = sess
	n.decoded = true
	for _, pp := range n.peers {
		select {
		case pp.wake <- struct{}{}:
		default:
		}
	}
	n.mu.Unlock()
	return nil
}

func (n *prioRelayNode) acceptPeers(reg *ethp2p.Registration) {
	for {
		ep, err := reg.AcceptPeer(n.ctx)
		if err != nil {
			return
		}
		pp := &prioPeer{key: broadcast.PeerKey(ep.ConnID()), ep: ep, wake: make(chan struct{}, 1)}
		n.mu.Lock()
		n.peers[pp.key] = pp
		hasWork := n.sess != nil
		n.mu.Unlock()
		if hasWork {
			select {
			case pp.wake <- struct{}{}:
			default:
			}
		}
		n.wg.Go(func() { n.readStreams(n.ctx, pp) })
		n.wg.Go(func() { n.readDatagrams(n.ctx, pp) })
		n.wg.Go(func() { n.outboundLoop(n.ctx, pp) })
	}
}

func (n *prioRelayNode) readDatagrams(ctx context.Context, pp *prioPeer) {
	for {
		if _, err := pp.ep.ReceiveDatagram(ctx); err != nil {
			return
		}
		pp.done.Store(true)
	}
}

func (n *prioRelayNode) readStreams(ctx context.Context, pp *prioPeer) {
	for {
		s, err := pp.ep.AcceptUniStream(ctx)
		if err != nil {
			return
		}
		n.wg.Go(func() { n.handleInbound(ctx, pp, s) })
	}
}

// Frame layout for paired priority benchmark:
// [32B objectID][32B commitment][4B objLen][4B params][2B hdrLen][hdr][4B bodyLen][body]
func (n *prioRelayNode) handleInbound(ctx context.Context, pp *prioPeer, s *quic.ReceiveStream) {
	var fixed [74]byte
	if _, err := io.ReadFull(s, fixed[:]); err != nil {
		return
	}
	var objID, comm [32]byte
	copy(objID[:], fixed[0:32])
	copy(comm[:], fixed[32:64])
	objLen := binary.BigEndian.Uint32(fixed[64:68])
	params := fixed[68:72]
	hdrLen := int(binary.BigEndian.Uint16(fixed[72:74]))
	hdr := make([]byte, hdrLen)
	if _, err := io.ReadFull(s, hdr); err != nil {
		return
	}
	m := broadcast.Manifest{
		ObjectID: objID, Commitment: comm, SchemeID: rs.SchemeID,
		ObjectLength: objLen, Params: bytes.Clone(params),
	}

	n.mu.Lock()
	if n.decoded {
		n.mu.Unlock()
		s.CancelRead(1)
		_ = pp.ep.SendDatagram([]byte{1})
		return
	}
	if n.sess == nil {
		sess, err := n.scheme.Open(m)
		if err != nil {
			n.mu.Unlock()
			s.CancelRead(1)
			return
		}
		n.manifest = m
		n.sess = sess
	}
	sess := n.sess
	if !sess.Wants(hdr) {
		n.mu.Unlock()
		s.CancelRead(1)
		return
	}
	n.mu.Unlock()

	var lenBuf [4]byte
	if _, err := io.ReadFull(s, lenBuf[:]); err != nil {
		return
	}
	body := make([]byte, binary.BigEndian.Uint32(lenBuf[:]))
	if _, err := io.ReadFull(s, body); err != nil {
		return
	}
	piece, err := sess.Verify(hdr, body)
	if err != nil {
		return
	}

	n.mu.Lock()
	if n.decoded {
		n.mu.Unlock()
		return
	}
	verdict, decodable := sess.Add(pp.key, piece)
	if verdict == broadcast.VerdictAccepted {
		for _, peer := range n.peers {
			select {
			case peer.wake <- struct{}{}:
			default:
			}
		}
	}
	if decodable {
		n.decoded = true
		peers := make([]*prioPeer, 0, len(n.peers))
		for _, peer := range n.peers {
			peers = append(peers, peer)
		}
		n.mu.Unlock()
		for _, peer := range peers {
			_ = peer.ep.SendDatagram([]byte{1})
		}
		data, err := sess.Decode(ctx)
		if err == nil {
			select {
			case n.recvCh <- data:
			default:
			}
		}
		return
	}
	n.mu.Unlock()
}

func (n *prioRelayNode) outboundLoop(ctx context.Context, pp *prioPeer) {
	sem := make(chan struct{}, prioOutboundSlots)
	for {
		if pp.done.Load() {
			return
		}
		n.mu.Lock()
		var hdr, body []byte
		var m broadcast.Manifest
		var ok bool
		if n.sess != nil {
			hdr, body, ok = n.sess.Next(pp.key)
			m = n.manifest
		}
		n.mu.Unlock()
		if !ok {
			select {
			case <-pp.wake:
				continue
			case <-ctx.Done():
				return
			}
		}
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			return
		}
		n.wg.Go(func() {
			defer func() {
				<-sem
				select {
				case pp.wake <- struct{}{}:
				default:
				}
			}()
			n.sendShard(ctx, pp, m, hdr, body)
		})
	}
}

func (n *prioRelayNode) sendShard(ctx context.Context, pp *prioPeer, m broadcast.Manifest, hdr, body []byte) {
	if pp.done.Load() {
		n.mu.Lock()
		n.sess.Sent(pp.key, hdr, broadcast.SendResult{Outcome: broadcast.SendCancelled})
		n.mu.Unlock()
		return
	}
	s, err := pp.ep.OpenUniStream(ctx)
	if err != nil {
		n.mu.Lock()
		n.sess.Sent(pp.key, hdr, broadcast.SendResult{Outcome: broadcast.SendFailed})
		n.mu.Unlock()
		return
	}
	if n.nonIncremental {
		s.SetPriority(3, false)
	}
	buf := make([]byte, 0, 74+len(hdr)+4+len(body))
	buf = append(buf, m.ObjectID[:]...)
	buf = append(buf, m.Commitment[:]...)
	buf = binary.BigEndian.AppendUint32(buf, m.ObjectLength)
	buf = append(buf, m.Params...)
	buf = binary.BigEndian.AppendUint16(buf, uint16(len(hdr)))
	buf = append(buf, hdr...)
	buf = binary.BigEndian.AppendUint32(buf, uint32(len(body)))
	buf = append(buf, body...)

	written, werr := s.Write(buf)
	if werr == nil {
		werr = s.Close()
	}
	outcome := broadcast.SendWritten
	if werr != nil {
		if se, ok := errors.AsType[*quic.StreamError](werr); ok && se.Remote {
			outcome = broadcast.SendRemoteRedundant
		} else {
			outcome = broadcast.SendFailed
		}
	}
	n.mu.Lock()
	n.sess.Sent(pp.key, hdr, broadcast.SendResult{Outcome: outcome, PayloadBytes: written})
	n.mu.Unlock()
}

func runPairedPriorityRep(t *testing.T, nonIncremental bool, rep int) verifyRepMetrics {
	t.Helper()
	topo := verifyDiamondTopology()
	const payloadSize = 2 << 20
	const deadline = 4 * time.Second
	var out verifyRepMetrics

	synctest.Test(t, func(t *testing.T) {
		latMap := make(map[int]map[int]time.Duration)
		for _, e := range topo.Edges {
			if latMap[e.Source] == nil {
				latMap[e.Source] = make(map[int]time.Duration)
			}
			if latMap[e.Target] == nil {
				latMap[e.Target] = make(map[int]time.Duration)
			}
			d := time.Duration(e.LatencyMs) * time.Millisecond
			latMap[e.Source][e.Target] = d
			latMap[e.Target][e.Source] = d
		}
		ipToNode := make(map[string]int, len(topo.Nodes))
		sn := &simnet.Simnet{
			LatencyFunc: func(p *simnet.Packet) time.Duration {
				return latMap[ipToNode[p.From.(*net.UDPAddr).IP.String()]][ipToNode[p.To.(*net.UDPAddr).IP.String()]]
			},
		}
		nodes := make(map[int]*prioRelayNode, len(topo.Nodes))
		addrs := make(map[int]net.Addr, len(topo.Nodes))
		for _, ns := range topo.Nodes {
			ip := simnet.IntToPublicIPv4(ns.Num).To4()
			ipToNode[ip.String()] = ns.Num
			ls := simnet.NodeBiDiLinkSettings{
				Uplink:   simnet.LinkSettings{BitsPerSecond: ns.UploadBWMbps * simnet.Mibps},
				Downlink: simnet.LinkSettings{BitsPerSecond: ns.DownloadBWMbps * simnet.Mibps},
			}
			addr := &net.UDPAddr{IP: ip, Port: DefaultListenPort}
			addrs[ns.Num] = addr
			conn := canonicalSimnetConn{sn.NewEndpoint(addr, ls)}
			nd, err := newPrioRelayNode(ns.Num, conn, nonIncremental)
			if err != nil {
				t.Fatalf("node %d: %v", ns.Num, err)
			}
			nodes[ns.Num] = nd
		}
		defer func() {
			for _, nd := range nodes {
				nd.close()
			}
			sn.Close()
		}()

		sn.Start()
		peersMap := topo.EdgesMap()
		setupCtx, cancelSetup := context.WithTimeout(t.Context(), 60*time.Second)
		defer cancelSetup()

		var dialWg sync.WaitGroup
		for _, ns := range topo.Nodes {
			u := ns.Num
			for _, v := range peersMap[u] {
				if u >= v {
					continue
				}
				dialWg.Go(func() {
					if err := nodes[u].dial(setupCtx, v, addrs[v]); err != nil {
						t.Errorf("dial %d->%d: %v", u, v, err)
					}
				})
			}
		}
		dialWg.Wait()
		if t.Failed() {
			return
		}

		var readyWg sync.WaitGroup
		for _, ns := range topo.Nodes {
			u := ns.Num
			readyWg.Go(func() {
				if err := nodes[u].awaitPeers(setupCtx, len(peersMap[u])); err != nil {
					t.Errorf("ready %d: %v", u, err)
				}
			})
		}
		readyWg.Wait()
		if t.Failed() {
			return
		}

		warmupBytes := AutoWarmupBytes(topo, payloadSize)
		var warmWg sync.WaitGroup
		for _, ns := range topo.Nodes {
			u := ns.Num
			warmWg.Go(func() {
				var peerWg sync.WaitGroup
				for _, v := range peersMap[u] {
					if u >= v {
						continue
					}
					peerWg.Go(func() {
						if err := nodes[u].warmupPeer(setupCtx, v, warmupBytes[u][v]); err != nil {
							t.Errorf("warmup %d->%d: %v", u, v, err)
						}
					})
				}
				peerWg.Wait()
				if err := nodes[u].warmup.awaitIncoming(setupCtx, u, peersMap[u]); err != nil {
					t.Errorf("await warmup %d: %v", u, err)
				}
			})
		}
		warmWg.Wait()
		if t.Failed() {
			return
		}

		time.Sleep(500 * time.Millisecond)
		for _, nd := range nodes {
			nd.resetSent()
		}

		payloadSeed := uint64(rep+1)*0x517CC1B727220A95 ^ uint64(payloadSize)
		payload := makeVerifyPayload(payloadSize, payloadSeed)
		wantHash := sha256.Sum256(payload)

		eligible := len(topo.Nodes) - 1
		recvCtx, cancelRecv := context.WithTimeout(t.Context(), deadline)
		defer cancelRecv()

		var (
			latMu     sync.Mutex
			latencies []time.Duration
			recvWg    sync.WaitGroup
		)
		t0 := time.Now()
		for _, ns := range topo.Nodes {
			if ns.Num == 0 {
				continue
			}
			u := ns.Num
			recvWg.Go(func() {
				select {
				case data := <-nodes[u].recvCh:
					if sha256.Sum256(data) != wantHash {
						t.Errorf("node %d: hash mismatch", u)
						return
					}
					lat := time.Since(t0)
					latMu.Lock()
					latencies = append(latencies, lat)
					latMu.Unlock()
				case <-recvCtx.Done():
				}
			})
		}

		if err := nodes[0].publish(broadcast.ObjectID(wantHash), payload); err != nil {
			t.Fatalf("publish: %v", err)
		}

		allDone := make(chan struct{})
		go func() {
			recvWg.Wait()
			close(allDone)
		}()
		select {
		case <-allDone:
		case <-recvCtx.Done():
		}
		cancelRecv()
		recvWg.Wait()

		time.Sleep(500 * time.Millisecond)

		var originBytes, totalBytes uint64
		for _, ns := range topo.Nodes {
			sent := nodes[ns.Num].sentBytes()
			if ns.Num == 0 {
				originBytes = sent
			}
			totalBytes += sent
		}
		slices.Sort(latencies)
		out = verifyRepMetrics{
			Delivered:      len(latencies),
			Eligible:       eligible,
			P50:            verifyPercentile(latencies, eligible, 0.50),
			P99:            verifyPercentile(latencies, eligible, 0.99),
			OriginBytes:    originBytes,
			TotalQUICBytes: totalBytes,
		}
	})
	return out
}

func TestVerifyV2Priority(t *testing.T) {
	if !*runV2Bench {
		t.Skip("pass -v2.bench to run paired SetPriority(urgency, false) vs default check on quic-go v0.64.1")
	}
	const numReps = 3
	t.Logf("| Arm (`quic-go v0.64.1`, `diamond-12-10mbps`, `2 MiB`, `VerifiedCutThrough`) | Deliv/Elig | Hit %% | p50 | p99 | Origin B | Total QUIC B |")
	t.Logf("|---|---:|---:|---:|---:|---:|---:|")

	for _, arm := range []struct {
		name           string
		nonIncremental bool
	}{
		{"SetPriority(3, false) [non-incremental]", true},
		{"default [incremental=true]", false},
	} {
		reps := make([]verifyRepMetrics, numReps)
		for rep := range numReps {
			reps[rep] = runPairedPriorityRep(t, arm.nonIncremental, rep)
		}
		med := medianVerifyMetrics(reps)
		hit := 100.0 * float64(med.Delivered) / float64(med.Eligible)
		t.Logf("| %s | %d/%d | %.1f%% | %s | %s | %s | %s |",
			arm.name, med.Delivered, med.Eligible, hit,
			fmtVerifyDur(med.P50), fmtVerifyDur(med.P99),
			fmtVerifyBytes(med.OriginBytes), fmtVerifyBytes(med.TotalQUICBytes))
	}
}
