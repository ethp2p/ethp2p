package e2e_test

import (
	"errors"
	"runtime"
	"sync"
	"testing"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/broadcast/whole"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/wire"
)

func TestCleanShutdownMultiNodeMeshBothOrdersNoLeak(t *testing.T) {
	const customProto wire.Protocol = 77

	orders := []struct {
		name       string
		stackFirst bool
	}{
		{"ConsumerFirst", false},
		{"StackFirst", true},
	}

	for _, ord := range orders {
		t.Run(ord.name, func(t *testing.T) {
			runtime.GC()
			baseline := runtime.NumGoroutine()

			ctx := testCtx(t)
			const nNodes = 4

			nodes := make([]*e2eNode, nNodes)
			regs := make([]*ethp2p.Registration, nNodes)
			rsTopics := make([]*broadcast.Topic, nNodes)
			wTopics := make([]*broadcast.Topic, nNodes)

			for i := range nNodes {
				nodes[i] = newNode(t, withLibp2p(), withProtocol(customProto, &regs[i]), withManualClose())
				var err error
				rsTopics[i], err = nodes[i].eng.Join("shut-rs", broadcast.TopicConfig{Scheme: mustRSScheme(t, 4, 4)})
				if err != nil {
					t.Fatal(err)
				}
				wTopics[i], err = nodes[i].eng.Join("shut-whole", broadcast.TopicConfig{Scheme: whole.NewScheme()})
				if err != nil {
					t.Fatal(err)
				}
			}

			// Connect full 4-node mesh (6 physical QUIC connections).
			for i := range nNodes {
				for j := i + 1; j < nNodes; j++ {
					connect(t, ctx, nodes[i], nodes[j])
				}
			}

			for i := range nNodes {
				wantPeers := make([]identity.PeerID, 0, nNodes-1)
				for j := range nNodes {
					if i != j {
						wantPeers = append(wantPeers, nodes[j].id)
					}
				}
				waitTopicPeers(t, ctx, rsTopics[i], wantPeers...)
				waitTopicPeers(t, ctx, wTopics[i], wantPeers...)
			}

			// Drain custom protocol peers & libp2p views on all 4 nodes so queues are exercised.
			var peersByNode [nNodes][]*ethp2p.Peer
			for i := range nNodes {
				for range nNodes - 1 {
					p, err := regs[i].AcceptPeer(ctx)
					if err != nil {
						t.Fatalf("node %d AcceptPeer: %v", i, err)
					}
					peersByNode[i] = append(peersByNode[i], p)
					if _, err := nodes[i].libLn.Accept(ctx); err != nil {
						t.Fatalf("node %d libLn.Accept: %v", i, err)
					}
				}
			}

			// Exchange RS + whole broadcast objects and a custom datagram across the mesh.
			rsID, rsData := makeObject(601, 16<<10)
			if err := rsTopics[0].Publish(ctx, broadcast.Object{ID: rsID, Data: rsData}, broadcast.PublishOptions{}); err != nil {
				t.Fatalf("Publish RS: %v", err)
			}
			wID, wData := makeObject(602, 4<<10)
			if err := wTopics[nNodes-1].Publish(ctx, broadcast.Object{ID: wID, Data: wData}, broadcast.PublishOptions{}); err != nil {
				t.Fatalf("Publish whole: %v", err)
			}
			for i := 1; i < nNodes; i++ {
				if err := receiveExact(t, ctx, rsTopics[i], rsID, rsData).Accept(); err != nil {
					t.Fatalf("node %d RS Accept: %v", i, err)
				}
			}
			for i := range nNodes - 1 {
				if err := receiveExact(t, ctx, wTopics[i], wID, wData).Accept(); err != nil {
					t.Fatalf("node %d whole Accept: %v", i, err)
				}
			}
			// Find matching custom peers between node 0 and node 1.
			var p01, p10 *ethp2p.Peer
			for _, p := range peersByNode[0] {
				if p.ID() == nodes[1].id {
					p01 = p
				}
			}
			for _, p := range peersByNode[1] {
				if p.ID() == nodes[0].id {
					p10 = p
				}
			}
			checkPeerDatagram(t, ctx, p01, p10, []byte("mesh-shutdown-probe"))

			// Leave blocked Receive, AcceptPeer, and Libp2pListener.Accept goroutines
			// running on every node to verify shutdown unblocks all of them cleanly.
			recvErrs := make([]chan error, nNodes)
			acceptErrs := make([]chan error, nNodes)
			libErrs := make([]chan error, nNodes)
			var blockedWG sync.WaitGroup
			for i := range nNodes {
				recvErrs[i] = make(chan error, 1)
				acceptErrs[i] = make(chan error, 1)
				libErrs[i] = make(chan error, 1)
				blockedWG.Go(func() {
					_, err := rsTopics[i].Receive(ctx)
					recvErrs[i] <- err
				})
				blockedWG.Go(func() {
					_, err := regs[i].AcceptPeer(ctx)
					acceptErrs[i] <- err
				})
				blockedWG.Go(func() {
					_, err := nodes[i].libLn.Accept(ctx)
					libErrs[i] <- err
				})
			}

			// Close every node explicitly in the tested order.
			for _, n := range nodes {
				if ord.stackFirst {
					if err := n.stack.Close(); err != nil {
						t.Fatalf("Stack.Close: %v", err)
					}
					if err := n.eng.Close(); err != nil {
						t.Fatalf("Engine.Close: %v", err)
					}
					n.serveCancel()
					<-n.serveDone
				} else {
					if err := n.eng.Close(); err != nil {
						t.Fatalf("Engine.Close: %v", err)
					}
					n.serveCancel()
					<-n.serveDone
					if err := n.stack.Close(); err != nil {
						t.Fatalf("Stack.Close: %v", err)
					}
				}
				if err := n.libLn.Close(); err != nil {
					t.Fatalf("Libp2pListener.Close: %v", err)
				}
				if err := n.ep.Close(); err != nil {
					t.Fatalf("Endpoint.Close: %v", err)
				}
				if err := n.pc.Close(); err != nil {
					t.Fatalf("PacketConn.Close: %v", err)
				}
			}

			blockedWG.Wait()
			for i := range nNodes {
				if err := <-recvErrs[i]; !errors.Is(err, broadcast.ErrClosed) {
					t.Fatalf("node %d blocked Receive returned %v, want ErrClosed", i, err)
				}
				if err := <-acceptErrs[i]; !errors.Is(err, ethp2p.ErrStackClosed) {
					t.Fatalf("node %d blocked AcceptPeer returned %v, want ErrStackClosed", i, err)
				}
				if err := <-libErrs[i]; err == nil {
					t.Fatalf("node %d blocked libLn.Accept returned nil error", i)
				}
			}

			// Verify goroutine count returns cleanly to baseline (zero leaks).
			waitUntil(t, ctx, "goroutine count returns to baseline", func() bool {
				runtime.GC()
				return runtime.NumGoroutine() <= baseline
			})
		})
	}
}

func TestEngineCloseLeavesStackAndOtherProtocolsAlive(t *testing.T) {
	ctx := testCtx(t)
	const probeProto wire.Protocol = 17

	var regA, regB *ethp2p.Registration
	a := newNode(t, withProtocol(probeProto, &regA))
	b := newNode(t, withProtocol(probeProto, &regB))

	tA, err := a.eng.Join("engine-borrow", broadcast.TopicConfig{Scheme: whole.NewScheme()})
	if err != nil {
		t.Fatal(err)
	}
	tB, err := b.eng.Join("engine-borrow", broadcast.TopicConfig{Scheme: whole.NewScheme()})
	if err != nil {
		t.Fatal(err)
	}

	connect(t, ctx, a, b)
	waitTopicPeers(t, ctx, tA, b.id)
	waitTopicPeers(t, ctx, tB, a.id)

	peerA, err := regA.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	peerB, err := regB.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}

	objID, objData := makeObject(610, 4<<10)
	if err := tA.Publish(ctx, broadcast.Object{ID: objID, Data: objData}, broadcast.PublishOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := receiveExact(t, ctx, tB, objID, objData).Accept(); err != nil {
		t.Fatal(err)
	}

	// Closing Engine stops only protocol 1 routes; physical QUIC conn and other
	// registered ethp2p protocols must continue working seamlessly.
	if err := a.eng.Close(); err != nil {
		t.Fatalf("a.eng.Close: %v", err)
	}
	checkPeerBidi(t, ctx, peerA, peerB, []byte("still-alive-req"), []byte("still-alive-resp"))
	checkPeerDatagram(t, ctx, peerA, peerB, []byte("still-alive-dgram"))
}
