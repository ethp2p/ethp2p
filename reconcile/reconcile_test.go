package reconcile_test

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/reconcile"
	"github.com/ethp2p/ethp2p/schedule"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
)

const testReconcileProto wire.Protocol = 11

func elemFromInt(salt [32]byte, i int) reconcile.Element {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], uint64(i))
	return reconcile.HashElement(salt, buf[:])
}

func TestBCHSketchExactRecoveryAndCapacityBound(t *testing.T) {
	salt := [32]byte{1, 2, 3, 4}

	// Test capacities across 0, 1, 8, and 32 differences (with 1,000 shared items!).
	for _, diffCount := range []int{0, 1, 8, 32} {
		const capT = 32
		a, err := reconcile.NewSketch(capT)
		if err != nil {
			t.Fatalf("NewSketch: %v", err)
		}
		b, err := reconcile.NewSketch(capT)
		if err != nil {
			t.Fatalf("NewSketch: %v", err)
		}

		// 1,000 shared items cancel out completely under XOR.
		for i := range 1000 {
			e := elemFromInt(salt, i)
			a.Add(e)
			b.Add(e)
		}

		var want []reconcile.Element
		for i := range diffCount {
			e := elemFromInt(salt, 10_000+i)
			if i%2 == 0 {
				a.Add(e)
			} else {
				b.Add(e)
			}
			want = append(want, e)
		}
		slices.Sort(want)

		// Round-trip wire serialization: exactly 8*capT bytes.
		rawB := b.MarshalBinary()
		if len(rawB) != 8*capT {
			t.Fatalf("MarshalBinary len = %d, want %d", len(rawB), 8*capT)
		}
		b2, err := reconcile.UnmarshalSketch(rawB)
		if err != nil {
			t.Fatalf("UnmarshalSketch: %v", err)
		}
		if err := a.Merge(b2); err != nil {
			t.Fatalf("Merge: %v", err)
		}
		got, err := a.Decode()
		if err != nil {
			t.Fatalf("diffCount=%d Decode err = %v", diffCount, err)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("diffCount=%d Decode = %v, want %v", diffCount, got, want)
		}
	}

	// Exceeding capacity MUST return ErrCapacityExceeded (never corrupt elements).
	over, err := reconcile.NewSketch(4)
	if err != nil {
		t.Fatalf("NewSketch(4): %v", err)
	}
	for i := range 9 {
		over.Add(elemFromInt(salt, 50_000+i))
	}
	if _, err := over.Decode(); !errors.Is(err, reconcile.ErrCapacityExceeded) {
		t.Fatalf("over-capacity Decode err = %v, want ErrCapacityExceeded", err)
	}
}

func TestReconcileEndToEndOverQUICAndSpan(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	makeNode := func() (*transport.Endpoint, *ethp2p.Stack, *ethp2p.Registration, *reconcile.Endpoint) {
		key, err := identity.GenPrivKey()
		if err != nil {
			t.Fatalf("GenPrivKey: %v", err)
		}
		pc, err := net.ListenPacket("udp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("ListenPacket: %v", err)
		}
		ep, err := transport.NewEndpoint(key, pc, transport.Interop())
		if err != nil {
			t.Fatalf("NewEndpoint: %v", err)
		}
		st, err := ethp2p.NewStack(ep, ethp2p.Config{PrivKey: key})
		if err != nil {
			t.Fatalf("NewStack: %v", err)
		}
		reg, err := st.Register(testReconcileProto)
		if err != nil {
			t.Fatalf("Register: %v", err)
		}
		rec, err := reconcile.New(reg, reconcile.Limits{MaxCapacity: 64})
		if err != nil {
			t.Fatalf("reconcile.New: %v", err)
		}
		if err := ep.Start(); err != nil {
			t.Fatalf("ep.Start: %v", err)
		}
		t.Cleanup(func() { _ = st.Close(); _ = ep.Close(); _ = pc.Close() })
		return ep, st, reg, rec
	}

	_, stA, regA, recA := makeNode()
	epB, stB, regB, recB := makeNode()
	go func() { _ = ethp2p.Serve(ctx, stB, ethp2p.ServeOptions{MaxPeers: 4}) }()

	addrB := epB.Addr().(*net.UDPAddr).AddrPort()
	if _, err := stA.Dial(ctx, addrB, epB.PeerID()); err != nil {
		t.Fatalf("Dial: %v", err)
	}
	peerOnA, err := regA.AcceptPeer(ctx)
	if err != nil {
		t.Fatalf("regA.AcceptPeer: %v", err)
	}
	peerOnB, err := regB.AcceptPeer(ctx)
	if err != nil {
		t.Fatalf("regB.AcceptPeer: %v", err)
	}

	salt := [32]byte{9, 8, 7}
	sketchA, _ := reconcile.NewSketch(16)
	sketchB, _ := reconcile.NewSketch(16)
	setA := map[reconcile.Element]struct{}{}
	for i := range 200 {
		e := elemFromInt(salt, i)
		sketchA.Add(e)
		sketchB.Add(e)
		setA[e] = struct{}{}
	}
	onlyA := []reconcile.Element{elemFromInt(salt, 901), elemFromInt(salt, 902)}
	onlyB := []reconcile.Element{elemFromInt(salt, 991), elemFromInt(salt, 992), elemFromInt(salt, 993)}
	for _, e := range onlyA {
		sketchA.Add(e)
		setA[e] = struct{}{}
	}
	for _, e := range onlyB {
		sketchB.Add(e)
	}
	slices.Sort(onlyA)
	slices.Sort(onlyB)

	var wg sync.WaitGroup
	wg.Go(func() {
		_ = recB.ServePeer(ctx, peerOnB, func(_ context.Context, scope uint64, capT int) (*reconcile.Sketch, error) {
			if scope != 42 || capT != 16 {
				return nil, reconcile.ErrInvalidCapacity
			}
			return sketchB, nil
		})
	})
	defer func() { cancel(); wg.Wait() }()

	span := schedule.New(ctx, schedule.Options{Slot: 42, Class: schedule.ClassMempool})
	defer span.Cancel()

	res, err := recA.Reconcile(span.Context(), peerOnA, 42, sketchA, setA)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if !slices.Equal(res.LocalMissing, onlyB) {
		t.Fatalf("LocalMissing = %v, want %v", res.LocalMissing, onlyB)
	}
	if !slices.Equal(res.RemoteMissing, onlyA) {
		t.Fatalf("RemoteMissing = %v, want %v", res.RemoteMissing, onlyA)
	}
}
