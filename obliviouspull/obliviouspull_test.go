package obliviouspull_test

import (
	"bytes"
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/obliviouspull"
	"github.com/ethp2p/ethp2p/schedule"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
)

const testPIRProto wire.Protocol = 12

func makeSampleColumns(n, colBytes int) [][]byte {
	cols := make([][]byte, n)
	for i := range n {
		c := make([]byte, colBytes)
		for j := range colBytes {
			c[j] = byte((i*37 + j*13 + 7) & 0xff)
		}
		cols[i] = c
	}
	return cols
}

func TestMatrixBuildXORVerifyAndTamperRejection(t *testing.T) {
	cols := makeSampleColumns(128, 256)
	mat, root, err := obliviouspull.BuildMatrix(cols)
	if err != nil {
		t.Fatalf("BuildMatrix: %v", err)
	}
	if mat.Root() != root || mat.NumColumns() != 128 || mat.ColumnBytes() != 256 {
		t.Fatalf("unexpected metadata: num=%d bytes=%d", mat.NumColumns(), mat.ColumnBytes())
	}

	const target = 73
	shares, err := obliviouspull.SplitBasis(128, target, 4)
	if err != nil {
		t.Fatalf("SplitBasis: %v", err)
	}
	if len(shares) != 4 {
		t.Fatalf("len(shares) = %d, want 4", len(shares))
	}

	acc := make([]byte, mat.CellBytes())
	for _, sh := range shares {
		part, err := mat.EvalXOR(sh)
		if err != nil {
			t.Fatalf("EvalXOR: %v", err)
		}
		for i := range acc {
			acc[i] ^= part[i]
		}
	}

	got, ok := obliviouspull.VerifyCell(root, 128, 256, target, acc)
	if !ok || !bytes.Equal(got, cols[target]) {
		t.Fatalf("VerifyCell failed: ok=%v equal=%v", ok, bytes.Equal(got, cols[target]))
	}

	// Flip 1 bit in reconstructed cell -> MUST fail Keccak Merkle verification.
	acc[0] ^= 0x01
	if _, ok := obliviouspull.VerifyCell(root, 128, 256, target, acc); ok {
		t.Fatal("expected tampered cell to fail VerifyCell")
	}
}

func TestObliviousPull4PeerEndToEndAndByzantineIsolation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cols := makeSampleColumns(64, 512)
	mat, root, err := obliviouspull.BuildMatrix(cols)
	if err != nil {
		t.Fatalf("BuildMatrix: %v", err)
	}

	makeNode := func() (*transport.Endpoint, *ethp2p.Stack, *ethp2p.Registration, *obliviouspull.Endpoint) {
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
		reg, err := st.Register(testPIRProto)
		if err != nil {
			t.Fatalf("Register: %v", err)
		}
		pir, err := obliviouspull.New(reg, obliviouspull.Limits{})
		if err != nil {
			t.Fatalf("obliviouspull.New: %v", err)
		}
		if err := ep.Start(); err != nil {
			t.Fatalf("ep.Start: %v", err)
		}
		t.Cleanup(func() { _ = st.Close(); _ = ep.Close(); _ = pc.Close() })
		return ep, st, reg, pir
	}

	_, clientStack, clientReg, clientPIR := makeNode()
	var (
		clientPeers []*ethp2p.Peer
		wg          sync.WaitGroup
		liarID      identity.PeerID
	)

	// Build a tampered matrix for server index 2 (1 Byzantine liar out of 4 servers).
	badCols := makeSampleColumns(64, 512)
	for i := range badCols {
		badCols[i][0] ^= 0xff // every column corrupted -> fails parity check against honest servers!
	}
	badMat, _, err := obliviouspull.BuildMatrix(badCols)
	if err != nil {
		t.Fatalf("BuildMatrix bad: %v", err)
	}

	var corruptServer2 bool
	var mu sync.Mutex

	for i := range 4 {
		epS, stS, regS, pirS := makeNode()
		if i == 2 {
			liarID = epS.PeerID()
		}
		go func() { _ = ethp2p.Serve(ctx, stS, ethp2p.ServeOptions{MaxPeers: 4}) }()
		addrS := epS.Addr().(*net.UDPAddr).AddrPort()
		if _, err := clientStack.Dial(ctx, addrS, epS.PeerID()); err != nil {
			t.Fatalf("Dial server %d: %v", i, err)
		}
		pClient, err := clientReg.AcceptPeer(ctx)
		if err != nil {
			t.Fatalf("client AcceptPeer %d: %v", i, err)
		}
		pServer, err := regS.AcceptPeer(ctx)
		if err != nil {
			t.Fatalf("server %d AcceptPeer: %v", i, err)
		}
		clientPeers = append(clientPeers, pClient)
		idx := i
		wg.Go(func() {
			_ = pirS.ServePeer(ctx, pServer, func(r [32]byte) (*obliviouspull.Matrix, bool) {
				if r != root {
					return nil, false
				}
				mu.Lock()
				bad := idx == 2 && corruptServer2
				mu.Unlock()
				if bad {
					return badMat, true
				}
				return mat, true
			})
		})
	}
	defer func() { cancel(); wg.Wait() }()

	// 1. Happy path: 4 honest peers under a consensus DAS Span.
	dasSpan := schedule.New(ctx, schedule.Options{Slot: 77, Class: schedule.ClassDAS})
	defer dasSpan.Cancel()

	got, err := clientPIR.Pull(dasSpan.Context(), clientPeers, root, 64, 512, 39)
	if err != nil {
		t.Fatalf("honest Pull: %v", err)
	}
	if !bytes.Equal(got, cols[39]) {
		t.Fatal("reconstructed column mismatch on honest 4-peer pull")
	}

	// 2. Byzantine liar path: server 2 corrupts responses -> Pull MUST reject AND isolate liarID!
	mu.Lock()
	corruptServer2 = true
	mu.Unlock()

	_, err = clientPIR.Pull(dasSpan.Context(), clientPeers, root, 64, 512, 17)
	var fe *obliviouspull.FaultError
	if !errors.As(err, &fe) || !errors.Is(err, obliviouspull.ErrCorruptReply) {
		t.Fatalf("Byzantine Pull err = %v, want *FaultError wrapping ErrCorruptReply", err)
	}
	if fe.Suspect != liarID {
		t.Fatalf("FaultError.Suspect = %x, want liarID %x", []byte(fe.Suspect), []byte(liarID))
	}
}
