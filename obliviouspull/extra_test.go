package obliviouspull_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"net"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/obliviouspull"
	"github.com/ethp2p/ethp2p/schedule"
	"github.com/ethp2p/ethp2p/transport"
)

// Application status bytes of the XOR-PIR wire protocol (see package doc).
const (
	testStatusOK       byte = 0
	testStatusNotFound byte = 1
	testStatusBadQuery byte = 2
)

type pirNode struct {
	ep  *transport.Endpoint
	st  *ethp2p.Stack
	reg *ethp2p.Registration
	pir *obliviouspull.Endpoint
}

func newPIRNode(t *testing.T) *pirNode {
	t.Helper()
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
	return &pirNode{ep: ep, st: st, reg: reg, pir: pir}
}

// pirCluster is a client wired to n servers, each running ServePeer with its
// own lookup table.
type pirCluster struct {
	t           *testing.T
	client      *pirNode
	servers     []*pirNode
	clientPeers []*ethp2p.Peer
	ctx         context.Context
	cancel      context.CancelFunc
	wg          sync.WaitGroup
	stopOnce    sync.Once
}

func newPIRCluster(t *testing.T, n int, lookup func(server int) obliviouspull.MatrixLookup) *pirCluster {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	c := &pirCluster{t: t, ctx: ctx, cancel: cancel, client: newPIRNode(t)}
	t.Cleanup(c.shutdown)
	for i := range n {
		srv := newPIRNode(t)
		c.servers = append(c.servers, srv)
		go func() { _ = ethp2p.Serve(ctx, srv.st, ethp2p.ServeOptions{MaxPeers: 8}) }()
		addr := srv.ep.Addr().(*net.UDPAddr).AddrPort()
		if _, err := c.client.st.Dial(ctx, addr, srv.ep.PeerID()); err != nil {
			t.Fatalf("Dial server %d: %v", i, err)
		}
		pClient, err := c.client.reg.AcceptPeer(ctx)
		if err != nil {
			t.Fatalf("client AcceptPeer %d: %v", i, err)
		}
		pServer, err := srv.reg.AcceptPeer(ctx)
		if err != nil {
			t.Fatalf("server %d AcceptPeer: %v", i, err)
		}
		c.clientPeers = append(c.clientPeers, pClient)
		lk := lookup(i)
		c.wg.Go(func() { _ = srv.pir.ServePeer(ctx, pServer, lk) })
	}
	return c
}

func (c *pirCluster) shutdown() {
	c.stopOnce.Do(func() {
		c.cancel()
		c.wg.Wait()
	})
}

// assertNoObliviousPullGoroutines fails when any goroutine still runs
// obliviouspull code after shutdown (searching all stacks, not a count, so
// unrelated transport goroutines cannot make the check flaky).
func assertNoObliviousPullGoroutines(t *testing.T) {
	t.Helper()
	buf := make([]byte, 1<<20)
	stacks := string(buf[:runtime.Stack(buf, true)])
	for _, marker := range []string{
		"obliviouspull.(*Endpoint).ServePeer",
		"obliviouspull.(*Endpoint).handleStream",
		"obliviouspull.(*Endpoint).queryAll",
		"obliviouspull.(*Endpoint).queryPeer",
	} {
		if strings.Contains(stacks, marker) {
			t.Fatalf("leaked obliviouspull goroutine (%s):\n%s", marker, stacks)
		}
	}
}

func pullContext(t *testing.T, parent context.Context) (context.Context, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	t.Cleanup(cancel)
	return ctx, cancel
}

func corruptColumns(t *testing.T, cols [][]byte) [][]byte {
	t.Helper()
	bad := make([][]byte, len(cols))
	for i := range cols {
		bad[i] = bytes.Clone(cols[i])
		bad[i][0] ^= 0xff
	}
	return bad
}

func TestSplitBasisReconstructionPrivacyAndValidation(t *testing.T) {
	const (
		numCols = 256
		target  = 123
		k       = 4
		trials  = 256
	)
	basis := make([]byte, (numCols+7)/8)
	basis[target>>3] = 1 << (target & 7)
	bitHits := make([]int, numCols)

	for range trials {
		shares, err := obliviouspull.SplitBasis(numCols, target, k)
		if err != nil {
			t.Fatalf("SplitBasis: %v", err)
		}
		if len(shares) != k {
			t.Fatalf("len(shares) = %d, want %d", len(shares), k)
		}
		acc := make([]byte, len(basis))
		for i, sh := range shares {
			if len(sh) != len(basis) {
				t.Fatalf("share %d len = %d, want %d", i, len(sh), len(basis))
			}
			if rem := numCols & 7; rem != 0 && sh[len(sh)-1]>>rem != 0 {
				t.Fatalf("share %d has set trailing high bits: %x", i, sh)
			}
			for j := range acc {
				acc[j] ^= sh[j]
			}
		}
		if !bytes.Equal(acc, basis) {
			t.Fatalf("XOR of all shares = %x, want basis %x", acc, basis)
		}

		// Any k-1 shares must be a fresh uniform mask: the omitted share is
		// fully determined by the others, so it adds no information at all.
		for drop := range k {
			partial := make([]byte, len(basis))
			for i, sh := range shares {
				if i == drop {
					continue
				}
				for j := range partial {
					partial[j] ^= sh[j]
				}
			}
			// Since XOR(all) == basis, XOR(all but drop) == basis ^ share[drop].
			want := make([]byte, len(basis))
			for j := range want {
				want[j] = basis[j] ^ shares[drop][j]
			}
			if !bytes.Equal(partial, want) {
				t.Fatalf("partial XOR (drop %d) = %x, want %x", drop, partial, want)
			}
			if bytes.Equal(partial, basis) {
				t.Fatalf("k-1 shares reproduced the basis vector (privacy leak)")
			}
			// XOR of the first k-1 shares is uniform over all masks below
			// numCols, so every bit must be set in ~half the trials.
			if drop == k-1 {
				for bit := range numCols {
					if partial[bit>>3]&(1<<(bit&7)) != 0 {
						bitHits[bit]++
					}
				}
			}
		}
	}
	for bit, hits := range bitHits {
		if hits < trials*35/100 || hits > trials*65/100 {
			t.Fatalf("bit %d appeared in %d/%d trials, not uniformly distributed", bit, hits, trials)
		}
	}

	for _, tc := range []struct {
		name               string
		numCols, target, k int
		wantErr            error
	}{
		{"too few shares", 64, 0, 1, obliviouspull.ErrTooFewPeers},
		{"zero columns", 0, 0, 2, obliviouspull.ErrInvalidMatrix},
		{"too many columns", obliviouspull.MaxColumns + 1, 0, 2, obliviouspull.ErrInvalidMatrix},
		{"negative target", 64, -1, 2, obliviouspull.ErrIndexOutOfRange},
		{"target past end", 64, 64, 2, obliviouspull.ErrIndexOutOfRange},
	} {
		if _, err := obliviouspull.SplitBasis(tc.numCols, tc.target, tc.k); !errors.Is(err, tc.wantErr) {
			t.Fatalf("%s: err = %v, want %v", tc.name, err, tc.wantErr)
		}
	}
}

func TestMatrixValidationAndUnpaddedShapes(t *testing.T) {
	cases := []struct {
		name    string
		columns [][]byte
		wantErr error
	}{
		{"no columns", nil, obliviouspull.ErrInvalidMatrix},
		{"empty column", [][]byte{{}}, obliviouspull.ErrInvalidMatrix},
		{"ragged columns", [][]byte{{1, 2}, {3}}, obliviouspull.ErrInvalidMatrix},
		{"oversized column", [][]byte{make([]byte, obliviouspull.MaxColumnBytes+1)}, obliviouspull.ErrInvalidMatrix},
	}
	for _, tc := range cases {
		if _, _, err := obliviouspull.BuildMatrix(tc.columns); !errors.Is(err, tc.wantErr) {
			t.Fatalf("%s: err = %v, want %v", tc.name, err, tc.wantErr)
		}
	}
	tooWide := make([][]byte, obliviouspull.MaxColumns+1)
	for i := range tooWide {
		tooWide[i] = []byte{byte(i)}
	}
	if _, _, err := obliviouspull.BuildMatrix(tooWide); !errors.Is(err, obliviouspull.ErrInvalidMatrix) {
		t.Fatalf("too many columns: err = %v", err)
	}

	// Every column count (including non powers of two and 1) must produce
	// self-verifying cells at every index.
	for _, n := range []int{1, 2, 3, 5, 7, 8, 9, 17, 63, 64, 65, 127, 128, 129, 255, 256, 257, 1023, 1024, 4095, 4096} {
		const colBytes = 33
		cols := makeSampleColumns(n, colBytes)
		mat, root, err := obliviouspull.BuildMatrix(cols)
		if err != nil {
			t.Fatalf("BuildMatrix(%d): %v", n, err)
		}
		depth := 0
		for leaves := 1; leaves < n; leaves <<= 1 {
			depth++
		}
		if mat.NumColumns() != n || mat.ColumnBytes() != colBytes || mat.Root() != root {
			t.Fatalf("n=%d metadata mismatch", n)
		}
		if want := colBytes + depth*32; mat.CellBytes() != want {
			t.Fatalf("n=%d CellBytes = %d, want %d", n, mat.CellBytes(), want)
		}

		maskLen := (n + 7) / 8
		for _, idx := range []int{0, n / 2, n - 1} {
			basis := make([]byte, maskLen)
			basis[idx>>3] = 1 << (idx & 7)
			part, err := mat.EvalXOR(basis)
			if err != nil {
				t.Fatalf("n=%d EvalXOR(%d): %v", n, idx, err)
			}
			got, ok := obliviouspull.VerifyCell(root, n, colBytes, idx, part)
			if !ok || !bytes.Equal(got, cols[idx]) {
				t.Fatalf("n=%d VerifyCell(%d) failed: ok=%v", n, idx, ok)
			}
		}

		// Linearity: a multi-bit mask is the XOR of its single-bit evaluations.
		subset := make([]byte, maskLen)
		var sel []int
		for bit := 0; bit < n; bit += max(1, n/8) {
			sel = append(sel, bit)
			subset[bit>>3] |= 1 << (bit & 7)
		}
		want := make([]byte, mat.CellBytes())
		for _, bit := range sel {
			basis := make([]byte, maskLen)
			basis[bit>>3] = 1 << (bit & 7)
			part, err := mat.EvalXOR(basis)
			if err != nil {
				t.Fatalf("n=%d EvalXOR basis %d: %v", n, bit, err)
			}
			for i := range want {
				want[i] ^= part[i]
			}
		}
		got, err := mat.EvalXOR(subset)
		if err != nil {
			t.Fatalf("n=%d EvalXOR subset: %v", n, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("n=%d EvalXOR is not linear over columns", n)
		}

		// Empty mask yields the zero cell; malformed masks are rejected.
		if zero, err := mat.EvalXOR(make([]byte, maskLen)); err != nil || !isZero(zero) {
			t.Fatalf("n=%d EvalXOR(zero) = %x, %v", n, zero, err)
		}
		if _, err := mat.EvalXOR(make([]byte, maskLen+1)); !errors.Is(err, obliviouspull.ErrBadQuery) {
			t.Fatalf("n=%d wrong mask length: err = %v", n, err)
		}
		if n&7 != 0 {
			bad := make([]byte, maskLen)
			bad[maskLen-1] = 0xff
			if _, err := mat.EvalXOR(bad); !errors.Is(err, obliviouspull.ErrBadQuery) {
				t.Fatalf("n=%d trailing bits: err = %v", n, err)
			}
		}
	}

	mat, root, err := obliviouspull.BuildMatrix(makeSampleColumns(4, 8))
	if err != nil {
		t.Fatalf("BuildMatrix: %v", err)
	}
	for _, tc := range []struct {
		name                      string
		numCols, colBytes, target int
		cell                      []byte
	}{
		{"zero columns", 0, 8, 0, make([]byte, mat.CellBytes())},
		{"zero colBytes", 4, 0, 0, nil},
		{"target out of range", 4, 8, 4, make([]byte, mat.CellBytes())},
		{"short cell", 4, 8, 0, make([]byte, mat.CellBytes()-1)},
		{"long cell", 4, 8, 0, make([]byte, mat.CellBytes()+1)},
		{"garbage cell", 4, 8, 0, bytes.Repeat([]byte{0xab}, mat.CellBytes())},
	} {
		if _, ok := obliviouspull.VerifyCell(root, tc.numCols, tc.colBytes, tc.target, tc.cell); ok {
			t.Fatalf("%s: VerifyCell accepted an invalid input", tc.name)
		}
	}
}

func isZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

func TestPullTwoPeersHappyPathAndByzantineWithoutQuorum(t *testing.T) {
	cols := makeSampleColumns(64, 128)
	mat, root, err := obliviouspull.BuildMatrix(cols)
	if err != nil {
		t.Fatalf("BuildMatrix: %v", err)
	}
	badMat, _, err := obliviouspull.BuildMatrix(corruptColumns(t, cols))
	if err != nil {
		t.Fatalf("BuildMatrix bad: %v", err)
	}

	var corrupt bool
	var mu sync.Mutex
	c := newPIRCluster(t, 2, func(server int) obliviouspull.MatrixLookup {
		return func(r [32]byte) (*obliviouspull.Matrix, bool) {
			if r != root {
				return nil, false
			}
			mu.Lock()
			isCorrupt := corrupt && server == 1
			mu.Unlock()
			if isCorrupt {
				return badMat, true
			}
			return mat, true
		}
	})
	ctx, _ := pullContext(t, c.ctx)

	got, err := c.client.pir.Pull(ctx, c.clientPeers, root, 64, 128, 5)
	if err != nil {
		t.Fatalf("honest 2-peer Pull: %v", err)
	}
	if !bytes.Equal(got, cols[5]) {
		t.Fatal("honest 2-peer column mismatch")
	}

	mu.Lock()
	corrupt = true
	mu.Unlock()
	_, err = c.client.pir.Pull(ctx, c.clientPeers, root, 64, 128, 5)
	var fe *obliviouspull.FaultError
	if !errors.As(err, &fe) || !errors.Is(err, obliviouspull.ErrCorruptReply) {
		t.Fatalf("2-peer Byzantine Pull err = %v, want *FaultError wrapping ErrCorruptReply", err)
	}
	// Two peers cannot distinguish liar from victim: Suspect must stay empty.
	if fe.Suspect != "" {
		t.Fatalf("2-peer FaultError.Suspect = %x, want empty", []byte(fe.Suspect))
	}
}

func TestPullIsolatesLiarAtEveryPosition(t *testing.T) {
	cols := makeSampleColumns(32, 64)
	mat, root, err := obliviouspull.BuildMatrix(cols)
	if err != nil {
		t.Fatalf("BuildMatrix: %v", err)
	}
	badMat, _, err := obliviouspull.BuildMatrix(corruptColumns(t, cols))
	if err != nil {
		t.Fatalf("BuildMatrix bad: %v", err)
	}

	for _, tc := range []struct{ servers, liar int }{
		{3, 0}, {3, 2}, {4, 1}, {5, 0}, {5, 4},
	} {
		c := newPIRCluster(t, tc.servers, func(server int) obliviouspull.MatrixLookup {
			return func(r [32]byte) (*obliviouspull.Matrix, bool) {
				if r != root {
					return nil, false
				}
				if server == tc.liar {
					return badMat, true
				}
				return mat, true
			}
		})
		ctx, _ := pullContext(t, c.ctx)

		_, err := c.client.pir.Pull(ctx, c.clientPeers, root, 32, 64, 7)
		var fe *obliviouspull.FaultError
		if !errors.As(err, &fe) || !errors.Is(err, obliviouspull.ErrCorruptReply) {
			t.Fatalf("k=%d liar=%d: err = %v, want *FaultError wrapping ErrCorruptReply", tc.servers, tc.liar, err)
		}
		want := c.servers[tc.liar].ep.PeerID()
		if fe.Suspect != want {
			t.Fatalf("k=%d liar=%d: Suspect = %x, want %x", tc.servers, tc.liar, []byte(fe.Suspect), []byte(want))
		}
	}
}

func TestPullValidationAndSpanBehaviour(t *testing.T) {
	cols := makeSampleColumns(64, 64)
	mat, root, err := obliviouspull.BuildMatrix(cols)
	if err != nil {
		t.Fatalf("BuildMatrix: %v", err)
	}
	c := newPIRCluster(t, 2, func(int) obliviouspull.MatrixLookup {
		return func(r [32]byte) (*obliviouspull.Matrix, bool) {
			if r != root {
				return nil, false
			}
			return mat, true
		}
	})
	ctx, _ := pullContext(t, c.ctx)

	// Argument validation must fail before any stream is opened.
	for _, tc := range []struct {
		name                         string
		peers                        []*ethp2p.Peer
		numCols, colBytes, targetCol int
		wantErr                      error
	}{
		{"too few peers", c.clientPeers[:1], 64, 64, 0, obliviouspull.ErrTooFewPeers},
		{"nil peers", nil, 64, 64, 0, obliviouspull.ErrTooFewPeers},
		{"nil entry", []*ethp2p.Peer{c.clientPeers[0], nil}, 64, 64, 0, obliviouspull.ErrTooFewPeers},
		{"duplicate peer", []*ethp2p.Peer{c.clientPeers[0], c.clientPeers[0]}, 64, 64, 0, obliviouspull.ErrTooFewPeers},
		{"bad numCols", c.clientPeers, 0, 64, 0, obliviouspull.ErrInvalidMatrix},
		{"bad colBytes", c.clientPeers, 64, 0, 0, obliviouspull.ErrInvalidMatrix},
		{"target past end", c.clientPeers, 64, 64, 64, obliviouspull.ErrIndexOutOfRange},
		{"negative target", c.clientPeers, 64, 64, -1, obliviouspull.ErrIndexOutOfRange},
	} {
		if _, err := c.client.pir.Pull(ctx, tc.peers, root, tc.numCols, tc.colBytes, tc.targetCol); !errors.Is(err, tc.wantErr) {
			t.Fatalf("%s: err = %v, want %v", tc.name, err, tc.wantErr)
		}
	}

	// Dimension mismatch against the served matrix surfaces as BadQuery.
	if _, err := c.client.pir.Pull(ctx, c.clientPeers, root, 128, 64, 0); !errors.Is(err, obliviouspull.ErrBadQuery) {
		t.Fatalf("dimension mismatch: err = %v, want ErrBadQuery", err)
	}

	// Cancelled span: Pull must return the cancellation cause promptly.
	span := schedule.New(c.ctx, schedule.Options{Slot: 11, Class: schedule.ClassDAS})
	span.Cancel()
	if _, err := c.client.pir.Pull(span.Context(), c.clientPeers, root, 64, 64, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled span: err = %v, want context.Canceled", err)
	}

	// Budget accounting: a successful pull charges both directions to the span.
	budget := schedule.NewBudget(1<<40, 1<<20)
	accounted := schedule.New(c.ctx, schedule.Options{Slot: 12, Class: schedule.ClassDAS, Budget: budget})
	if got, err := c.client.pir.Pull(accounted.Context(), c.clientPeers, root, 64, 64, 9); err != nil || !bytes.Equal(got, cols[9]) {
		t.Fatalf("budgeted Pull = %x, %v", got, err)
	}
	if st := budget.Stats(); st.ReservedBytes == 0 {
		t.Fatal("budgeted Pull reserved no bytes")
	}

	// Starved budget: a drained bucket must block the next pull until the
	// span deadline, never open a stream early.
	starved := schedule.NewBudget(8, 1<<20) // 8 bits/s, 1 MiB burst
	starvedSpan := schedule.New(c.ctx, schedule.Options{Slot: 13, Class: schedule.ClassDAS, Budget: starved})
	if !starved.TryReserve(5, 1<<20) {
		t.Fatal("could not drain burst budget")
	}
	shortCtx, cancel := context.WithTimeout(starvedSpan.Context(), 100*time.Millisecond)
	defer cancel()
	if _, err := c.client.pir.Pull(shortCtx, c.clientPeers, root, 64, 64, 9); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("starved budget Pull err = %v, want context.DeadlineExceeded", err)
	}
}

func TestPullUnknownRootAndBadQueryRejection(t *testing.T) {
	cols64 := makeSampleColumns(64, 32)
	mat64, root64, err := obliviouspull.BuildMatrix(cols64)
	if err != nil {
		t.Fatalf("BuildMatrix 64: %v", err)
	}
	cols50 := makeSampleColumns(50, 32)
	mat50, root50, err := obliviouspull.BuildMatrix(cols50)
	if err != nil {
		t.Fatalf("BuildMatrix 50: %v", err)
	}
	lookup := func(r [32]byte) (*obliviouspull.Matrix, bool) {
		switch r {
		case root64:
			return mat64, true
		case root50:
			return mat50, true
		default:
			return nil, false
		}
	}
	c := newPIRCluster(t, 2, func(int) obliviouspull.MatrixLookup { return lookup })
	ctx, _ := pullContext(t, c.ctx)

	var unknown [32]byte
	unknown[0] = 0x7f
	if _, err := c.client.pir.Pull(ctx, c.clientPeers, unknown, 64, 32, 0); !errors.Is(err, obliviouspull.ErrMatrixNotFound) {
		t.Fatalf("unknown root: err = %v, want ErrMatrixNotFound", err)
	}
	if got := rawPIRQuery(t, ctx, c.clientPeers[0], append(rootBytes(unknown), 1, 0)); got != testStatusNotFound {
		t.Fatalf("unknown root status = %d, want %d", got, testStatusNotFound)
	}

	mask64 := (64 + 7) / 8
	// Oversized declared bitmask length is rejected before allocation.
	oversized := append(rootBytes(root64), binary.AppendUvarint(nil, 1<<20)...)
	oversized = append(oversized, 0)
	if got := rawPIRQuery(t, ctx, c.clientPeers[0], oversized); got != testStatusBadQuery {
		t.Fatalf("oversized bitmask status = %d, want %d", got, testStatusBadQuery)
	}
	// Zero-length bitmask.
	if got := rawPIRQuery(t, ctx, c.clientPeers[0], append(rootBytes(root64), 0)); got != testStatusBadQuery {
		t.Fatalf("empty bitmask status = %d, want %d", got, testStatusBadQuery)
	}
	// Width mismatch against the named matrix.
	short := append(rootBytes(root64), 2, 0x01, 0x00)
	if got := rawPIRQuery(t, ctx, c.clientPeers[0], short); got != testStatusBadQuery {
		t.Fatalf("width mismatch status = %d, want %d", got, testStatusBadQuery)
	}
	// Trailing high bit names a nonexistent column (50 columns -> 7 bytes).
	trailing := make([]byte, (50+7)/8)
	trailing[len(trailing)-1] = 0x04 // bit index 50
	badMask := append(rootBytes(root50), binary.AppendUvarint(nil, uint64(len(trailing)))...)
	badMask = append(badMask, trailing...)
	if got := rawPIRQuery(t, ctx, c.clientPeers[0], badMask); got != testStatusBadQuery {
		t.Fatalf("trailing-bit mask status = %d, want %d", got, testStatusBadQuery)
	}
	// A well-formed query is answered OK.
	good := make([]byte, mask64)
	good[3] = 1 << 3 // column 27
	frame := append(rootBytes(root64), binary.AppendUvarint(nil, uint64(len(good)))...)
	frame = append(frame, good...)
	if got := rawPIRQuery(t, ctx, c.clientPeers[0], frame); got != testStatusOK {
		t.Fatalf("well-formed query status = %d, want %d", got, testStatusOK)
	}
}

func TestShutdownLeavesNoObliviousPullGoroutines(t *testing.T) {
	cols := makeSampleColumns(16, 64)
	mat, root, err := obliviouspull.BuildMatrix(cols)
	if err != nil {
		t.Fatalf("BuildMatrix: %v", err)
	}
	c := newPIRCluster(t, 4, func(int) obliviouspull.MatrixLookup {
		return func(r [32]byte) (*obliviouspull.Matrix, bool) {
			if r != root {
				return nil, false
			}
			return mat, true
		}
	})
	ctx, _ := pullContext(t, c.ctx)
	if got, err := c.client.pir.Pull(ctx, c.clientPeers, root, 16, 64, 3); err != nil || !bytes.Equal(got, cols[3]) {
		t.Fatalf("Pull = %x, %v", got, err)
	}
	c.shutdown()
	assertNoObliviousPullGoroutines(t)
}

func BenchmarkEvalXOR1024x1KiB(b *testing.B) {
	mat, _, err := obliviouspull.BuildMatrix(makeSampleColumns(1024, 1024))
	if err != nil {
		b.Fatalf("BuildMatrix: %v", err)
	}
	mask := make([]byte, (mat.NumColumns()+7)/8)
	for i := range mask {
		mask[i] = 0xff
	}
	bytesPerOp := int64(mat.CellBytes()) * int64(mat.NumColumns())
	b.SetBytes(bytesPerOp)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := mat.EvalXOR(mask); err != nil {
			b.Fatalf("EvalXOR: %v", err)
		}
	}
	b.ReportMetric(float64(bytesPerOp)*float64(b.N)/b.Elapsed().Seconds()/1e9, "GB/s")
}

func BenchmarkSplitBasis1024x4(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		if _, err := obliviouspull.SplitBasis(1024, 512, 4); err != nil {
			b.Fatalf("SplitBasis: %v", err)
		}
	}
}

func BenchmarkVerifyCell1KiB(b *testing.B) {
	cols := makeSampleColumns(1024, 1024)
	mat, root, err := obliviouspull.BuildMatrix(cols)
	if err != nil {
		b.Fatalf("BuildMatrix: %v", err)
	}
	basis := make([]byte, (mat.NumColumns()+7)/8)
	basis[512>>3] = 1 << (512 & 7)
	cell, err := mat.EvalXOR(basis)
	if err != nil {
		b.Fatalf("EvalXOR: %v", err)
	}
	b.SetBytes(int64(len(cell)))
	b.ReportAllocs()
	for b.Loop() {
		if _, ok := obliviouspull.VerifyCell(root, mat.NumColumns(), mat.ColumnBytes(), 512, cell); !ok {
			b.Fatal("VerifyCell rejected an honest cell")
		}
	}
}

func rootBytes(root [32]byte) []byte {
	return append([]byte(nil), root[:]...)
}

// rawPIRQuery writes one raw request frame and returns the status byte.
func rawPIRQuery(t *testing.T, ctx context.Context, peer *ethp2p.Peer, frame []byte) byte {
	t.Helper()
	s, err := peer.OpenStream(ctx)
	if err != nil {
		t.Fatalf("OpenStream: %v", err)
	}
	_ = s.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if _, err := s.Write(frame); err != nil {
		t.Fatalf("write query: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("half-close query: %v", err)
	}
	_ = s.SetReadDeadline(time.Now().Add(5 * time.Second))
	st, err := bufio.NewReaderSize(s, 8).ReadByte()
	if err != nil {
		t.Fatalf("read status: %v", err)
	}
	s.CancelRead(0)
	return st
}

// TestPIRServerLimitsAndTrailingGarbage verifies Astra #04 and Astra #09:
// - New rejects invalid MaxColumnBytes (> MaxColumnBytes or < 0)
// - Server enforces its configured MaxColumnBytes on the resolved local matrix
// - Single-frame queries with trailing bytes are rejected with statusBadQuery
// - 300+ completed/errored exchanges on a shared connection never leak stream credit.
func TestPIRServerLimitsAndTrailingGarbage(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	// 1. New validates MaxColumnBytes against the protocol cap.
	if _, err := obliviouspull.New(&ethp2p.Registration{}, obliviouspull.Limits{MaxColumnBytes: obliviouspull.MaxColumnBytes + 1}); !errors.Is(err, obliviouspull.ErrInvalidMatrix) {
		t.Fatalf("New(MaxColumnBytes > cap) err = %v, want ErrInvalidMatrix", err)
	}
	if _, err := obliviouspull.New(&ethp2p.Registration{}, obliviouspull.Limits{MaxColumnBytes: -1}); !errors.Is(err, obliviouspull.ErrInvalidMatrix) {
		t.Fatalf("New(MaxColumnBytes < 0) err = %v, want ErrInvalidMatrix", err)
	}

	// 2. Server configured with small MaxColumnBytes rejects a larger local matrix.
	bigCols := makeSampleColumns(16, 256)
	bigMat, bigRoot, err := obliviouspull.BuildMatrix(bigCols)
	if err != nil {
		t.Fatalf("BuildMatrix big: %v", err)
	}
	smallCols := makeSampleColumns(16, 32)
	smallMat, smallRoot, err := obliviouspull.BuildMatrix(smallCols)
	if err != nil {
		t.Fatalf("BuildMatrix small: %v", err)
	}

	newNodeWithLimits := func(limits obliviouspull.Limits) *pirNode {
		t.Helper()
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
		pir, err := obliviouspull.New(reg, limits)
		if err != nil {
			t.Fatalf("obliviouspull.New: %v", err)
		}
		if err := ep.Start(); err != nil {
			t.Fatalf("ep.Start: %v", err)
		}
		t.Cleanup(func() { _ = st.Close(); _ = ep.Close(); _ = pc.Close() })
		return &pirNode{ep: ep, st: st, reg: reg, pir: pir}
	}

	client := newNodeWithLimits(obliviouspull.Limits{MaxColumnBytes: 512})
	var (
		clientPeers []*ethp2p.Peer
		wg          sync.WaitGroup
	)
	for range 2 {
		srv := newNodeWithLimits(obliviouspull.Limits{MaxColumnBytes: 64})
		go func() { _ = ethp2p.Serve(ctx, srv.st, ethp2p.ServeOptions{MaxPeers: 4}) }()
		addr := srv.ep.Addr().(*net.UDPAddr).AddrPort()
		if _, err := client.st.Dial(ctx, addr, srv.ep.PeerID()); err != nil {
			t.Fatalf("Dial: %v", err)
		}
		pC, err := client.reg.AcceptPeer(ctx)
		if err != nil {
			t.Fatalf("client AcceptPeer: %v", err)
		}
		pS, err := srv.reg.AcceptPeer(ctx)
		if err != nil {
			t.Fatalf("server AcceptPeer: %v", err)
		}
		clientPeers = append(clientPeers, pC)
		wg.Go(func() {
			_ = srv.pir.ServePeer(ctx, pS, func(r [32]byte) (*obliviouspull.Matrix, bool) {
				switch r {
				case bigRoot:
					return bigMat, true
				case smallRoot:
					return smallMat, true
				default:
					return nil, false
				}
			})
		})
	}
	defer func() { cancel(); wg.Wait() }()

	if _, err := client.pir.Pull(ctx, clientPeers, bigRoot, 16, 256, 3); !errors.Is(err, obliviouspull.ErrBadQuery) {
		t.Fatalf("Pull against server with MaxColumnBytes=64 err = %v, want ErrBadQuery", err)
	}

	// 3. Query with trailing garbage byte must be rejected with statusBadQuery.
	mask := make([]byte, (16+7)/8)
	mask[0] = 0x01
	trailingFrame := append(rootBytes(smallRoot), binary.AppendUvarint(nil, uint64(len(mask)))...)
	trailingFrame = append(trailingFrame, mask...)
	trailingFrame = append(trailingFrame, 0xde) // trailing garbage
	if got := rawPIRQuery(t, ctx, clientPeers[0], trailingFrame); got != testStatusBadQuery {
		t.Fatalf("trailing garbage query status = %d, want %d", got, testStatusBadQuery)
	}

	// 4. Exceed default QUIC stream window (>256) with mixed success & error pulls
	// to prove neither client nor server leaks stream credit.
	var unknown [32]byte
	unknown[0] = 0x55
	for i := range 300 {
		switch i % 3 {
		case 0:
			got, err := client.pir.Pull(ctx, clientPeers, smallRoot, 16, 32, i%16)
			if err != nil || !bytes.Equal(got, smallCols[i%16]) {
				t.Fatalf("pull %d failed: %v", i, err)
			}
		case 1:
			if _, err := client.pir.Pull(ctx, clientPeers, unknown, 16, 32, 0); !errors.Is(err, obliviouspull.ErrMatrixNotFound) {
				t.Fatalf("pull %d unknown err = %v", i, err)
			}
		case 2:
			if _, err := client.pir.Pull(ctx, clientPeers, bigRoot, 16, 256, 0); !errors.Is(err, obliviouspull.ErrBadQuery) {
				t.Fatalf("pull %d oversized err = %v", i, err)
			}
		}
	}
}

// TestPIRConcurrentUrgencyUpdates verifies Astra #18 under -race with multiple
// concurrent urgency flippers on a shared Span.
func TestPIRConcurrentUrgencyUpdates(t *testing.T) {
	cols := makeSampleColumns(32, 64)
	mat, root, err := obliviouspull.BuildMatrix(cols)
	if err != nil {
		t.Fatalf("BuildMatrix: %v", err)
	}
	c := newPIRCluster(t, 2, func(int) obliviouspull.MatrixLookup {
		return func(r [32]byte) (*obliviouspull.Matrix, bool) {
			if r == root {
				return mat, true
			}
			return nil, false
		}
	})
	ctx, _ := pullContext(t, c.ctx)

	span := schedule.New(ctx, schedule.Options{Slot: 9, Class: schedule.ClassDAS})
	defer span.Cancel()

	stop := make(chan struct{})
	var flippers sync.WaitGroup
	for g := range 4 {
		flippers.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				span.SetUrgency(uint8((i + g) % (int(schedule.MaxUrgency) + 1)))
			}
		})
	}
	for i := range 12 {
		got, err := c.client.pir.Pull(span.Context(), c.clientPeers, root, 32, 64, i%32)
		if err != nil || !bytes.Equal(got, cols[i%32]) {
			t.Fatalf("Pull %d under concurrent urgency updates: %v", i, err)
		}
	}
	close(stop)
	flippers.Wait()
}
