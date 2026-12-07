package reconcile

import (
	"context"
	"math/bits"
	"slices"
	"testing"
)

// testValues returns deterministic non-trivial field elements, including the
// extremes (1, the reduction polynomial's neighbourhood, top bits set).
func testValues(n int) []uint64 {
	out := make([]uint64, 0, n)
	out = append(out, 1, 2, 3, 0x1b, 0xffffffffffffffff, 1<<63, (1<<63)|1)
	state := uint64(0x9e3779b97f4a7c15)
	for len(out) < n {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		if state != 0 {
			out = append(out, state)
		}
	}
	return out
}

func TestGFFieldAxioms(t *testing.T) {
	vals := testValues(64)
	for _, a := range vals {
		if got := gfMul(a, 1); got != a {
			t.Fatalf("gfMul(%x, 1) = %x", a, got)
		}
		if got := gfMul(a, 0); got != 0 {
			t.Fatalf("gfMul(%x, 0) = %x", a, got)
		}
		if got := gfSqr(a); got != gfMul(a, a) {
			t.Fatalf("gfSqr(%x) = %x, want %x", a, got, gfMul(a, a))
		}
		if inv := gfInv(a); gfMul(a, inv) != 1 {
			t.Fatalf("gfInv(%x) = %x is not the inverse", a, inv)
		}
		for _, b := range vals {
			if gfMul(a, b) != gfMul(b, a) {
				t.Fatalf("multiplication is not commutative for %x, %x", a, b)
			}
			for _, c := range vals[:16] {
				if gfMul(gfMul(a, b), c) != gfMul(a, gfMul(b, c)) {
					t.Fatalf("multiplication is not associative for %x, %x, %x", a, b, c)
				}
				if gfMul(a, b^c) != gfMul(a, b)^gfMul(a, c) {
					t.Fatalf("multiplication does not distribute for %x, %x, %x", a, b, c)
				}
			}
		}
	}
}

// TestGFMulGenericMatchesFastPath pins the carry-less-multiply fast path (and
// its 128-bit reduction) to the portable implementation.
func TestGFMulGenericMatchesFastPath(t *testing.T) {
	vals := testValues(48)
	for _, a := range vals {
		for _, b := range vals {
			if got, want := gfMul(a, b), gfMulGeneric(a, b); got != want {
				t.Fatalf("gfMul(%x, %x) = %x, generic = %x", a, b, got, want)
			}
		}
	}
	// The 128-bit reduction must agree with reducing hi*x^64 in the field.
	for i := range 64 {
		hi := uint64(1) << i
		for _, lo := range []uint64{0, 1, 3, 0xffffffffffffffff} {
			got := gfReduce128(lo, hi)
			want := lo ^ gfMul(hi, gfPoly)
			if got != want {
				t.Fatalf("gfReduce128(%x, %x) = %x, want %x", lo, hi, got, want)
			}
		}
	}
}

func TestGFPowAndTrace(t *testing.T) {
	for _, a := range testValues(16) {
		if got := gfPow(a, 0); got != 1 {
			t.Fatalf("gfPow(%x, 0) = %x", a, got)
		}
		if got := gfPow(a, 1); got != a {
			t.Fatalf("gfPow(%x, 1) = %x", a, got)
		}
		if got := gfPow(a, 2); got != gfSqr(a) {
			t.Fatalf("gfPow(%x, 2) = %x", a, got)
		}
		if got := gfPow(a, 1<<64-2); got != gfInv(a) {
			t.Fatalf("gfPow(%x, 2^64-2) = %x, want %x", a, got, gfInv(a))
		}
		// The absolute trace lands in GF(2) and is GF(2)-linear.
		if tr := gfTrace(a); tr != 0 && tr != 1 {
			t.Fatalf("gfTrace(%x) = %x, want 0 or 1", a, tr)
		}
		for _, b := range testValues(4) {
			if gfTrace(a^b) != gfTrace(a)^gfTrace(b) {
				t.Fatalf("gfTrace is not additive for %x, %x", a, b)
			}
		}
	}
	// Exactly half of the field has trace 1.
	var ones int
	for i := range 1 << 12 {
		ones += int(gfTrace(gfMul(uint64(i)|1, 0x9e3779b97f4a7c15)))
	}
	if ones < (1<<12)*4/10 || ones > (1<<12)*6/10 {
		t.Fatalf("trace is not balanced: %d of %d", ones, 1<<12)
	}
}

// polyFromRoots builds the monic polynomial with the given roots.
func polyFromRoots(roots []uint64) []uint64 {
	f := []uint64{1}
	for _, r := range roots {
		out := make([]uint64, len(f)+1)
		for i, c := range f {
			out[i] ^= gfMul(c, r) // c*r * x^i
			out[i+1] ^= c         // c * x^(i+1)
		}
		f = out
	}
	return polyTrim(f)
}

func TestPolyGCDAndDivision(t *testing.T) {
	common := []uint64{3, 5, 7, 0xdeadbeef}
	for i := range 8 {
		a := polyFromRoots(append(slices.Clone(common), uint64(i)+11))
		b := polyFromRoots(append(slices.Clone(common), uint64(i)+101))
		g := polyGCD(a, b)
		want := polyFromRoots(common)
		if !slices.Equal(g, want) {
			t.Fatalf("polyGCD degree %d = %v, want %v", polyDeg(g), g, want)
		}
		for _, in := range [][]uint64{a, b} {
			if r := polyModMonic(in, g); polyDeg(r) >= 0 {
				t.Fatalf("polyModMonic remainder degree %d, want -1", polyDeg(r))
			}
			if q := polyDivMonic(in, g); !slices.Equal(polyMulRaw(q, g), in) {
				t.Fatalf("polyDivMonic quotient does not multiply back")
			}
		}
	}
	if got := polyGCD(polyFromRoots([]uint64{1}), polyFromRoots([]uint64{2})); polyDeg(got) != 0 {
		t.Fatalf("coprime GCD degree = %d, want 0", polyDeg(got))
	}
	// Reduction must be a fixed point.
	f := polyFromRoots([]uint64{2, 3, 5})
	if r := polyModMonic(polyMulRaw(f, f), f); polyDeg(r) >= 0 {
		t.Fatalf("f^2 mod f has degree %d, want -1", polyDeg(r))
	}
}

// polyMulRaw multiplies two GF(2^64) polynomials (test helper).
func polyMulRaw(a, b []uint64) []uint64 {
	if len(a) == 0 || len(b) == 0 {
		return nil
	}
	out := make([]uint64, len(a)+len(b)-1)
	for i, x := range a {
		if x == 0 {
			continue
		}
		for j, y := range b {
			out[i+j] ^= gfMul(x, y)
		}
	}
	return polyTrim(out)
}

func TestFindRootsRoundTrip(t *testing.T) {
	vals := testValues(72)
	for _, n := range []int{1, 2, 3, 5, 8, 16, 33, 64} {
		roots := slices.Clone(vals[:n])
		f := polyFromRoots(roots)
		got, ok := findRoots(f)
		if !ok {
			t.Fatalf("findRoots(deg %d) failed", n)
		}
		slices.Sort(got)
		slices.Sort(roots)
		if !slices.Equal(got, roots) {
			t.Fatalf("findRoots(deg %d) = %v, want %v", n, got, roots)
		}
	}
	// x^3 + x + 1 is irreducible over GF(2) with roots in GF(2^3), which is
	// not a subfield of GF(2^64); the trace algorithm must refuse to invent
	// roots. (Repeated roots are caught one level up by Decode's duplicate and
	// syndrome checks, because in characteristic two every x^2 + c splits into
	// a double root.)
	if _, ok := findRoots([]uint64{1, 1, 0, 1}); ok {
		t.Fatal("findRoots accepted x^3 + x + 1, whose roots are not in the field")
	}
}

func TestBerlekampMasseyRecoversLocator(t *testing.T) {
	vals := testValues(20)
	for _, n := range []int{1, 2, 4, 9} {
		roots := vals[:n]
		// Syndromes S_k = sum r_i^k for k = 1..2n.
		seq := make([]uint64, 2*n)
		for k := 1; k <= 2*n; k++ {
			var acc uint64
			for _, r := range roots {
				acc ^= gfPow(r, uint64(k))
			}
			seq[k-1] = acc
		}
		loc := berlekampMassey(seq)
		if got := polyDeg(loc); got != n {
			t.Fatalf("locator degree = %d, want %d", got, n)
		}
		// Lambda(1/r_i) = 0 for each root.
		for _, r := range roots {
			inv := gfInv(r)
			var acc uint64
			pow := uint64(1)
			for _, c := range loc {
				acc ^= gfMul(c, pow)
				pow = gfMul(pow, inv)
			}
			if acc != 0 {
				t.Fatalf("locator does not vanish at the inverse of %x", r)
			}
		}
	}
}

func TestUvarintLen(t *testing.T) {
	for _, tc := range []struct {
		v    uint64
		want int
	}{
		{0, 1}, {1, 1}, {127, 1}, {128, 2}, {16383, 2}, {16384, 3},
		{1 << 63, 10}, {^uint64(0), 10},
	} {
		if got := uvarintLen(tc.v); got != tc.want {
			t.Fatalf("uvarintLen(%d) = %d, want %d", tc.v, got, tc.want)
		}
		if got := uvarintLen(tc.v); wantedLen(tc.v) != got {
			t.Fatalf("uvarintLen(%d) = %d, binary.PutUvarint would use %d", tc.v, got, wantedLen(tc.v))
		}
	}
}

func wantedLen(v uint64) int {
	n := 1
	for v >= 0x80 {
		v >>= 7
		n++
	}
	return n
}

func TestGFReductionEdgeCases(t *testing.T) {
	// x^63 * x = x^64 = gfPoly (the reduction polynomial itself), and squaring
	// the top bit must land back inside the field.
	if got := gfMul(1<<63, 2); got != gfPoly {
		t.Fatalf("x^63 * x = %x, want %x", got, gfPoly)
	}
	if got := gfSqr(1 << 63); got != gfSqr(1<<63) || bits.Len64(got) > 64 {
		t.Fatalf("x^126 did not reduce: %x", got)
	}
	// (x + 1)^2 = x^2 + 1 in characteristic two.
	if got := gfSqr(3); got != 5 {
		t.Fatalf("(x+1)^2 = %x, want 5", got)
	}
}

// TestDecodeContextRespectsCancellation verifies Astra #08: decodeContext
// observes cancellation before allocating/decoding and never returns success
// after cancellation.
func TestDecodeContextRespectsCancellation(t *testing.T) {
	canceled, cancel := context.WithCancel(t.Context())
	cancel()

	empty, err := NewSketch(16)
	if err != nil {
		t.Fatalf("NewSketch: %v", err)
	}
	if _, err := empty.decodeContext(canceled); err != context.Canceled {
		t.Fatalf("empty decodeContext(canceled) = %v, want context.Canceled", err)
	}

	full, err := NewSketch(64)
	if err != nil {
		t.Fatalf("NewSketch: %v", err)
	}
	for _, v := range testValues(64) {
		full.Add(Element(v))
	}
	if _, err := full.decodeContext(canceled); err != context.Canceled {
		t.Fatalf("full decodeContext(canceled) = %v, want context.Canceled", err)
	}
}

// TestSplitFactorMarksFailedCandidates verifies Astra #08: splitFactorContext
// marks every examined candidate in tried so growing the basis never revisits
// failed candidates on the same node or its children.
func TestSplitFactorMarksFailedCandidates(t *testing.T) {
	// x^3 + x + 1 is irreducible over GF(2^64): every candidate fails to split it.
	irred := []uint64{1, 1, 0, 1}
	tbl, err := newModTableContext(t.Context(), irred)
	if err != nil {
		t.Fatalf("newModTableContext: %v", err)
	}
	orbit, err := frobeniusOrbitContext(t.Context(), irred, tbl)
	if err != nil {
		t.Fatalf("frobeniusOrbitContext: %v", err)
	}
	funcs := newFunctionals(&orbit, polyDeg(irred))

	var tried [2]uint64
	_, _, ok, err := funcs.splitFactorContext(t.Context(), irred, &tried)
	if err != nil || ok {
		t.Fatalf("splitFactorContext(irred) = (%v, %v), want (false, nil)", ok, err)
	}
	// All 64 basis vectors + 63 adjacent XOR combinations = 127 candidates.
	wantCount := len(funcs.cands)
	if wantCount != 127 {
		t.Fatalf("len(funcs.cands) = %d, want 127", wantCount)
	}
	gotCount := bits.OnesCount64(tried[0]) + bits.OnesCount64(tried[1])
	if gotCount != wantCount {
		t.Fatalf("marked tried candidates = %d, want %d (failed candidates were not recorded)", gotCount, wantCount)
	}
}
