package reconcile

import (
	"context"
	"slices"
)

// Polynomials over GF(2^64) are coefficient slices indexed by degree; helpers
// below keep them trimmed so the highest element is non-zero.

func polyDeg(f []uint64) int {
	for i := len(f) - 1; i >= 0; i-- {
		if f[i] != 0 {
			return i
		}
	}
	return -1
}

func polyTrim(f []uint64) []uint64 {
	if d := polyDeg(f); d+1 < len(f) {
		return f[:d+1]
	}
	return f
}

// polyModMonic returns a mod g for a monic g. Each step cancels the leading
// term of the remainder, so the whole reduction is shift-and-XOR work scaled by
// the current leading coefficient (no inversion, because g is monic).
func polyModMonic(a, g []uint64) []uint64 {
	r := slices.Clone(polyTrim(a))
	gd := polyDeg(g)
	for d := polyDeg(r); d >= gd; d = polyDeg(r) {
		sh := d - gd
		c := r[d]
		if c == 1 {
			for i := 0; i <= gd; i++ {
				r[i+sh] ^= g[i]
			}
			continue
		}
		for i := 0; i <= gd; i++ {
			if gc := g[i]; gc != 0 {
				r[i+sh] ^= gfMul(c, gc)
			}
		}
	}
	return polyTrim(r)
}

// polyMonic scales f so its leading coefficient becomes one. It works in place
// and expects to own f.
func polyMonic(f []uint64) []uint64 {
	f = polyTrim(f)
	d := polyDeg(f)
	if d < 0 || f[d] == 1 {
		return f
	}
	inv := gfInv(f[d])
	for i := range f {
		f[i] = gfMul(f[i], inv)
	}
	return f
}

// polyGCD returns the monic greatest common divisor of a and b.
//
// Each Euclidean step cancels the leading term by cross-multiplying with the
// two leading coefficients instead of dividing, so the whole reduction is
// branch-light field multiplication and only the final normalisation needs an
// inversion. GCDs are therefore both constant-time-ish and free of invocations
// of the (much slower) extended Euclidean inverse.
func polyGCD(a, b []uint64) []uint64 {
	x := slices.Clone(polyTrim(a))
	y := slices.Clone(polyTrim(b))
	for len(x) > 0 && len(y) > 0 {
		dx, dy := polyDeg(x), polyDeg(y)
		if dx < dy {
			x, y = y, x
			dx, dy = dy, dx
		}
		lx, ly := x[dx], y[dy]
		sh := dx - dy
		for i := range x {
			x[i] = gfMul(x[i], ly)
		}
		for i := 0; i <= dy; i++ {
			if c := y[i]; c != 0 {
				x[i+sh] ^= gfMul(c, lx)
			}
		}
		x = polyTrim(x)
	}
	if len(x) == 0 {
		x = y
	}
	return polyMonic(x)
}

// polyDivMonic returns the exact quotient a/g for a monic g that divides a.
func polyDivMonic(a, g []uint64) []uint64 {
	gd := polyDeg(g)
	r := slices.Clone(polyTrim(a))
	q := make([]uint64, polyDeg(r)-gd+1)
	for d := polyDeg(r); d >= gd; d = polyDeg(r) {
		c := r[d]
		sh := d - gd
		q[sh] = c
		if c != 0 {
			for i := 0; i < gd; i++ {
				if gc := g[i]; gc != 0 {
					r[i+sh] ^= gfMul(gc, c)
				}
			}
		}
		r[d] = 0
	}
	return q
}

// modTable squares polynomials modulo a fixed monic g. It precomputes
// x^(k+i) mod g once per modulus, which reduces every subsequent square to
// k/2 polynomial scalings instead of a full long division per high term.
type modTable struct {
	g   []uint64
	k   int
	red [][]uint64 // red[i] = x^(k+i) mod g, for i < k
}

func newModTableContext(ctx context.Context, g []uint64) (*modTable, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	k := polyDeg(g)
	t := &modTable{g: g, k: k, red: make([][]uint64, k)}
	// cur = x^k mod g = g - x^k.
	cur := slices.Clone(g[:k])
	t.red[0] = slices.Clone(cur)
	for i := 1; i < k; i++ {
		if i&15 == 15 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		hi := cur[k-1]
		copy(cur[1:], cur[:k-1])
		cur[0] = 0
		if hi != 0 {
			for j := range k {
				if gc := g[j]; gc != 0 {
					cur[j] ^= gfMul(hi, gc)
				}
			}
		}
		t.red[i] = slices.Clone(cur)
	}
	return t, nil
}

// square returns a^2 mod g.
func (t *modTable) square(a []uint64) []uint64 {
	out := make([]uint64, t.k)
	for i, c := range a {
		if c == 0 {
			continue
		}
		s := gfSqr(c)
		if 2*i < t.k {
			out[2*i] ^= s
			continue
		}
		for j, rc := range t.red[2*i-t.k] {
			if rc != 0 {
				out[j] ^= gfMul(s, rc)
			}
		}
	}
	return polyTrim(out)
}

// frobeniusOrbitContext returns P[i] = x^(2^i) mod g for i in [0, 64),
// checking ctx between bounded batches. Every trace polynomial of the decoder
// is a linear combination of these, so the orbit is computed once per modulus
// and shared by all splitting attempts and children.
func frobeniusOrbitContext(ctx context.Context, g []uint64, t *modTable) ([64][]uint64, error) {
	var orbit [64][]uint64
	orbit[0] = []uint64{0, 1} // x
	for i := 1; i < 64; i++ {
		if i&3 == 3 {
			if err := ctx.Err(); err != nil {
				return orbit, err
			}
		}
		orbit[i] = t.square(orbit[i-1])
	}
	return orbit, nil
}

// tracePoly returns sum_{i<64} beta^(2^i) * orbit[i], the trace polynomial
// Tr(beta*x) reduced modulo the modulus the orbit belongs to.
func tracePoly(orbit *[64][]uint64, beta uint64, k int) []uint64 {
	out := make([]uint64, k)
	b := beta
	for i := range orbit {
		if b != 0 {
			for j, c := range orbit[i] {
				if c != 0 {
					out[j] ^= gfMul(c, b)
				}
			}
		}
		b = gfSqr(b)
	}
	return polyTrim(out)
}

// functionals caches trace polynomials modulo the root polynomial.
//
// The map beta -> Tr(beta*x) is GF(2)-linear, so the trace of any beta is an
// XOR of basis traces: Tr(beta*x) = sum_i beta^(2^i) * (x^(2^i) mod f), and the
// orbit x^(2^i) mod f is computed once. A candidate only needs a mod-factor
// reduction and a GCD to be tried against any factor of the root, and it is
// useless for a node only when it is constant on that node's roots (i.e. it
// already split an ancestor), so newest-first order finds a split in one or two
// attempts.
type functionals struct {
	orbit  *[64][]uint64
	degree int        // degree of the root polynomial (trace space width)
	basis  [][]uint64 // traces of beta = 1<<b, b < len(basis)
	cands  [][]uint64 // candidate traces, newest last
}

func newFunctionals(orbit *[64][]uint64, degree int) *functionals {
	return &functionals{orbit: orbit, degree: degree}
}

// next appends one more basis functional (plus one cheap XOR combination) and
// reports false once the whole GF(2)-basis has been used. The basis is
// exhaustive: for any two distinct roots some basis vector separates them, so
// the search can never exhaust before splitting a polynomial whose roots all
// lie in the field.
func (f *functionals) next() bool {
	if len(f.basis) >= 64 {
		return false
	}
	b := len(f.basis)
	t := tracePoly(f.orbit, uint64(1)<<b, f.degree)
	f.basis = append(f.basis, t)
	f.cands = append(f.cands, t)
	if b > 0 {
		f.cands = append(f.cands, xorPoly(t, f.basis[b-1]))
	}
	return true
}

// splitFactorContext finds a non-trivial factor of g by taking the GCD with a
// trace polynomial, which separates roots into Tr(beta*r) = 0 and Tr(beta*r) = 1.
//
// tried masks every candidate already examined for g or any ancestor of g: a
// candidate that fails to split g is constant or coprime on g and therefore
// cannot split g or any divisor of g, so recording it immediately avoids
// revisiting failed candidates when the basis grows.
func (f *functionals) splitFactorContext(ctx context.Context, g []uint64, tried *[2]uint64) ([]uint64, int, bool, error) {
	k := polyDeg(g)
	for {
		// Newest first: recent functionals are the least likely to have been
		// consumed along g's path from the root.
		for i := len(f.cands) - 1; i >= 0; i-- {
			if i < maxCandidates && tried[uint(i)>>6]&(1<<(uint(i)&63)) != 0 {
				continue
			}
			if err := ctx.Err(); err != nil {
				return nil, 0, false, err
			}
			// Mark candidate i as examined before testing so growing the basis
			// never re-tests it on g or on any subfactor of g.
			if i < maxCandidates {
				tried[uint(i)>>6] |= 1 << (uint(i) & 63)
			}
			// Only factors of the root share its trace space.
			t := polyModMonic(f.cands[i], g)
			if polyDeg(t) <= 0 {
				continue
			}
			if u := polyGCD(g, t); polyDeg(u) > 0 && polyDeg(u) < k {
				return u, i, true, nil
			}
		}
		if err := ctx.Err(); err != nil {
			return nil, 0, false, err
		}
		if !f.next() {
			return nil, 0, false, nil
		}
	}
}

// xorPoly returns a+b over GF(2^64)[x].
func xorPoly(a, b []uint64) []uint64 {
	n := max(len(a), len(b))
	out := make([]uint64, n)
	copy(out, a)
	for i := range b {
		out[i] ^= b[i]
	}
	return polyTrim(out)
}

// findRoots returns the distinct roots of a monic, square-free f whose roots
// all lie in GF(2^64), using the Berlekamp trace algorithm. It reports false
// when f does not split completely or has repeated factors, so callers can
// turn a bad decode into ErrCapacityExceeded instead of wrong elements.
func findRoots(f []uint64) ([]uint64, bool) {
	roots, ok, _ := findRootsContext(context.Background(), f)
	return roots, ok
}

func findRootsContext(ctx context.Context, f []uint64) ([]uint64, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	degree := polyDeg(f)
	switch degree {
	case -1, 0:
		return nil, false, nil
	case 1:
		return []uint64{f[0]}, true, nil // monic x + c has the single root c
	}
	tbl, err := newModTableContext(ctx, f)
	if err != nil {
		return nil, false, err
	}
	orbit, err := frobeniusOrbitContext(ctx, f, tbl)
	if err != nil {
		return nil, false, err
	}
	funcs := newFunctionals(&orbit, degree)

	roots := make([]uint64, 0, degree)
	type node struct {
		g     []uint64
		tried [2]uint64
	}
	stack := []node{{g: f}}
	for len(stack) > 0 {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		n := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		switch polyDeg(n.g) {
		case 0:
			return nil, false, nil // a non-trivial constant factor: f is reducible
		case 1:
			roots = append(roots, n.g[0])
			continue
		}
		split, _, ok, err := funcs.splitFactorContext(ctx, n.g, &n.tried)
		if err != nil {
			return nil, false, err
		}
		if !ok {
			return nil, false, nil
		}
		stack = append(stack,
			node{g: split, tried: n.tried},
			node{g: polyDivMonic(n.g, split), tried: n.tried},
		)
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	return roots, true, nil
}

// berlekampMassey returns the shortest connection polynomial (locator) of seq,
// normalised so its constant coefficient is one.
func berlekampMassey(seq []uint64) []uint64 {
	loc, _ := berlekampMasseyContext(context.Background(), seq)
	return loc
}

func berlekampMasseyContext(ctx context.Context, seq []uint64) ([]uint64, error) {
	c := []uint64{1}
	b := []uint64{1}
	l, m := 0, 1
	bb := uint64(1)
	for i := range seq {
		if i&15 == 15 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		d := seq[i]
		for j := 1; j <= l; j++ {
			if c[j] != 0 {
				d ^= gfMul(c[j], seq[i-j])
			}
		}
		if d == 0 {
			m++
			continue
		}
		coef := gfMul(d, gfInv(bb))
		prev := slices.Clone(c)
		if need := m + len(b); len(c) < need {
			c = append(c, make([]uint64, need-len(c))...)
		}
		for j, bj := range b {
			if bj != 0 {
				c[m+j] ^= gfMul(coef, bj)
			}
		}
		if 2*l <= i {
			l = i + 1 - l
			b = prev
			bb = d
			m = 1
		} else {
			m++
		}
	}
	if l+1 > len(c) {
		return nil, nil
	}
	return polyMonic(c[:l+1]), nil
}

// maxCandidates bounds the cached functional set so the per-node "already
// consumed by an ancestor" mask fits in two words.
const maxCandidates = 128
