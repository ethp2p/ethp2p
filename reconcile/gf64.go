package reconcile

import "math/bits"

// The sketches live over GF(2^64) = GF(2)[x]/(x^64 + x^4 + x^3 + x + 1).
// gfPoly is that modulus without its x^64 term; the implicit x^64 term is what
// makes gfPoly the reduction polynomial for every overflow bit.
const gfPoly = 0x1b

var (
	// gfSqrTab[p][v] is (v << 8p)^2 reduced into the field. Squaring is
	// GF(2)-linear, so an element square is eight table lookups; this keeps the
	// syndrome recurrence and the decoder's Frobenius orbit cheap.
	gfSqrTab [8][256]uint64
	// gfFoldByte[v] and gfFoldBit[v] are v*x^64 = v*gfPoly (carryless), used to
	// fold the bits a left shift pushes past position 63.
	gfFoldByte [256]uint64
	gfFoldBit  [128]uint64
)

func init() {
	for v := range 256 {
		gfFoldByte[v] = gfCarrylessSmall(uint64(v), gfPoly)
	}
	for v := range 128 {
		gfFoldBit[v] = gfCarrylessSmall(uint64(v), gfPoly)
	}
	// xp[j] = x^j mod p for j < 128.
	var xp [128]uint64
	xp[0] = 1
	for j := 1; j < 128; j++ {
		xp[j] = (xp[j-1] << 1) ^ (gfPoly & -(xp[j-1] >> 63))
	}
	for p := range 8 {
		for v := range 256 {
			var s uint64
			for k := range 8 {
				if v&(1<<k) != 0 {
					s ^= xp[16*p+2*k]
				}
			}
			gfSqrTab[p][v] = s
		}
	}
}

// gfCarrylessSmall multiplies two small operands as polynomials over GF(2)
// without reduction; the result fits in 64 bits for the tables above.
func gfCarrylessSmall(a, b uint64) uint64 {
	var r uint64
	for b != 0 {
		r ^= a & -(b & 1)
		b >>= 1
		a <<= 1
	}
	return r
}

// gfMulGeneric returns a*b in GF(2^64) in portable Go.
//
// The multiplier is consumed one byte at a time: the eight partial products of
// a single byte position are formed from independent shift/fold pairs (short
// dependency chains), which the compiler interleaves far better than the naive
// 64-iteration shift-and-reduce loop.
func gfMulGeneric(a, b uint64) uint64 {
	var r uint64
	for range 8 {
		m := b & 0xff
		b >>= 8
		var s uint64
		s ^= a & -(m & 1)
		s ^= ((a << 1) ^ gfFoldBit[a>>63]) & -((m >> 1) & 1)
		s ^= ((a << 2) ^ gfFoldBit[a>>62]) & -((m >> 2) & 1)
		s ^= ((a << 3) ^ gfFoldBit[a>>61]) & -((m >> 3) & 1)
		s ^= ((a << 4) ^ gfFoldBit[a>>60]) & -((m >> 4) & 1)
		s ^= ((a << 5) ^ gfFoldBit[a>>59]) & -((m >> 5) & 1)
		s ^= ((a << 6) ^ gfFoldBit[a>>58]) & -((m >> 6) & 1)
		s ^= ((a << 7) ^ gfFoldBit[a>>57]) & -((m >> 7) & 1)
		r ^= s
		// a *= x^8 (fold the byte the shift pushes out).
		a = (a << 8) ^ gfFoldByte[a>>56]
	}
	return r
}

// gfReduce128 reduces a 128-bit carry-less product (lo + hi*x^64) modulo
// x^64 + x^4 + x^3 + x + 1.
func gfReduce128(lo, hi uint64) uint64 {
	// hi*x^64 = hi*0x1b; the shifts push at most four bits past bit 63, which
	// fold back through the same polynomial and fit in gfFoldBit.
	t := hi ^ (hi << 1) ^ (hi << 3) ^ (hi << 4)
	o := (hi >> 63) ^ (hi >> 61) ^ (hi >> 60)
	return lo ^ t ^ gfFoldBit[o]
}

// gfSqr returns a^2 in GF(2^64).
func gfSqr(a uint64) uint64 {
	return gfSqrTab[0][byte(a)] ^
		gfSqrTab[1][byte(a>>8)] ^
		gfSqrTab[2][byte(a>>16)] ^
		gfSqrTab[3][byte(a>>24)] ^
		gfSqrTab[4][byte(a>>32)] ^
		gfSqrTab[5][byte(a>>40)] ^
		gfSqrTab[6][byte(a>>48)] ^
		gfSqrTab[7][byte(a>>56)]
}

// gfPow returns a^e by square-and-multiply.
func gfPow(a uint64, e uint64) uint64 {
	r := uint64(1)
	for e != 0 {
		if e&1 != 0 {
			r = gfMul(r, a)
		}
		a = gfSqr(a)
		e >>= 1
	}
	return r
}

// gfTrace returns the absolute trace sum_{i<64} a^(2^i), which is 0 or 1.
func gfTrace(a uint64) uint64 {
	acc := a
	for range 63 {
		a = gfSqr(a)
		acc ^= a
	}
	return acc
}

// gfInv returns the multiplicative inverse of a, or 0 for a == 0.
//
// It runs the polynomial extended Euclidean algorithm on the 128-bit range
// needed to carry the modulus x^64 + gfPoly explicitly; every intermediate
// stays below degree 65 (the classic EEA bound deg(g) + deg(v) <= deg(p)).
func gfInv(a uint64) uint64 {
	if a == 0 {
		return 0
	}
	u := gf2{lo: a}
	v := gf2{hi: 1, lo: gfPoly} // the modulus x^64 + x^4 + x^3 + x + 1
	g1 := gf2{lo: 1}
	var g2 gf2
	for u.hi != 0 || u.lo != 1 {
		if u.isZero() {
			return 0 // not invertible; unreachable over a field
		}
		du, dv := u.deg(), v.deg()
		if du < dv {
			u, v = v, u
			g1, g2 = g2, g1
			du, dv = dv, du
		}
		sh := uint(du - dv)
		x, y := v.shl(sh), g2.shl(sh)
		u = gf2{hi: u.hi ^ x.hi, lo: u.lo ^ x.lo}
		g1 = gf2{hi: g1.hi ^ y.hi, lo: g1.lo ^ y.lo}
	}
	return g1.modGF()
}

// gf2 is a degree-<128 polynomial over GF(2), lowest word first.
type gf2 struct{ hi, lo uint64 }

func (a gf2) isZero() bool { return a.hi == 0 && a.lo == 0 }

func (a gf2) deg() int {
	if a.hi != 0 {
		return 64 + bits.Len64(a.hi) - 1
	}
	return bits.Len64(a.lo) - 1
}

func (a gf2) shl(n uint) gf2 {
	switch {
	case n == 0:
		return a
	case n >= 128:
		return gf2{}
	case n >= 64:
		return gf2{hi: a.lo << (n - 64)}
	default:
		return gf2{hi: a.hi<<n | a.lo>>(64-n), lo: a.lo << n}
	}
}

// modGF reduces a modulo x^64 + gfPoly.
func (a gf2) modGF() uint64 {
	for a.hi != 0 {
		sh := uint(a.deg() - 64)
		x := gf2{lo: gfPoly}.shl(sh)
		a = gf2{hi: a.hi ^ x.hi, lo: a.lo ^ x.lo}
	}
	return a.lo
}
