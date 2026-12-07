//go:build amd64

package reconcile

// gfMulCLMUL returns the full 128-bit carry-less product of a and b
// (PCLMULQDQ), implemented in gf64_amd64.s.
func gfMulCLMUL(a, b uint64) (lo, hi uint64)

// hasPCLMUL reports CPUID.1:ECX.PCLMUL[bit 1], implemented in gf64_amd64.s.
func hasPCLMUL() bool

// useCLMUL is fixed at init: PCLMULQDQ exists on every x86-64 CPU shipped
// since 2010, but the fast path must stay strictly optional for older parts.
var useCLMUL = hasPCLMUL()

// gfMul returns a*b in GF(2^64), using the carry-less multiply instruction when
// the CPU provides it.
func gfMul(a, b uint64) uint64 {
	if !useCLMUL {
		return gfMulGeneric(a, b)
	}
	lo, hi := gfMulCLMUL(a, b)
	return gfReduce128(lo, hi)
}
