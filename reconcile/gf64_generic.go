//go:build !amd64

package reconcile

// gfMul returns a*b in GF(2^64).
func gfMul(a, b uint64) uint64 {
	return gfMulGeneric(a, b)
}
