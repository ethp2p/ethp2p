//go:build amd64

#include "textflag.h"

// func gfMulCLMUL(a, b uint64) (lo, hi uint64)
//
// Full 128-bit carry-less product of two 64-bit words. Both operands occupy
// only the low quadword of their vector register, so a single PCLMULQDQ on
// selector 0x00 is the whole 64x64 product.
TEXT ·gfMulCLMUL(SB), NOSPLIT, $0-32
	MOVQ a+0(FP), AX
	MOVQ b+8(FP), BX
	MOVQ AX, X0
	MOVQ BX, X1
	PCLMULQDQ $0x00, X1, X0
	MOVQ X0, lo+16(FP)
	PSHUFD $0x4e, X0, X0 // swap the two 64-bit halves
	MOVQ X0, hi+24(FP)
	RET

// func hasPCLMUL() bool
//
// CPUID leaf 1, ECX bit 1 = PCLMULQDQ.
TEXT ·hasPCLMUL(SB), NOSPLIT, $0-1
	MOVL $1, AX
	CPUID
	SHRL $1, CX
	ANDL $1, CX
	MOVB CX, ret+0(FP)
	RET
