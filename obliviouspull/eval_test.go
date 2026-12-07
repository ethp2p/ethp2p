package obliviouspull

import (
	"context"
	"errors"
	"testing"
	"time"
)

// TestEvalXORBoundedRespectsContextAndDeadline verifies Astra #09: server-side
// evaluation aborts on context cancellation or expired request deadlines while
// preserving exact parity with EvalXOR when within budget.
func TestEvalXORBoundedRespectsContextAndDeadline(t *testing.T) {
	cols := make([][]byte, 64)
	for i := range cols {
		col := make([]byte, 1024)
		for j := range col {
			col[j] = byte((i*19 + j*7 + 3) & 0xff)
		}
		cols[i] = col
	}
	mat, _, err := BuildMatrix(cols)
	if err != nil {
		t.Fatalf("BuildMatrix: %v", err)
	}
	mask := make([]byte, (len(cols)+7)/8)
	for i := range mask {
		mask[i] = 0xff
	}

	// 1. Within deadline matches pure EvalXOR byte-for-byte.
	want, err := mat.EvalXOR(mask)
	if err != nil {
		t.Fatalf("EvalXOR: %v", err)
	}
	got, err := mat.evalXORBounded(t.Context(), time.Now().Add(5*time.Second), mask)
	if err != nil {
		t.Fatalf("evalXORBounded: %v", err)
	}
	if string(got) != string(want) {
		t.Fatal("evalXORBounded output differed from EvalXOR")
	}

	// 2. Cancelled context aborts immediately.
	canceledCtx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := mat.evalXORBounded(canceledCtx, time.Now().Add(5*time.Second), mask); !errors.Is(err, context.Canceled) {
		t.Fatalf("evalXORBounded(canceled) = %v, want context.Canceled", err)
	}

	// 3. Expired deadline aborts with context.DeadlineExceeded.
	if _, err := mat.evalXORBounded(t.Context(), time.Now().Add(-time.Millisecond), mask); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("evalXORBounded(expired) = %v, want context.DeadlineExceeded", err)
	}
}
