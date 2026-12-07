package reconcile_test

import (
	"encoding/binary"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p/reconcile"
)

// TestDecodeAcrossCapacities covers every published capacity with a full
// symmetric difference (d == t), the worst case a sketch can decode.
func TestDecodeAcrossCapacities(t *testing.T) {
	salt := [32]byte{'c', 'a', 'p'}
	for capacity := 1; capacity <= 64; capacity++ {
		for _, diff := range []int{0, 1, capacity / 2, capacity} {
			a, err := reconcile.NewSketch(capacity)
			if err != nil {
				t.Fatalf("NewSketch(%d): %v", capacity, err)
			}
			b, _ := reconcile.NewSketch(capacity)

			// Shared items must cancel exactly.
			for i := range 50 {
				e := elemFromInt(salt, i)
				a.Add(e)
				b.Add(e)
			}
			var want []reconcile.Element
			for i := range diff {
				e := elemFromInt(salt, 10_000+i)
				if i%2 == 0 {
					a.Add(e)
				} else {
					b.Add(e)
				}
				want = append(want, e)
			}
			slices.Sort(want)
			if err := a.Merge(b); err != nil {
				t.Fatalf("Merge: %v", err)
			}
			got, err := a.Decode()
			if err != nil {
				t.Fatalf("capacity=%d diff=%d Decode: %v", capacity, diff, err)
			}
			if !slices.Equal(got, want) {
				t.Fatalf("capacity=%d diff=%d Decode = %v, want %v", capacity, diff, got, want)
			}
			if !slices.IsSorted(got) {
				t.Fatalf("capacity=%d Decode is not sorted: %v", capacity, got)
			}
		}
	}
}

// TestDecodeLatencyAtCapacity64 enforces the decode CPU budget: a 64-capacity
// sketch holding 64 differencing elements must decode well inside 5 ms.
//
// The race detector instruments every table load and slice access and inflates
// arithmetic-only code by roughly a factor of ten, so under -race the bound is
// the instrumented equivalent of the same budget rather than the shipped one.
func TestDecodeLatencyAtCapacity64(t *testing.T) {
	const capacity = 64
	salt := [32]byte{'l', 'a', 't'}
	a, _ := reconcile.NewSketch(capacity)
	b, _ := reconcile.NewSketch(capacity)
	for i := range 100 {
		e := elemFromInt(salt, i)
		a.Add(e)
		b.Add(e)
	}
	for i := range capacity {
		e := elemFromInt(salt, 50_000+i)
		if i%2 == 0 {
			a.Add(e)
		} else {
			b.Add(e)
		}
	}
	if err := a.Merge(b); err != nil {
		t.Fatalf("Merge: %v", err)
	}

	budget := 5 * time.Millisecond
	if raceEnabled {
		budget = 50 * time.Millisecond
	}
	best := time.Duration(1<<63 - 1)
	for range 5 {
		start := time.Now()
		diff, err := a.Decode()
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("Decode: %v", err)
		}
		if len(diff) != capacity {
			t.Fatalf("Decode recovered %d elements, want %d", len(diff), capacity)
		}
		best = min(best, elapsed)
	}
	if best > budget {
		t.Fatalf("Decode at capacity %d took %v, budget %v", capacity, best, budget)
	}
	t.Logf("decode(t=64, d=64) = %v", best)
}

// TestDecodeNeverProducesInconsistentElements fuzzes the wire decoder with
// pseudo-random syndrome vectors: a decode may succeed only if the recovered
// elements reproduce the input syndromes exactly, so a false decode cannot
// silently hand bogus elements to the caller.
func TestDecodeNeverProducesInconsistentElements(t *testing.T) {
	state := uint64(0x2545f4914f6cdd1d)
	next := func() uint64 {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		return state
	}
	var decoded, rejected int
	for trial := range 300 {
		capacity := 1 + trial%8
		raw := make([]byte, 8*capacity)
		for i := range raw {
			raw[i] = byte(next())
		}
		sketch, err := reconcile.UnmarshalSketch(raw)
		if err != nil {
			t.Fatalf("UnmarshalSketch: %v", err)
		}
		diff, err := sketch.Decode()
		if err != nil {
			if !errors.Is(err, reconcile.ErrCapacityExceeded) {
				t.Fatalf("Decode error = %v, want ErrCapacityExceeded", err)
			}
			if diff != nil {
				t.Fatalf("Decode returned elements alongside error %v", err)
			}
			rejected++
			continue
		}
		decoded++
		if len(diff) > capacity || !slices.IsSorted(diff) {
			t.Fatalf("Decode = %v (capacity %d)", diff, capacity)
		}
		check, _ := reconcile.NewSketch(capacity)
		for _, e := range diff {
			if e == 0 {
				t.Fatal("Decode returned the zero element")
			}
			check.Add(e)
		}
		if !slices.Equal(check.MarshalBinary(), raw) {
			t.Fatalf("decoded elements do not reproduce the syndromes")
		}
	}
	// Random syndromes are almost never a valid sketch; the falsifier above is
	// what keeps the rare success honest.
	if rejected == 0 {
		t.Fatalf("no garbage syndrome vector was rejected (%d decoded)", decoded)
	}
}

// TestDecodeAliasingAndTamperingStayConsistent pins the failure modes.
//
// A sketch only carries the first 2t power sums, so a set larger than the
// capacity can alias onto a smaller, algebraically consistent set: either
// outcome (ErrCapacityExceeded, or a decoded alias) is legal, and what is never
// legal is elements that do not reproduce the sketch they came from.
func TestDecodeAliasingAndTamperingStayConsistent(t *testing.T) {
	salt := [32]byte{'t', 'a', 'm'}
	over, _ := reconcile.NewSketch(4)
	for i := range 9 {
		over.Add(elemFromInt(salt, i))
	}
	assertConsistentDecode(t, over, over.MarshalBinary())

	good, _ := reconcile.NewSketch(8)
	for i := range 8 {
		good.Add(elemFromInt(salt, 100+i))
	}
	raw := good.MarshalBinary()
	for bit := range 2 * len(raw) {
		tampered := slices.Clone(raw)
		tampered[(bit*13)%len(tampered)] ^= 1 << (bit % 8)
		sketch, err := reconcile.UnmarshalSketch(tampered)
		if err != nil {
			continue
		}
		assertConsistentDecode(t, sketch, tampered)
	}
}

// assertConsistentDecode requires that Decode either fails with
// ErrCapacityExceeded (returning no elements) or returns the unique sorted
// element set whose sketch is exactly raw.
func assertConsistentDecode(t *testing.T, sketch *reconcile.Sketch, raw []byte) {
	t.Helper()
	diff, err := sketch.Decode()
	if err != nil {
		if !errors.Is(err, reconcile.ErrCapacityExceeded) {
			t.Fatalf("Decode error = %v, want ErrCapacityExceeded", err)
		}
		if diff != nil {
			t.Fatalf("Decode returned %v alongside error %v", diff, err)
		}
		return
	}
	if len(diff) > sketch.Capacity() || !slices.IsSorted(diff) {
		t.Fatalf("Decode = %v (capacity %d)", diff, sketch.Capacity())
	}
	check, _ := reconcile.NewSketch(sketch.Capacity())
	for _, e := range diff {
		if e == 0 {
			t.Fatal("Decode returned the zero element")
		}
		check.Add(e)
	}
	if !slices.Equal(check.MarshalBinary(), raw) {
		t.Fatal("decoded elements do not reproduce the sketch syndromes")
	}
}

func TestSketchWireBounds(t *testing.T) {
	if _, err := reconcile.NewSketch(0); !errors.Is(err, reconcile.ErrInvalidCapacity) {
		t.Fatalf("NewSketch(0) err = %v", err)
	}
	if _, err := reconcile.NewSketch(-1); !errors.Is(err, reconcile.ErrInvalidCapacity) {
		t.Fatalf("NewSketch(-1) err = %v", err)
	}
	if _, err := reconcile.NewSketch(reconcile.MaxCapacity + 1); !errors.Is(err, reconcile.ErrInvalidCapacity) {
		t.Fatalf("NewSketch(MaxCapacity+1) err = %v", err)
	}
	max, err := reconcile.NewSketch(reconcile.MaxCapacity)
	if err != nil {
		t.Fatalf("NewSketch(MaxCapacity): %v", err)
	}
	if got := len(max.MarshalBinary()); got != 8*reconcile.MaxCapacity {
		t.Fatalf("MaxCapacity sketch is %d bytes", got)
	}

	for _, raw := range [][]byte{nil, {}, make([]byte, 7), make([]byte, 9)} {
		if _, err := reconcile.UnmarshalSketch(raw); !errors.Is(err, reconcile.ErrMalformedSketch) {
			t.Fatalf("UnmarshalSketch(len %d) err = %v, want ErrMalformedSketch", len(raw), err)
		}
	}
	if _, err := reconcile.UnmarshalSketch(make([]byte, 8*(reconcile.MaxCapacity+1))); !errors.Is(err, reconcile.ErrSketchTooLarge) {
		t.Fatalf("oversized UnmarshalSketch err = %v, want ErrSketchTooLarge", err)
	}

	// Capacity mismatch is rejected without touching either sketch.
	a, _ := reconcile.NewSketch(4)
	b, _ := reconcile.NewSketch(8)
	a.Add(3)
	before := slices.Clone(a.MarshalBinary())
	if err := a.Merge(b); !errors.Is(err, reconcile.ErrCapacityMismatch) {
		t.Fatalf("Merge mismatch err = %v", err)
	}
	if !slices.Equal(before, a.MarshalBinary()) {
		t.Fatal("failed Merge mutated the destination sketch")
	}
}

func TestSketchAddAndHashElement(t *testing.T) {
	salt := [32]byte{1, 2, 3}
	item := []byte("tx-hash")
	first := reconcile.HashElement(salt, item)
	if first == 0 {
		t.Fatal("HashElement returned the zero element")
	}
	if again := reconcile.HashElement(salt, item); again != first {
		t.Fatal("HashElement is not deterministic")
	}
	otherSalt := [32]byte{1, 2, 4}
	if reconcile.HashElement(otherSalt, item) == first {
		t.Fatal("HashElement ignores the epoch salt")
	}
	if reconcile.HashElement(salt, []byte("tx-hash2")) == first {
		t.Fatal("HashElement ignores the item")
	}

	s, _ := reconcile.NewSketch(4)
	empty := s.MarshalBinary()
	s.Add(0) // must be ignored
	if !slices.Equal(empty, s.MarshalBinary()) {
		t.Fatal("Add(0) changed the sketch")
	}
	s.Add(first)
	if slices.Equal(empty, s.MarshalBinary()) {
		t.Fatal("Add(element) did not change the sketch")
	}
	s.Add(first) // XOR addition removes it again
	if !slices.Equal(empty, s.MarshalBinary()) {
		t.Fatal("adding the same element twice did not cancel")
	}

	// MarshalBinary is little-endian and round-trips.
	s.Add(0x0102030405060708)
	raw := s.MarshalBinary()
	if got := binary.LittleEndian.Uint64(raw[:8]); got != 0x0102030405060708 {
		t.Fatalf("syndrome s_1 = %x, want little-endian element", got)
	}
	back, err := reconcile.UnmarshalSketch(raw)
	if err != nil {
		t.Fatalf("UnmarshalSketch: %v", err)
	}
	if !slices.Equal(back.MarshalBinary(), raw) {
		t.Fatal("sketch wire round-trip mismatch")
	}
	diff, err := back.Decode()
	if err != nil || len(diff) != 1 || diff[0] != 0x0102030405060708 {
		t.Fatalf("Decode = (%v, %v)", diff, err)
	}
}
