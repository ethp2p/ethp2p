package schedule_test

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethp2p/ethp2p/schedule"
)

func TestSpanContextLifecycleAndPhaseClamping(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		now := time.Now()
		root := schedule.New(context.Background(), schedule.Options{
			Slot:     42,
			Phase:    "slot",
			Class:    schedule.ClassBlock,
			Deadline: now.Add(12 * time.Second),
		})
		defer root.Cancel()

		if got := schedule.FromContext(root.Context()); got != root {
			t.Fatalf("FromContext(root) = %v, want %v", got, root)
		}
		if root.Slot() != 42 || root.PhaseName() != "slot" || root.Class() != schedule.ClassBlock {
			t.Fatalf("unexpected root metadata: slot=%d phase=%q class=%d", root.Slot(), root.PhaseName(), root.Class())
		}
		if root.Urgency() != uint8(schedule.ClassBlock) {
			t.Fatalf("root urgency = %d, want %d", root.Urgency(), schedule.ClassBlock)
		}

		// Child Phase asking for a deadline past root must be clamped to root's deadline.
		das := root.Phase("das-custody", schedule.ClassDAS, now.Add(30*time.Second))
		defer das.Cancel()
		if das.Slot() != 42 || das.PhaseName() != "das-custody" || das.Class() != schedule.ClassDAS {
			t.Fatalf("unexpected phase metadata: slot=%d phase=%q class=%d", das.Slot(), das.PhaseName(), das.Class())
		}
		dl, ok := das.Deadline()
		if !ok || dl.After(now.Add(12*time.Second)) {
			t.Fatalf("phase deadline = %v (ok=%v), want <= %v", dl, ok, now.Add(12*time.Second))
		}
		if got := schedule.FromContext(das.Context()); got != das {
			t.Fatalf("FromContext(das) = %v, want %v", got, das)
		}

		// Child with shorter deadline expires independently at its own deadline.
		blk := root.Phase("block-arrival", schedule.ClassBlock, now.Add(4*time.Second))
		defer blk.Cancel()
		time.Sleep(4 * time.Second)
		synctest.Wait()
		if err := blk.Context().Err(); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("blk ctx err at 4s = %v, want DeadlineExceeded", err)
		}
		if err := das.Context().Err(); err != nil {
			t.Fatalf("das ctx should still be live at 4s, got %v", err)
		}

		// Cancelling root cascades immediately to surviving child Phase spans.
		root.Cancel()
		if err := das.Context().Err(); !errors.Is(err, context.Canceled) {
			t.Fatalf("das ctx after root.Cancel = %v, want Canceled", err)
		}
	})
}

func TestSpanDynamicUrgencyAndObservers(t *testing.T) {
	span := schedule.New(context.Background(), schedule.Options{
		Slot:  100,
		Class: schedule.ClassMempool,
	})
	defer span.Cancel()

	if got := schedule.UrgencyOf(span.Context(), 3); got != uint8(schedule.ClassMempool) {
		t.Fatalf("UrgencyOf = %d, want %d", got, schedule.ClassMempool)
	}
	if got := schedule.UrgencyOf(context.Background(), 99); got != schedule.MaxUrgency {
		t.Fatalf("UrgencyOf fallback clamp = %d, want %d", got, schedule.MaxUrgency)
	}

	var seen []uint8
	unreg := span.OnUrgencyChange(func(u uint8) {
		seen = append(seen, u)
	})

	span.SetUrgency(uint8(schedule.ClassMempool)) // unchanged -> no notification
	span.SetUrgency(1)
	span.SetUrgency(42) // clamped to MaxUrgency (7)
	unreg()
	unreg() // idempotent
	span.SetUrgency(0)

	if len(seen) != 2 || seen[0] != 1 || seen[1] != schedule.MaxUrgency {
		t.Fatalf("observer saw %v, want [1 %d]", seen, schedule.MaxUrgency)
	}
	if got := span.Urgency(); got != 0 {
		t.Fatalf("final urgency = %d, want 0", got)
	}
}

func TestBudgetStrictPriorityPreemption(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// 800,000 bps = 100,000 B/s; burst = 100,000 B.
		budget := schedule.NewBudget(800_000, 100_000)
		slot := schedule.New(context.Background(), schedule.Options{
			Slot:   7,
			Class:  schedule.ClassBlock,
			Budget: budget,
		})
		defer slot.Cancel()

		// Drain initial burst completely.
		if !budget.TryReserve(uint8(schedule.ClassBlock), 100_000) {
			t.Fatal("expected initial burst TryReserve to succeed")
		}
		if budget.TryReserve(uint8(schedule.ClassDAS), 1) {
			t.Fatal("expected TryReserve after burst drain to fail")
		}

		// Queue a low-urgency DAS waiter FIRST, then a high-urgency Block waiter SECOND.
		// Block MUST be woken strictly before DAS once 100,000 B refills (at +1s).
		var order []string
		var mu sync.Mutex
		record := func(tag string) {
			mu.Lock()
			order = append(order, tag)
			mu.Unlock()
		}

		das := slot.Phase("das", schedule.ClassDAS, time.Time{})
		blk := slot.Phase("block", schedule.ClassBlock, time.Time{})

		var wg sync.WaitGroup
		wg.Go(func() {
			if err := das.Reserve(100_000); err != nil {
				t.Errorf("das.Reserve: %v", err)
				return
			}
			record("das")
		})
		synctest.Wait()

		wg.Go(func() {
			if err := blk.Reserve(100_000); err != nil {
				t.Errorf("blk.Reserve: %v", err)
				return
			}
			record("block")
		})
		synctest.Wait()

		// Advance 1s -> 100,000 B available: block must wake, das must still wait.
		time.Sleep(1 * time.Second)
		synctest.Wait()
		mu.Lock()
		if len(order) != 1 || order[0] != "block" {
			t.Fatalf("after 1s order = %v, want [block]", order)
		}
		mu.Unlock()

		// Advance another 1s -> das wakes.
		time.Sleep(1 * time.Second)
		synctest.Wait()
		wg.Wait()
		mu.Lock()
		if len(order) != 2 || order[0] != "block" || order[1] != "das" {
			t.Fatalf("final order = %v, want [block das]", order)
		}
		mu.Unlock()

		st := budget.Stats()
		if st.ReservedBytes != 300_000 || st.Waits != 2 || st.Cancelled != 0 {
			t.Fatalf("unexpected budget stats: %+v", st)
		}
	})
}

func TestBudgetCancellationWakesNextWaiterAndLeaksZeroGoroutines(t *testing.T) {
	before := runtime.NumGoroutine()
	synctest.Test(t, func(t *testing.T) {
		budget := schedule.NewBudget(800_000, 50_000)
		if !budget.TryReserve(0, 50_000) {
			t.Fatal("drain burst failed")
		}

		ctx1, cancel1 := context.WithCancel(context.Background())
		var err1 atomic.Pointer[error]
		var wg sync.WaitGroup
		wg.Go(func() {
			e := budget.Reserve(ctx1, 0, 50_000)
			err1.Store(&e)
		})
		synctest.Wait()

		// Cancel waiter 1 before refill; waiter 2 (lower priority) should still complete at +500ms.
		var err2 atomic.Pointer[error]
		wg.Go(func() {
			e := budget.Reserve(context.Background(), 5, 50_000)
			err2.Store(&e)
		})
		synctest.Wait()

		cancel1()
		synctest.Wait()
		if got := err1.Load(); got == nil || !errors.Is(*got, context.Canceled) {
			t.Fatalf("waiter 1 err = %v, want context.Canceled", got)
		}

		time.Sleep(500 * time.Millisecond)
		synctest.Wait()
		wg.Wait()
		if got := err2.Load(); got == nil || *got != nil {
			t.Fatalf("waiter 2 err = %v, want nil", got)
		}
		if st := budget.Stats(); st.Cancelled != 1 {
			t.Fatalf("expected Cancelled=1, got %+v", st)
		}
	})
	// Ensure zero background goroutines remain after Budget + Spans finish.
	runtime.GC()
	if after := runtime.NumGoroutine(); after > before+2 {
		t.Fatalf("goroutine leak detected: before=%d after=%d", before, after)
	}
}

// Regression test for Astra #30: an already-cancelled Reserve call must return
// ctx.Err() without spending shared budget tokens.
func TestBudgetReserveCancelledContextDoesNotSpendTokens(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		budget := schedule.NewBudget(800_000, 1000)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		// Fast path has full burst (1000 B), yet cancelled ctx must not debit it.
		if err := budget.Reserve(ctx, 0, 1000); !errors.Is(err, context.Canceled) {
			t.Fatalf("Reserve(canceled) = %v, want context.Canceled", err)
		}
		st := budget.Stats()
		if st.ReservedBytes != 0 || st.Cancelled != 1 {
			t.Fatalf("stats after pre-cancelled Reserve = %+v, want ReservedBytes=0 Cancelled=1", st)
		}
		// All 1000 B must remain immediately available for the next healthy caller.
		if !budget.TryReserve(0, 1000) {
			t.Fatal("pre-cancelled Reserve consumed budget tokens")
		}
	})
}

// Regression test for Astra #18: concurrent SetUrgency updates (and concurrent
// ObserveUrgency registration) must serialize per-observer delivery and always
// leave the span's final live urgency installed, without deadlocking on
// self-unregistration.
func TestSpanConcurrentSetUrgencyInstallsFinalPriority(t *testing.T) {
	// 1. Controlled interleaving: block the first callback while a second
	// goroutine updates urgency, then release and verify final installed priority.
	span := schedule.New(context.Background(), schedule.Options{Class: schedule.ClassMempool})
	defer span.Cancel()

	entered := make(chan struct{})
	release := make(chan struct{})
	var (
		installed uint8
		calls     int
	)
	unreg := span.OnUrgencyChange(func(u uint8) {
		calls++
		installed = u
		if calls == 1 {
			close(entered)
			<-release
		}
	})
	defer unreg()

	var wg sync.WaitGroup
	wg.Go(func() { span.SetUrgency(1) })
	<-entered
	wg.Go(func() { span.SetUrgency(6) })
	// Wait until span.Urgency() has definitely transitioned to 6 before releasing callback 1.
	for span.Urgency() != 6 {
		runtime.Gosched()
	}
	close(release)
	wg.Wait()

	if installed != 6 || span.Urgency() != 6 {
		t.Fatalf("installed=%d span.Urgency()=%d, want 6", installed, span.Urgency())
	}

	// 2. High-contention concurrent setters + ObserveUrgency under -race.
	for range 50 {
		s := schedule.New(context.Background(), schedule.Options{Class: schedule.ClassDAS})
		var last atomic.Uint32
		last.Store(99)
		var active atomic.Int32
		stop := s.ObserveUrgency(func(u uint8) {
			if n := active.Add(1); n != 1 {
				t.Errorf("concurrent observer invocation: active=%d", n)
			}
			last.Store(uint32(u))
			active.Add(-1)
		})

		var runners sync.WaitGroup
		for g := range 8 {
			runners.Go(func() {
				for k := range 16 {
					s.SetUrgency(uint8((g + k) % 8))
				}
			})
		}
		runners.Wait()
		stop()
		s.Cancel()

		if got, want := uint8(last.Load()), s.Urgency(); got != want {
			t.Fatalf("final installed urgency = %d, want %d", got, want)
		}
	}

	// 3. Self-unregister inside callback must not deadlock.
	sSelf := schedule.New(context.Background(), schedule.Options{Class: schedule.ClassBackground})
	defer sSelf.Cancel()
	var selfUnreg func()
	var selfCalls int
	selfUnreg = sSelf.OnUrgencyChange(func(uint8) {
		selfCalls++
		selfUnreg()
	})
	sSelf.SetUrgency(0)
	sSelf.SetUrgency(3)
	if selfCalls != 1 {
		t.Fatalf("self-unregister callback invoked %d times, want 1", selfCalls)
	}
}
