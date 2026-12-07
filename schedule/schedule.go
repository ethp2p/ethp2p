// Package schedule scopes Ethereum network workloads to client-driven
// consensus timing spans (slot, phase, deadline, live RFC 9218 urgency, and
// shared EIP-7870 bandwidth budgets) without owning any background goroutines
// or internal timers.
package schedule

import (
	"container/heap"
	"context"
	"maps"
	"math"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// MaxUrgency is the lowest-priority (largest numeric) RFC 9218 stream urgency.
const MaxUrgency uint8 = 7

// Class identifies an Ethereum protocol workload priority class. Lower numeric
// values carry higher urgency and map directly onto RFC 9218 urgency [0..7].
type Class uint8

const (
	ClassBlock       Class = 0 // Block / execution payload arrival (highest urgency)
	ClassProof       Class = 1 // PQ aggregate proofs / consensus critical path
	ClassAttestation Class = 2 // Attestations / sync committee votes
	ClassMempool     Class = 4 // Transaction / witness reconciliation
	ClassDAS         Class = 5 // Data availability custody sampling & pulls
	ClassSync        Class = 6 // Historical / backfill sync
	ClassBackground  Class = 7 // Opportunistic repair / lowest urgency
)

// BudgetStats reports a point-in-time snapshot of a [Budget].
type BudgetStats struct {
	ReservedBytes uint64
	Waits         uint64
	Cancelled     uint64
	// Queued is the number of [Budget.Reserve] calls currently blocked waiting
	// for tokens. It is a gauge read from the live waiter queue; the other
	// fields are monotonic counters.
	Queued int
}

// Budget enforces a shared EIP-7870 rate limit (bits/sec + burst) across
// concurrent workload Spans, strictly waking higher-urgency (lower numeric)
// waiters ahead of lower-urgency waiters.
//
// Zero background goroutines or idle timers exist when no Reserve call is
// waiting; timers exist only for the duration of an active wait.
type Budget struct {
	bitsPerSec int64 // refill rate in bits/sec, always > 0
	burstBits  int64 // maximum accrued tokens in bits

	mu      sync.Mutex
	tokens  int64 // accrued tokens in bits; may be negative after an over-burst request
	frac    int64 // sub-bit accrual carry in 1/1e9 bit units
	last    time.Time
	seq     uint64
	waiters waiterHeap
	head    *waiter // current timer owner; nil when the queue is empty
	stats   BudgetStats
}

type waiter struct {
	bits    int64 // total tokens (bits) this reservation consumes
	need    int64 // tokens required to grant = min(bits, burstBits)
	urgency uint8
	seq     uint64
	ch      chan struct{} // buffered(1): grant notification
	kick    chan struct{} // buffered(1): "you are the timer owner now"
	granted bool
	index   int
}

type waiterHeap []*waiter

func (h waiterHeap) Len() int { return len(h) }

// Less orders strictly by (urgency asc, seq asc): lower urgency is served first
// and same-urgency waiters are served FIFO.
func (h waiterHeap) Less(i, j int) bool {
	if h[i].urgency != h[j].urgency {
		return h[i].urgency < h[j].urgency
	}
	return h[i].seq < h[j].seq
}

func (h waiterHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index, h[j].index = i, j
}

func (h *waiterHeap) Push(x any) {
	w := x.(*waiter)
	w.index = len(*h)
	*h = append(*h, w)
}

func (h *waiterHeap) Pop() any {
	old := *h
	n := len(old)
	w := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	w.index = -1
	return w
}

// NewBudget creates a shared priority-preemptible byte budget capped at
// bitsPerSec with burstBytes initial/maximum burst capacity.
// Panics if bitsPerSec <= 0 or burstBytes <= 0.
func NewBudget(bitsPerSec, burstBytes int64) *Budget {
	if bitsPerSec <= 0 || burstBytes <= 0 {
		panic("schedule: NewBudget requires positive bitsPerSec and burstBytes")
	}
	const maxInt64 = int64(math.MaxInt64)
	if burstBytes > maxInt64/8 {
		panic("schedule: NewBudget burstBytes overflows bit accounting")
	}
	burstBits := burstBytes * 8
	return &Budget{
		bitsPerSec: bitsPerSec,
		burstBits:  burstBits,
		tokens:     burstBits,
		last:       time.Now(),
	}
}

// Reserve acquires n bytes at the given RFC 9218 urgency (clamped to [0..7]),
// blocking until tokens are available or ctx is done. Returns nil immediately
// when n <= 0. Higher-urgency waiters are served strictly before lower-urgency
// waiters (FIFO within the same urgency).
//
// A request larger than the burst capacity is granted once the bucket is full
// and then borrows against future refill (tokens may go negative); it never
// deadlocks on a request that can never fit.
//
// If ctx is already done before a grant is committed (or races with a grant),
// cancellation wins: Reserve returns ctx.Err() without consuming tokens and
// wakes the next eligible waiter.
func (b *Budget) Reserve(ctx context.Context, urgency uint8, n int) error {
	if n <= 0 {
		return nil
	}
	urgency = min(urgency, MaxUrgency)
	bits := int64(n) * 8
	need := min(bits, b.burstBits)

	b.mu.Lock()
	if err := ctx.Err(); err != nil {
		b.stats.Cancelled++
		b.mu.Unlock()
		return err
	}
	b.accrueLocked(time.Now())
	if b.waiters.Len() == 0 && b.tokens >= bits {
		b.tokens -= bits
		b.stats.ReservedBytes += uint64(n)
		b.mu.Unlock()
		return nil
	}

	b.seq++
	w := &waiter{
		bits: bits, need: need, urgency: urgency, seq: b.seq,
		ch: make(chan struct{}, 1), kick: make(chan struct{}, 1), index: -1,
	}
	heap.Push(&b.waiters, w)
	b.pumpLocked()

	var timer *time.Timer
	defer func() { stopTimer(timer) }()
	for {
		if w.granted {
			if err := ctx.Err(); err != nil {
				b.tokens = min(b.tokens+w.bits, b.burstBits)
				b.stats.Cancelled++
				b.pumpLocked()
				b.mu.Unlock()
				return err
			}
			b.stats.ReservedBytes += uint64(n)
			b.stats.Waits++
			b.mu.Unlock()
			return nil
		}
		var timerCh <-chan time.Time
		if b.head == w {
			d := b.waitDelayLocked(w)
			if timer == nil {
				timer = time.NewTimer(d)
			} else {
				// Go 1.23+ timers are unbuffered, so Reset needs no drain dance.
				timer.Reset(d)
			}
			timerCh = timer.C
		}
		b.mu.Unlock()

		select {
		case <-w.ch: // granted by another waiter's pump
		case <-w.kick: // promoted to timer owner
		case <-timerCh:
		case <-ctx.Done():
			b.mu.Lock()
			if w.granted {
				// The grant and the cancellation raced; refund the tokens so
				// they are not silently lost, then serve the next waiter.
				b.tokens = min(b.tokens+w.bits, b.burstBits)
				b.stats.Cancelled++
				b.pumpLocked()
				b.mu.Unlock()
				return ctx.Err()
			}
			heap.Remove(&b.waiters, w.index)
			b.stats.Cancelled++
			b.pumpLocked()
			b.mu.Unlock()
			return ctx.Err()
		}
		b.mu.Lock()
		b.accrueLocked(time.Now())
		b.pumpLocked()
	}
}

// TryReserve non-blockingly acquires n bytes at urgency if tokens are
// immediately available and no strictly higher-urgency waiter is queued.
func (b *Budget) TryReserve(urgency uint8, n int) bool {
	if n <= 0 {
		return true
	}
	urgency = min(urgency, MaxUrgency)
	bits := int64(n) * 8
	b.mu.Lock()
	defer b.mu.Unlock()
	b.accrueLocked(time.Now())
	if b.tokens < bits {
		return false
	}
	if head := b.head; head != nil && head.urgency < urgency {
		return false
	}
	b.tokens -= bits
	b.stats.ReservedBytes += uint64(n)
	return true
}

// Stats returns a point-in-time snapshot of budget usage.
func (b *Budget) Stats() BudgetStats {
	b.mu.Lock()
	defer b.mu.Unlock()
	st := b.stats
	st.Queued = b.waiters.Len()
	return st
}

const nanosPerSecond = int64(time.Second)

// accrueLocked refills tokens for the elapsed wall time since the last refill.
// Accrual is exact integer math (whole seconds plus a sub-second carry) so a
// request that becomes satisfiable at an exact instant is never held back by
// floating-point drift.
func (b *Budget) accrueLocked(now time.Time) {
	var elapsed int64
	if b.last.IsZero() {
		b.last = now
		return
	}
	if d := now.Sub(b.last); d > 0 {
		elapsed = int64(d)
	} else {
		elapsed = 0
	}
	b.last = now
	if elapsed <= 0 {
		return
	}

	sec, part := elapsed/nanosPerSecond, elapsed%nanosPerSecond
	add := int64(0)
	if sec > 0 {
		if sec > (math.MaxInt64-b.burstBits)/b.bitsPerSec {
			add = math.MaxInt64 // saturate: enough to fill any burst
		} else {
			add = sec * b.bitsPerSec
		}
	}
	if add < math.MaxInt64 && b.bitsPerSec <= math.MaxInt64/nanosPerSecond {
		tot := part*b.bitsPerSec + b.frac
		add += tot / nanosPerSecond
		b.frac = tot % nanosPerSecond
	} else if b.bitsPerSec > math.MaxInt64/nanosPerSecond {
		add += part * (b.bitsPerSec / nanosPerSecond)
		b.frac = 0
	}

	switch {
	case add >= b.burstBits || b.tokens > b.burstBits-add:
		b.tokens = b.burstBits
	default:
		b.tokens += add
	}
}

// waitDelayLocked reports how long the head waiter must wait for tokens. The
// result is only a wakeup hint: grants are decided by re-checking the integer
// token balance under mu, so rounding here can never cause a premature send.
func (b *Budget) waitDelayLocked(w *waiter) time.Duration {
	deficit := w.need - b.tokens
	if deficit <= 0 {
		return 0
	}
	ns := math.Ceil(float64(deficit) * float64(nanosPerSecond) / float64(b.bitsPerSec))
	if ns <= 0 {
		return 0
	}
	if ns >= float64(math.MaxInt64) {
		return math.MaxInt64
	}
	return time.Duration(int64(ns))
}

// pumpLocked grants tokens to waiters in strict (urgency, seq) order and hands
// the single accrual timer to the new head waiter.
func (b *Budget) pumpLocked() {
	for b.waiters.Len() > 0 {
		w := b.waiters[0]
		if b.tokens < w.need {
			break
		}
		b.tokens -= w.bits
		w.granted = true
		heap.Pop(&b.waiters)
		w.ch <- struct{}{} // buffered: exactly one grant per waiter
	}
	var head *waiter
	if b.waiters.Len() > 0 {
		head = b.waiters[0]
	}
	if head != b.head {
		b.head = head
		if head != nil {
			select {
			case head.kick <- struct{}{}:
			default:
			}
		}
	}
}

func stopTimer(t *time.Timer) {
	if t != nil {
		t.Stop()
	}
}

// Options configures a newly constructed [Span].
type Options struct {
	Slot       uint64
	Phase      string
	Class      Class
	HasUrgency bool      // if true, use Urgency verbatim (even 0); otherwise default to uint8(Class)
	Urgency    uint8     // RFC 9218 urgency [0..7], clamped to MaxUrgency
	Deadline   time.Time // zero inherits parent ctx deadline
	Budget     *Budget   // optional shared EIP-7870 rate limiter
}

type spanContextKey struct{}

type urgencyObserver struct {
	fn      func(uint8)
	mu      sync.Mutex
	running bool
	dirty   bool
	removed bool
	hasLast bool
	last    uint8
}

func (o *urgencyObserver) notify(s *Span) {
	o.mu.Lock()
	if o.removed {
		o.mu.Unlock()
		return
	}
	if o.running {
		o.dirty = true
		o.mu.Unlock()
		return
	}
	o.running = true
	for {
		o.dirty = false
		if o.removed {
			o.running = false
			o.mu.Unlock()
			return
		}
		u := s.Urgency()
		if o.hasLast && o.last == u {
			o.running = false
			o.mu.Unlock()
			return
		}
		o.last = u
		o.hasLast = true
		o.mu.Unlock()

		o.fn(u)

		o.mu.Lock()
		if !o.dirty {
			o.running = false
			o.mu.Unlock()
			return
		}
	}
}

// Span scopes network work to a client-driven consensus timing window.
// Callers own the outer consensus clock and call Cancel when the window ends.
type Span struct {
	ctx    context.Context
	cancel context.CancelFunc
	slot   uint64
	phase  string
	class  Class
	budget *Budget

	urgency atomic.Uint32

	obsMu  sync.Mutex
	obsSeq uint64
	obs    map[uint64]*urgencyObserver
}

// New creates a Span derived from parent (using context.Background() if nil).
// Callers should always defer span.Cancel() to release context resources.
func New(parent context.Context, opts Options) *Span {
	if parent == nil {
		parent = context.Background()
	}
	var (
		base   context.Context
		cancel context.CancelFunc
	)
	if opts.Deadline.IsZero() {
		base, cancel = context.WithCancel(parent)
	} else {
		base, cancel = context.WithDeadline(parent, opts.Deadline)
	}
	u := uint8(opts.Class)
	if opts.HasUrgency {
		u = opts.Urgency
	}
	s := &Span{
		cancel: cancel, slot: opts.Slot, phase: opts.Phase,
		class: opts.Class, budget: opts.Budget,
	}
	s.urgency.Store(uint32(min(u, MaxUrgency)))
	s.ctx = context.WithValue(base, spanContextKey{}, s)
	return s
}

// Phase derives a child Span scoped to a sub-phase of s. It inherits s.Slot()
// and s.Budget(), clamps deadline to s's deadline if s has an earlier one, and
// cancels automatically when s is cancelled.
func (s *Span) Phase(name string, class Class, deadline time.Time) *Span {
	return New(s.ctx, Options{
		Slot: s.slot, Phase: name, Class: class, Deadline: deadline, Budget: s.budget,
	})
}

// Context returns a context cancelled when s expires or is cancelled, with s
// attached for retrieval via [FromContext].
func (s *Span) Context() context.Context { return s.ctx }

// Cancel immediately cancels s and all derived child Phase spans.
func (s *Span) Cancel() { s.cancel() }

// Slot returns the consensus slot number associated with s.
func (s *Span) Slot() uint64 { return s.slot }

// PhaseName returns the phase label associated with s.
func (s *Span) PhaseName() string { return s.phase }

// Class returns the workload class associated with s.
func (s *Span) Class() Class { return s.class }

// Budget returns the optional shared EIP-7870 Budget attached to s (may be nil).
func (s *Span) Budget() *Budget { return s.budget }

// Urgency returns s's current live RFC 9218 urgency [0..7].
func (s *Span) Urgency() uint8 { return uint8(s.urgency.Load()) }

// SetUrgency updates s's live RFC 9218 urgency (clamped to MaxUrgency) and
// notifies all registered observers when the value changes. Per-observer
// delivery is serialized and always re-reads s's current urgency so concurrent
// updates cannot leave an older priority installed.
func (s *Span) SetUrgency(u uint8) {
	u = min(u, MaxUrgency)
	for {
		old := uint8(s.urgency.Load())
		if old == u {
			return // unchanged value never notifies
		}
		if s.urgency.CompareAndSwap(uint32(old), uint32(u)) {
			// Snapshot under the observer lock, invoke outside it, so callbacks
			// may unregister themselves (or others) without deadlocking.
			for _, obs := range snapshotObservers(s) {
				obs.notify(s)
			}
			return
		}
	}
}

func snapshotObservers(s *Span) []*urgencyObserver {
	s.obsMu.Lock()
	defer s.obsMu.Unlock()
	out := make([]*urgencyObserver, 0, len(s.obs))
	for _, id := range slices.Sorted(maps.Keys(s.obs)) {
		out = append(out, s.obs[id])
	}
	return out
}

func (s *Span) addObserver(fn func(u uint8)) (*urgencyObserver, func()) {
	obs := &urgencyObserver{fn: fn}
	s.obsMu.Lock()
	s.obsSeq++
	id := s.obsSeq
	if s.obs == nil {
		s.obs = make(map[uint64]*urgencyObserver)
	}
	s.obs[id] = obs
	s.obsMu.Unlock()

	var once sync.Once
	unreg := func() {
		once.Do(func() {
			s.obsMu.Lock()
			delete(s.obs, id)
			s.obsMu.Unlock()
			obs.mu.Lock()
			obs.removed = true
			obs.mu.Unlock()
		})
	}
	return obs, unreg
}

// OnUrgencyChange registers fn to be invoked when SetUrgency changes s's
// urgency, and returns an idempotent unregister function. Deliveries to fn are
// serialized and always pass s's latest urgency so concurrent SetUrgency calls
// cannot overwrite a newer urgency with a stale one. Safe to call unregister
// from outside or inside fn.
func (s *Span) OnUrgencyChange(fn func(u uint8)) func() {
	if fn == nil {
		return func() {}
	}
	_, unreg := s.addObserver(fn)
	return unreg
}

// ObserveUrgency registers fn like [Span.OnUrgencyChange] and immediately
// delivers s's current urgency through the same serialized per-observer path,
// avoiding any window where an initial priority read can race with SetUrgency.
func (s *Span) ObserveUrgency(fn func(u uint8)) func() {
	if fn == nil {
		return func() {}
	}
	obs, unreg := s.addObserver(fn)
	obs.notify(s)
	return unreg
}

// Deadline returns s's effective context deadline. It is nil-safe so optional
// spans can be probed without a guard.
func (s *Span) Deadline() (time.Time, bool) {
	if s == nil {
		return time.Time{}, false
	}
	return s.ctx.Deadline()
}

// Reserve acquires n bytes from s's Budget at s's live Urgency, returning nil
// immediately if s == nil or s.Budget() == nil.
func (s *Span) Reserve(n int) error {
	if s == nil || s.budget == nil || n <= 0 {
		return nil
	}
	return s.budget.Reserve(s.ctx, s.Urgency(), n)
}

// FromContext extracts the *Span attached to ctx, or nil if none is present.
func FromContext(ctx context.Context) *Span {
	if ctx == nil {
		return nil
	}
	s, _ := ctx.Value(spanContextKey{}).(*Span)
	return s
}

// UrgencyOf returns the live urgency of ctx's attached Span, or fallback
// (clamped to MaxUrgency) if ctx carries no Span.
func UrgencyOf(ctx context.Context, fallback uint8) uint8 {
	if s := FromContext(ctx); s != nil {
		return s.Urgency()
	}
	return min(fallback, MaxUrgency)
}
