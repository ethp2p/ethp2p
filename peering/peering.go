// Package peering provides pure, deterministic client-owned peer-table and
// peer-selection primitives (PeerBook, duty-aware ComputePlan, and ASN/IP
// diversity selection via SelectDiverse).
//
// It spawns zero goroutines, performs zero network I/O, and owns zero timers:
// all time inputs are passed explicitly so consensus clients keep sole control
// of peering loops, scoring weights, and connection eviction.
package peering

import (
	"cmp"
	"maps"
	"math/bits"
	"net/netip"
	"slices"
	"sync"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/enr"
	"github.com/ethp2p/ethp2p/identity"
)

// MaxSubnets is the number of addressable subnet bits in [SubnetSet] (covers
// both 64 attestation subnets and 128 PeerDAS column subnets with zero allocs).
const MaxSubnets = 128

// SubnetSet is a fixed 128-bit bitset of advertised subnets or custody columns.
type SubnetSet [16]byte

// Set marks subnet index i (0 <= i < MaxSubnets). Out-of-range indices are ignored.
func (s *SubnetSet) Set(i int) {
	if i < 0 || i >= MaxSubnets {
		return
	}
	s[i>>3] |= 1 << (uint(i) & 7)
}

// Clear clears subnet index i. Out-of-range indices are ignored.
func (s *SubnetSet) Clear(i int) {
	if i < 0 || i >= MaxSubnets {
		return
	}
	s[i>>3] &^= 1 << (uint(i) & 7)
}

// Has reports whether subnet index i is set.
func (s SubnetSet) Has(i int) bool {
	if i < 0 || i >= MaxSubnets {
		return false
	}
	return s[i>>3]&(1<<(uint(i)&7)) != 0
}

// Count returns the number of set bits in s.
func (s SubnetSet) Count() int {
	n := 0
	for _, b := range s {
		n += bits.OnesCount8(b)
	}
	return n
}

// PeerMeta holds discovery, network-diversity, and duty-coverage metadata for a peer.
type PeerMeta struct {
	ID            identity.PeerID
	Record        *enr.Record
	IPPrefix      netip.Prefix // /24 (IPv4) or /48 (IPv6) for diversity/eclipse checks
	ASN           uint32       // optional; 0 falls back to IPPrefix
	Subnets       SubnetSet    // 128-bit subnet / PeerDAS column bitset
	CustodyGroups uint64       // PeerDAS / leanDA custody group count
	Capabilities  uint32       // ethp2p capability flags
	LegacyOnly    bool         // negative-cache flag for plain libp2p peers
}

// Telemetry holds transport and client-computed scoring signals for a peer.
type Telemetry struct {
	RTT      time.Duration
	LossRate float64
	Score    float64 // client-owned composite score
	Faults   uint32
}

// Entry is an immutable snapshot of one peer in a [Book].
type Entry struct {
	Meta         PeerMeta
	Telemetry    Telemetry
	Connected    bool
	Conn         ethp2p.ConnID
	Outbound     bool
	LastSeen     time.Time
	BackoffUntil time.Time
}

// Book is a bounded, concurrency-safe in-memory wide-network peer table (~10k
// entries) with generation-fenced connection state and deterministic eviction.
//
// A Book is safe for concurrent use and never spawns goroutines. Connection
// state is fenced by [ethp2p.ConnID]: once a peer reconnects on a newer
// connection, a late disconnect for an older one is rejected.
type Book struct {
	mu      sync.RWMutex
	max     int
	entries map[identity.PeerID]Entry
}

// NewBook creates a bounded peer table holding at most maxEntries peers.
// Panics if maxEntries <= 0.
func NewBook(maxEntries int) *Book {
	if maxEntries <= 0 {
		panic("peering: NewBook requires maxEntries > 0")
	}
	return &Book{max: maxEntries, entries: make(map[identity.PeerID]Entry, min(maxEntries, 1024))}
}

// Upsert inserts or updates peer metadata, evicting the stalest disconnected
// entry when at capacity (never evicting a connected peer if disconnected entries exist).
//
// An existing peer keeps its connection state, telemetry, and dial backoff; only
// Meta and LastSeen change. When every entry is connected the new peer is
// dropped so a full table of live connections is never torn down, and Len stays
// at maxEntries.
func (b *Book) Upsert(now time.Time, meta PeerMeta) {
	b.mu.Lock()
	defer b.mu.Unlock()
	e, ok := b.entries[meta.ID]
	if !ok {
		b.insertLocked(Entry{Meta: meta, LastSeen: now})
		return
	}
	e.Meta = meta
	e.LastSeen = now
	b.entries[meta.ID] = e
}

// insertLocked adds e under the write lock, evicting the disconnected peer with
// the oldest LastSeen (ties broken by the smallest ID) when full. It reports
// whether e was inserted.
func (b *Book) insertLocked(e Entry) bool {
	if len(b.entries) >= b.max {
		var (
			victim   identity.PeerID
			victimAt time.Time
			found    bool
		)
		for id, cur := range b.entries {
			if cur.Connected {
				continue
			}
			if !found || cur.LastSeen.Before(victimAt) || (cur.LastSeen.Equal(victimAt) && id < victim) {
				victim, victimAt, found = id, cur.LastSeen, true
			}
		}
		if !found {
			return false
		}
		delete(b.entries, victim)
	}
	b.entries[e.Meta.ID] = e
	return true
}

// RecordTelemetry updates RTT (EWMA), LossRate, Score, and Faults for id if present.
//
// A positive sample RTT is folded into the stored estimate as
// 0.75*old + 0.25*new, initializing from the sample when no estimate exists.
// A zero sample RTT leaves the estimate untouched (RTT is an EWMA, other fields
// are last-value gauges).
func (b *Book) RecordTelemetry(now time.Time, id identity.PeerID, sample Telemetry) {
	b.mu.Lock()
	defer b.mu.Unlock()
	e, ok := b.entries[id]
	if !ok {
		return
	}
	if sample.RTT > 0 {
		if e.Telemetry.RTT == 0 {
			e.Telemetry.RTT = sample.RTT
		} else {
			e.Telemetry.RTT = time.Duration(float64(e.Telemetry.RTT)*0.75 + float64(sample.RTT)*0.25)
		}
	}
	e.Telemetry.LossRate = sample.LossRate
	e.Telemetry.Score = sample.Score
	e.Telemetry.Faults = sample.Faults
	e.LastSeen = now
	b.entries[id] = e
}

// RecordDialFailure sets BackoffUntil = now.Add(backoff) for id if present.
func (b *Book) RecordDialFailure(now time.Time, id identity.PeerID, backoff time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	e, ok := b.entries[id]
	if !ok {
		return
	}
	e.BackoffUntil = now.Add(backoff)
	e.LastSeen = now
	b.entries[id] = e
}

// MarkConnected records an admitted connection for id (creating an entry if absent).
func (b *Book) MarkConnected(now time.Time, id identity.PeerID, conn ethp2p.ConnID, outbound bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	e, ok := b.entries[id]
	if !ok {
		if !b.insertLocked(Entry{Meta: PeerMeta{ID: id}, LastSeen: now}) {
			return
		}
		e = b.entries[id]
	}
	e.Connected = true
	e.Conn = conn
	e.Outbound = outbound
	e.LastSeen = now
	b.entries[id] = e
}

// MarkDisconnected marks id disconnected ONLY if its current Conn matches conn.
// Returns true if the connection state changed; returns false for stale ConnIDs.
func (b *Book) MarkDisconnected(now time.Time, id identity.PeerID, conn ethp2p.ConnID) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	e, ok := b.entries[id]
	if !ok || !e.Connected || e.Conn != conn {
		return false
	}
	e.Connected = false
	e.LastSeen = now
	b.entries[id] = e
	return true
}

// Get returns a snapshot of id.
func (b *Book) Get(id identity.PeerID) (Entry, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	e, ok := b.entries[id]
	return e, ok
}

// Connected returns snapshots of all currently connected peers sorted deterministically by ID.
func (b *Book) Connected() []Entry {
	b.mu.RLock()
	out := make([]Entry, 0, len(b.entries))
	for _, e := range b.entries {
		if e.Connected {
			out = append(out, e)
		}
	}
	b.mu.RUnlock()
	sortByID(out)
	return out
}

// Len returns the total number of entries in b.
func (b *Book) Len() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return len(b.entries)
}

// snapshot returns every entry sorted by ID so planning is order-independent
// of Go map iteration.
func (b *Book) snapshot() []Entry {
	b.mu.RLock()
	out := make([]Entry, 0, len(b.entries))
	for _, e := range b.entries {
		out = append(out, e)
	}
	b.mu.RUnlock()
	sortByID(out)
	return out
}

func sortByID(entries []Entry) {
	slices.SortFunc(entries, func(a, b Entry) int { return cmp.Compare(a.Meta.ID, b.Meta.ID) })
}

// Requirements expresses the client's desired peering state for one planning tick.
type Requirements struct {
	TargetPeers     int
	MaxInbound      int
	MaxPerIPPrefix  int
	MaxPerASN       int
	MinPerSubnet    map[int]int              // subnet bit [0..127] -> minimum connected peers
	MinCustodyPeers int                      // minimum connected peers with CustodyGroups > 0
	Protect         map[identity.PeerID]bool // pinned/trusted peers never pruned
	MinScore        float64                  // peers with Score < MinScore are prioritized for eviction
}

// DisconnectAction identifies one generation-fenced connection to close.
type DisconnectAction struct {
	ID   identity.PeerID
	Conn ethp2p.ConnID
}

// Plan is the deterministic output of [ComputePlan] for the client loop to execute.
type Plan struct {
	Dial       []Entry
	Disconnect []DisconnectAction
}

// canonicalPrefix normalizes a valid, non-unspecified IP prefix to a masked
// /24 (IPv4, including IPv4-mapped IPv6) or /48 (IPv6), stripping host bits.
// Broader valid prefixes keep their masked length; zero-bit or unspecified
// prefixes are rejected as lacking usable diversity evidence.
func canonicalPrefix(p netip.Prefix) (netip.Prefix, bool) {
	if !p.IsValid() {
		return netip.Prefix{}, false
	}
	addr := p.Addr()
	bits := p.Bits()
	if addr.Is4In6() {
		if bits < 96 {
			return netip.Prefix{}, false
		}
		addr = addr.Unmap()
		bits -= 96
	}
	if bits <= 0 || addr.IsUnspecified() {
		return netip.Prefix{}, false
	}
	maxBits := 24
	if addr.Is6() {
		maxBits = 48
	}
	if bits > maxBits {
		bits = maxBits
	}
	masked, err := addr.Prefix(bits)
	if err != nil {
		return netip.Prefix{}, false
	}
	return masked, true
}

// diversityKey is the eclipse-resistance grouping key for a peer: its ASN when
// known, its canonical IPPrefix for unknown-ASN peers, and its peer ID as a
// last resort for planner accounting.
type diversityKey struct {
	asn    uint32
	prefix netip.Prefix
	id     identity.PeerID
}

func keyOf(e Entry) diversityKey {
	if e.Meta.ASN != 0 {
		return diversityKey{asn: e.Meta.ASN}
	}
	if pfx, ok := canonicalPrefix(e.Meta.IPPrefix); ok {
		return diversityKey{prefix: pfx}
	}
	return diversityKey{id: e.Meta.ID}
}

func compareKey(a, b diversityKey) int {
	if c := cmp.Compare(a.asn, b.asn); c != 0 {
		return c
	}
	if c := a.prefix.Compare(b.prefix); c != 0 {
		return c
	}
	return cmp.Compare(a.id, b.id)
}

// compareRTT orders known RTTs ascending and treats an unmeasured (zero) RTT as
// the least-preferred sample rather than the fastest possible one.
func compareRTT(a, b time.Duration) int {
	switch {
	case a == b:
		return 0
	case a == 0:
		return 1
	case b == 0:
		return -1
	default:
		return cmp.Compare(a, b)
	}
}

// plannerState tracks the projected post-disconnect connected set as dense
// counted aggregates, so planning stays O(n log n) with no per-step re-scans
// and no map lookups on the dial hot path.
type plannerState struct {
	req       Requirements
	connected int
	inbound   int
	custody   int
	floors    []int // requested MinPerSubnet bits, ascending
	floorMin  []int // parallel minimum connected count
	counts    []int // parallel live connected count
	asn       map[diversityKey]int
	prefix    map[netip.Prefix]int
	drop      map[identity.PeerID]ethp2p.ConnID
}

func newPlannerState(all []Entry, req Requirements) *plannerState {
	st := &plannerState{
		req:    req,
		asn:    make(map[diversityKey]int, len(all)),
		prefix: make(map[netip.Prefix]int, len(all)),
		drop:   make(map[identity.PeerID]ethp2p.ConnID),
	}
	if len(req.MinPerSubnet) > 0 {
		st.floors = make([]int, 0, len(req.MinPerSubnet))
		for _, subnet := range slices.Sorted(maps.Keys(req.MinPerSubnet)) {
			// Out-of-range bits can never be advertised or met; drop them rather
			// than dial forever for an impossible floor.
			if req.MinPerSubnet[subnet] <= 0 || subnet < 0 || subnet >= MaxSubnets {
				continue
			}
			st.floors = append(st.floors, subnet)
		}
		st.floorMin = make([]int, len(st.floors))
		st.counts = make([]int, len(st.floors))
		for i, subnet := range st.floors {
			st.floorMin[i] = req.MinPerSubnet[subnet]
		}
	}
	for _, e := range all {
		if e.Connected {
			st.admit(e)
		}
	}
	return st
}

// admit counts e into the projected connected set.
func (st *plannerState) admit(e Entry) {
	st.connected++
	if !e.Outbound {
		st.inbound++
	}
	if e.Meta.CustodyGroups > 0 {
		st.custody++
	}
	for i, subnet := range st.floors {
		if e.Meta.Subnets.Has(subnet) {
			st.counts[i]++
		}
	}
	st.asn[keyOf(e)]++
	if pfx, ok := canonicalPrefix(e.Meta.IPPrefix); ok {
		st.prefix[pfx]++
	}
}

// retire removes e from the projected connected set.
func (st *plannerState) retire(e Entry) {
	st.connected--
	if !e.Outbound {
		st.inbound--
	}
	if e.Meta.CustodyGroups > 0 {
		st.custody--
	}
	for i, subnet := range st.floors {
		if e.Meta.Subnets.Has(subnet) {
			st.counts[i]--
		}
	}
	st.asn[keyOf(e)]--
	if pfx, ok := canonicalPrefix(e.Meta.IPPrefix); ok {
		st.prefix[pfx]--
	}
}

// floorCritical reports whether retiring e now would drop a MinPerSubnet or
// MinCustodyPeers floor below its minimum.
func (st *plannerState) floorCritical(e Entry) bool {
	for i, subnet := range st.floors {
		if st.counts[i] <= st.floorMin[i] && e.Meta.Subnets.Has(subnet) {
			return true
		}
	}
	return st.req.MinCustodyPeers > 0 && e.Meta.CustodyGroups > 0 && st.custody <= st.req.MinCustodyPeers
}

// candidates returns the connected, unprotected, not-yet-dropped peers matching
// keep, in ID order.
func (st *plannerState) candidates(all []Entry, keep func(Entry) bool) []Entry {
	var out []Entry
	for _, e := range all {
		if !e.Connected || st.req.Protect[e.Meta.ID] {
			continue
		}
		if _, dropped := st.drop[e.Meta.ID]; dropped {
			continue
		}
		if keep != nil && !keep(e) {
			continue
		}
		out = append(out, e)
	}
	return out
}

// evict chooses up to count victims from cands and records generation-fenced
// disconnect actions.
//
// Eviction order is: peers below MinScore first, then (for healthy peers) peers
// that do not break a MinPerSubnet / MinCustodyPeers floor, then lowest Score,
// then lowest ID. Floor-critical peers are only evicted when no healthy
// alternative remains or when they are themselves below MinScore, in which case
// the dial pass is expected to backfill the floor from discovery.
func sortEvictOrder(cands []Entry, minScore float64) {
	slices.SortFunc(cands, func(a, b Entry) int {
		aBad, bBad := a.Telemetry.Score < minScore, b.Telemetry.Score < minScore
		switch {
		case aBad != bBad:
			if aBad {
				return -1
			}
			return 1
		case a.Telemetry.Score != b.Telemetry.Score:
			return cmp.Compare(a.Telemetry.Score, b.Telemetry.Score)
		default:
			return cmp.Compare(a.Meta.ID, b.Meta.ID)
		}
	})
}

func (st *plannerState) evict(cands []Entry, count int, plan *Plan) {
	if count <= 0 || len(cands) == 0 {
		return
	}
	sortEvictOrder(cands, st.req.MinScore)
	deferred := make([]Entry, 0, len(cands))
	for _, e := range cands {
		if count == 0 {
			break
		}
		if e.Telemetry.Score >= st.req.MinScore && st.floorCritical(e) {
			deferred = append(deferred, e)
			continue
		}
		st.recordDrop(e, plan)
		count--
	}
	for _, e := range deferred {
		if count == 0 {
			break
		}
		st.recordDrop(e, plan)
		count--
	}
}

func (st *plannerState) recordDrop(e Entry, plan *Plan) {
	st.drop[e.Meta.ID] = e.Conn
	st.retire(e)
	plan.Disconnect = append(plan.Disconnect, DisconnectAction{ID: e.Meta.ID, Conn: e.Conn})
}

// evictInbound trims inbound connections down to MaxInbound.
func (st *plannerState) evictInbound(all []Entry, plan *Plan) {
	if st.req.MaxInbound <= 0 || st.inbound <= st.req.MaxInbound {
		return
	}
	excess := st.inbound - st.req.MaxInbound
	st.evict(st.candidates(all, func(e Entry) bool { return !e.Outbound }), excess, plan)
}

// evictASN trims each ASN/prefix group down to MaxPerASN. Unknown-ASN peers are
// grouped by IPPrefix so an ASN-less eclipse is still bounded.
func (st *plannerState) evictASN(all []Entry, plan *Plan) {
	if st.req.MaxPerASN <= 0 {
		return
	}
	for _, key := range slices.SortedFunc(maps.Keys(st.asn), compareKey) {
		excess := st.asn[key] - st.req.MaxPerASN
		if excess <= 0 {
			continue
		}
		cands := st.candidates(all, func(e Entry) bool { return keyOf(e) == key })
		st.evict(cands, excess, plan)
	}
}

// evictPrefix trims each valid canonical IPPrefix group down to MaxPerIPPrefix.
func (st *plannerState) evictPrefix(all []Entry, plan *Plan) {
	if st.req.MaxPerIPPrefix <= 0 {
		return
	}
	for _, pfx := range slices.SortedFunc(maps.Keys(st.prefix), netip.Prefix.Compare) {
		excess := st.prefix[pfx] - st.req.MaxPerIPPrefix
		if excess <= 0 {
			continue
		}
		cands := st.candidates(all, func(e Entry) bool {
			p, ok := canonicalPrefix(e.Meta.IPPrefix)
			return ok && p == pfx
		})
		st.evict(cands, excess, plan)
	}
}

// evictTarget trims the projected connected set down to TargetPeers.
func (st *plannerState) evictTarget(all []Entry, plan *Plan) {
	if st.req.TargetPeers <= 0 || st.connected <= st.req.TargetPeers {
		return
	}
	excess := st.connected - st.req.TargetPeers
	st.evict(st.candidates(all, nil), excess, plan)
}

// dialPool is a pre-filtered, pre-ranked dial candidate set. Coverage bits are
// stored in one flat arena so the per-plan allocation count stays constant.
type dialPool struct {
	entries []Entry
	covers  []int32 // flat: candidate i advertises covers[covOff[i]:covOff[i+1]]
	covOff  []int32
	rank    []int32 // candidate indices ordered by score desc, RTT asc, ID asc
	taken   []bool
}

// coverage counts how many unmet MinPerSubnet / MinCustodyPeers deficits the
// candidate at index i closes.
func (st *plannerState) coverage(pool *dialPool, i int) int {
	covered := 0
	for _, j := range pool.covers[pool.covOff[i]:pool.covOff[i+1]] {
		if st.counts[j] < st.floorMin[j] {
			covered++
		}
	}
	if st.req.MinCustodyPeers > 0 && st.custody < st.req.MinCustodyPeers && pool.entries[i].Meta.CustodyGroups > 0 {
		covered++
	}
	return covered
}

// hasDeficit reports whether any floor is still unmet.
func (st *plannerState) hasDeficit() bool {
	for i := range st.floors {
		if st.counts[i] < st.floorMin[i] {
			return true
		}
	}
	return st.req.MinCustodyPeers > 0 && st.custody < st.req.MinCustodyPeers
}

// withinCaps reports whether admitting e keeps the ASN and IPPrefix caps intact.
func (st *plannerState) withinCaps(e Entry) bool {
	if st.req.MaxPerASN > 0 && st.asn[keyOf(e)] >= st.req.MaxPerASN {
		return false
	}
	if st.req.MaxPerIPPrefix > 0 {
		if pfx, ok := canonicalPrefix(e.Meta.IPPrefix); ok && st.prefix[pfx] >= st.req.MaxPerIPPrefix {
			return false
		}
	}
	return true
}

// newDialPool builds the ranked pool of dialable peers: disconnected, not
// legacy-only, not in backoff, and not just chosen for disconnection.
func (st *plannerState) newDialPool(now time.Time, all []Entry) *dialPool {
	pool := &dialPool{
		entries: make([]Entry, 0, len(all)),
	}
	for _, e := range all {
		if e.Connected || e.Meta.LegacyOnly || e.BackoffUntil.After(now) {
			continue
		}
		if _, dropped := st.drop[e.Meta.ID]; dropped {
			continue
		}
		pool.entries = append(pool.entries, e)
	}
	n := len(pool.entries)
	pool.covOff = make([]int32, n+1)
	for i, e := range pool.entries {
		for j, subnet := range st.floors {
			if e.Meta.Subnets.Has(subnet) {
				pool.covers = append(pool.covers, int32(j))
			}
		}
		pool.covOff[i+1] = int32(len(pool.covers))
	}
	pool.rank = make([]int32, n)
	for i := range pool.rank {
		pool.rank[i] = int32(i)
	}
	slices.SortFunc(pool.rank, func(a, b int32) int {
		ae, be := &pool.entries[a], &pool.entries[b]
		if c := cmp.Compare(be.Telemetry.Score, ae.Telemetry.Score); c != 0 {
			return c
		}
		if c := compareRTT(ae.Telemetry.RTT, be.Telemetry.RTT); c != 0 {
			return c
		}
		return cmp.Compare(ae.Meta.ID, be.Meta.ID)
	})
	pool.taken = make([]bool, n)
	return pool
}

// dialPlan populates the deterministic dial list (and any paired replacements
// needed to satisfy duty floors at TargetPeers) for the projected state.
//
// Floor deficits are closed first, choosing the candidate with the most unmet
// deficits (ties by the pool rank). If TargetPeers is reached while deficits
// remain, unprotected non-floor-critical peers are paired with covering dial
// candidates while keeping existing floors and diversity caps intact. Any
// remaining TargetPeers budget is filled in a single O(n) pass in rank order,
// which is exact because caps only tighten as peers are admitted.
func (st *plannerState) dialPlan(now time.Time, all []Entry, plan *Plan) {
	pool := st.newDialPool(now, all)

	// room is the number of dials TargetPeers still allows; -1 means "no
	// TargetPeers budget" so only floor deficits may dial.
	room := -1
	if st.req.TargetPeers > 0 {
		room = max(0, st.req.TargetPeers-st.connected)
	}

	for room != 0 && st.hasDeficit() {
		best, bestCov := -1, 0
		for _, i := range pool.rank {
			if pool.taken[i] || !st.withinCaps(pool.entries[i]) {
				continue
			}
			if cov := st.coverage(pool, int(i)); cov > bestCov {
				best, bestCov = int(i), cov
			}
		}
		if best < 0 {
			break
		}
		st.admit(pool.entries[best])
		pool.taken[best] = true
		plan.Dial = append(plan.Dial, pool.entries[best])
		if room > 0 {
			room--
		}
	}

	if st.req.TargetPeers > 0 && st.connected == st.req.TargetPeers && st.hasDeficit() {
		victims := st.candidates(all, nil)
		sortEvictOrder(victims, st.req.MinScore)
		for st.hasDeficit() {
			pickedVictim := -1
			pickedCand := -1
			for vi, v := range victims {
				if _, dropped := st.drop[v.Meta.ID]; dropped {
					continue
				}
				if st.floorCritical(v) {
					continue
				}
				st.retire(v)
				best, bestCov := -1, 0
				for _, i := range pool.rank {
					if pool.taken[i] || !st.withinCaps(pool.entries[i]) {
						continue
					}
					if cov := st.coverage(pool, int(i)); cov > bestCov {
						best, bestCov = int(i), cov
					}
				}
				if best >= 0 {
					pickedVictim, pickedCand = vi, best
					break
				}
				st.admit(v)
			}
			if pickedVictim < 0 {
				break
			}
			v := victims[pickedVictim]
			st.drop[v.Meta.ID] = v.Conn
			plan.Disconnect = append(plan.Disconnect, DisconnectAction{ID: v.Meta.ID, Conn: v.Conn})
			cand := pool.entries[pickedCand]
			st.admit(cand)
			pool.taken[pickedCand] = true
			plan.Dial = append(plan.Dial, cand)
		}
	}

	for _, i := range pool.rank {
		if room <= 0 {
			break
		}
		if pool.taken[i] || !st.withinCaps(pool.entries[i]) {
			continue
		}
		st.admit(pool.entries[i])
		pool.taken[i] = true
		plan.Dial = append(plan.Dial, pool.entries[i])
		room--
	}
}

// ComputePlan computes deterministic Dial and Disconnect actions from book
// without mutating book or performing I/O.
//
// Rules:
//   - Never dial LegacyOnly peers or peers with BackoffUntil > now.
//   - Never disconnect peers in req.Protect.
//   - Enforce MaxPerASN, MaxPerIPPrefix, MaxInbound, and TargetPeers, preferring
//     to evict peers with Score < MinScore (lowest score first) while preserving
//     MinPerSubnet and MinCustodyPeers floors whenever possible.
//   - Prefer dial candidates that close unmet MinPerSubnet / MinCustodyPeers
//     deficits and respect MaxPerASN / MaxPerIPPrefix diversity caps.
//
// Zero limits mean "unbounded". The dial pass never exceeds TargetPeers: floor
// deficits are filled first within that budget, so a target too small to host a
// floor reports no dials rather than overshooting the target. Peers just chosen
// for disconnection are never re-dialed in the same plan. Protected peers count
// toward every cap but are never disconnected, so a cap sized below the
// protected set stays exceeded rather than breaking a pin.
func ComputePlan(now time.Time, book *Book, req Requirements) Plan {
	if book == nil {
		return Plan{}
	}
	all := book.snapshot()
	st := newPlannerState(all, req)
	var plan Plan
	st.evictInbound(all, &plan)
	st.evictASN(all, &plan)
	st.evictPrefix(all, &plan)
	st.evictTarget(all, &plan)
	st.dialPlan(now, all, &plan)
	return plan
}

// SelectDiverse selects k connected peers matching filter (nil matches all)
// with pairwise-distinct diversity metadata, ordered deterministically by best
// Score then lowest RTT then ID.
//
// Each candidate must carry usable diversity evidence: a non-zero ASN and/or a
// valid non-unspecified IPPrefix (canonicalized to a masked /24 for IPv4 or
// /48 for IPv6, stripping host bits). Peers lacking both are ineligible. When
// both ASN and IPPrefix are present, both must be distinct from already-selected
// peers so an unknown-ASN peer in the same prefix cannot collide with a
// known-ASN peer from that prefix. Returns (nil, false) if fewer than k
// pairwise-diverse peers exist.
func SelectDiverse(book *Book, k int, filter func(Entry) bool) ([]Entry, bool) {
	if k <= 0 {
		return nil, true
	}
	if book == nil {
		return nil, false
	}
	cands := book.Connected()
	if filter != nil {
		cands = slices.DeleteFunc(cands, func(e Entry) bool { return !filter(e) })
	}
	slices.SortFunc(cands, func(a, b Entry) int {
		if c := cmp.Compare(b.Telemetry.Score, a.Telemetry.Score); c != 0 {
			return c
		}
		if c := compareRTT(a.Telemetry.RTT, b.Telemetry.RTT); c != 0 {
			return c
		}
		return cmp.Compare(a.Meta.ID, b.Meta.ID)
	})
	seenASN := make(map[uint32]struct{}, k)
	seenPfx := make(map[netip.Prefix]struct{}, k)
	selected := make([]Entry, 0, k)
	for _, e := range cands {
		if len(selected) == k {
			break
		}
		asn := e.Meta.ASN
		pfx, hasPfx := canonicalPrefix(e.Meta.IPPrefix)
		if asn == 0 && !hasPfx {
			continue
		}
		if asn != 0 {
			if _, dup := seenASN[asn]; dup {
				continue
			}
		}
		if hasPfx {
			if _, dup := seenPfx[pfx]; dup {
				continue
			}
		}
		if asn != 0 {
			seenASN[asn] = struct{}{}
		}
		if hasPfx {
			seenPfx[pfx] = struct{}{}
		}
		selected = append(selected, e)
	}
	if len(selected) != k {
		return nil, false
	}
	return selected, true
}
