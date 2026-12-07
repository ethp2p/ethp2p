package peering_test

import (
	"fmt"
	"net/netip"
	"reflect"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/peering"
)

func pid(i int) identity.PeerID { return identity.PeerID(fmt.Sprintf("peer-%04d", i)) }

func prefix24(a, b, c byte) netip.Prefix {
	return netip.PrefixFrom(netip.AddrFrom4([4]byte{a, b, c, 0}), 24)
}

func TestBookGenerationFencingAndCapacityEviction(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	book := peering.NewBook(3)

	book.Upsert(now, peering.PeerMeta{ID: pid(1), ASN: 100})
	book.Upsert(now.Add(1*time.Second), peering.PeerMeta{ID: pid(2), ASN: 200})
	book.Upsert(now.Add(2*time.Second), peering.PeerMeta{ID: pid(3), ASN: 300})
	book.MarkConnected(now.Add(3*time.Second), pid(1), ethp2p.ConnID(10), true)

	// Adding a 4th peer must evict stalest DISCONNECTED peer (pid(2)), never connected pid(1).
	book.Upsert(now.Add(4*time.Second), peering.PeerMeta{ID: pid(4), ASN: 400})
	if book.Len() != 3 {
		t.Fatalf("Len() = %d, want 3", book.Len())
	}
	if _, ok := book.Get(pid(2)); ok {
		t.Fatal("expected stalest disconnected peer pid(2) to be evicted")
	}
	if e, ok := book.Get(pid(1)); !ok || !e.Connected || e.Conn != 10 {
		t.Fatalf("connected peer pid(1) corrupted: %+v ok=%v", e, ok)
	}

	// Reconnect pid(1) on ConnID(11); stale disconnect for ConnID(10) MUST be ignored!
	book.MarkConnected(now.Add(5*time.Second), pid(1), ethp2p.ConnID(11), false)
	if book.MarkDisconnected(now.Add(6*time.Second), pid(1), ethp2p.ConnID(10)) {
		t.Fatal("stale ConnID(10) disconnect must return false")
	}
	if e, _ := book.Get(pid(1)); !e.Connected || e.Conn != 11 {
		t.Fatalf("stale disconnect clobbered ConnID(11): %+v", e)
	}
	if !book.MarkDisconnected(now.Add(7*time.Second), pid(1), ethp2p.ConnID(11)) {
		t.Fatal("matching ConnID(11) disconnect must return true")
	}
	if e, _ := book.Get(pid(1)); e.Connected {
		t.Fatal("expected pid(1) disconnected")
	}
}

func TestComputePlanSubnetsDiversityBackoffAndProtection(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	book := peering.NewBook(32)

	// Peer 1: protected, low score, connected.
	// Peer 2: low score, connected, same ASN 10 as peer 1 (excess diversity + low score -> evict!).
	// Peer 3: healthy, connected, holds PeerDAS column subnet 127.
	// Peer 4: disconnected candidate covering subnet 127 + custody, distinct ASN 40.
	// Peer 5: disconnected legacy-only peer (must NOT dial).
	// Peer 6: disconnected peer in backoff (must NOT dial).
	var sub127 peering.SubnetSet
	sub127.Set(127)
	if !sub127.Has(127) || sub127.Count() != 1 {
		t.Fatalf("SubnetSet(127) broken: has=%v count=%d", sub127.Has(127), sub127.Count())
	}

	book.Upsert(now, peering.PeerMeta{ID: pid(1), ASN: 10, IPPrefix: prefix24(10, 0, 1)})
	book.MarkConnected(now, pid(1), 1, true)
	book.RecordTelemetry(now, pid(1), peering.Telemetry{Score: -50})

	book.Upsert(now, peering.PeerMeta{ID: pid(2), ASN: 10, IPPrefix: prefix24(10, 0, 2)})
	book.MarkConnected(now, pid(2), 2, false)
	book.RecordTelemetry(now, pid(2), peering.Telemetry{Score: -20})

	book.Upsert(now, peering.PeerMeta{ID: pid(3), ASN: 30, IPPrefix: prefix24(10, 0, 3), Subnets: sub127, CustodyGroups: 8})
	book.MarkConnected(now, pid(3), 3, true)
	book.RecordTelemetry(now, pid(3), peering.Telemetry{Score: 10})

	book.Upsert(now, peering.PeerMeta{ID: pid(4), ASN: 40, IPPrefix: prefix24(10, 0, 4), Subnets: sub127, CustodyGroups: 8})
	book.Upsert(now, peering.PeerMeta{ID: pid(5), ASN: 50, IPPrefix: prefix24(10, 0, 5), LegacyOnly: true, Subnets: sub127})
	book.Upsert(now, peering.PeerMeta{ID: pid(6), ASN: 60, IPPrefix: prefix24(10, 0, 6), Subnets: sub127})
	book.RecordDialFailure(now, pid(6), 30*time.Second)

	plan := peering.ComputePlan(now, book, peering.Requirements{
		TargetPeers:     3,
		MaxPerASN:       1,
		MinPerSubnet:    map[int]int{127: 2},
		MinCustodyPeers: 2,
		Protect:         map[identity.PeerID]bool{pid(1): true},
		MinScore:        0,
	})

	if len(plan.Disconnect) != 1 || plan.Disconnect[0].ID != pid(2) || plan.Disconnect[0].Conn != 2 {
		t.Fatalf("Disconnect = %+v, want [pid(2) conn=2]", plan.Disconnect)
	}
	if len(plan.Dial) != 1 || plan.Dial[0].Meta.ID != pid(4) {
		t.Fatalf("Dial = %+v, want [pid(4)]", plan.Dial)
	}
}

func TestSelectDiverseEnforcesNonCollusionForObliviousPull(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	book := peering.NewBook(16)

	// 6 connected peers, but only 3 distinct ASNs + 1 distinct IPPrefix (ASN=0).
	peers := []struct {
		id    int
		asn   uint32
		p3    byte
		score float64
		rtt   time.Duration
	}{
		{1, 100, 1, 10, 20 * time.Millisecond},
		{2, 100, 2, 99, 5 * time.Millisecond}, // same ASN 100 (beats 1 by score, but cannot pick both)
		{3, 200, 3, 50, 30 * time.Millisecond},
		{4, 300, 4, 40, 25 * time.Millisecond},
		{5, 0, 5, 30, 15 * time.Millisecond}, // ASN=0 -> keyed by IPPrefix 10.0.5.0/24
		{6, 0, 5, 80, 10 * time.Millisecond}, // same IPPrefix as 5 -> cannot pick both!
	}
	for _, p := range peers {
		book.Upsert(now, peering.PeerMeta{ID: pid(p.id), ASN: p.asn, IPPrefix: prefix24(10, 0, p.p3)})
		book.MarkConnected(now, pid(p.id), ethp2p.ConnID(p.id), true)
		book.RecordTelemetry(now, pid(p.id), peering.Telemetry{Score: p.score, RTT: p.rtt})
	}

	got, ok := peering.SelectDiverse(book, 4, nil)
	if !ok || len(got) != 4 {
		t.Fatalf("SelectDiverse(4) = (%d, %v), want 4 diverse peers", len(got), ok)
	}
	seenASN := map[uint32]bool{}
	seenPfx := map[netip.Prefix]bool{}
	for _, e := range got {
		if e.Meta.ASN != 0 {
			if seenASN[e.Meta.ASN] {
				t.Fatalf("duplicate ASN %d in %+v", e.Meta.ASN, got)
			}
			seenASN[e.Meta.ASN] = true
		} else {
			if seenPfx[e.Meta.IPPrefix] {
				t.Fatalf("duplicate IPPrefix %v in %+v", e.Meta.IPPrefix, got)
			}
			seenPfx[e.Meta.IPPrefix] = true
		}
	}
	if _, ok := peering.SelectDiverse(book, 5, nil); ok {
		t.Fatal("SelectDiverse(5) must fail when only 4 diverse clusters exist")
	}
}

func TestComputePlanPrefersMultiDeficitCoverageWithinTarget(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	book := peering.NewBook(16)

	var sub3, sub5 peering.SubnetSet
	sub3.Set(3)
	sub5.Set(5)
	join := func(a, b peering.SubnetSet) peering.SubnetSet {
		for i := range a {
			a[i] |= b[i]
		}
		return a
	}

	// Connected peer already holds subnet 3 and custody.
	book.Upsert(now, peering.PeerMeta{ID: pid(1), ASN: 1, IPPrefix: prefix24(10, 0, 1), Subnets: sub3, CustodyGroups: 4})
	book.MarkConnected(now, pid(1), 1, true)
	book.RecordTelemetry(now, pid(1), peering.Telemetry{Score: 5})

	// High-score candidate covers only subnet 3; low-score candidate covers
	// subnet 3 + 5 and custody, so it closes more deficits per dial.
	book.Upsert(now, peering.PeerMeta{ID: pid(2), ASN: 2, IPPrefix: prefix24(10, 0, 2), Subnets: sub3})
	book.RecordTelemetry(now, pid(2), peering.Telemetry{Score: 100})
	book.Upsert(now, peering.PeerMeta{ID: pid(3), ASN: 3, IPPrefix: prefix24(10, 0, 3), Subnets: join(sub3, sub5), CustodyGroups: 2})
	book.RecordTelemetry(now, pid(3), peering.Telemetry{Score: 1})

	req := peering.Requirements{
		TargetPeers:     2,
		MinPerSubnet:    map[int]int{3: 2, 5: 1},
		MinCustodyPeers: 2,
	}
	plan := peering.ComputePlan(now, book, req)
	if len(plan.Dial) != 1 || plan.Dial[0].Meta.ID != pid(3) {
		t.Fatalf("Dial = %+v, want [pid(3)] covering the most deficits", plan.Dial)
	}

	// A target already met never overshoots, even with unmet floor deficits.
	req.TargetPeers = 1
	if plan := peering.ComputePlan(now, book, req); len(plan.Dial) != 0 {
		t.Fatalf("Dial = %+v with TargetPeers met, want none", plan.Dial)
	}
}

func TestComputePlanFloorAwareEvictionAndDeterministicRepeat(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	book := peering.NewBook(16)

	// Same ASN 7: pid(1) is the sole custody holder, pid(2) is not.
	book.Upsert(now, peering.PeerMeta{ID: pid(1), ASN: 7, IPPrefix: prefix24(10, 0, 1), CustodyGroups: 4})
	book.MarkConnected(now, pid(1), 1, true)
	book.RecordTelemetry(now, pid(1), peering.Telemetry{Score: 10})
	book.Upsert(now, peering.PeerMeta{ID: pid(2), ASN: 7, IPPrefix: prefix24(10, 0, 2)})
	book.MarkConnected(now, pid(2), 2, true)
	book.RecordTelemetry(now, pid(2), peering.Telemetry{Score: 5})

	req := peering.Requirements{TargetPeers: 2, MaxPerASN: 1, MinCustodyPeers: 1, Protect: map[identity.PeerID]bool{}}
	plan := peering.ComputePlan(now, book, req)
	if len(plan.Disconnect) != 1 || plan.Disconnect[0].ID != pid(2) || plan.Disconnect[0].Conn != 2 {
		t.Fatalf("Disconnect = %+v, want [pid(2) conn=2]: custody floor must survive", plan.Disconnect)
	}
	if repeat := peering.ComputePlan(now, book, req); !reflect.DeepEqual(plan, repeat) {
		t.Fatalf("ComputePlan not deterministic:\n first=%+v\nsecond=%+v", plan, repeat)
	}
	if book.Len() != 2 {
		t.Fatalf("ComputePlan mutated book: Len() = %d, want 2", book.Len())
	}
	if e, _ := book.Get(pid(2)); !e.Connected || e.Conn != 2 {
		t.Fatalf("ComputePlan mutated book entry: %+v", e)
	}
}

// Regression test for Astra #01: SelectDiverse must reject peers without
// usable diversity metadata, canonicalize IPv4/IPv6 prefixes to masked /24 and
// /48 stripping host bits, and enforce mixed known/unknown-ASN prefix checks.
func TestSelectDiverseRejectsEmptyMetadataAndCanonicalizesPrefixes(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)

	// 4 metadata-free peers created via MarkConnected must NOT satisfy SelectDiverse(4).
	book := peering.NewBook(16)
	for i := 1; i <= 4; i++ {
		book.MarkConnected(now, pid(i), ethp2p.ConnID(i), true)
	}
	if got, ok := peering.SelectDiverse(book, 4, nil); ok || len(got) != 0 {
		t.Fatalf("SelectDiverse(4) on metadata-free peers = (%d, %v), want (0, false)", len(got), ok)
	}
	if got, ok := peering.SelectDiverse(book, 1, nil); ok || len(got) != 0 {
		t.Fatalf("SelectDiverse(1) on metadata-free peers = (%d, %v), want (0, false)", len(got), ok)
	}

	// Unspecified/zero-bit prefixes also lack diversity evidence.
	bookZero := peering.NewBook(8)
	bookZero.Upsert(now, peering.PeerMeta{ID: pid(1), IPPrefix: netip.MustParsePrefix("0.0.0.0/0")})
	bookZero.MarkConnected(now, pid(1), 1, true)
	bookZero.Upsert(now, peering.PeerMeta{ID: pid(2), IPPrefix: netip.MustParsePrefix("0.0.0.0/24")})
	bookZero.MarkConnected(now, pid(2), 2, true)
	if _, ok := peering.SelectDiverse(bookZero, 1, nil); ok {
		t.Fatal("SelectDiverse accepted unspecified/zero-bit prefix")
	}

	// Host bits and narrower prefixes in the same /24 (IPv4) or /48 (IPv6) must collapse.
	bookPfx := peering.NewBook(16)
	// Same IPv4 /24 with host bits and /32 and IPv4-mapped IPv6.
	bookPfx.Upsert(now, peering.PeerMeta{ID: pid(1), IPPrefix: netip.MustParsePrefix("198.51.100.1/24")})
	bookPfx.MarkConnected(now, pid(1), 1, true)
	bookPfx.Upsert(now, peering.PeerMeta{ID: pid(2), IPPrefix: netip.MustParsePrefix("198.51.100.2/24")})
	bookPfx.MarkConnected(now, pid(2), 2, true)
	bookPfx.Upsert(now, peering.PeerMeta{ID: pid(3), IPPrefix: netip.MustParsePrefix("198.51.100.99/32")})
	bookPfx.MarkConnected(now, pid(3), 3, true)
	bookPfx.Upsert(now, peering.PeerMeta{ID: pid(4), IPPrefix: netip.MustParsePrefix("::ffff:198.51.100.42/120")})
	bookPfx.MarkConnected(now, pid(4), 4, true)
	if _, ok := peering.SelectDiverse(bookPfx, 2, nil); ok {
		t.Fatal("SelectDiverse treated same IPv4 /24 host-bit variants as distinct")
	}

	// Same IPv6 /48 with different /64 and /128 host bits must collapse into one cluster.
	bookPfx.Upsert(now, peering.PeerMeta{ID: pid(5), IPPrefix: netip.MustParsePrefix("2001:db8:abcd:1::1/48")})
	bookPfx.MarkConnected(now, pid(5), 5, true)
	bookPfx.Upsert(now, peering.PeerMeta{ID: pid(6), IPPrefix: netip.MustParsePrefix("2001:db8:abcd:2::9/64")})
	bookPfx.MarkConnected(now, pid(6), 6, true)
	bookPfx.Upsert(now, peering.PeerMeta{ID: pid(7), IPPrefix: netip.MustParsePrefix("2001:db8:abcd:ffff::1/128")})
	bookPfx.MarkConnected(now, pid(7), 7, true)
	if got, ok := peering.SelectDiverse(bookPfx, 2, nil); !ok || len(got) != 2 {
		t.Fatalf("SelectDiverse(2) across 1 IPv4 /24 + 1 IPv6 /48 = (%d, %v), want (2, true)", len(got), ok)
	}
	if _, ok := peering.SelectDiverse(bookPfx, 3, nil); ok {
		t.Fatal("SelectDiverse treated same IPv6 /48 variants as distinct")
	}

	// Mixed known-ASN + unknown-ASN in the same /24 must not be selected together.
	bookMixed := peering.NewBook(8)
	bookMixed.Upsert(now, peering.PeerMeta{ID: pid(1), ASN: 64500, IPPrefix: netip.MustParsePrefix("203.0.113.10/24")})
	bookMixed.MarkConnected(now, pid(1), 1, true)
	bookMixed.Upsert(now, peering.PeerMeta{ID: pid(2), ASN: 0, IPPrefix: netip.MustParsePrefix("203.0.113.20/24")})
	bookMixed.MarkConnected(now, pid(2), 2, true)
	if _, ok := peering.SelectDiverse(bookMixed, 2, nil); ok {
		t.Fatal("SelectDiverse paired known-ASN and unknown-ASN peers in the same /24")
	}
}

// Regression test for Astra #16: at TargetPeers with an unmet duty floor and an
// unprotected non-duty peer, ComputePlan must plan a paired replacement while
// preserving protection, existing floors, and diversity caps.
func TestComputePlanPairedReplacementAtTargetPeers(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)

	var sub1, sub2 peering.SubnetSet
	sub1.Set(1)
	sub2.Set(2)

	// Connected at TargetPeers=3:
	// - pid(1): protected non-duty peer (must NOT be evicted)
	// - pid(2): unprotected floor-critical peer holding subnet 1 (must NOT be evicted)
	// - pid(3): unprotected non-duty peer, ASN 30 (victim!)
	// Disconnected candidate:
	// - pid(4): covers unmet subnet 2, shares ASN 30 with pid(3) -> feasible ONLY after retiring pid(3)!
	book := peering.NewBook(16)
	book.Upsert(now, peering.PeerMeta{ID: pid(1), ASN: 10, IPPrefix: prefix24(10, 0, 1)})
	book.MarkConnected(now, pid(1), 1, true)
	book.RecordTelemetry(now, pid(1), peering.Telemetry{Score: 1})

	book.Upsert(now, peering.PeerMeta{ID: pid(2), ASN: 20, IPPrefix: prefix24(10, 0, 2), Subnets: sub1})
	book.MarkConnected(now, pid(2), 2, true)
	book.RecordTelemetry(now, pid(2), peering.Telemetry{Score: 2})

	book.Upsert(now, peering.PeerMeta{ID: pid(3), ASN: 30, IPPrefix: prefix24(10, 0, 3)})
	book.MarkConnected(now, pid(3), 3, true)
	book.RecordTelemetry(now, pid(3), peering.Telemetry{Score: 50})

	book.Upsert(now, peering.PeerMeta{ID: pid(4), ASN: 30, IPPrefix: prefix24(10, 0, 4), Subnets: sub2})
	book.RecordTelemetry(now, pid(4), peering.Telemetry{Score: 10})

	req := peering.Requirements{
		TargetPeers:  3,
		MaxPerASN:    1,
		MinPerSubnet: map[int]int{1: 1, 2: 1},
		Protect:      map[identity.PeerID]bool{pid(1): true},
	}
	plan := peering.ComputePlan(now, book, req)
	if len(plan.Disconnect) != 1 || plan.Disconnect[0].ID != pid(3) || plan.Disconnect[0].Conn != 3 {
		t.Fatalf("Disconnect = %+v, want [pid(3) conn=3]", plan.Disconnect)
	}
	if len(plan.Dial) != 1 || plan.Dial[0].Meta.ID != pid(4) {
		t.Fatalf("Dial = %+v, want [pid(4)]", plan.Dial)
	}

	// If the only covering candidate violates a cap held by a PROTECTED peer,
	// no replacement may occur (neither disconnect nor dial).
	bookBlocked := peering.NewBook(16)
	bookBlocked.Upsert(now, peering.PeerMeta{ID: pid(1), ASN: 10, IPPrefix: prefix24(10, 0, 1)})
	bookBlocked.MarkConnected(now, pid(1), 1, true)
	bookBlocked.Upsert(now, peering.PeerMeta{ID: pid(2), ASN: 20, IPPrefix: prefix24(10, 0, 2)})
	bookBlocked.MarkConnected(now, pid(2), 2, true)
	bookBlocked.Upsert(now, peering.PeerMeta{ID: pid(3), ASN: 10, IPPrefix: prefix24(10, 0, 3), Subnets: sub2})
	blockedPlan := peering.ComputePlan(now, bookBlocked, peering.Requirements{
		TargetPeers:  2,
		MaxPerASN:    1,
		MinPerSubnet: map[int]int{2: 1},
		Protect:      map[identity.PeerID]bool{pid(1): true},
	})
	if len(blockedPlan.Disconnect) != 0 || len(blockedPlan.Dial) != 0 {
		t.Fatalf("infeasible cap replacement planned %+v, want empty plan", blockedPlan)
	}
}

// Regression test for Astra #29: single-pass spare-slot fill respects rank
// order and diversity caps cleanly across large candidate sets.
func TestComputePlanSinglePassSpareFill(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	const total = 2000
	book := peering.NewBook(total)
	for i := range total {
		// Group 2 candidates per ASN so half are skipped by MaxPerASN=1.
		book.Upsert(now, peering.PeerMeta{
			ID:       pid(i),
			ASN:      uint32(i/2 + 1),
			IPPrefix: prefix24(10, byte(i>>8), byte(i)),
		})
		book.RecordTelemetry(now, pid(i), peering.Telemetry{Score: float64(total - i)})
	}
	plan := peering.ComputePlan(now, book, peering.Requirements{
		TargetPeers: 500,
		MaxPerASN:   1,
	})
	if len(plan.Dial) != 500 {
		t.Fatalf("Dial len = %d, want 500", len(plan.Dial))
	}
	seenASN := make(map[uint32]bool, 500)
	for idx, e := range plan.Dial {
		if seenASN[e.Meta.ASN] {
			t.Fatalf("duplicate ASN %d at dial[%d]", e.Meta.ASN, idx)
		}
		seenASN[e.Meta.ASN] = true
		if idx > 0 && e.Telemetry.Score > plan.Dial[idx-1].Telemetry.Score {
			t.Fatalf("dial order not descending by score at %d", idx)
		}
	}
}
