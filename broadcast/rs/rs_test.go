package rs_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/broadcast/rs"
	"github.com/ethp2p/ethp2p/frame"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/ethp2p/ethp2p/wire"
	"github.com/quic-go/quic-go"
	"golang.org/x/crypto/sha3"
)

type rawPiece struct {
	idx  int
	hdr  []byte
	body []byte
}

func collectAllShards(t *testing.T, sess broadcast.Session, n int) []rawPiece {
	t.Helper()
	out := make([]rawPiece, n)
	seen := make([]bool, n)
	for range n {
		hdr, body, ok := sess.Next(1)
		if !ok {
			t.Fatal("origin stopped yielding shards early")
		}
		idx := int(binary.BigEndian.Uint16(hdr[:2]))
		if idx < 0 || idx >= n || seen[idx] {
			t.Fatalf("unexpected or duplicate shard index %d", idx)
		}
		seen[idx] = true
		out[idx] = rawPiece{idx: idx, hdr: bytes.Clone(hdr), body: bytes.Clone(body)}
		sess.Sent(1, hdr, broadcast.SendResult{Outcome: broadcast.SendWritten, PayloadBytes: len(body)})
	}
	if _, _, ok := sess.Next(1); ok {
		t.Fatal("origin yielded extra shard to peer that already received all n")
	}
	return out
}

func TestRSKeccakMerkleAndManifest(t *testing.T) {
	cfg := rs.Config{DataShards: 2, ParityShards: 1, ForwardMultiplier: 2, Hash: rs.HashKeccak256}
	keccak, err := rs.NewScheme(cfg)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Hash = rs.HashSHA256
	classical, err := rs.NewScheme(cfg)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("reconstruct with one data shard and one parity shard")
	id := sha256.Sum256(payload)
	m, origin, err := keccak.Encode(id, payload)
	if err != nil {
		t.Fatal(err)
	}
	shards := collectAllShards(t, origin, 3)
	legacy, _, err := classical.Encode(id, payload)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(m.Params, []byte{0, 2, 0, 3, 1}) || !bytes.Equal(legacy.Params, []byte{0, 2, 0, 3}) {
		t.Fatalf("Keccak params = %x, SHA-256 params = %x", m.Params, legacy.Params)
	}
	hash := func(parts ...[]byte) []byte {
		h := sha3.NewLegacyKeccak256()
		for _, part := range parts {
			_, _ = h.Write(part)
		}
		return h.Sum(nil)
	}
	left := hash([]byte{1}, hash([]byte{0, 0, 0}, shards[0].body), hash([]byte{0, 0, 1}, shards[1].body))
	right := hash([]byte{1}, hash([]byte{0, 0, 2}, shards[2].body), hash([]byte{2, 0, 3}))
	if want := [32]byte(hash([]byte{1}, left, right)); m.Commitment != want {
		t.Fatalf("Keccak root = %x, want %x", m.Commitment, want)
	}
	for _, tt := range []struct {
		scheme broadcast.Scheme
		m      broadcast.Manifest
	}{{keccak, legacy}, {classical, m}} {
		if _, err := tt.scheme.Open(tt.m); err == nil {
			t.Fatalf("Open accepted mismatched params %x", tt.m.Params)
		}
		if _, err := tt.scheme.(broadcast.PieceSizer).PieceSize(tt.m, shards[0].hdr); err == nil {
			t.Fatalf("PieceSize accepted mismatched params %x", tt.m.Params)
		}
	}
	for _, tag := range []byte{0, 2} {
		bad := m
		bad.Params = append(bytes.Clone(legacy.Params), tag)
		if _, err := keccak.Open(bad); err == nil {
			t.Fatalf("Open accepted hash tag %d", tag)
		}
		if _, err := classical.Open(bad); err == nil {
			t.Fatalf("Open accepted extra hash tag %d on legacy geometry", tag)
		}
	}
	cfg.Hash = 2
	if _, err := rs.NewScheme(cfg); err == nil {
		t.Fatal("accepted an unknown hash")
	}
	receiver, err := keccak.Open(m)
	if err != nil {
		t.Fatal(err)
	}
	tampered := bytes.Clone(shards[0].body)
	tampered[0] ^= 1
	if _, err := receiver.Verify(shards[0].hdr, tampered); err == nil {
		t.Fatal("accepted tampered shard")
	}
	for _, index := range []int{0, 2} {
		shard := shards[index]
		if rs.VerifyProof(m.Commitment, index, 3, shard.body, shard.hdr[2:]) {
			t.Fatal("legacy verifier accepted a Keccak proof")
		}
		piece, err := receiver.Verify(shard.hdr, shard.body)
		if err != nil {
			t.Fatal(err)
		}
		if verdict, ready := receiver.Add(1, piece); verdict != broadcast.VerdictAccepted || ready != (index == 2) {
			t.Fatalf("Add(%d) = %v, %t", index, verdict, ready)
		}
	}
	if got, err := receiver.Decode(t.Context()); err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("Decode = %q, %v, want %q", got, err, payload)
	}
}

func TestRSMerkleVerificationAndReconstruction(t *testing.T) {
	// 1) Exact §3.5 Merkle specification check for non-pow2 n=3 (padded to 4 with 0x02 sentinel).
	t.Run("exact_spec_padding_n3", func(t *testing.T) {
		cfg := rs.Config{DataShards: 2, ParityShards: 1, ForwardMultiplier: 2}
		sc, err := rs.NewScheme(cfg)
		if err != nil {
			t.Fatal(err)
		}
		data := []byte("deterministic-merkle-padding-test-payload")
		m, origin, err := sc.Encode(sha256.Sum256(data), data)
		if err != nil {
			t.Fatal(err)
		}
		shards := collectAllShards(t, origin, 3)

		leaf := func(i int, b []byte) [32]byte {
			h := sha256.New()
			h.Write([]byte{0x00, byte(i >> 8), byte(i)})
			h.Write(b)
			return [32]byte(h.Sum(nil))
		}
		pad := func(i int) [32]byte {
			return sha256.Sum256([]byte{0x02, byte(i >> 8), byte(i)})
		}
		node := func(l, r [32]byte) [32]byte {
			var buf [65]byte
			buf[0] = 0x01
			copy(buf[1:], l[:])
			copy(buf[33:], r[:])
			return sha256.Sum256(buf[:])
		}
		l0 := leaf(0, shards[0].body)
		l1 := leaf(1, shards[1].body)
		l2 := leaf(2, shards[2].body)
		l3 := pad(3)
		wantRoot := node(node(l0, l1), node(l2, l3))
		if m.Commitment != wantRoot {
			t.Fatalf("root mismatch:\ngot  %x\nwant %x", m.Commitment, wantRoot)
		}
		for i, sp := range shards {
			if len(sp.hdr) != 2+2*32 {
				t.Fatalf("shard %d header len = %d, want %d", i, len(sp.hdr), 2+2*32)
			}
			if !rs.VerifyProof(wantRoot, i, 3, sp.body, sp.hdr[2:]) {
				t.Fatalf("VerifyProof failed for valid shard %d", i)
			}
		}
		// Reject proof for padding index n=3.
		if rs.VerifyProof(wantRoot, 3, 3, shards[0].body, shards[2].hdr[2:]) {
			t.Fatal("VerifyProof accepted out-of-range padding index")
		}
	})

	// 2) Interleaved data+parity reconstruction across pow2, odd/non-pow2, zero-parity, tiny, and >256 geometries.
	geoms := []struct {
		name      string
		k, parity int
		size      int
	}{
		{name: "default_16_16", k: 16, parity: 16, size: 65537},
		{name: "odd_non_pow2_5_4", k: 5, parity: 4, size: 4099},
		{name: "single_shard_1_0", k: 1, parity: 0, size: 513},
		{name: "zero_parity_4_0", k: 4, parity: 0, size: 1025},
		{name: "tiny_payload_lt_k", k: 16, parity: 16, size: 7},
		{name: "leopard_gt_256", k: 130, parity: 130, size: 32771},
	}

	for _, g := range geoms {
		t.Run(g.name, func(t *testing.T) {
			sc, err := rs.NewScheme(rs.Config{
				DataShards:        g.k,
				ParityShards:      g.parity,
				ForwardMultiplier: 4,
			})
			if err != nil {
				t.Fatalf("NewScheme: %v", err)
			}
			payload := make([]byte, g.size)
			for i := range payload {
				payload[i] = byte(i*37 + (i>>8)*17 + g.k)
			}
			id := sha256.Sum256(payload)
			m, origin, err := sc.Encode(id, payload)
			if err != nil {
				t.Fatalf("Encode: %v", err)
			}
			n := g.k + g.parity
			shards := collectAllShards(t, origin, n)

			// Verify origin's own Decode also yields exact payload.
			if decOrigin, err := origin.Decode(t.Context()); err != nil || !bytes.Equal(decOrigin, payload) {
				t.Fatalf("origin.Decode mismatch: err=%v", err)
			}

			// Open on a receiver configured with the matching fixed geometry.
			recvScheme, err := rs.NewScheme(rs.Config{
				DataShards:        g.k,
				ParityShards:      g.parity,
				ForwardMultiplier: 4,
			})
			if err != nil {
				t.Fatal(err)
			}
			sizer, ok := recvScheme.(broadcast.PieceSizer)
			if !ok {
				t.Fatal("rs scheme must implement broadcast.PieceSizer")
			}
			if sz, err := sizer.PieceSize(m, shards[0].hdr); err != nil || sz != len(shards[0].body) {
				t.Fatalf("PieceSize = (%d, %v), want (%d, nil)", sz, err, len(shards[0].body))
			}
			if _, err := sizer.PieceSize(m, shards[0].hdr[:1]); err == nil {
				t.Fatal("PieceSize accepted truncated header")
			}
			oobHdr := bytes.Clone(shards[0].hdr)
			binary.BigEndian.PutUint16(oobHdr[:2], uint16(n))
			if _, err := sizer.PieceSize(m, oobHdr); err == nil {
				t.Fatal("PieceSize accepted out-of-range shard index")
			}
			relay, err := recvScheme.Open(m)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}

			// Negative Verify checks: mutated shard byte, wrong index, mutated proof, wrong lengths.
			badBody := bytes.Clone(shards[0].body)
			badBody[0] ^= 0x80
			if _, err := relay.Verify(shards[0].hdr, badBody); err == nil {
				t.Fatal("Verify accepted mutated shard bytes")
			}
			if n > 1 {
				wrongIdxHdr := bytes.Clone(shards[0].hdr)
				binary.BigEndian.PutUint16(wrongIdxHdr[:2], 1)
				if _, err := relay.Verify(wrongIdxHdr, shards[0].body); err == nil {
					t.Fatal("Verify accepted mismatched shard index")
				}
				if _, err := relay.Verify(shards[1].hdr, shards[0].body); err == nil {
					t.Fatal("Verify accepted shard body under another shard's header")
				}
				badProofHdr := bytes.Clone(shards[0].hdr)
				badProofHdr[len(badProofHdr)-1] ^= 0x01
				if _, err := relay.Verify(badProofHdr, shards[0].body); err == nil {
					t.Fatal("Verify accepted mutated merkle proof")
				}
			}
			if _, err := relay.Verify(shards[0].hdr[:1], shards[0].body); err == nil {
				t.Fatal("Verify accepted truncated header")
			}
			if _, err := relay.Verify(shards[0].hdr, shards[0].body[:len(shards[0].body)-1]); err == nil {
				t.Fatal("Verify accepted truncated body")
			}

			// Malformed/out-of-range headers must return true from Wants so they flow to Verify.
			if !relay.Wants([]byte{0}) {
				t.Fatal("Wants should return true for short malformed header")
			}
			oob := bytes.Clone(shards[0].hdr)
			binary.BigEndian.PutUint16(oob[:2], uint16(n))
			if !relay.Wants(oob) {
				t.Fatal("Wants should return true for out-of-range shard index")
			}

			// Pick k interleaved shards (alternating parity & data from the tail/middle).
			pick := make([]rawPiece, 0, g.k)
			for step := range g.k {
				idx := (n - 1 - step*3%n + n) % n
				// Ensure distinct indices even when gcd(3, n) > 1.
				for slices.ContainsFunc(pick, func(p rawPiece) bool { return p.idx == idx }) {
					idx = (idx + 1) % n
				}
				pick = append(pick, shards[idx])
			}

			// Verify all picked shards concurrently (matches reader worker concurrency contract).
			verified := make([]broadcast.Piece, len(pick))
			var vwg sync.WaitGroup
			verrs := make(chan error, len(pick))
			for i, sp := range pick {
				vwg.Go(func() {
					p, err := relay.Verify(sp.hdr, sp.body)
					if err != nil {
						verrs <- err
						return
					}
					verified[i] = p
				})
			}
			vwg.Wait()
			close(verrs)
			for err := range verrs {
				t.Fatalf("concurrent Verify failed: %v", err)
			}

			// Feed verified pieces into Add on actor; confirm decodable fires on exact k-th shard.
			for i, p := range verified {
				if !relay.Wants(p.Header) {
					t.Fatalf("Wants(%d) = false before Add", i)
				}
				v, dec := relay.Add(broadcast.PeerKey(100+i%3), p)
				if v != broadcast.VerdictAccepted {
					t.Fatalf("Add(%d) verdict = %v, want Accepted", i, v)
				}
				wantDec := i == g.k-1
				if dec != wantDec {
					t.Fatalf("Add(%d) decodable = %v, want %v", i, dec, wantDec)
				}
				if relay.Wants(p.Header) {
					t.Fatalf("Wants(%d) = true after Add", i)
				}
			}

			// Concurrency check (-race): run Decode on a worker while Topic actor drives Next/Sent/Detach.
			var dwg sync.WaitGroup
			var decoded []byte
			var decErr error
			dwg.Go(func() {
				decoded, decErr = relay.Decode(t.Context())
			})
			for peer := broadcast.PeerKey(200); peer < 204; peer++ {
				if hdr, body, ok := relay.Next(peer); ok {
					relay.Sent(peer, hdr, broadcast.SendResult{Outcome: broadcast.SendWritten, PayloadBytes: len(body)})
				}
				relay.Detach(peer)
			}
			dwg.Wait()
			if decErr != nil {
				t.Fatalf("Decode: %v", decErr)
			}
			if !bytes.Equal(decoded, payload) {
				t.Fatalf("reconstructed payload mismatch (len %d vs %d)", len(decoded), len(payload))
			}

			// Cancelled context aborts Decode cleanly.
			canceled, cancel := context.WithCancel(t.Context())
			cancel()
			if _, err := relay.Decode(canceled); !errors.Is(err, context.Canceled) {
				t.Fatalf("Decode(canceled) = %v, want context.Canceled", err)
			}
		})
	}
}

func TestRSSentCancelledPreservesPeerInventory(t *testing.T) {
	cfg := rs.Config{DataShards: 4, ParityShards: 4, ForwardMultiplier: 2}
	sc, err := rs.NewScheme(cfg)
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("monotonic-inventory-"), 64)
	m, origin, err := sc.Encode(sha256.Sum256(payload), payload)
	if err != nil {
		t.Fatal(err)
	}
	shards := collectAllShards(t, origin, 8)

	relay, err := sc.Open(m)
	if err != nil {
		t.Fatal(err)
	}
	p0, err := relay.Verify(shards[0].hdr, shards[0].body)
	if err != nil {
		t.Fatal(err)
	}
	// Relay learns shard 0 from peer 10.
	if v, dec := relay.Add(10, p0); v != broadcast.VerdictAccepted || dec {
		t.Fatalf("Add shard 0 = (%v, %v), want (Accepted, false)", v, dec)
	}
	// Supplier peer 10 already has shard 0 -> Next(10) must not offer it back.
	if _, _, ok := relay.Next(10); ok {
		t.Fatal("Next offered shard 0 back to its supplier")
	}

	// Regression 1: peer 20 gets shard 0 inflight, then ALSO delivers shard 0 via Add
	// before the outbound send is cancelled -> SendCancelled MUST NOT clear peerHas[20][0]!
	hdr20, _, ok := relay.Next(20)
	if !ok {
		t.Fatal("expected Next(20) to yield shard 0")
	}
	if _, _, ok := relay.Next(20); ok {
		t.Fatal("Next(20) offered shard 0 again while already inflight")
	}
	if v, dec := relay.Add(20, p0); v != broadcast.VerdictRedundant || dec {
		t.Fatalf("duplicate Add from peer 20 = (%v, %v), want (Redundant, false)", v, dec)
	}
	relay.Sent(20, hdr20, broadcast.SendResult{Outcome: broadcast.SendCancelled})
	if _, _, ok := relay.Next(20); ok {
		t.Fatal("SendCancelled cleared peer 20 inventory and immediately re-offered shard 0")
	}

	// Regression 2: SendRemoteRedundant marks peer 30 as holding shard 0, is preserved
	// across a later SendCancelled, and MUST NOT consume ForwardMultiplier credit.
	hdr30, _, ok := relay.Next(30)
	if !ok {
		t.Fatal("expected Next(30) to yield shard 0")
	}
	relay.Sent(30, hdr30, broadcast.SendResult{Outcome: broadcast.SendRemoteRedundant})
	if _, _, ok := relay.Next(30); ok {
		t.Fatal("Next(30) re-offered shard 0 after SendRemoteRedundant")
	}
	relay.Sent(30, hdr30, broadcast.SendResult{Outcome: broadcast.SendCancelled})
	if _, _, ok := relay.Next(30); ok {
		t.Fatal("SendCancelled after SendRemoteRedundant cleared peer 30 inventory")
	}

	// Regression 3: SendFailed clears inflight without marking peerHas so peer 40 can retry.
	hdr40, _, ok := relay.Next(40)
	if !ok {
		t.Fatal("expected Next(40) to yield shard 0")
	}
	relay.Sent(40, hdr40, broadcast.SendResult{Outcome: broadcast.SendFailed})
	hdr40Retry, body40, ok := relay.Next(40)
	if !ok {
		t.Fatal("expected retry on peer 40 after SendFailed")
	}
	relay.Sent(40, hdr40Retry, broadcast.SendResult{Outcome: broadcast.SendWritten, PayloadBytes: len(body40)})
	if _, _, ok := relay.Next(40); ok {
		t.Fatal("Next(40) re-offered shard 0 after SendWritten")
	}
	relay.Sent(40, hdr40Retry, broadcast.SendResult{Outcome: broadcast.SendCancelled})
	if _, _, ok := relay.Next(40); ok {
		t.Fatal("SendCancelled after SendWritten cleared peer 40 inventory")
	}

	// ForwardMultiplier == 2: SendRemoteRedundant to peer 30 did NOT consume credit,
	// so peer 50 MUST still receive the 2nd confirmed write, and peer 60 MUST be capped.
	hdr50, body50, ok := relay.Next(50)
	if !ok {
		t.Fatal("SendRemoteRedundant wrongly consumed ForwardMultiplier credit; peer 50 starved")
	}
	relay.Sent(50, hdr50, broadcast.SendResult{Outcome: broadcast.SendWritten, PayloadBytes: len(body50)})

	if _, _, ok := relay.Next(60); ok {
		t.Fatal("relay exceeded ForwardMultiplier=2 for shard 0")
	}

	// Origin is NOT capped by ForwardMultiplier: 5 distinct peers (> 2) must all get shard 0.
	for peer := broadcast.PeerKey(200); peer < 205; peer++ {
		got0 := false
		for range 8 {
			h, b, ok := origin.Next(peer)
			if !ok {
				break
			}
			if binary.BigEndian.Uint16(h[:2]) == 0 {
				got0 = true
			}
			origin.Sent(peer, h, broadcast.SendResult{Outcome: broadcast.SendWritten, PayloadBytes: len(b)})
		}
		if !got0 {
			t.Fatalf("origin failed to serve shard 0 to peer %d", peer)
		}
	}

	// Least-allocated-first check: give relay shard 1 as well; next peer must prefer shard 1 (alloc=0) over shard 2 once shard 1 is allocated.
	p1, err := relay.Verify(shards[1].hdr, shards[1].body)
	if err != nil {
		t.Fatal(err)
	}
	p2, err := relay.Verify(shards[2].hdr, shards[2].body)
	if err != nil {
		t.Fatal(err)
	}
	relay.Add(10, p1)
	relay.Add(10, p2)
	hA, _, ok := relay.Next(70)
	if !ok {
		t.Fatal("expected Next(70)")
	}
	idxA := binary.BigEndian.Uint16(hA[:2])
	hB, _, ok := relay.Next(71)
	if !ok {
		t.Fatal("expected Next(71)")
	}
	idxB := binary.BigEndian.Uint16(hB[:2])
	if idxA == idxB {
		t.Fatalf("least-allocated-first failed: both peer 70 and peer 71 received shard %d", idxA)
	}
	// Detach peer 70 while inflight releases its allocation cleanly.
	relay.Detach(70)
	relay.Sent(70, hA, broadcast.SendResult{Outcome: broadcast.SendCancelled}) // late Sent after Detach is a no-op
}

func TestRSOpenRejectsBadGeometryBeforeAllocating(t *testing.T) {
	// NewScheme config validation.
	badConfigs := []rs.Config{
		{DataShards: 0, ParityShards: 4, ForwardMultiplier: 2},
		{DataShards: 4, ParityShards: -1, ForwardMultiplier: 2},
		{DataShards: 600, ParityShards: 500, ForwardMultiplier: 2},
		{DataShards: 4, ParityShards: 4, ForwardMultiplier: 0},
	}
	for _, cfg := range badConfigs {
		if _, err := rs.NewScheme(cfg); err == nil {
			t.Errorf("NewScheme(%+v) succeeded, want error", cfg)
		}
	}

	sc, err := rs.NewScheme(rs.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := sc.Encode(broadcast.ObjectID{}, nil); err == nil {
		t.Fatal("Encode accepted empty payload")
	}

	mkParams := func(k, n uint16) []byte {
		b := make([]byte, 4)
		binary.BigEndian.PutUint16(b[0:2], k)
		binary.BigEndian.PutUint16(b[2:4], n)
		return b
	}

	cases := []struct {
		name string
		m    broadcast.Manifest
	}{
		{name: "wrong_scheme", m: broadcast.Manifest{SchemeID: 1, ObjectLength: 1024, Params: mkParams(4, 8)}},
		{name: "nil_params", m: broadcast.Manifest{SchemeID: rs.SchemeID, ObjectLength: 1024}},
		{name: "short_params", m: broadcast.Manifest{SchemeID: rs.SchemeID, ObjectLength: 1024, Params: []byte{0, 4, 0}}},
		{name: "long_params", m: broadcast.Manifest{SchemeID: rs.SchemeID, ObjectLength: 1024, Params: []byte{0, 4, 0, 8, 1}}},
		{name: "k_zero", m: broadcast.Manifest{SchemeID: rs.SchemeID, ObjectLength: 1024, Params: mkParams(0, 4)}},
		{name: "n_lt_k", m: broadcast.Manifest{SchemeID: rs.SchemeID, ObjectLength: 1024, Params: mkParams(8, 4)}},
		{name: "n_gt_max", m: broadcast.Manifest{SchemeID: rs.SchemeID, ObjectLength: 1024, Params: mkParams(16, rs.MaxRSShards+1)}},
		{name: "n_65535", m: broadcast.Manifest{SchemeID: rs.SchemeID, ObjectLength: 1024, Params: mkParams(1, 65535)}},
		{name: "zero_objlen", m: broadcast.Manifest{SchemeID: rs.SchemeID, ObjectLength: 0, Params: mkParams(4, 8)}},
		{name: "mismatched_kn_smaller", m: broadcast.Manifest{SchemeID: rs.SchemeID, ObjectLength: 1024, Params: mkParams(8, 16)}},
		{name: "mismatched_kn_spoofed_n", m: broadcast.Manifest{SchemeID: rs.SchemeID, ObjectLength: 1024, Params: mkParams(16, 17)}},
		{name: "mismatched_kn_leopard", m: broadcast.Manifest{SchemeID: rs.SchemeID, ObjectLength: 1024, Params: mkParams(130, 260)}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if sess, err := sc.Open(tc.m); err == nil || sess != nil {
				t.Fatalf("Open(%s) = (%v, %v), want error", tc.name, sess, err)
			}
		})
	}

	// Verify worst-case Leopard workspace bound (> 128 MiB) is rejected in both Encode and Open.
	wideScheme, err := rs.NewScheme(rs.Config{DataShards: 1, ParityShards: 256, ForwardMultiplier: 1})
	if err != nil {
		t.Fatal(err)
	}
	wideManifest := broadcast.Manifest{SchemeID: rs.SchemeID, ObjectLength: 1 << 20, Params: mkParams(1, 257)}
	if _, err := wideScheme.Open(wideManifest); err == nil {
		t.Fatal("Open accepted manifest exceeding maxRSWorkspace")
	}
	if _, _, err := wideScheme.Encode(broadcast.ObjectID{1}, make([]byte, 1<<20)); err == nil {
		t.Fatal("Encode accepted payload exceeding maxRSWorkspace")
	}

	// Verify rejecting an adversarial n=65535 manifest performs no large shard-table allocation.
	huge := broadcast.Manifest{SchemeID: rs.SchemeID, ObjectLength: 16 << 20, Params: mkParams(1, 65535)}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for range 16 {
		if _, err := sc.Open(huge); err == nil {
			t.Fatal("Open(n=65535) unexpectedly succeeded")
		}
	}
	runtime.ReadMemStats(&after)
	if delta := after.TotalAlloc - before.TotalAlloc; delta > 64<<10 {
		t.Fatalf("Open(n=65535) allocated %d bytes across 16 rejected calls; expected pre-allocation rejection", delta)
	}
}

// --- Live end-to-end RS integration tests over real ethp2p + broadcast ---

type liveNode struct {
	pc        net.PacketConn
	ep        *transport.Endpoint
	stack     *ethp2p.Stack
	eng       *broadcast.Engine
	obs       *countObserver
	addr      netip.AddrPort
	serveDone chan struct{}
	closeOnce sync.Once
}

type countObserver struct {
	sent atomic.Int64
	recv chan broadcast.Verdict
}

func newCountObserver() *countObserver {
	return &countObserver{recv: make(chan broadcast.Verdict, 256)}
}

func (*countObserver) OnPublish(broadcast.TopicID, broadcast.ObjectID, int) {}
func (o *countObserver) OnPieceRecv(_ broadcast.TopicID, _ broadcast.ObjectID, _ identity.PeerID, v broadcast.Verdict, _ int) {
	select {
	case o.recv <- v:
	default:
	}
}
func (o *countObserver) OnPieceSent(_ broadcast.TopicID, _ broadcast.ObjectID, _ identity.PeerID, _ broadcast.SendOutcome, _ int) {
	o.sent.Add(1)
}
func (*countObserver) OnDecoded(broadcast.TopicID, broadcast.ObjectID, int) {}

func newLiveNode(t *testing.T) *liveNode {
	t.Helper()
	key, err := identity.GenPrivKey()
	if err != nil {
		t.Fatal(err)
	}
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ep, err := transport.NewEndpoint(key, pc, transport.Interop())
	if err != nil {
		_ = pc.Close()
		t.Fatal(err)
	}
	if err := ep.Start(); err != nil {
		_ = ep.Close()
		_ = pc.Close()
		t.Fatal(err)
	}
	st, err := ethp2p.NewStack(ep, ethp2p.Config{PrivKey: key})
	if err != nil {
		_ = ep.Close()
		_ = pc.Close()
		t.Fatal(err)
	}
	obs := newCountObserver()
	eng, err := broadcast.New(st, broadcast.Limits{Observer: obs})
	if err != nil {
		_ = st.Close()
		_ = ep.Close()
		_ = pc.Close()
		t.Fatal(err)
	}
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = ethp2p.Serve(t.Context(), st, ethp2p.ServeOptions{})
	}()
	n := &liveNode{
		pc:        pc,
		ep:        ep,
		stack:     st,
		eng:       eng,
		obs:       obs,
		addr:      pc.LocalAddr().(*net.UDPAddr).AddrPort(),
		serveDone: serveDone,
	}
	t.Cleanup(func() {
		n.closeOnce.Do(func() {
			_ = n.eng.Close()
			_ = n.stack.Close()
			<-n.serveDone
			_ = n.ep.Close()
			_ = n.pc.Close()
		})
	})
	return n
}

func waitPeers(t *testing.T, ctx context.Context, topic *broadcast.Topic, want int) {
	t.Helper()
	if len(topic.Peers()) >= want {
		return
	}
	tk := time.NewTicker(2 * time.Millisecond)
	defer tk.Stop()
	for {
		select {
		case <-tk.C:
			if len(topic.Peers()) >= want {
				return
			}
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %d peers on topic %q (have %d)", want, topic.ID(), len(topic.Peers()))
		}
	}
}

func TestRSLiveMultiHopCutThroughAndAfterValidation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	// 4-node diamond: A -> B, A -> D, B -> C, D -> C (multi-hop + multi-peer striping).
	a, b, c, d := newLiveNode(t), newLiveNode(t), newLiveNode(t), newLiveNode(t)
	sc, err := rs.NewScheme(rs.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}

	// Topic 1: VerifiedCutThrough across the diamond (with explicit Admit verifier).
	cutAdmit := func(_ context.Context, off broadcast.Offer) (time.Time, error) {
		if off.SchemeID != rs.SchemeID || len(off.Params) != 4 || !bytes.Equal(off.Evidence, off.Commitment[:]) {
			return time.Time{}, broadcast.Invalid(errors.New("rs: invalid cut-through offer"))
		}
		return time.Now().Add(15 * time.Second), nil
	}
	cutA, err := a.eng.Join("rs-cut", broadcast.TopicConfig{Scheme: sc, Relay: broadcast.VerifiedCutThrough, Admit: cutAdmit})
	if err != nil {
		t.Fatal(err)
	}
	cutB, err := b.eng.Join("rs-cut", broadcast.TopicConfig{Scheme: sc, Relay: broadcast.VerifiedCutThrough, Admit: cutAdmit})
	if err != nil {
		t.Fatal(err)
	}
	cutD, err := d.eng.Join("rs-cut", broadcast.TopicConfig{Scheme: sc, Relay: broadcast.VerifiedCutThrough, Admit: cutAdmit})
	if err != nil {
		t.Fatal(err)
	}
	cutC, err := c.eng.Join("rs-cut", broadcast.TopicConfig{Scheme: sc, Relay: broadcast.VerifiedCutThrough, Admit: cutAdmit})
	if err != nil {
		t.Fatal(err)
	}

	// Topic 2: AfterValidation on A -> B -> C (with whole probe topic B -> C for sync).
	avA, err := a.eng.Join("rs-av", broadcast.TopicConfig{Scheme: sc, Relay: broadcast.AfterValidation})
	if err != nil {
		t.Fatal(err)
	}
	avB, err := b.eng.Join("rs-av", broadcast.TopicConfig{Scheme: sc, Relay: broadcast.AfterValidation})
	if err != nil {
		t.Fatal(err)
	}
	avC, err := c.eng.Join("rs-av", broadcast.TopicConfig{Scheme: sc, Relay: broadcast.AfterValidation})
	if err != nil {
		t.Fatal(err)
	}
	probeScheme, err := rs.NewScheme(rs.Config{DataShards: 1, ParityShards: 0, ForwardMultiplier: 1})
	if err != nil {
		t.Fatal(err)
	}
	probeB, err := b.eng.Join("probe", broadcast.TopicConfig{Scheme: probeScheme})
	if err != nil {
		t.Fatal(err)
	}
	probeC, err := c.eng.Join("probe", broadcast.TopicConfig{Scheme: probeScheme})
	if err != nil {
		t.Fatal(err)
	}

	for _, link := range [][2]*liveNode{{a, b}, {a, d}, {b, c}, {d, c}} {
		if _, err := link[0].stack.Dial(ctx, link[1].addr, link[1].stack.PeerID()); err != nil {
			t.Fatalf("Dial: %v", err)
		}
	}
	waitPeers(t, ctx, cutA, 2)
	waitPeers(t, ctx, cutB, 2)
	waitPeers(t, ctx, cutD, 2)
	waitPeers(t, ctx, cutC, 2)
	waitPeers(t, ctx, avA, 1)
	waitPeers(t, ctx, avB, 2)
	waitPeers(t, ctx, avC, 1)
	waitPeers(t, ctx, probeB, 1)
	waitPeers(t, ctx, probeC, 1)

	// 1) VerifiedCutThrough: C reconstructs the 65537-byte object even while B and D have NOT called Accept().
	cutPayload := make([]byte, 65537)
	for i := range cutPayload {
		cutPayload[i] = byte(i*19 + 3)
	}
	cutID := sha256.Sum256(cutPayload)
	if err := cutA.Publish(ctx, broadcast.Object{ID: cutID, Data: cutPayload}, broadcast.PublishOptions{
		Attest: func(_ context.Context, m broadcast.Manifest) ([]byte, error) {
			return m.Commitment[:], nil
		},
	}); err != nil {
		t.Fatalf("cutA.Publish: %v", err)
	}
	delC, err := cutC.Receive(ctx)
	if err != nil {
		t.Fatalf("cutC.Receive: %v", err)
	}
	if delC.ID != cutID || !bytes.Equal(delC.Data, cutPayload) {
		t.Fatal("cutC reconstructed payload mismatch")
	}
	if err := delC.Accept(); err != nil {
		t.Fatalf("cutC.Accept: %v", err)
	}
	for name, topic := range map[string]*broadcast.Topic{"B": cutB, "D": cutD} {
		del, err := topic.Receive(ctx)
		if err != nil || del.ID != cutID || !bytes.Equal(del.Data, cutPayload) {
			t.Fatalf("%s Receive failed: err=%v", name, err)
		}
		_ = del.Accept()
	}

	// 2) AfterValidation: B holds forwarding until Accept(); flush probe to prove 0 forwarded bytes.
	avPayload := make([]byte, 32771)
	for i := range avPayload {
		avPayload[i] = byte(i*41 + 9)
	}
	avID := sha256.Sum256(avPayload)
	if err := avA.Publish(ctx, broadcast.Object{ID: avID, Data: avPayload}, broadcast.PublishOptions{}); err != nil {
		t.Fatalf("avA.Publish: %v", err)
	}
	delB, err := avB.Receive(ctx)
	if err != nil {
		t.Fatalf("avB.Receive: %v", err)
	}
	if delB.ID != avID || !bytes.Equal(delB.Data, avPayload) {
		t.Fatal("avB reconstructed payload mismatch")
	}

	probeData := []byte("barrier-probe")
	if err := probeB.Publish(ctx, broadcast.Object{ID: sha256.Sum256(probeData), Data: probeData}, broadcast.PublishOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := probeC.Receive(ctx); err != nil {
		t.Fatal(err)
	}
	if sent := avB.Stats().PayloadBytesSent; sent != 0 {
		t.Fatalf("AfterValidation relay B sent %d bytes before Accept()", sent)
	}

	if err := delB.Accept(); err != nil {
		t.Fatalf("avB.Accept: %v", err)
	}
	delAVC, err := avC.Receive(ctx)
	if err != nil {
		t.Fatalf("avC.Receive: %v", err)
	}
	if delAVC.ID != avID || !bytes.Equal(delAVC.Data, avPayload) {
		t.Fatal("avC reconstructed payload mismatch after Accept")
	}
	if err := delAVC.Accept(); err != nil {
		t.Fatalf("avC.Accept: %v", err)
	}
}

func TestRSLiveTamperedShardEmitsFaultAndNeverForwards(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	// Raw peer sends a tampered RS shard to relay B; B must emit FaultBadPieceProof and never forward it to C.
	b, c := newLiveNode(t), newLiveNode(t)
	sc, err := rs.NewScheme(rs.Config{DataShards: 4, ParityShards: 4, ForwardMultiplier: 4})
	if err != nil {
		t.Fatal(err)
	}

	faultCh := make(chan broadcast.Fault, 8)
	cutAdmit := func(_ context.Context, off broadcast.Offer) (time.Time, error) {
		if off.SchemeID != rs.SchemeID || len(off.Params) != 4 || !bytes.Equal(off.Evidence, off.Commitment[:]) {
			return time.Time{}, broadcast.Invalid(errors.New("rs: invalid cut-through offer"))
		}
		return time.Now().Add(15 * time.Second), nil
	}
	tB, err := b.eng.Join("rs-tamper", broadcast.TopicConfig{
		Scheme:  sc,
		Relay:   broadcast.VerifiedCutThrough,
		Admit:   cutAdmit,
		OnFault: func(f broadcast.Fault) { faultCh <- f },
	})
	if err != nil {
		t.Fatal(err)
	}
	tC, err := c.eng.Join("rs-tamper", broadcast.TopicConfig{
		Scheme: sc,
		Relay:  broadcast.VerifiedCutThrough,
		Admit:  cutAdmit,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.stack.Dial(ctx, c.addr, c.stack.PeerID()); err != nil {
		t.Fatal(err)
	}
	waitPeers(t, ctx, tB, 1)
	waitPeers(t, ctx, tC, 1)

	rawKey, err := identity.GenPrivKey()
	if err != nil {
		t.Fatal(err)
	}
	rawPC, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rawEP, err := transport.NewEndpoint(rawKey, rawPC, transport.Interop())
	if err != nil {
		_ = rawPC.Close()
		t.Fatal(err)
	}
	if err := rawEP.Start(); err != nil {
		_ = rawEP.Close()
		_ = rawPC.Close()
		t.Fatal(err)
	}
	rawStack, err := ethp2p.NewStack(rawEP, ethp2p.Config{PrivKey: rawKey})
	if err != nil {
		_ = rawEP.Close()
		_ = rawPC.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = rawStack.Close()
		_ = rawEP.Close()
		_ = rawPC.Close()
	})
	reg, err := rawStack.Register(broadcast.Protocol)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rawStack.Dial(ctx, b.addr, b.stack.PeerID()); err != nil {
		t.Fatal(err)
	}
	rawPeer, err := reg.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ctrl, err := rawPeer.OpenUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ctrl.Write(frame.Append(wire.AppendHeader(nil, 0), 1, []byte("rs-tamper"))); err != nil {
		t.Fatal(err)
	}
	waitPeers(t, ctx, tB, 2)

	payload := bytes.Repeat([]byte("tamper-check-"), 128)
	id := sha256.Sum256(payload)
	m, origin, err := sc.Encode(id, payload)
	if err != nil {
		t.Fatal(err)
	}
	shards := collectAllShards(t, origin, 8)

	sendShard := func(hdr, body []byte) {
		t.Helper()
		s, err := rawPeer.OpenUniStream(ctx)
		if err != nil {
			t.Fatalf("OpenUniStream: %v", err)
		}
		var headBody []byte
		appendLB := func(dst, v []byte) []byte {
			return append(binary.AppendUvarint(dst, uint64(len(v))), v...)
		}
		headBody = appendLB(headBody, []byte("rs-tamper"))
		headBody = append(headBody, m.ObjectID[:]...)
		headBody = append(headBody, m.Commitment[:]...)
		headBody = append(headBody, m.SchemeID)
		headBody = binary.AppendUvarint(headBody, uint64(m.ObjectLength))
		headBody = appendLB(headBody, m.Params)
		headBody = appendLB(headBody, m.Commitment[:]) // evidence
		headBody = appendLB(headBody, hdr)

		wireHead := frame.Append(wire.AppendHeader(nil, 2), 1, headBody)
		if _, err := s.Write(wireHead); err != nil {
			t.Fatalf("write head: %v", err)
		}
		if _, err := s.Write(body); err != nil {
			t.Fatalf("write body: %v", err)
		}
		if err := s.Close(); err != nil {
			t.Fatalf("close stream: %v", err)
		}
	}

	// Send tampered shard 0 first -> B must reject with FaultBadPieceProof and not forward it.
	tampered := bytes.Clone(shards[0].body)
	tampered[0] ^= 0xff
	sendShard(shards[0].hdr, tampered)

	select {
	case f := <-faultCh:
		if f.Kind != broadcast.FaultBadPieceProof || f.Peer != rawStack.PeerID() || f.Object != id {
			t.Fatalf("unexpected fault: %+v", f)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for FaultBadPieceProof")
	}

	// Send valid shards 4, 5, 6, 7 (all parity!) -> B cuts them through to C, both reconstruct payload.
	for _, idx := range []int{4, 5, 6, 7} {
		sendShard(shards[idx].hdr, shards[idx].body)
	}
	delB, err := tB.Receive(ctx)
	if err != nil || !bytes.Equal(delB.Data, payload) {
		t.Fatalf("B Receive mismatch: err=%v", err)
	}
	delC, err := tC.Receive(ctx)
	if err != nil || !bytes.Equal(delC.Data, payload) {
		t.Fatalf("C Receive mismatch: err=%v", err)
	}

	// Confirm C never observed an invalid shard.
	for {
		select {
		case v := <-c.obs.recv:
			if v == broadcast.VerdictInvalid {
				t.Fatal("C received invalid shard forwarded by B")
			}
		default:
			goto done
		}
	}
done:
	if fmt.Sprintf("%x", delC.ID[:4]) != fmt.Sprintf("%x", id[:4]) {
		t.Fatal("object ID mismatch")
	}
}

func TestRSLeopardAlignmentBoundary256And257(t *testing.T) {
	cases := []struct {
		name         string
		k, parity    int
		objLen       int
		wantShardLen int
	}{
		// n == 256 uses GF(2^8): no 64-byte alignment required.
		{name: "n_256_gf8_unaligned", k: 128, parity: 128, objLen: 128*10 + 1, wantShardLen: 11},
		// n == 257 with parity > 0 uses GF(2^16) Leopard: 64-byte alignment required.
		{name: "n_257_leopard_aligned64", k: 129, parity: 128, objLen: 129*10 + 1, wantShardLen: 64},
		// n == 257 with parity == 0 never invokes Leopard: no 64-byte alignment required.
		{name: "n_257_zero_parity_unaligned", k: 257, parity: 0, objLen: 257*10 + 1, wantShardLen: 11},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sc, err := rs.NewScheme(rs.Config{DataShards: tc.k, ParityShards: tc.parity, ForwardMultiplier: 2})
			if err != nil {
				t.Fatalf("NewScheme: %v", err)
			}
			payload := make([]byte, tc.objLen)
			for i := range payload {
				payload[i] = byte(i*23 + tc.k)
			}
			m, origin, err := sc.Encode(sha256.Sum256(payload), payload)
			if err != nil {
				t.Fatalf("Encode: %v", err)
			}
			n := tc.k + tc.parity
			shards := collectAllShards(t, origin, n)
			if len(shards[0].body) != tc.wantShardLen {
				t.Fatalf("shard len = %d, want %d", len(shards[0].body), tc.wantShardLen)
			}
			sizer := sc.(broadcast.PieceSizer)
			if sz, err := sizer.PieceSize(m, shards[0].hdr); err != nil || sz != tc.wantShardLen {
				t.Fatalf("PieceSize = (%d, %v), want (%d, nil)", sz, err, tc.wantShardLen)
			}
			relay, err := sc.Open(m)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			// Prefer parity shards from the tail to exercise RS/Leopard reconstruction.
			for i := range tc.k {
				sp := shards[n-1-i]
				p, err := relay.Verify(sp.hdr, sp.body)
				if err != nil {
					t.Fatalf("Verify(%d): %v", sp.idx, err)
				}
				_, dec := relay.Add(1, p)
				if dec != (i == tc.k-1) {
					t.Fatalf("Add(%d) decodable = %v, want %v", i, dec, i == tc.k-1)
				}
			}
			got, err := relay.Decode(t.Context())
			if err != nil {
				t.Fatalf("Decode: %v", err)
			}
			if !bytes.Equal(got, payload) {
				t.Fatal("reconstructed payload mismatch")
			}
		})
	}
}

func TestRSForwardMultiplierEnforcedUnderConcurrentNext(t *testing.T) {
	sc, err := rs.NewScheme(rs.Config{DataShards: 4, ParityShards: 4, ForwardMultiplier: 2})
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("concurrent-fm-"), 64)
	m, origin, err := sc.Encode(sha256.Sum256(payload), payload)
	if err != nil {
		t.Fatal(err)
	}
	shards := collectAllShards(t, origin, 8)

	relay, err := sc.Open(m)
	if err != nil {
		t.Fatal(err)
	}
	p0, err := relay.Verify(shards[0].hdr, shards[0].body)
	if err != nil {
		t.Fatal(err)
	}
	if v, dec := relay.Add(1, p0); v != broadcast.VerdictAccepted || dec {
		t.Fatalf("Add = (%v, %v)", v, dec)
	}

	// 4 concurrent Next calls before any Sent: strictly 2 may succeed (ForwardMultiplier == 2).
	hdr1, _, ok1 := relay.Next(10)
	hdr2, _, ok2 := relay.Next(20)
	_, _, ok3 := relay.Next(30)
	_, _, ok4 := relay.Next(40)
	if !ok1 || !ok2 || ok3 || ok4 {
		t.Fatalf("concurrent Next results = (%v,%v,%v,%v), want (true,true,false,false)", ok1, ok2, ok3, ok4)
	}

	// Cancelling peer 10 releases its inflight slot for peer 30, while peer 40 stays capped.
	relay.Sent(10, hdr1, broadcast.SendResult{Outcome: broadcast.SendCancelled})
	hdr3, body3, ok3 := relay.Next(30)
	if !ok3 {
		t.Fatal("expected peer 30 to acquire slot after peer 10 cancelled")
	}
	if _, _, ok := relay.Next(40); ok {
		t.Fatal("peer 40 exceeded ForwardMultiplier while 2 sends inflight")
	}

	// Detaching peer 20 while inflight releases its inflight slot for peer 40.
	_ = hdr2
	relay.Detach(20)
	hdr4, body4, ok4 := relay.Next(40)
	if !ok4 {
		t.Fatal("expected peer 40 to acquire slot after peer 20 detached")
	}

	// Settling peers 30 and 40 as SendWritten exhausts ForwardMultiplier permanently.
	relay.Sent(30, hdr3, broadcast.SendResult{Outcome: broadcast.SendWritten, PayloadBytes: len(body3)})
	relay.Sent(40, hdr4, broadcast.SendResult{Outcome: broadcast.SendWritten, PayloadBytes: len(body4)})
	if _, _, ok := relay.Next(50); ok {
		t.Fatal("relay exceeded ForwardMultiplier after 2 SendWritten outcomes")
	}
}

func TestRSPieceSizerRejectsBadHeaderBeforeBodyRead(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	b := newLiveNode(t)
	sc, err := rs.NewScheme(rs.Config{DataShards: 4, ParityShards: 4, ForwardMultiplier: 4})
	if err != nil {
		t.Fatal(err)
	}
	faultCh := make(chan broadcast.Fault, 8)
	var admitCalls atomic.Int32
	tB, err := b.eng.Join("rs-sizer", broadcast.TopicConfig{
		Scheme:  sc,
		OnFault: func(f broadcast.Fault) { faultCh <- f },
		Admit: func(context.Context, broadcast.Offer) (time.Time, error) {
			admitCalls.Add(1)
			return time.Now().Add(10 * time.Second), nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	rawKey, err := identity.GenPrivKey()
	if err != nil {
		t.Fatal(err)
	}
	rawPC, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rawEP, err := transport.NewEndpoint(rawKey, rawPC, transport.Interop())
	if err != nil {
		_ = rawPC.Close()
		t.Fatal(err)
	}
	if err := rawEP.Start(); err != nil {
		_ = rawEP.Close()
		_ = rawPC.Close()
		t.Fatal(err)
	}
	rawStack, err := ethp2p.NewStack(rawEP, ethp2p.Config{PrivKey: rawKey})
	if err != nil {
		_ = rawEP.Close()
		_ = rawPC.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = rawStack.Close()
		_ = rawEP.Close()
		_ = rawPC.Close()
	})
	reg, err := rawStack.Register(broadcast.Protocol)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rawStack.Dial(ctx, b.addr, b.stack.PeerID()); err != nil {
		t.Fatal(err)
	}
	rawPeer, err := reg.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ctrl, err := rawPeer.OpenUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ctrl.Write(frame.Append(wire.AppendHeader(nil, 0), 1, []byte("rs-sizer"))); err != nil {
		t.Fatal(err)
	}
	waitPeers(t, ctx, tB, 1)

	params := []byte{0, 4, 0, 8}
	oobHdr := make([]byte, 2+3*32)
	binary.BigEndian.PutUint16(oobHdr[:2], 8) // idx == n (out of range)

	for _, tc := range []struct {
		name string
		id   broadcast.ObjectID
		hdr  []byte
	}{
		{name: "short_header", id: broadcast.ObjectID{1}, hdr: []byte{0, 0}},
		{name: "oob_index", id: broadcast.ObjectID{2}, hdr: oobHdr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := rawPeer.OpenUniStream(ctx)
			if err != nil {
				t.Fatal(err)
			}
			var headBody []byte
			appendLB := func(dst, v []byte) []byte {
				return append(binary.AppendUvarint(dst, uint64(len(v))), v...)
			}
			headBody = appendLB(headBody, []byte("rs-sizer"))
			headBody = append(headBody, tc.id[:]...)
			headBody = append(headBody, tc.id[:]...) // commitment
			headBody = append(headBody, rs.SchemeID)
			headBody = binary.AppendUvarint(headBody, 4096)
			headBody = appendLB(headBody, params)
			headBody = appendLB(headBody, nil)
			headBody = appendLB(headBody, tc.hdr)
			if _, err := s.Write(frame.Append(wire.AppendHeader(nil, 2), 1, headBody)); err != nil {
				t.Fatal(err)
			}
			// Do not write body or close stream: receiver must reset immediately via PieceSize!
			select {
			case <-s.Context().Done():
				se, ok := errors.AsType[*quic.StreamError](context.Cause(s.Context()))
				if !ok || wire.ParseCode(uint64(se.ErrorCode)) != wire.Refused {
					t.Fatalf("%s reset = %v, want wire.Refused", tc.name, context.Cause(s.Context()))
				}
			case <-ctx.Done():
				t.Fatalf("%s: receiver did not reject bad piece header before body read", tc.name)
			}
			select {
			case f := <-faultCh:
				if f.Kind != broadcast.FaultBadPieceProof || f.Object != tc.id {
					t.Fatalf("%s fault = %+v, want FaultBadPieceProof", tc.name, f)
				}
			case <-ctx.Done():
				t.Fatalf("%s: missing FaultBadPieceProof", tc.name)
			}
		})
	}
	if admitCalls.Load() != 0 {
		t.Fatalf("Admit called %d times on bad piece headers, want 0", admitCalls.Load())
	}

	// Also verify existing sessReceiving rejects bad piece header BEFORE body read (inActionAccept path).
	payload := bytes.Repeat([]byte("existing-session-"), 128)
	objID := sha256.Sum256(payload)
	m, origin, err := sc.Encode(objID, payload)
	if err != nil {
		t.Fatal(err)
	}
	shards := collectAllShards(t, origin, 8)
	// Send valid shard 0 to install an active receiving session.
	s0, err := rawPeer.OpenUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	appendLB := func(dst, v []byte) []byte {
		return append(binary.AppendUvarint(dst, uint64(len(v))), v...)
	}
	var head0 []byte
	head0 = appendLB(head0, []byte("rs-sizer"))
	head0 = append(head0, m.ObjectID[:]...)
	head0 = append(head0, m.Commitment[:]...)
	head0 = append(head0, m.SchemeID)
	head0 = binary.AppendUvarint(head0, uint64(m.ObjectLength))
	head0 = appendLB(head0, m.Params)
	head0 = appendLB(head0, nil)
	head0 = appendLB(head0, shards[0].hdr)
	if _, err := s0.Write(frame.Append(wire.AppendHeader(nil, 2), 1, head0)); err != nil {
		t.Fatal(err)
	}
	if _, err := s0.Write(shards[0].body); err != nil {
		t.Fatal(err)
	}
	if err := s0.Close(); err != nil {
		t.Fatal(err)
	}
	if v := <-b.obs.recv; v != broadcast.VerdictAccepted {
		t.Fatalf("shard 0 verdict = %v, want Accepted", v)
	}

	// Now send an out-of-range shard index for the EXISTING session without writing a body.
	sBad, err := rawPeer.OpenUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var headBad []byte
	headBad = appendLB(headBad, []byte("rs-sizer"))
	headBad = append(headBad, m.ObjectID[:]...)
	headBad = append(headBad, m.Commitment[:]...)
	headBad = append(headBad, m.SchemeID)
	headBad = binary.AppendUvarint(headBad, uint64(m.ObjectLength))
	headBad = appendLB(headBad, m.Params)
	headBad = appendLB(headBad, nil)
	headBad = appendLB(headBad, oobHdr)
	if _, err := sBad.Write(frame.Append(wire.AppendHeader(nil, 2), 1, headBad)); err != nil {
		t.Fatal(err)
	}
	select {
	case <-sBad.Context().Done():
		se, ok := errors.AsType[*quic.StreamError](context.Cause(sBad.Context()))
		if !ok || wire.ParseCode(uint64(se.ErrorCode)) != wire.Refused {
			t.Fatalf("existing-session bad header reset = %v, want wire.Refused", context.Cause(sBad.Context()))
		}
	case <-ctx.Done():
		t.Fatal("existing session did not reject bad piece header before body read")
	}
	select {
	case f := <-faultCh:
		if f.Kind != broadcast.FaultBadPieceProof || f.Object != objID {
			t.Fatalf("existing-session fault = %+v, want FaultBadPieceProof", f)
		}
	case <-ctx.Done():
		t.Fatal("missing FaultBadPieceProof for existing session")
	}
}

func TestRSRelayCreditReleaseWakesIdlePeer(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	// Topology: origin -> relay -> {rejector (raw peer returning Redundant), receiver}.
	// Relay has ForwardMultiplier = 1, k = 1, p = 0 (single shard).
	// When rejector cancels the in-flight shard with Redundant, relay's credit drops
	// from 1 back to 0 and MUST wake receiver even if receiver's outbound loop already
	// went idle while ForwardMultiplier was saturated.
	origin := newLiveNode(t)
	relay := newLiveNode(t)
	receiver := newLiveNode(t)

	cfg := rs.Config{DataShards: 1, ParityShards: 0, ForwardMultiplier: 1}
	scO, err := rs.NewScheme(cfg)
	if err != nil {
		t.Fatal(err)
	}
	scR, err := rs.NewScheme(cfg)
	if err != nil {
		t.Fatal(err)
	}
	scRecv, err := rs.NewScheme(cfg)
	if err != nil {
		t.Fatal(err)
	}
	admit := func(context.Context, broadcast.Offer) (time.Time, error) {
		return time.Now().Add(30 * time.Second), nil
	}
	tOrigin, err := origin.eng.Join("credit-wake", broadcast.TopicConfig{Scheme: scO, Relay: broadcast.VerifiedCutThrough, Admit: admit})
	if err != nil {
		t.Fatal(err)
	}
	tRelay, err := relay.eng.Join("credit-wake", broadcast.TopicConfig{Scheme: scR, Relay: broadcast.VerifiedCutThrough, Admit: admit})
	if err != nil {
		t.Fatal(err)
	}
	tRecv, err := receiver.eng.Join("credit-wake", broadcast.TopicConfig{Scheme: scRecv, Relay: broadcast.VerifiedCutThrough, Admit: admit})
	if err != nil {
		t.Fatal(err)
	}

	rawKey, err := identity.GenPrivKey()
	if err != nil {
		t.Fatal(err)
	}
	rawPC, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rawEP, err := transport.NewEndpoint(rawKey, rawPC, transport.Interop())
	if err != nil {
		_ = rawPC.Close()
		t.Fatal(err)
	}
	if err := rawEP.Start(); err != nil {
		_ = rawEP.Close()
		_ = rawPC.Close()
		t.Fatal(err)
	}
	rawStack, err := ethp2p.NewStack(rawEP, ethp2p.Config{PrivKey: rawKey})
	if err != nil {
		_ = rawEP.Close()
		_ = rawPC.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = rawStack.Close()
		_ = rawEP.Close()
		_ = rawPC.Close()
	})
	reg, err := rawStack.Register(broadcast.Protocol)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rawStack.Dial(ctx, relay.addr, relay.stack.PeerID()); err != nil {
		t.Fatal(err)
	}
	rawPeer, err := reg.AcceptPeer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ctrl, err := rawPeer.OpenUniStream(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ctrl.Write(frame.Append(wire.AppendHeader(nil, 0), 1, []byte("credit-wake"))); err != nil {
		t.Fatal(err)
	}

	if _, err := origin.stack.Dial(ctx, relay.addr, relay.stack.PeerID()); err != nil {
		t.Fatal(err)
	}
	if _, err := relay.stack.Dial(ctx, receiver.addr, receiver.stack.PeerID()); err != nil {
		t.Fatal(err)
	}
	waitPeers(t, ctx, tOrigin, 1)
	waitPeers(t, ctx, tRelay, 3)
	waitPeers(t, ctx, tRecv, 1)

	// Reject every inbound data shard on rawPeer with broadcast.Redundant so its credit releases.
	go func() {
		for {
			s, err := rawPeer.AcceptUniStream(ctx)
			if err != nil {
				return
			}
			kind, err := wire.ReadHeader(s)
			if err != nil || kind == 0 {
				continue
			}
			s.CancelRead(quic.StreamErrorCode(broadcast.Redundant.Wire()))
		}
	}()

	// Publish several large-ish objects so at least some hit rawPeer first while ForwardMultiplier=1;
	// every single one must reach receiver promptly without waiting for a subsequent publish.
	for i := range 8 {
		payload := make([]byte, 512<<10)
		for j := range payload {
			payload[j] = byte((j + i*31) & 0xff)
		}
		id := sha256.Sum256(payload)
		if err := tOrigin.Publish(ctx, broadcast.Object{ID: id, Data: payload}, broadcast.PublishOptions{}); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
		d, err := tRecv.Receive(ctx)
		if err != nil {
			t.Fatalf("receiver missed object %d after relay credit release: %v", i, err)
		}
		if d.ID != id || !bytes.Equal(d.Data, payload) {
			t.Fatalf("receiver object %d mismatch", i)
		}
		if err := d.Accept(); err != nil {
			t.Fatalf("accept %d: %v", i, err)
		}
	}
}
