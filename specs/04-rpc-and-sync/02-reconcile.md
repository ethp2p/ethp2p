---
status: shipped
---

# GF(2^64) BCH set reconciliation

`ethp2p` computes symmetric differences between two peers' transaction or witness sets in one bidirectional round trip using patent-unencumbered BCH PinSketch syndromes over `GF(2^64)`.

## Motivation

Broadcasting full post-quantum mempool witnesses or raw transaction-hash inventories on a fixed heartbeat saturates the `25 Mbps` upload [EIP-7870](https://eips.ethereum.org/EIPS/eip-7870) recommends for attesters even when two neighbors hold nearly identical sets, and exposes static mempool contents to passive network scrapers.

Algebraic set reconciliation transmits wire traffic proportional only to the symmetric difference size `t` rather than total set size, keeping reconciliation compact as mempool and witness volumes grow.

## Technical details

```text
request  = varint(scope) || varint(capacity_t)
response = varint(byte_len) || odd_syndromes[8 * t]
           # exact 8 * t bytes verified before allocation
```

Framing uses the native minimal unsigned varint for the scope, capacity, and length fields ([unsigned varint](https://github.com/multiformats/unsigned-varint)).

### Compact sketches & epoch salting

Each peer maintains an incremental XOR sketch over `GF(2^64)` where inserting an element costs `O(t)` and merging two sketches is bitwise XOR.
Reconciling up to `t = 64` symmetric differences across sets of arbitrary size takes `512 B` of odd-syndrome payload (hard capacity cap `t <= 1,024`, i.e., `8 KiB`).

Items map into non-zero `GF(2^64)` elements via epoch-salted `Keccak-256` hashing so wire identifiers rotate across epochs instead of exposing static transaction hashes.

### Syndrome decoding & span gating

The requester XORs its local odd syndromes with the responder's reply, derives the full `2t` syndrome sequence via Frobenius squaring, and recovers the error-locator polynomial with Berlekamp-Massey over `GF(2^64)` (irreducible polynomial tail `0x1b`).

Frobenius-orbit trace splitting then extracts differing elements and partitions results into locally missing and remotely missing items.

Single-frame requests and responses consume and require EOF within the read deadline (rejecting trailing bytes) and finalize both QUIC stream halves on error; decoding also checks request deadlines and cancellation between bounded batches.

Callers reserve request and expected reply bytes against the active [consensus-span budget](../00-foundations/03-spans-and-budgets.md) before opening a bidirectional stream and apply non-incremental RFC 9218 priority.

## Limits & caveats

Bidirectional streams require `ethp2p_0p` and a deployment-agreed outer numeric protocol ID.

PinSketch is exact only when the true symmetric difference contains at most `t` elements: above `t`, syndromes can alias onto a smaller self-consistent set that passes every algebraic check (at `t = 1`, `{1, 2}` matches `{3}`, and `{1, 2, 3}` decodes empty).

Callers therefore treat decoded items as candidates and verify convergence with an independent authenticated digest whenever exactness matters.

Decoding degree `1,024` allocates `~8 MiB` of temporary reduction tables, and epoch salting does not conceal set elements from a peer holding the epoch salt.

## Upcoming work

Planned work pairs PinSketch rounds with authenticated convergence digests and defines mempool reconciliation policy (see the [PQAI roadmap](../08-pqai/01-roadmap.md)).

## Implementation notes

`reconcile/` (`reconcile.go`, `bch.go`, `gf64.go`, `gf64_amd64.s`) implements `HashElement`, incremental sketches, and `Endpoint.Reconcile` (`ErrBidiDisabled` on `ethp2p_0d`) with zero background goroutines or timers.

Single-frame wire reads consume and require `io.EOF` within the read deadline and finalize both QUIC stream halves on error, while `Endpoint.Reconcile` uses context-aware BCH decoding that checks `ctx` between bounded batches and before returning success.

Zero-CGO CPUID-gated amd64 `PCLMULQDQ` carry-less multiplication matches the portable Go fallback bit-for-bit (`GOARCH=386` verified); single-run microbenchmark (`best of 5`, fixed `t = 64`, not Simnet/Shadow): `1.06 ms` decode on amd64 `PCLMULQDQ`.
