---
status: shipped
---

# Reed-Solomon & receiver-steered broadcast

Reed-Solomon broadcast (scheme ID `2`) splits large objects into erasure-coded shards committed under a Merkle tree and pairs immediate shard forwarding with receiver-steered shard reservations and advisory inventory hints.

## Motivation

Unsteered mesh push of `256 KiB`–`2 MiB` blocks and blobs over `25 Mbps` home-staker uplinks causes multiple neighbors to stream identical shards simultaneously to the same receiver.

Receivers discard duplicates only after downloading and verifying them, wasting uplink and delaying the `k` distinct shards needed for reconstruction, while slow-trickling peers can pin shard slots indefinitely unless leases enforce minimum progress.

## Technical details

### Erasure coding & immediate shard forwarding

The origin splits an object into `k` data and `p` parity shards (default `16 + 16`) committed under a domain-separated Merkle tree (`SHA-256` with 4-byte manifest parameters in the Classical regime; `Keccak-256` with 5-byte parameters in the PQAI regime).
Any `k` valid shards reconstruct the full object without network-coding patent encumbrances.

Each relay verifies a shard's `O(log n)` Merkle authentication branch against the admitted root and forwards each verified shard as soon as its proof checks out rather than waiting to reconstruct the whole object.

Once a node holds `k` shards, it reconstructs the object and broadcasts an `ENOUGH` datagram (kind `3`) to halt in-flight tail transmissions, falling back to `STOP_SENDING(Redundant)` if datagrams are unavailable.

### Piece reservations, leases & inventory hints

Receivers admit at most one active inbound stream per shard index, park at most one alternate offer, and reject third-plus concurrent offers with `Closing`.
A `300 ms` proportional byte-rate lease evicts slow-trickling squatters so stalled streams cannot block healthy alternates.

Receivers also emit compact routing datagrams (kind `4`, `~73 B` on `"blocks"`) carrying epoch, sequence, `have` bitmask, and `busy` bitmask so neighbors select unheld, unbusy shards without an extra round trip.

## Limits & caveats

Advisory `have`/`busy` bitmasks are 64 bits wide, so inventory hints disable silently whenever `n = k + p > 64`.
Classical (`SHA-256`, 4-byte params) and PQAI (`Keccak-256`, 5-byte params) nodes reject each other's manifests and cannot share one topic.

Both `ENOUGH` and kind `4` inventory snapshots travel over lossy RFC 9221 datagrams, so correctness and completion rely on stream resets and reservations rather than guaranteed datagram delivery.

## Upcoming work

Follow-up work covers mixed-regime migration between `SHA-256` and `Keccak-256` topics, non-Reno QUIC congestion control for lossy meshes, and evaluation of [2D Reed-Solomon](03-2d-reed-solomon.md).

## Implementation notes

`broadcast/rs/` implements systematic RS encoding/decoding, Merkle proofs, and manifest validation; `broadcast/` (`reservation.go`, `wire.go`) implements `VerifiedCutThrough`, `300 ms` proportional leases, `ENOUGH`, and kind `4` inventory hints over the async drop-on-full datagram queue.

On `500`-node Shadow (`2.0 MiB`, `k = 16`, `p = 16`, `fm = 4`), receiver-steered RS delivers `499/499` at `2,110 ms` p99 (`5.1×` faster than stock `go-libp2p` `GossipSub`).

It cuts total wire bytes `-20.4%` vs. unsteered RS push and drops redundant verified shards from `8–9` (`p50`) / `17–19` (`p99`) to `0 / 0` (see [500-node Shadow & Tier-1 Simnet benchmarks](../07-benchmarks/01-shadow-and-simnet.md)).
