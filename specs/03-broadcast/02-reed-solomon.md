---
status: shipped
---

# Reed-Solomon & receiver-steered broadcast

Reed-Solomon broadcast (scheme ID `2`) splits large objects into erasure-coded shards, commits each shard under a Merkle root, and forwards a shard as soon as its proof verifies.
The receiver reserves shard indexes and steers senders with inventory hints, so neighbors do not stream the same shard twice.

## Motivation

An attester's uplink is finite.
A receiver needs `k` distinct shards, the mesh has more senders than that, and without steering several neighbors can choose the same shard index for the same receiver.

[EIP-7870](https://eips.ethereum.org/EIPS/eip-7870) recommends `25 Mbps` upload for attesters and records `15 Mbps` as the minimum it tested.
We plan against `25 Mbps`, which is a recommendation with a buffer, not a protocol bound.

Without steering the receiver downloads and verifies duplicates before it can reconstruct, and a slow sender can hold a shard slot open until the receiver resets its stream.
So the receiver, not the sender, decides what arrives next.

## Technical details

### Erasure coding & immediate shard forwarding

The origin encodes an object into `k = 16` data shards and `p = 16` parity shards by default, `n = 32` in total.
The code is systematic, so the first `k` shards hold the object's own bytes and any `k` verified shards reconstruct it ([RFC 5510](https://www.rfc-editor.org/rfc/rfc5510.html)).

The origin commits all `n` shard bodies under a domain-separated Merkle tree.
A shard header carries its index and an `O(log n)` authentication branch, so a receiver verifies the body against the root without holding the other bodies.

Classical manifests carry `4` parameter bytes: `k` and `n`, each a big-endian `uint16`.
The PQAI form appends a hash tag for `5` bytes, so a node cannot read a manifest under the wrong hash.

The tree uses SHA-256 ([FIPS 180-4](https://csrc.nist.gov/pubs/fips/180-4/upd1/final)) in the Classical regime and Keccak-256 ([Keccak](https://keccak.team/keccak_specs_summary.html)) in the PQAI regime.

A relay admits the manifest and the evidence before it reads the shard body, verifies the branch, and forwards the shard at once instead of waiting for the whole object.

Relay fan-out is `4` sends per shard index, counted as sends completed plus sends in flight.
The cap does not wait for acknowledgements, and the origin is not subject to it.

Once the receiver holds `k` verified shards it has what it needs: it cancels the readers still open, sends `ENOUGH` in datagram kind `3` so peers stop tail sends, and starts decoding.
`ENOUGH` rides [RFC 9221](https://www.rfc-editor.org/rfc/rfc9221.html) datagrams.

When the hint is lost, the extra shards still arrive, and the receiver answers each one it already holds with `STOP_SENDING(Redundant)` ([QUIC](https://www.rfc-editor.org/rfc/rfc9000.html#section-19.5)).

### Piece reservations, leases & inventory hints

For each shard index the receiver allows one active reader and parks one alternate offer.
A third concurrent offer for that index is rejected with `Closing`.

The active reader holds a `300 ms` lease scaled to the serve window.
The receiver derives a byte floor from the shard size and the time left, and a reader below the floor loses the slot to the parked alternate.

The receiver advertises inventory as `64`-bit `have` and `busy` masks plus an epoch and a sequence, in datagram kind `4`.
On topic `"blocks"` the payload is `72 B`: kind, length, the `6 B` topic, `32 B` object id, and a `32 B` snapshot.

A sender skips indexes the receiver has or is busy on.
The hint is advisory: nothing depends on it arriving.

## Limits & caveats

Above `n = 64` a mask cannot address a shard, so the receiver emits no snapshot and senders fall back to selection without hints.
Reservations still work; only the hint is lost.

Classical and PQAI manifests are deliberately incompatible, so one topic cannot mix SHA-256 and Keccak-256 roots.

Datagrams are lossy.
Completion rests on proof checks, reservations, and stream resets, never on a datagram arriving.

Random Linear Network Coding is out of scope: project policy excludes it because it is patent encumbered.

PeerDAS is a different construction.
It already codes each blob's row and assigns custody to columns, and `DataColumnSidecar` carries `kzg_commitments` and per-cell `kzg_proofs` ([consensus specs](https://github.com/ethereum/consensus-specs/blob/master/specs/fulu/das-core.md#datacolumnsidecar)).

A cross-blob parity shard has no commitment to verify against, which is the open problem for 2D Reed-Solomon, not an alignment with custody columns.

## Upcoming work

Follow-up work covers migration between SHA-256 and Keccak-256 topics, congestion control other than Reno for lossy meshes, and evaluation of [2D Reed-Solomon](03-2d-reed-solomon.md) as a separate scheme.

## Implementation notes

`broadcast/rs/` implements systematic RS encoding and decoding, the two Merkle hash regimes, manifest validation, and proof verification.

`broadcast/` (`reservation.go`, `wire.go`, `peer.go`) implements `VerifiedCutThrough`, indexed reader reservations, proportional leases, `ENOUGH`, `STOP_SENDING(Redundant)`, and kind `4` inventory hints over the async drop-on-full datagram queue.

On `500`-node Shadow (`2.0 MiB`, `k = 16`, `p = 16`, `fm = 4`), receiver-steered RS delivers `499/499` at `2,110 ms` p99 (`5.1×` faster than stock `go-libp2p` `GossipSub`).

It cuts total wire bytes `-20.4%` versus unsteered RS push and drops redundant verified shards from `8–9` (`p50`) / `17–19` (`p99`) to `0 / 0` (see [500-node Shadow & Tier-1 Simnet benchmarks](../07-benchmarks/01-shadow-and-simnet.md)).
