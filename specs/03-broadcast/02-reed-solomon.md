---
status: shipped
---

# Reed-Solomon & receiver-steered broadcast

Reed-Solomon broadcast (scheme ID `2`) encodes an object into `n` shards under a Merkle root, any `k` of which reconstruct it, and relays forward each shard once its proof verifies.
To keep neighbors from sending it the same shard twice, a receiver accepts one stream per shard index and advertises which shards it has and which it is receiving.

## Motivation

A node receives shards from several neighbors at once, and each neighbor chooses which shard to send without knowing what the others chose.
When two choose the same index, the receiver pays for a full shard body that brings it no closer to `k`.

A duplicate of a shard already held is inexpensive, because the index travels in the stream head and the receiver stops the stream before the body.
The expensive duplicate is concurrent: two bodies for one index in flight together.

Only the receiver knows what it holds and what is already in flight to it, so the receiver arbitrates, at the cost of per-index state, a lease timer, and one datagram to every topic member per reservation change.
Random Linear Network Coding avoids the collision, since every coded piece is useful, but policy excludes it as patent encumbered.

## Technical details

```text
shard stream = varint(1) || varint(2) || SHARD_HEAD || body
piece header = index[2 BE] || siblings[32 * depth]
params       = k[2 BE] || n[2 BE] || [hash_tag = 1]
leaf   = H(0x00 || index[2] || body)
pad    = H(0x02 || index[2])          # n <= index < 2^depth
parent = H(0x01 || left || right)

bitmaps = epoch[8] || seq[8] || have[8] || receiving[8]
          # little-endian; bit i stands for shard index i
```

### Coding & commitment

The origin splits an object of `L` bytes into `k` data shards of `ceil(L / k)` bytes and derives `p` parity shards; the defaults are `k = 16` and `p = 16`.
The code is systematic: the data shards are the object itself, and any `k` of the `n = k + p` shards reconstruct it.

Each shard is a leaf of a Merkle tree padded to a power of two, and travels with its index and the `ceil(log2 n)` sibling hashes that authenticate it against the root: at `n = 32`, a `162 B` header on each `128 KiB` shard of a `2 MiB` object.

`H` is SHA-256 ([FIPS 180-4](https://csrc.nist.gov/pubs/fips/180-4/upd1/final)) in the Classical regime and Keccak-256 ([Keccak](https://keccak.team/keccak_specs_summary.html)) in the PQAI regime, whose manifests carry the extra tag byte.
A node rejects manifests of the other regime, and manifests whose `k` or `n` differ from its own configuration.

### Immediate forwarding

Every shard stream opens with `SHARD_HEAD` ([broadcast framework](01-framework-and-protocol.md)), which carries the manifest and the client's evidence; the client admits the object on its first stream, before any body is read.
A relay then forwards each shard as soon as its branch verifies, without waiting to hold `k`.

A relay forwards a shard to at most `4` peers by default, counting transfers completed and in flight; the origin is not capped.

On verifying its `k`th shard, a receiver resets its remaining inbound streams with `Closing`, sends `ENOUGH` (datagram kind `3`) to every topic member, and decodes.
A peer that receives `ENOUGH` cancels its transfers in flight for that object.

### Reservations & leases

A receiver reserves each shard index for one inbound stream and holds at most one further stream in standby, deciding from `SHARD_HEAD` before it reads a body:

| Condition on arrival | Response |
| --- | --- |
| Object already decoded or retired | `STOP_SENDING(Redundant)` (`3`), and `ENOUGH` is resent |
| Shard `i` already verified | `STOP_SENDING(Redundant)` (`3`) |
| Index `i` unreserved | The stream becomes active and its body is read |
| Index `i` reserved, no standby | The stream is held unread as standby |
| Index `i` reserved, standby present | `STOP_SENDING(Closing)` (`20`) |
| Scheme, `k`, `n`, or header length invalid; manifest conflicts | `STOP_SENDING(Refused)` (`2`) |

While a standby waits, the receiver checks every `300 ms` that the active stream has kept pace to complete the shard by its read deadline; one that falls behind is reset with `Closing` and the standby takes its place.
The standby also takes over when the active stream fails, and is reset with `Redundant` once the active stream's shard verifies.

### Have & receiving bitmaps

A receiver advertises two 64-bit bitmaps per object: `have`, the shards it has verified, and `receiving`, the indexes currently reserved.
It sends both to every topic member in datagram kind `4` each time a reservation opens or closes; on topic `"blocks"` the datagram is `72 B` after the protocol prefix.

A sender never sends a shard marked in `have`, and cancels a transfer in flight for one.
It defers shards marked in `receiving`, sending one only when no other shard is eligible, and discards a `receiving` bitmap after `350 ms`.

A sender ignores a datagram that is not newer by `(epoch, seq)`, that sets a bit at or above `n`, or that marks one shard in both bitmaps.

## Limits & caveats

The Merkle root authenticates each shard but not the code: nothing checks that the committed shards form a codeword.
A faulty origin can commit shards that decode to different objects depending on which `k` a node receives, and only the client's validation of the decoded object detects it.

This note does not specify the parity construction, so an independent implementation cannot yet reproduce a root from it.
`k`, `n`, and the hash are fixed per topic, and changing any of them requires every node to change together.

The lease acts only when a standby exists: a lone slow sender holds its index until the read deadline, the earlier of `10 s` and the end of the serve window.

The bitmaps cover `n <= 64`; above that none are sent and reservations operate alone.
Datagrams can be lost, so completion depends on proofs, reservations, and stream resets, never on a bitmap or `ENOUGH` arriving.

PeerDAS differs in construction: it extends each blob along its row, and its sidecars carry KZG commitments and cell proofs ([consensus specs](https://github.com/ethereum/consensus-specs/blob/master/specs/fulu/das-core.md#datacolumnsidecar)).
A parity shard across blobs has no commitment to verify against, the open problem for 2D Reed-Solomon.

## Upcoming work

Follow-up work covers migration between SHA-256 and Keccak-256 topics, congestion control other than Reno for lossy meshes, and evaluation of [2D Reed-Solomon](03-2d-reed-solomon.md) as a separate scheme.

## Implementation notes

`broadcast/rs/` implements coding, manifests, shard selection, and the bitmaps (`rs.go`) and the Merkle tree (`merkle.go`).
`broadcast/reservation.go` implements reservations and leases; the code names the `receiving` bitmap `busy`.

Parity is computed by `klauspost/reedsolomon` `v1.12.5`: the Backblaze JavaReedSolomon construction over `GF(2^8)` up to `256` shards and Leopard over `GF(2^16)` beyond, with shards padded to `64 B`.
The scheme caps `n` at `1,024` and coding memory at `128 MiB` per object.

On the `500`-node Shadow run (`2.0 MiB`, defaults), `RS steered` lowers `p99` from `2,407 ms` to `2,110 ms` and wire bytes by `20.4%` against `RS baseline` on the first message ([benchmarks](../07-benchmarks/01-shadow-and-simnet.md)).
Redundant verified shards fall from `8–9` at `p50` to `0`, counting fully verified bodies only.

No option in this tree selects the `RS baseline` arm, so the comparison cannot be rerun here.
The `GossipSub` arm (`D = 8`) reaches `p99` at `10,698 ms`, `5.1×` slower.
