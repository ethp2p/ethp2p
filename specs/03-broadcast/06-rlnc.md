---
status: proposed
requires:
  - 01-broadcast-framework.md
  - 05-reed-solomon.md
---

# RLNC scheme

Nothing in this document is implemented in ethp2p v2.
The messages, rules and configuration below are a proposal for comparative benchmarking only; field numbers and layouts are illustrative.

This document proposes a Random Linear Network Coding (RLNC) scheme for comparative benchmarking against [Reed-Solomon](05-reed-solomon.md); RLNC is patent-encumbered and is not a candidate for deployment in ethp2p.
The origin partitions an object into generations and sends random linear combinations of each.
A relay can recode: instead of forwarding the pieces it received, it emits fresh random linear combinations of what it holds, so every outbound piece is innovative with high probability regardless of what the peer already has, removing the coupon collector effect RS works around.
The cost is twofold: each piece carries a coefficient vector, increasing per-piece overhead, and a recoded piece cannot be verified against a precomputable SHA-256 Merkle root, so one malicious piece with valid structure corrupts a generation's basis and is detected only at decode unless homomorphic commitments (such as KZG or Pedersen) are added.
The `Scheme`, `Session`, and optional `Routing` SPI are in [Broadcast framework](01-broadcast-framework.md).
Notation and the meaning of MUST and SHOULD are in [Conventions](../00-foundations/02-conventions.md); defined terms (generation, basis, coefficient vector, rank, recoding, have-list) are in [Terminology](../00-foundations/03-terminology.md).
Where the text says a rule is proposed, no code follows it.

```text
   Origin                           Relay                          Peer
     |-- Shard (gen, vector|data) -->|                              |
     |                               |-- Shard (recoded) ---------->|
     |<-- Routing (gen, rank) -------|<-- Routing (gen, rank) ------|
```

A relay holds a basis per generation, recodes on demand, and advertises its per-generation ranks in a `Routing` snapshot so peers stop sending a generation once it reaches full rank.

## Wire format

```text
scheme_params    = uint16_be(num_generations) || uint16_be(generation_size)
piece_header     = uint16_be(generation) || coefficients[generation_size * 32]
raw_shard        = coded_data
routing_snapshot = HaveList       # carried via optional Routing snapshots (for example, RFC 9221 datagrams)
```

Arithmetic is over Ristretto255 scalars: 253-bit field elements of 32 canonical bytes.
Payload bytes are packed in 31-byte groups so every scalar is canonical on decode, adding about 3% size overhead.

```protobuf
// PROPOSED. Field numbers are illustrative.
message HaveList {
  message Entry {
    uint32 generation = 1;
    uint32 rank = 2;          // size of the sender's basis for the generation
  }
  repeated Entry entries = 1; // one per generation where the sender has progressed
}
```

| Field | Type | Constraint |
| ----- | ---- | ---------- |
| `num_generations`, `generation_size` | `uint16_be` | MUST be `>= 1` and bounded before allocation. |
| `generation` | `uint16_be` | MUST be `< num_generations`. |
| `coefficients` | `generation_size` scalars | MUST contain exactly `generation_size` canonical 32-byte Ristretto255 scalars. |
| `HaveList.Entry.generation` | `uint32` | MUST be `< num_generations`. |
| `HaveList.Entry.rank` | `uint32` | MUST be `<= generation_size`. |

Proposed configuration:

| Field | Proposed default | Effect |
| ----- | ---------------: | ------ |
| `NumChunks` | 8 | Basis piece count when `TargetChunkSize` is 0 (one generation). |
| `NumChunksPerGeneration` | 8 | Generation size. Larger values lengthen coefficient vectors. |
| `TargetChunkSize` | 16384 | Target bytes per piece; when nonzero, generations are derived from object length. |
| `OriginRedundancy` | 16 | Multiplier for pre-computed redundancy at the origin. |
| `ForwardMultiplier` | 4 | Forward budget per accepted piece. |

## Behavior

These rules are proposed.

**Encoding.**
The origin derives `num_generations`, `generation_size`, and piece size from the configuration and `obj_len`, and zero-pads the object to fill all generations evenly.
It produces one basis piece per position in each generation with a standard-basis coefficient vector, plus pre-computed random linear combinations; basis pieces are served first, then pre-computed redundancy, then on-demand recoding.

**Validating a piece.**
Without homomorphic commitments, `Session.Verify` is structural only (canonical scalars and exact length).
A piece with valid structure and garbage data enters the basis and corrupts the generation, detectable only at decode—so RLNC without homomorphic commitments MUST NOT run in `VerifiedCutThrough` mode.
A piece whose coefficient vector is linearly dependent on the basis does not raise the rank and yields `VerdictRedundant`.

**Have-lists (`Routing` SPI).**
A node emits an updated `HaveList` snapshot whenever an accepted piece raises a generation's rank (for example, as an idempotent RFC 9221 datagram).
The snapshot reveals rank only, not which linear combinations the peer holds, because a fresh random combination is innovative with high probability while the peer is below full rank.
A receiver records the peer's rank per generation and stops offering any generation where the peer reached full rank.

**Dispatching.**
For each peer that has not completed, `Next(to)` picks the eligible generation with the lowest dispatch count for that peer and emits a fresh recoded piece (or basis piece at the origin).
A generation is eligible for a peer when the peer's rank is below full, the node holds rank >= 1 in that generation, the generation's forward budget is positive (or the node has decoded), and the interaction bound is not reached.

**Forward budget and interaction bound.**
Each accepted inbound piece adds `ForwardMultiplier` units to that generation's relay budget; each confirmed write spends one unit.
For each `(peer, generation)`, counting pieces sent, in flight, and received from that peer and stopping once the count reaches local rank prevents recycling a peer's own subspace back to it.

**Decoding.**
When every generation reaches full rank, `Decode(ctx)` runs off-actor over frozen generation bases, back-substitutes, concatenates generations, and trims to `obj_len`.

## Failure modes

This reasons about the proposal; no production code exists in ethp2p.

- **Pollution attack (corrupt piece).**
  A single malicious piece with a valid coefficient vector and corrupt data poisons a generation's basis and is detected only at decode.
  Safe `VerifiedCutThrough` deployment would require homomorphic commitments (KZG or Pedersen) carried in `Manifest.Commitment` and verified per piece against the coefficient vector.
- **Unbounded parameters.**
  `Scheme.Open` MUST bound `num_generations`, `generation_size`, and piece size before allocating bases.
- **Disclosure.**
  A have-list reveals per-generation ranks; a full-rank have-list on first update identifies the origin.

## Rationale

**Comparison point only.**
RLNC is documented here strictly as an analytical and simulation comparison baseline against [Reed-Solomon](05-reed-solomon.md); patent encumbrance precludes deployment under ethp2p's CROPS principles.

**Optional `Routing` SPI.**
Keeping `Routing` (`Snapshot`, `Observe`) as an optional interface in `broadcast` allows out-of-tree experimental schemes such as RLNC to plug in without burdening `broadcast/whole` or `broadcast/rs` with routing overhead.

## Reference implementation

Not implemented in ethp2p v2.
An out-of-tree module may implement `broadcast.Scheme`, `broadcast.Session`, and `broadcast.Routing` without modifying `broadcast`.
