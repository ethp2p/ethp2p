---
status: proposed
requires:
  - ../03-broadcast/01-broadcast-framework.md
  - ../03-broadcast/02-broadcast-protocol.md
  - ../03-broadcast/05-reed-solomon.md
---

# Execution payloads

Nothing in this document is implemented at the Ethereum consensus-layer integration level.
While ethp2p v2 implements self-contained Merkle-verified Reed-Solomon shards, `SHARD_HEAD.evidence`, and `VerifiedCutThrough` relaying, binding an Ethereum builder bid or proposer signature to `Offer.Commitment` and defining slot-level CL lifecycle rules remain proposed.
All Ethereum-specific rules below are proposed.

Execution payloads currently travel over gossipsub, a store-and-forward protocol: every hop must receive, decode, and validate the whole payload before forwarding the first byte, so latency scales linearly with hop count and payload size.
As gas limits and blob/payload sizes grow toward multiple megabytes, store-and-forward misses tight slot deadlines (`sim/BAKEOFF.md` demonstrates that 2 MiB `AfterValidation` store-and-forward achieves 0–71% deadline hit rate across multi-hop and constrained-uplink topologies, whereas `VerifiedCutThrough` RS achieves 100%).
This document proposes propagating execution payloads over an ethp2p v2 broadcast topic ([Broadcast framework](../03-broadcast/01-broadcast-framework.md)) configured with `broadcast/rs` ([Reed-Solomon](../03-broadcast/05-reed-solomon.md)) and `RelayMode = VerifiedCutThrough`: each self-contained `Shard` stream carries the 32-byte RS Merkle root (`commitment`), an `O(log n)` shard inclusion proof, and a compact signed builder bid or proposer commitment in `SHARD_HEAD.evidence`.
Notation and the meaning of MUST and SHOULD are in [Conventions](../00-foundations/02-conventions.md); defined terms are in [Terminology](../00-foundations/03-terminology.md).

```text
   Builder                      Relay                                  Proposer / Node
     |-- Shard(commitment, evidence=signed_bid, proof, shard) -->|        |
     |                          |  Admit(signed_bid -> commitment)        |
     |                          |  Session.Verify(Merkle proof)           |
     |                          |-- Shard (unchanged, cut-through) ------>|
     |<-- ENOUGH datagram ------|<-- ENOUGH datagram ---------------------|
```

## Wire format

Execution payloads reuse the v2 broadcast `Shard` (`kind = 2`) and `Enough` (`kind = 3`) wire formats directly ([Broadcast protocol](../03-broadcast/02-broadcast-protocol.md)):

| Field in `SHARD_HEAD` | Proposed Ethereum mapping | Constraint |
| --------------------- | ------------------------- | ---------- |
| `topic_id` | Execution payload topic for current fork digest | `<= 128` bytes. |
| `object_id` | Execution payload root / block hash (32 bytes) | Content identifier. |
| `commitment` | 32-byte domain-separated SHA-256 RS Merkle root | Committed to by `evidence`. |
| `scheme_id` | `2` (`broadcast/rs`) | Fixed for RS. |
| `scheme_params` | `uint16_be(k) \|\| uint16_be(n)` (e.g. `k = 16, n = 32`) | Fixed per payload size class. |
| `evidence` | Signed builder bid or proposer commitment committing to `(slot, object_id, commitment, obj_len)` | `<= 16 KiB`; SHOULD stay small so `SHARD_HEAD` fits comfortably in one packet. |
| `piece_header` | `uint16_be(shard_idx) \|\| merkle_proof[depth * 32]` | Verified against `commitment` off-actor. |

## Behavior

**Two-layer authentication for `VerifiedCutThrough`.**
To safely enable `VerifiedCutThrough` without allowing unauthenticated spam amplification:

1. **Offer admission (`TopicConfig.Admit`):** On the first shard for an unknown `object_id`, the consensus client verifies `Offer.Evidence` against the active slot's authorized builder or proposer key and checks that the signed commitment equals `Offer.Commitment` and `Offer.Size` is within slot limits.
   Invalid evidence returns `broadcast.Invalid(err)` (`FaultBadOffer`), refusing the stream before reading any shard bytes.
2. **Per-shard proof verification (`Session.Verify`):** Every shard's domain-separated SHA-256 Merkle inclusion proof is verified against `Offer.Commitment` off-actor before the shard enters session state or is cut-through relayed.
   Tampered shards trigger `FaultBadPieceProof` and are never forwarded.

Because ethp2p v2 RS already uses a constant 32-byte Merkle root plus `O(log n)` inclusion proofs instead of a linear list of per-shard hashes, `SHARD_HEAD` stays compact even at large `n` and requires zero separate preamble stream or parked-stream buffering.

**Session lifetime and retirement.**
`Admit` returns `serveUntil` bound to the slot's attestation deadline.
Once a slot advances or a conflicting canonical payload wins fork choice, the consensus client calls `Topic.Retire(object_id)` to cancel remaining outbound shards immediately and suppress late arrivals with `Redundant`.

**Full validation via pull delivery.**
Once `k` verified shards decode the full execution payload, the consensus client pulls `*Delivery` from `Topic.Receive(ctx)`, runs full state/payload validation, and calls `Delivery.Accept()` or `Delivery.Reject(err)`.

## Failure modes

This reasons about the proposal; Ethereum consensus integration is not yet implemented.

- **Header-only builder bid.**
  A bid that commits only to an execution header without committing to `Manifest.Commitment` (the RS Merkle root) does NOT make cut-through shard authentication sound; an adversary could forge shards under an unrelated root.
- **Equivocating authorized builder.**
  If an authorized builder signs two distinct `(object_id, commitment)` pairs for the same slot, relays' `Admit` callback MUST enforce per-slot equivocation bounds before admitting multiple sessions.
- **Late or expired payloads.**
  Bounding `serveUntil` to the slot deadline and calling `Topic.Retire` prevents expired payloads from consuming bandwidth in subsequent slots.

## Open questions

1. **Bid format commitment.**
   Whether the ePBS builder bid (or proposer header) embeds the 32-byte RS Merkle `commitment` directly or signs a lightweight wrapper carrying `(slot, block_hash, commitment, obj_len)`.
2. **Coexistence with gossipsub.**
   Parallel topic rollout vs fallback behavior across mixed ethp2p + stock `go-libp2p` validator fleets during transition.
3. **Parameter tuning across payload sizes.**
   Selecting `(k, n)` and `ForwardMultiplier` dynamically vs fixed tiers across 64 KiB, 256 KiB, 2 MiB, and larger future execution payloads.

## Reference implementation

Ethereum consensus-layer integration is not yet implemented.
The underlying transport, `broadcast`, and `broadcast/rs` Merkle shard layers are implemented and benchmarked in `sim/BAKEOFF.md`.
