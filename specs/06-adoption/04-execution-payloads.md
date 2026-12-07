---
status: proposal
---

# Execution payloads over Reed-Solomon

> **Proposal: not implemented.** (Underlying Reed-Solomon broadcast and immediate shard forwarding are shipped; Ethereum consensus-layer bid binding and slot lifecycle rules are not.)

Disseminating Ethereum execution payloads over Reed-Solomon with immediate shard forwarding binds each shard stream to a signed ePBS builder bid or proposer commitment so relays forward verified shards as soon as their proofs check out rather than waiting to reconstruct the full payload.

## Motivation

Store-and-forward gossip requires every relay hop to download and validate an entire execution payload before emitting the first byte.

For `2 MiB` and larger payloads traversing multi-hop meshes over `25 Mbps` home-staker uplinks, waiting to receive and validate the whole payload at each hop compounds per-hop transfer times against slot attestation deadlines, whereas immediate shard forwarding pipelines verification and forwarding at single-shard granularity.

## Technical details

### Signed bid binding & two-stage gate

Each coded shard header carries a compact signed ePBS builder bid (or proposer commitment) binding `(slot, object_id, rs_merkle_root, object_length)` in its pre-body evidence field.

Before reading a shard body, the relay verifies the builder or proposer signature and confirms that the signed Merkle root matches the offer's coding commitment; it then checks the shard's `O(log n)` Merkle proof and forwards the shard immediately under [broadcast immediate shard forwarding](../03-broadcast/01-framework-and-protocol.md).

### Slot-bound lifecycle

Admission pins the object's serve window to the slot attestation cutoff, and slot advancement retires stale payloads immediately (rejecting late shards with `Redundant`).
Full execution validation runs asynchronously on reconstructed objects via bounded pull delivery.

## Limits & caveats

Immediate shard forwarding is safe only if the signed bid commits directly to the Reed-Solomon Merkle root; a header-only signature lets an attacker forge arbitrary shards under unauthenticated roots and amplify junk across the mesh.

Running execution payloads over Reed-Solomon alongside legacy GossipSub during transition also requires bounding duplicate relay bandwidth and per-slot builder equivocation.

## Upcoming work

Open questions include whether ePBS builder bids embed the 32-byte RS Merkle root directly or sign a companion commitment wrapper, how pre-body admission bounds per-slot equivocation, and how parallel GossipSub/RS topics transition.

As a kill criterion, do not enable immediate shard forwarding if builder bids commit only to an execution header without binding the RS Merkle root.

## Implementation notes

Not yet implemented in the reference Go stack.
Builds directly on `broadcast/rs/` (`RelayMode = VerifiedCutThrough`), `TopicConfig.Admit` (`Offer.Evidence` vs. `Offer.Commitment`), off-actor `Session.Verify`, `Topic.Retire`, and pull `Topic.Receive` + `Delivery.Accept/Reject`.
