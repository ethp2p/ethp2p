---
status: proposed
requires:
  - 01-broadcast-framework.md
  - ../01-transport/05-datagrams.md
---

# Committee attestation broadcast

Nothing in this document is implemented.
This draft proposes batched committee attestation dissemination and metadata reconciliation as a candidate protocol over ethp2p (combining compact RFC 9221 datagrams from [Datagrams](../01-transport/05-datagrams.md) for small ephemeral batches and metadata ticks with `broadcast/whole` streams where batches exceed single-packet MTU).
Notation and the meaning of MUST and SHOULD are in [Conventions](../00-foundations/02-conventions.md).

## Motivation

On the beacon chain, every epoch each validator votes once on an attestation committee for what it believes is the chain tip and justified checkpoint.
Disseminating individual votes over standard gossipsub is inefficient for two reasons:

1. There is no batching of multiple attestations, so `AttestationData` is duplicated for every vote instead of being sent once alongside a bitlist of attesting validator indices and their signatures.
2. Hash-based message IDs incur heavy `IHAVE` and `IWANT` overhead across 25% of connected peers; at 20 bytes per message ID, control receive bandwidth can rival the bandwidth of the attestations themselves.

This proposal addresses both issues via batched partial-message dissemination.
Signatures are NOT aggregated while forwarding within the subnet because overlapping validator bitlists cannot be safely aggregated into one BLS signature; only disjoint validator sets can be aggregated.

## Attestation broadcast using partial messages

A node participating in a committee subnet batches attestations with identical `AttestationData` before forwarding them to mesh peers, deduplicating `AttestationData` while keeping individual signatures separate.
For gossiping availability outside the eager mesh, nodes advertise `AttestationData` alongside a bitlist of all attesting validators held locally and an optional bitlist of missing validators requested from the peer.

## Data types

```python
class AttestationData(Container):
    slot: Slot
    index: CommitteeIndex
    beacon_block_root: Root
    source: Checkpoint
    target: Checkpoint

class BatchedAttestation(Container):
    attestation_data: AttestationData
    attestor_indices: Bitlist[MAX_VALIDATORS_PER_COMMITTEE]
    signatures: List[BLSSignature, MAX_VALIDATORS_PER_COMMITTEE]

class CommitteeAttestationPartsMetadata(Container):
    slot: Slot
    attestation_data: AttestationData
    available: Bitlist[MAX_VALIDATORS_PER_COMMITTEE]
    requests: Bitlist[MAX_VALIDATORS_PER_COMMITTEE]
```

A `BatchedAttestation` carries attestations from validators voting for the same `attestation_data`, with their committee positions set to `1` in `attestor_indices` and matching signatures ordered in `signatures`.
In `CommitteeAttestationPartsMetadata`, `available` marks the validator committee indices whose attestations the sender holds, and `requests` marks the indices the sender wants from the peer.

## Protocol

Nodes emit messages on a periodic `TICK_DURATION` cadence (recommended value: `20 ms`).
Because individual attestations are small, nodes eagerly push newly seen attestations to mesh peers:

1. Every `TICK_DURATION`, the node selects the set of newly seen attestations to forward to each mesh peer and SHOULD batch all attestations sharing the same `AttestationData` into a single `BatchedAttestation` (or MTU-sized chunks below `1,100` bytes when carried over RFC 9221 datagrams).
   The node SHOULD NOT send the same attestation twice to the same peer, and SHOULD NOT send `CommitteeAttestationPartsMetadata` to eager mesh peers.
2. When gossiping availability to non-mesh peers, the node sends one `CommitteeAttestationPartsMetadata` per unique `AttestationData` it holds.
3. On receiving `CommitteeAttestationPartsMetadata`, a node requests missing attestations via the `requests` bitlist (an empty `requests` bitlist requests nothing) and MAY include its own `available` bitlist in the same message.

**Fork safety.**
Nodes MUST NOT deduplicate by `(slot, committee_position)` alone: across forks, committee assignments depend on `attestation_data`, so the same `(slot, committee_position)` can correspond to different validators.

**Ephemeral requests.**
Requests carried in `CommitteeAttestationPartsMetadata` are not persistent; if a node cannot immediately satisfy a request on receipt, it SHOULD discard it rather than queueing it for later.

## Mapping onto ethp2p

In ethp2p, small `BatchedAttestation` batches and ephemeral `CommitteeAttestationPartsMetadata` ticks below `1,100` bytes fit the RFC 9221 datagram usage policy ([Datagrams](../01-transport/05-datagrams.md#usage-policy)), while larger batches exceeding one MTU can travel over `broadcast/whole` unidirectional streams.
Peer scoring and ethp2p protocol ID assignment remain open.
