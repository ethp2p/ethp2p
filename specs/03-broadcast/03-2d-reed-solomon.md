---
status: proposal
---

# 2D Reed-Solomon (tensor)

> **Proposal: not implemented.**

Two-dimensional (tensor) Reed-Solomon broadcast extends systematic erasure coding into a row-and-column matrix so intermediate relays can synthesize local repair parity without reconstructing the entire object first.

## Motivation

One-dimensional [Reed-Solomon](02-reed-solomon.md) recovers an object from any `k` of `n` shards, but relays cannot generate fresh parity locally until they decode the full object.

Under severe packet loss or asymmetric multi-hop meshes, local row or column extension could lower tail latency while staying strictly patent-unencumbered under Ethereum's CROPS principles (Random Linear Network Coding is excluded due to patent encumbrances).

## Technical details

### Matrix geometry & local repair

Payload chunks are arranged into a `k_r × k_c` matrix extended independently along rows and columns using systematic Reed-Solomon codes, with cells committed under `SHA-256` or `Keccak-256` Merkle roots.

A relay that collects `k_r` cells in one column (or `k_c` cells in one row) can reconstruct missing cells along that axis and forward fresh parity before holding enough cells to decode the whole object.

### PeerDAS alignment

Aligning the 2D matrix layout with Ethereum PeerDAS custody columns allows execution blocks and data-availability blobs to share one verification geometry.

## Limits & caveats

Smaller 2D cells raise Merkle proof and stream-header overhead per byte of payload compared to 1D shards.
Waiting for a full row or column before synthesizing parity can also add hop delay relative to immediate 1D shard forwarding when packet loss is moderate.

## Upcoming work

Next work compares 2D RS head-to-head against receiver-steered 1D RS on `2.0 MiB` multi-hop and lossy topologies once QUIC congestion control moves beyond Reno.

As a kill criterion, abandon 2D RS if header/proof overhead or partial-axis latency fails to improve `p99` delivery or wire bytes by `>= 10%` over steered 1D RS in matched 500-node network simulations.

## Implementation notes

Not yet implemented in the reference Go stack.
Designed as a pluggable `broadcast/tensor/` scheme implementing the existing `broadcast.Scheme` and `broadcast.Session` interfaces alongside `broadcast/rs/`.
