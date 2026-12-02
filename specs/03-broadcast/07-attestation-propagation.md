---
status: proposed
requires:
  - 01-broadcast-framework.md
  - ../01-transport/05-datagrams.md
---

# Attestation propagation

Nothing in this document is implemented.
This draft analyzes bandwidth and committee sizing for disseminating one million Ethereum validator attestations across 10,000 beacon nodes, motivating compact batched committee protocols ([Committee attestation broadcast](08-committee-attestation.md)) and small-message propagation over ethp2p RFC 9221 datagrams ([Datagrams](../01-transport/05-datagrams.md)) or `broadcast/whole` topics ([Broadcast framework](01-broadcast-framework.md)).

## Goal

Reduce one-million-validator attestation propagation time to 10–20 seconds in total.
That enables 2–3 slot finality and can be adopted as-is in a chain where the availability chain is decoupled from the finality chain.

## Layer 1: validators attesting to a block

Assume 1,000,000 validators and 10,000 beacon nodes, with `num_committees` committees and `committees_per_beacon_node` committees subscribed per beacon node.

Total data sent in the network is roughly:

```text
total_data_per_committee = (num_validators / num_committees)
                         * ((num_beacon_node * committees_per_beacon_node) / num_committees)
                         * (forwarding_factor * attestation_size)

total_data = total_data_per_committee * num_committees
           = num_validators * forwarding_factor * attestation_size
             * ((num_beacon_node * committees_per_beacon_node) / num_committees)

total_data_per_beacon_node = total_data / num_beacon_nodes
                           = num_validators * attestation_size * forwarding_factor
                             * (committees_per_beacon_node / num_committees)
```

In this layer nodes are bandwidth-limited.
Assume 1,000,000 validators, `num_committees = 128`, `committees_per_beacon_node = 1`, `attestation_size = 200` bytes, and `forwarding_factor = 8`:

```text
1M * 200 * 8 * (1 / 128) ~= 12.5 MB
12.5 MB * 8 / 25 Mbps = 4 seconds
```

Total transmit time per node under these parameters is roughly 4 seconds.

- Increasing `num_committees` reduces total data per beacon node because fewer validators attest per committee.
- Committee count has an upper bound so each committee remains well-connected:

```text
num_nodes_in_committee = num_beacon_nodes * committees_per_beacon_node / num_committees >= 64
```

- Doubling `num_committees` while halving `committees_per_beacon_node` leaves per-node bandwidth unchanged, so keeping a single committee per beacon node yields denser aggregations (twice as many validators aggregated in one committee).
- The simulation results below indicate that roughly 8,000 validators can be aggregated in Layer 1, preserving a two-layer design where Layer 1 aggregates within a committee and Layer 2 disseminates aggregates on the global aggregation topic.

### Simulation numbers

```text
Run A — partial_512_f4000_d8_d4_v2 (mesh 512, fanout 4000/topic × 2 topics, 4000 attestors/topic)

┌───────────────────────┬────────────────┬─────────────────┐
│                       │      D=8       │ D=4 (ihave off) │
├───────────────────────┼────────────────┼─────────────────┤
│ p50 time-to-95%       │ 1120 ms        │ 1164 ms         │
├───────────────────────┼────────────────┼─────────────────┤
│ p90                   │ 1366 ms        │ 1220 ms         │
├───────────────────────┼────────────────┼─────────────────┤
│ max                   │ 4197 ms        │ 1654 ms         │
├───────────────────────┼────────────────┼─────────────────┤
│ sent / mesh node      │ ~33 MB         │ ~12 MB          │
├───────────────────────┼────────────────┼─────────────────┤
│ peak sent super / reg │ ~90 / ~43 Mbps │ ~32 / ~27 Mbps  │
└───────────────────────┴────────────────┴─────────────────┘

Run B — partial_80_f8000_d8_d4_1topic_v2 (mesh 80, fanout 8000, 1 topic, 8000 attestors)

┌───────────────────────┬────────────────┬─────────────────┐
│                       │      D=8       │ D=4 (ihave off) │
├───────────────────────┼────────────────┼─────────────────┤
│ p50 time-to-95%       │ 1047 ms        │ 1064 ms         │
├───────────────────────┼────────────────┼─────────────────┤
│ p90                   │ 1173 ms        │ 1128 ms         │
├───────────────────────┼────────────────┼─────────────────┤
│ max                   │ 1408 ms        │ 1247 ms         │
├───────────────────────┼────────────────┼─────────────────┤
│ sent / mesh node      │ ~33 MB         │ ~12 MB          │
├───────────────────────┼────────────────┼─────────────────┤
│ peak sent super / reg │ ~83 / ~34 Mbps │ ~30 / ~33 Mbps  │
└───────────────────────┴────────────────┴─────────────────┘
```

### Open analysis question

In these simulations, observed propagation times are around 1 second even where naive transmit-time estimates suggest roughly 2 seconds.
Three factors likely explain the gap:

1. Nodes do not forward back to the peer they received an attestation from, lowering effective forwarding factor below mesh degree.
2. Multiple peers can contribute attestations within one partial-message tick.
3. Deduplicating `AttestationData` via batching ([Committee attestation broadcast](08-committee-attestation.md)) substantially reduces wire bytes per attestation.

## Mapping onto ethp2p

Small unaggregated attestations and compact `BatchedAttestation` frames below `1,100` bytes fit ethp2p's RFC 9221 datagram usage policy ([Datagrams](../01-transport/05-datagrams.md#usage-policy)), eliminating per-attestation stream setup and head-of-line blocking, while larger committee batches can use `broadcast/whole` (`AfterValidation`).
Exact protocol numbers, datagram framing, and mesh-scoring rules remain open for future specification.
