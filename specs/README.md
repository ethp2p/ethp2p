# ethp2p engineering notes

`ethp2p` is a QUIC-native peer-to-peer networking stack purpose-built for Ethereum.
This directory holds 27 engineering notes (`20` `shipped`, `7` `proposal`) organized in stack order from foundations through PQAI (Post-Quantum & AI) roadmap work.

House rules live in [AGENTS.md](AGENTS.md); all documents are dedicated to the public domain under CC0 1.0 ([LICENSE](LICENSE)).
The [approved outline](OUTLINE.md) sets the scope and placement of notes in the website’s two-column tree.
The index below lists the current notes.

## Foundations (`5/5` shipped)

| Note | Status | Covers |
| --- | --- | --- |
| [Overview & architecture](00-foundations/01-overview.md) | `shipped` | Vertical stack map, EIP-7870 frugality, CROPS, passive vs. active layers |
| [Identity & cryptographic regimes](00-foundations/02-identity-and-profiles.md) | `shipped` | `secp256k1` wire identity, Classical vs. PQAI policy regimes, hash-commitment primitives |
| [Spans & uplink budgets](00-foundations/03-spans-and-budgets.md) | `shipped` | Consensus-timed spans, priority classes `0..7`, shared exact-bit uplink budgeting |
| [Wire framing & outcome codes](00-foundations/04-wire-and-outcomes.md) | `shipped` | Minimal unsigned varint headers, TLP frames, even stack vs. odd protocol outcome codes |
| [ENR & peer addressing](00-foundations/05-enr.md) | `shipped` | `<= 300 B` v4 ENRs, `"ethp2p"` capability bitmask, live `HELLO` record refresh |

## Transport (`5/5` shipped)

| Note | Status | Covers |
| --- | --- | --- |
| [QUIC v1, TLS 1.3 & hybrid key exchange](01-transport/01-quic-and-tls.md) | `shipped` | QUIC v1, libp2p cert binding, ALPN negotiation, downgrade-safe `X25519MLKEM768` |
| [Streams & RFC 9218 priorities](01-transport/02-streams-and-priorities.md) | `shipped` | Zero-negotiation mux, non-incremental RFC 9218 priorities, span urgency preemption, bounds |
| [HELLO & protocol intersection](01-transport/03-hello.md) | `shipped` | First uni stream `HELLO + FIN`, ascending protocol intersection, verified ENR |
| [Connection lifecycle & events](01-transport/04-connection-lifecycle.md) | `shipped` | Coalesced dialing, duplicate tie-breaking, post-admission handoff, generation-fenced events |
| [RFC 9221 datagrams](01-transport/05-datagrams.md) | `shipped` | Protocol-prefixed demux, `1,152 B` budget, `ENOUGH` & Reed-Solomon routing hints |

## Peering (`1/2` shipped)

| Note | Status | Covers |
| --- | --- | --- |
| [Client-owned peer book & diversity](02-peering/01-peer-book.md) | `shipped` | Client-owned peer table, 128-bit subnet masks, deterministic planning, ASN/IP diversity |
| [Discovery v5](02-peering/02-discovery-v5.md) | `proposal` | External Discovery v5 seam on a dedicated UDP socket feeding the client peer book |

## Broadcast (`2/3` shipped)

| Note | Status | Covers |
| --- | --- | --- |
| [Broadcast framework & wire protocol](03-broadcast/01-framework-and-protocol.md) | `shipped` | Topics, store-and-forward vs. immediate shard forwarding, pull delivery, pluggable schemes, kinds `0..4` |
| [Reed-Solomon & receiver-steered broadcast](03-broadcast/02-reed-solomon.md) | `shipped` | Erasure coding, Merkle proofs, `300 ms` piece leases, kind `4` inventory hints |
| [2D Reed-Solomon (tensor)](03-broadcast/03-2d-reed-solomon.md) | `proposal` | Patent-unencumbered 2D Reed-Solomon scheme (RLNC rejected under CROPS) |

## RPC & sync (`2/2` shipped)

| Note | Status | Covers |
| --- | --- | --- |
| [Zero-negotiation request/response RPC](04-rpc-and-sync/01-reqresp.md) | `shipped` | Numeric `(method, version)` bidi RPCs, pre-allocation caps, status vs. reset separation |
| [GF(2^64) BCH set reconciliation](04-rpc-and-sync/02-reconcile.md) | `shipped` | `8×t` PinSketch over `GF(2^64)`, epoch-salted elements, bounded-difference aliasing caveat |

## Privacy (`1/2` shipped)

| Note | Status | Covers |
| --- | --- | --- |
| [4-peer XOR-PIR oblivious pull](05-privacy/01-oblivious-pull.md) | `shipped` | Replicated-matrix XOR-PIR with embedded Merkle proofs & 1-RTT odd-parity probe |
| [Anonymous broadcast exploration](05-privacy/02-anonymous-broadcast.md) | `proposal` | 2-hop stripe entry over native streams vs. straggler-sensitive `CodedDC` pods |

## Adoption (`2/4` shipped)

| Note | Status | Covers |
| --- | --- | --- |
| [Shared-socket libp2p coexistence](06-adoption/01-libp2p-coexistence.md) | `shipped` | Single UDP/QUIC coexistence, asymmetric fate sharing, `ethp2p_0p` vs. `ethp2p_0d` |
| [Stock GossipSub & RPCs over ethp2p](06-adoption/02-stackhost-gossipsub.md) | `shipped` | Native-backed libp2p host facade, length-prefixed framing, zero negotiation RTT |
| [Prysm zero-diff sync shim](06-adoption/03-prysm-shim.md) | `proposal` | Thin, zero-edit consensus sync adapter mounting GossipSub/RPCs and Reed-Solomon broadcast |
| [Execution payloads over Reed-Solomon](06-adoption/04-execution-payloads.md) | `proposal` | ePBS builder bid evidence binding & immediate-forwarding RS slot rollout |

## Benchmarks (`2/3` shipped)

| Note | Status | Covers |
| --- | --- | --- |
| [500-node Shadow & Tier-1 Simnet benchmarks](07-benchmarks/01-shadow-and-simnet.md) | `shipped` | `500n` `2.0 MiB` RS vs. GossipSub, `100n` smokes, Simnet `333/333` fault-free matrix |
| [Faulty-mesh resilience & loss-churn ceiling](07-benchmarks/02-fault-gates-and-churn.md) | `shipped` | `15%`-faulty mesh + `0.5%` loss + churn gate & `mesh-12-loss2-churn` Reno ceiling |
| [Hostile-wire fuzzing & allocation budgets](07-benchmarks/03-fuzz-and-alloc-budget.md) | `proposal` | Continuous wire-parser fuzzing & CI per-operation allocation gates |

## PQAI (`0/1` shipped)

| Note | Status | Covers |
| --- | --- | --- |
| [PQAI (Post-Quantum & AI) roadmap](08-pqai/01-roadmap.md) | `proposal` | Classical -> PQAI transition map separating shipped primitives from unbuilt proposals |
