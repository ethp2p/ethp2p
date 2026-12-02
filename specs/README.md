# ethp2p specifications

ethp2p is a peer-to-peer networking stack purpose-built for Ethereum.
These documents specify ethp2p v2 as implemented today, one topic per file.
Folders are numbered in stack order, from foundations up, and files within a folder in reading order.
Each spec's `requires` front matter lists the specs it builds on.
Start with [Overview](00-foundations/01-overview.md) and [Conventions](00-foundations/02-conventions.md), and look terms up in [Terminology](00-foundations/03-terminology.md).
The reference Go API details live in package doc comments; rules for writing and editing specs are in [AGENTS.md](AGENTS.md).
All specifications in this directory are dedicated to the public domain under CC0 1.0 ([LICENSE](LICENSE)).

## Specs by area

### Foundations

| Spec | Status | Covers |
| ---- | ------ | ------ |
| [Overview](00-foundations/01-overview.md) | `implemented` | Layers, passive core stack, asymmetric fate sharing, and design principles |
| [Conventions](00-foundations/02-conventions.md) | `implemented` | Requirements language and byte notation |
| [Terminology](00-foundations/03-terminology.md) | `implemented` | Every defined term across foundations, transport, control, and broadcast |
| [Registries](00-foundations/04-registries.md) | `implemented` | Assigned ALPNs, protocol ids, control/broadcast kinds and frames, scheme ids, and ENR keys |
| [Identity](00-foundations/05-identity.md) | `implemented` | secp256k1 node keys, peer IDs, signature schemes, and stateless reset key derivation |
| [Outcome codes](00-foundations/06-outcome-codes.md) | `implemented` | Even stack codes, odd protocol codes, `CONNECTION_CLOSE`, and non-normative races |
| [ENR](00-foundations/07-enr.md) | `implemented` | EIP-778 v4 records, `"ethp2p"` capability flags, defensive ownership, and the `discv5` seam |

### Transport

One physical QUIC v1 connection per peer, optionally shared with stock `go-libp2p`, plus stream headers, framing, and RFC 9221 datagrams.

| Spec | Status | Covers |
| ---- | ------ | ------ |
| [QUIC and TLS](01-transport/01-quic-and-tls.md) | `implemented` | QUIC v1 + TLS 1.3 invariants, ALPN offer rules, certificates, presets (`Interop`, `Shadow`) |
| [Streams](01-transport/02-streams.md) | `implemented` | Stream headers, TLP frames, protocol intersection, bounded queues, and route-only `Peer.Stop` |
| [Connection lifecycle](01-transport/03-connection-lifecycle.md) | `implemented` | `HELLO` + `Admission`, `MaxPeers`, duplicate tie-breaking, ordered replacement, `CONNECTION_CLOSE` |
| [libp2p compatibility](01-transport/04-libp2p-compat.md) | `implemented` | `ethp2p_0p` / `ethp2p_0d` / `libp2p`, capacity decline, `ReleaseLibp2p`, asymmetric close, `compat/libp2p` |
| [Datagrams](01-transport/05-datagrams.md) | `implemented` | RFC 9221 protocol-prefixed datagrams, drop-on-overflow rings, and usage policy |

### Peering

| Spec | Status | Covers |
| ---- | ------ | ------ |
| [Peering](02-peering/01-peering.md) | `idea` | Duty-aware peer selection, composite scoring, supernode emergence, connection pooling |

### Broadcast

Self-contained whole-object and erasure-coded broadcast, protocol 1 on the stack.

| Spec | Status | Covers |
| ---- | ------ | ------ |
| [Broadcast framework](03-broadcast/01-broadcast-framework.md) | `implemented` | Topics, `AfterValidation` vs `VerifiedCutThrough`, pull `Delivery`, non-generic `Scheme`/`Session` SPI |
| [Broadcast protocol](03-broadcast/02-broadcast-protocol.md) | `implemented` | Kinds 0..3 (`Control`, `Object`, `Shard`, `Enough` datagram), RFC 9218 non-incremental priority, hard bounds |
| [Reed-Solomon scheme](03-broadcast/05-reed-solomon.md) | `implemented` | Domain-separated SHA-256 Merkle proofs, monotonic peer inventory, least-allocated-first dispatch |
| [RLNC scheme](03-broadcast/06-rlnc.md) | `proposed` | Random linear network coding baseline over Ristretto255 (comparison only; not deployed) |
| [Attestation propagation](03-broadcast/07-attestation-propagation.md) | `proposed` | Committee sizing and bandwidth analysis for 1M-validator attestation propagation |
| [Committee attestation broadcast](03-broadcast/08-committee-attestation.md) | `proposed` | Batched committee attestations and partial-message metadata reconciliation |

### Privacy

| Spec | Status | Covers |
| ---- | ------ | ------ |
| [Privacy](04-privacy/01-privacy.md) | `idea` | 2-hop mixnet, RLN spam resistance, proof of validator, decoy traffic |

### Control

Protocol 0, run once at the start of every native connection.

| Spec | Status | Covers |
| ---- | ------ | ------ |
| [Control protocol](05-control/01-control.md) | `implemented` | `HELLO + FIN` on uni stream 0, proto3 forward-compat, verified optional ENR, violations |

### Adoption

| Spec | Status | Covers |
| ---- | ------ | ------ |
| [Execution payloads](06-adoption/01-execution-payloads.md) | `proposed` | Propagating Ethereum execution payloads via `VerifiedCutThrough` RS shards and signed builder bids |

### Roadmap

Ideas that are not built, each with the problem and why it waits.

| Spec | Status | Covers |
| ---- | ------ | ------ |
| [Remembering legacy peers](09-roadmap/01-legacy-peers.md) | `idea` | Negative caching of legacy `libp2p`-only peers above the passive core stack |

## Status

Each spec's front matter carries a `status`: `implemented`, `proposed` (specified or draft design, not yet built), or `idea` (not yet specified or waiting on higher layers).
Specs describe implemented v2 behavior unless their status says otherwise.
