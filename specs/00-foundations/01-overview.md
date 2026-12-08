---
status: shipped
---

# Overview & architecture

`ethp2p` is a QUIC-native peer-to-peer networking stack built for Ethereum consensus and execution clients.
Its layers align with Ethereum's slot clock, patent-unencumbered CROPS principles, and incremental coexistence with existing libp2p deployments.

## Motivation

Ethereum nodes carry multi-megabyte blocks, data-availability blobs, and post-quantum proofs across home-staker links, where [EIP-7870](https://eips.ethereum.org/EIPS/eip-7870) recommends `25 Mbps` upload for attesters and records `15 Mbps` as the minimum it tested.

A protocol string on every stream, peer policies split across separate networking managers, and whole-object forwarding across gossip meshes add header bytes, duplicate traffic, and multi-hop latency within tight slot deadlines.

## Technical details

```text
Client / Adoption   slot clock, peer book, libp2p facade
Workloads           broadcast, RPC, reconcile, XOR-PIR
Scheduling          consensus spans, uplink budget, regimes
Core stack          HELLO intersection, admission, stream mux
Transport & ID      QUIC v1, TLS 1.3, hybrid KEX, ENR
Wire & framing      minimal varint headers, TLP, outcomes
```

### Layered boundaries

`ethp2p` splits networking into six layers while leaving the consensus clock, peer selection, and eviction policy entirely with the client.

Each peer sends its protocol ID set once in [HELLO](../01-transport/03-hello.md), and both compute the same shared set, so every later stream or datagram starts with an unsigned varint protocol ID prefix ([unsigned varint](https://github.com/multiformats/unsigned-varint)).

### Coexistence, scheduling & dissemination

Dual-stack peers run native `ethp2p` and legacy libp2p traffic over one UDP socket and one physical QUIC connection, allowing gradual upgrades without a flag day.

[Spans and budgets](03-spans-and-budgets.md) propagate slot deadlines, live RFC 9218 stream urgency, and one shared uplink cap across all workloads.
[Broadcast](../03-broadcast/01-framework-and-protocol.md) separates store-and-forward validation from erasure-coded immediate shard forwarding.

## Limits & caveats

Peer discovery stays outside the core transport and stack; clients feed signed [ENRs](05-enr.md) from an external discovery layer.

Protocol `0` (control), `1` (broadcast), and `19` (libp2p multistream prefix) are globally fixed, whereas the IDs for RPC, set reconciliation, oblivious pull, and host facades are assigned by deployment configuration and must match on both sides.

## Upcoming work

Planned additions include external [Discovery v5](../02-peering/02-discovery-v5.md) integration, [2D Reed-Solomon](../03-broadcast/03-2d-reed-solomon.md), [anonymous broadcast](../05-privacy/02-anonymous-broadcast.md), and the end-to-end [PQAI roadmap](../08-pqai/01-roadmap.md).

## Implementation notes

The root Go module `github.com/ethp2p/ethp2p` (`Go 1.27`, `quic-go v0.64.1`) implements `ethp2p`, `transport`, `identity`, `enr`, `wire`, `frame`, `schedule`, `broadcast`, `reqresp`, `reconcile`, `obliviouspull`, and `peering` with zero `go-libp2p`, `simnet`, or `log/slog` dependencies.

A separate module `compat/libp2p` (`compat/libp2p`, `compat/libp2p/stackhost`) wraps stock `go-libp2p v0.51.0` without forks.

Bare `ethp2p.Stack`, `peering.Book`, `reqresp`, `reconcile`, and `obliviouspull` spawn zero idle goroutines on construction.

Active loops start only when launching a `transport.Endpoint` (accept loop; `Interop()` adds a `15 s` keepalive), `broadcast.Engine` (accept worker), `Engine.Join` (per-topic actor), or deadline-bearing `schedule.Span` (`context.WithDeadline`).
