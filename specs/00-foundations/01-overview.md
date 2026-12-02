---
status: implemented
requires: []
---

# Overview

ethp2p is a peer-to-peer networking stack purpose-built for Ethereum.
It runs on QUIC v1 beside stock `go-libp2p`, sharing one UDP socket and one physical QUIC connection per peer, and carries Ethereum's broadcast traffic with self-contained whole-object and erasure-coded shard dissemination.
This document names the layers and the principles the other specs follow.
Notation and the meaning of MUST and SHOULD are in [Conventions](02-conventions.md); defined terms are in [Terminology](03-terminology.md).

## Layers

```text
broadcast            topics, schemes, shards, ENOUGH    03-broadcast
control protocol     HELLO + FIN                        05-control/01-control
streams & datagrams  headers, frames, RFC 9221          01-transport/02-streams, 05-datagrams
QUIC and TLS         ALPN profiles, credit, identity    01-transport/01-quic-and-tls
UDP socket           shared with libp2p (discv5 own)    01-transport/04-libp2p-compat, 00-foundations/07-enr
```

A connection starts with a QUIC v1 and TLS 1.3 handshake that negotiates an ALPN profile (`ethp2p_0p`, `ethp2p_0d`, or `libp2p`) and authenticates both peers by their identity keys ([Identity](05-identity.md)).
Each native ethp2p peer then sends `HELLO` followed immediately by FIN on its first unidirectional stream (protocol 0), announcing the protocols it serves and optionally its signed Ethereum Node Record ([ENR](07-enr.md)).
After local admission and duplicate tie-breaking commit, coexisting libp2p views are released, and every stream and RFC 9221 datagram names its protocol in its leading header while every reset and close carries an outcome code ([Outcome codes](06-outcome-codes.md)).
[Connection lifecycle](../01-transport/03-connection-lifecycle.md) follows one connection through these steps.

Peer discovery via `discv5` is intentionally an external sibling seam that imports only `identity` and `enr`, binds its own dedicated UDP socket, and feeds verified records into the passive stack ([ENR](07-enr.md)).

## Principles

**QUIC-native.**
The design uses QUIC's streams, credit, RFC 9218 stream priority, RFC 9221 datagrams and `CONNECTION_CLOSE` directly and does not abstract over transports.
Each layer knows what the layer below does.

**Passive core stack.**
The core stack owns protocol registration, `HELLO`, admission, deduplication, and stream/datagram demultiplexing without autonomous dial loops, retry timers, peer scoring, or embedded discovery.
Connection policy lives in the caller or opt-in helpers.

**No per-stream negotiation.**
A peer announces the protocols it serves once in `HELLO`, and each stream or datagram carries only one minimal uvarint protocol id, so opening a stream costs no round trip.
That matters at thousands of streams per slot.

**Object-specific broadcast.**
The broadcast protocol owns topic membership, admission, bounded pull delivery, and relay trust modes (`AfterValidation` and `VerifiedCutThrough`), while coding and piece verification sit behind a non-generic `Scheme`/`Session` SPI.

**Explicit outcomes.**
Every reset and `CONNECTION_CLOSE` carries a code in a defined namespace, so a peer can tell "unsupported", "refused", "timed out", "redundant" and "not interested" apart.

**Asymmetric fate sharing and route containment.**
Trimming or closing the coexisting `libp2p` view leaves the physical QUIC connection and active ethp2p traffic alive, while closing ethp2p ends the physical QUIC connection cleanly via `CONNECTION_CLOSE`.
Stopping one ethp2p protocol route (`Peer.Stop`) never closes the physical QUIC connection or disrupts other protocols.
