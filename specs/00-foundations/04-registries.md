---
status: implemented
requires:
  - ../01-transport/02-streams.md
---

# Registries

Every number and name the specs assign, in one place.
Each table links to the spec that owns its entries; that spec defines what an entry means, and this page collects them so that two specs never assign the same value.
A spec that assigns a new value adds it here.

## Application protocol names

The ALPN identifiers a TLS 1.3 handshake negotiates ([QUIC and TLS](../01-transport/01-quic-and-tls.md)).

| Name | Meaning | Spec |
| ---- | ------- | ---- |
| `ethp2p_0p` | Dual or native ethp2p with `0x13` bidirectional prefix classification | [libp2p compatibility](../01-transport/04-libp2p-compat.md) |
| `ethp2p_0d` | Dual or native ethp2p with direction-partitioned streams (unidirectional = ethp2p, bidirectional = libp2p) | [libp2p compatibility](../01-transport/04-libp2p-compat.md) |
| `libp2p` | Stock `go-libp2p` connection with no ethp2p view | [libp2p compatibility](../01-transport/04-libp2p-compat.md) |

## Protocols

The protocol id that begins every ethp2p stream ([Streams](../01-transport/02-streams.md#stream-header)) and every RFC 9221 datagram ([Datagrams](../01-transport/05-datagrams.md)).
Protocols are the only registered, announced and negotiated unit.

| Id | Protocol | Spec |
| --: | -------- | ---- |
| 0 | control | [Control protocol](../05-control/01-control.md) |
| 1 | broadcast | [Broadcast framework](../03-broadcast/01-broadcast-framework.md) |
| 19 | reserved under `ethp2p_0p`: `0x13` begins every libp2p multistream-select stream | [libp2p compatibility](../01-transport/04-libp2p-compat.md) |

## Control frame types

The control protocol (protocol 0) defines no kinds; its sole frame type is `HELLO` (type 1), followed immediately by FIN ([Control protocol](../05-control/01-control.md)).

| Type | Name | Payload | Spec |
| ---: | ---- | ------- | ---- |
| 1 | `HELLO` | `Hello` (proto3) | [Control protocol](../05-control/01-control.md#hello) |

## Broadcast kinds and frame types

The broadcast protocol's kinds, written as a minimal uvarint immediately after protocol header `01` on every broadcast stream and datagram, and the frame types numbered within each stream kind ([Streams](../01-transport/02-streams.md#frames)).
This table is owned by [Broadcast protocol](../03-broadcast/02-broadcast-protocol.md).

| Protocol | Kind | Number | Carrier | Frame types / layout | Spec |
| -------- | ---- | -----: | ------- | -------------------- | ---- |
| broadcast (1) | control | 0 | Uni stream (`01 00`) | `SUB` (1), `UNSUB` (2) | [Broadcast protocol](../03-broadcast/02-broadcast-protocol.md#control-kind) |
| broadcast (1) | object | 1 | Uni stream (`01 01`) | `HEADER` (1), then raw body + FIN | [Broadcast protocol](../03-broadcast/02-broadcast-protocol.md#object-kind) |
| broadcast (1) | shard | 2 | Uni stream (`01 02`) | `SHARD_HEAD` (1), then raw shard + FIN | [Broadcast protocol](../03-broadcast/02-broadcast-protocol.md#shard-kind) |
| broadcast (1) | enough | 3 | RFC 9221 datagram (`01 03`) | `prefixed(topic_id) \|\| object_id[32]` | [Broadcast protocol](../03-broadcast/02-broadcast-protocol.md#enough-kind) |

## Broadcast scheme ids

The single-byte `scheme_id` carried inside `SHARD_HEAD` and returned by `Scheme.ID()` ([Broadcast framework](../03-broadcast/01-broadcast-framework.md)).

| Id | Scheme | Spec |
| --: | ------ | ---- |
| 1 | `whole` (whole-object baseline, `k=1, n=1`) | [Broadcast framework](../03-broadcast/01-broadcast-framework.md#coding-schemes) |
| 2 | `rs` (Reed-Solomon with domain-separated SHA-256 Merkle proofs) | [Reed-Solomon](../03-broadcast/05-reed-solomon.md) |

## ENR keys

Node record keys read and signed by ethp2p ([ENR](07-enr.md)).

| Key | Encoding | Meaning | Spec |
| --- | -------- | ------- | ---- |
| `id` | RLP byte string | Identity scheme; MUST be `"v4"` | [ENR](07-enr.md) |
| `secp256k1` | RLP byte string (33 bytes) | Compressed SEC1 public key | [Identity](05-identity.md) |
| `ip` | RLP byte string (4 bytes) | IPv4 address | [ENR](07-enr.md) |
| `ip6` | RLP byte string (16 bytes) | IPv6 address | [ENR](07-enr.md) |
| `quic` | Canonical RLP `uint16` | IPv4 QUIC UDP port (non-zero) | [ENR](07-enr.md) |
| `quic6` | Canonical RLP `uint16` | IPv6 QUIC UDP port (non-zero) | [ENR](07-enr.md) |
| `ethp2p` | Canonical RLP `uint8` | Transport capability bitmask (non-zero: bit 0 = `ethp2p_0p`, bit 1 = `ethp2p_0d`) | [ENR](07-enr.md#ethp2p-capability-flags) |

## Outcome codes

Stack codes (namespace 0, even wire values) are listed in [Outcome codes](06-outcome-codes.md).
Protocol codes (namespace 1, odd wire values) are listed by the protocol that owns the stream; broadcast defines `Redundant` (1, wire `0x03`) and `NotInterested` (2, wire `0x05`) in [Broadcast framework](../03-broadcast/01-broadcast-framework.md#outcome-codes).
