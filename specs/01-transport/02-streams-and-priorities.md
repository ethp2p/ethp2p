---
status: shipped
---

# Streams & RFC 9218 priorities

Native `ethp2p` streams skip per-stream protocol negotiation and schedule outbound bytes with non-incremental RFC 9218 priorities driven by live consensus-span urgency.

## Motivation

Disseminating a `2 MiB` block split into `32` Reed-Solomon shards opens dozens of concurrent unidirectional streams over the `25 Mbps` upload [EIP-7870](https://eips.ethereum.org/EIPS/eip-7870) recommends for attesters.

A protocol string on every stream adds header bytes and string handling, while incremental stream scheduling interleaves packets across all concurrent shards.
Interleaving delays the first verifiable shard until every in-flight shard nearly finishes and stalls immediate shard forwarding.

Non-incremental priority transmits shards sequentially within each urgency tier so relays verify and forward the first shard right away while keeping independent per-stream QUIC loss recovery.

## Technical details

```text
stream = varint(proto_id) || protocol_bytes  # 1-5 B, != 19
```

### Zero-negotiation dispatch

Once [HELLO](03-hello.md) commits the shared protocol set, every native stream opens directly with its minimal unsigned varint protocol ID ([unsigned varint](https://github.com/multiformats/unsigned-varint)).

Unshared protocol IDs reset with `UnsupportedProtocol`, malformed headers reset with `BadHeader`, and stopped routes or saturated receive queues reset with `Closing`.

### Non-incremental RFC 9218 scheduling

Every native stream uses non-incremental priority (`incremental = false`) across urgency tiers `0..7` (`0` highest).
Within an urgency tier, packets flush sequentially per stream rather than round-robin interleaving, avoiding head-of-line stalls on immediate shard verification and small RPC replies.

Workloads running under a [consensus span](../00-foundations/03-spans-and-budgets.md) apply the span's live urgency (`0..7`), preempting static topic defaults and reprioritizing in-flight streams dynamically.
Urgency `0` allows critical block shards to share top scheduling priority with the broadcast control stream.

### Header bounds & route teardown

Each connection reads at most `4` stream headers concurrently per direction under a `5 s` header timeout (`ethp2p_0p` dual connections reserve `4` separate slots for first-byte libp2p prefix classification).

Each admitted `(connection, protocol)` route buffers at most `256` unread unidirectional and `64` unread bidirectional streams, and stopping one protocol route resets its queued unread streams with `Closing` without disrupting sibling protocols on the physical QUIC connection.

## Limits & caveats

Direction-split mode (`ethp2p_0d`) reserves all bidirectional streams exclusively for libp2p, so native bidirectional protocols cannot run on `ethp2p_0d`.

QUIC stream concurrency limits are shared across all protocols on a connection; an application that accepts a stream without draining or resetting both halves retains stream credit from sibling protocols.

RFC 9218 priority governs only the local sender's packet order, and concurrent urgency updates on a single stream require serialized installation.

## Implementation notes

`conn.go`, `peer.go`, `wire/`, `transport/prefix.go`, and `broadcast/peer.go` implement stream header reading, route queues, `Peer.Stop()`, and `OnUrgencyChange` callbacks; calling `OpenStream` or `AcceptStream` on an `ethp2p_0d` connection returns `transport.ErrBidiDisabled`.

`quic-go` defaults to `incremental = true`, which in Simnet evaluation delayed first-shard verification by `~8×` and reduced `2 MiB` hit rates from `100%` to `0–29.8%`; all `ethp2p` workloads explicitly call `SetPriority(urgency, false)`.
