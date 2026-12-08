---
status: shipped
---

# Broadcast framework & wire protocol

Broadcast (protocol `1`) is `ethp2p`'s topic-based dissemination layer, unifying whole-object gossip and erasure-coded immediate shard forwarding behind one wire protocol, explicit relay trust modes, and bounded pull delivery.

## Motivation

Store-and-forward gossip requires every relay hop to download, reconstruct, and fully validate a multi-megabyte block before forwarding its first byte, multiplying dissemination latency linearly with hop count.

Separating topic membership, pluggable coding schemes, pre-body cryptographic admission, and bounded consumer backpressure keeps small messages simple while large blocks and proofs propagate at single-shard latency.

## Technical details

```text
stream / dgram = varint(1) || varint(kind) || payload
```

Both carriers start with the broadcast protocol ID `1` and a kind, each a minimal unsigned varint ([unsigned varint](https://github.com/multiformats/unsigned-varint)).

| Kind | Carrier | Purpose |
| ---: | --- | --- |
| `0` | Long-lived uni stream (`1`/dir) | Reliable topic membership (`SUB` = `1`, `UNSUB` = `2`, topic `<= 128 B`) |
| `1` | Short-lived uni stream | Compact whole object (uncoded scheme ID `1`, commitment equals object ID) |
| `2` | Short-lived uni stream | Coded piece (`SHARD_HEAD` `<= 32 KiB` carrying manifest, evidence, proof + raw body) |
| `3` | RFC 9221 datagram | Soft-state `ENOUGH(topic, object_id)` completion hint |
| `4` | RFC 9221 datagram | Advisory routing snapshot `topic || object_id || snapshot(<= 256 B)` |

### Relay modes & pluggable schemes

Broadcast supports two relay modes.
*Store-and-forward* holds forwarding until full object reconstruction and application acceptance.

*Immediate shard forwarding* relays each coded piece as soon as its proof checks out rather than waiting to reconstruct the whole object.
It requires two checks: pre-body admission (verifying caller-defined evidence binding the commitment before reading the piece body) and per-piece cryptographic proof verification.

Uncoded whole-object broadcast (scheme `1`) and [Reed-Solomon broadcast](02-reed-solomon.md) (scheme `2`) share one wire envelope, with optional hooks for piece sizing, advisory routing snapshots, piece reservations, epoch fencing, and recovery retries.

### Pull delivery, retirement & scheduling

Consumers pull decoded objects and explicitly accept, reject (attributing faults to the responsible peers), or ignore them.

Inbound offers reserve against pending object (`32` default) and memory (`64 MiB` default) caps upfront and refuse observably (`Refused`) at capacity instead of silently dropping decoded objects; retiring an object halts outbound forwarding and rejects late arrivals with `Redundant` (`0x03`).

Outbound piece streams run across bounded per-peer workers (`8` default) with non-incremental RFC 9218 priority.
Live [consensus-span urgency](../00-foundations/03-spans-and-budgets.md) preempts static topic defaults so urgency `0` blocks can share top priority with the kind `0` control stream.

## Limits & caveats

Bidirectional streams arriving on protocol `1` are rejected with `Refused`.
Immediate shard forwarding requires an application admission check binding offer evidence to the coding commitment; enabling it without authenticating the root lets an attacker amplify forged shards across the mesh.

## Implementation notes

`broadcast/` (`engine.go`, `topic.go`, `peer.go`, `wire.go`, `scheme.go`, `reservation.go`) implements the core protocol, `Scheme` and `Session` interfaces, `AfterValidation` / `VerifiedCutThrough` modes, `Topic.Receive`, `Delivery.Accept/Reject/Ignore`, `Topic.Retire`, `TopicConfig.Admit`, and `OnFault`.

Schemes live in `broadcast/whole/` and `broadcast/rs/`.
`broadcast/rs` currently imports root `ethp2p` for `Profile`, so coding schemes are not yet strictly root-independent.

Unlike bare `ethp2p.Stack`, `broadcast.New` spawns an accept worker and `Engine.Join` spawns a per-topic actor immediately, even with zero peers or traffic.
