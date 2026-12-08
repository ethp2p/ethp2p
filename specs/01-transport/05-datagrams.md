---
status: shipped
---

# RFC 9221 datagrams

`ethp2p` carries ephemeral, latency-sensitive broadcast control hints over [RFC 9221](https://www.rfc-editor.org/rfc/rfc9221.html) unreliable QUIC datagrams using the same minimal unsigned varint protocol prefix as native streams ([unsigned varint](https://github.com/multiformats/unsigned-varint)).

## Motivation

Tail-suppression signals (`ENOUGH`) and advisory shard-inventory snapshots lose their value faster than a single QUIC retransmission RTT.
Sending them on streams consumes stream credit and forces reliable recovery of obsolete state, whereas RFC 9221 datagrams deliver them encrypted, congestion-controlled, and one-shot without head-of-line blocking.

## Technical details

```text
dgram = varint(proto_id) || [varint(kind)] || payload
        # excludes proto 0 and 19
```

### Demultiplexing & bounded queues

Every QUIC `DATAGRAM` frame begins with the same minimal unsigned varint protocol ID used on streams (excluding control `0` and libp2p prefix `19`).

Because stock libp2p does not use QUIC datagrams, all datagrams on dual-stack connections route directly to native `ethp2p`, while malformed headers, protocol `0`, or unshared protocol IDs are discarded silently without resetting streams or closing the connection.

Both outbound and inbound datagram handling use bounded `128`-slot drop-on-full queues so bursts on one protocol never block packet processing, stream teardown, or connection shutdown for sibling protocols.

### MTU budget & broadcast signals

The transport initializes the QUIC datagram payload budget to `1,152 B`, the payload left inside [QUIC](https://www.rfc-editor.org/rfc/rfc9000.html#section-14)'s `1,200 B` minimum packet after the short header, AEAD tag, and DATAGRAM frame overhead, and clamps downward if the path reports a smaller maximum datagram size.

Each protocol's available payload cap subtracts its encoded protocol-prefix length, reporting `0` when datagrams are unavailable or the protocol is unnegotiated.

Broadcast uses datagrams for `ENOUGH` completion notices (kind `3`, `40 B` payload on `"blocks"`) and Reed-Solomon advisory inventory hints (kind `4`, `72 B` payload on `"blocks"`).
When datagrams are unavailable or dropped, broadcast falls back to stream-level `STOP_SENDING(Redundant)`.

## Limits & caveats

Datagrams are unordered, unfragmented, never retransmitted, and silently dropped on queue overflow or transport congestion, so protocols treat every datagram as lossy soft state.

The stack enforces only path-MTU payload bounds and route liveness; keeping soft-state payloads comfortably below `1,100 B` and never carrying hard state over datagrams rests with each protocol.

## Implementation notes

`datagram.go`, `transport/conn.go`, and `broadcast/wire.go` implement `Peer.SendDatagram`, `Peer.MaxDatagramSize()`, `readDatagrams`, and `DatagramTooLargeError` clamping.

The per-connection `128`-slot async send writer spawns lazily on the first datagram send (zero idle goroutines when unused) and exits when drained so `broadcast.Engine.Close()` never blocks behind a congested `quic-go` datagram sender; post-enqueue `quic-go` send errors are discarded.
