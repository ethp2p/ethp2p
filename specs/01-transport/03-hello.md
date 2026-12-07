---
status: shipped
---

# HELLO & protocol intersection

Immediately after the QUIC and TLS handshake completes, each peer sends a single `HELLO` message on its first unidirectional stream to establish the connection's shared protocol set and optionally exchange a signed node record.

## Motivation

Negotiating protocol strings on every new stream adds round trips and framing overhead to every shard and RPC.
Exchanging supported numeric protocol IDs once on a one-shot stream removes per-stream negotiation without keeping a persistent control stream open for the life of the connection.

## Technical details

```text
first uni stream (each way):
  varint(0) || tlp_frame(type=1, Hello) || FIN   # <= 16 KiB
```

### One-shot exchange

Both peers open protocol `0` concurrently, write one `HELLO` frame bounded to `16 KiB` before allocation, and close the send half immediately.
Finishing in a single message returns the unidirectional stream credit right away and leaves no long-lived control loop or shutdown ordering state behind.

### Encoding & validation

`Hello` uses proto3 wire encoding so future connection metadata can be added without bumping the ALPN; decoders ignore unknown fields.
Field `1` lists up to `1,024` strictly ascending 32-bit protocol IDs (`0` and `19` are reserved and rejected).
Optional field `2` carries a signed `<= 300 B` [ENR](../00-foundations/05-enr.md).

If an ENR is attached, its signature must verify and its key must match the identity authenticated by TLS 1.3.
Malformed frames, unsorted or reserved IDs, invalid records, or trailing bytes close the connection with `ControlViolation` (`22`); missing the `5 s` deadline closes with `Timeout` (`4`).

### Protocol intersection

Both peers compute `intersect(local, remote)` locally from the same two sorted lists, reaching an identical active protocol set in zero extra round trips.

Protocols marked bidirectional-only are omitted from `HELLO` on direction-split (`ethp2p_0d`) connections, and closing a local protocol registration removes that ID from subsequent `HELLO` exchanges while tearing down its existing routes.

If no protocol overlaps, the connection closes immediately with `NoSharedProtocols` (`24`) before application admission or duplicate tie-breaking runs.

## Limits & caveats

On the wire, `HELLO` carries raw numeric IDs without direction metadata, so bidirectional protocols must be excluded locally on `ethp2p_0d` connections rather than relying on remote filtering.

The active protocol set is fixed for the connection's lifetime, and any attached ENR is advisory addressing and capability metadata only: identity always comes from TLS 1.3.

## Implementation notes

`hello.go`, `conn.go`, `peer.go`, and `stack.go` implement `HELLO` via hand-coded `protowire` (`HelloTimeout = 5 s`).

`Stack.Register` and `Stack.RegisterBidi` freeze once `Accept`, `Serve`, or `Dial` begins; `Stack.RegisterBidi` excludes bidi-required protocols from `HELLO` on `ProfileDirection` (`ethp2p_0d`) connections, and `Registration.Close()` stops advertising closed protocols in future `HELLO` exchanges while closing existing routes.
