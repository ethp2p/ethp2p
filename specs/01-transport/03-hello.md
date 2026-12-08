---
status: shipped
---

# HELLO & protocol intersection

Two peers finish the QUIC and TLS handshake knowing each other's identity, but not which protocols both speak.
Each side sends a `HELLO` on its first unidirectional stream; every later stream and datagram opens with an unsigned varint protocol prefix ([unsigned varint](https://github.com/multiformats/unsigned-varint)) instead of a protocol string.

## Motivation

Every shard and every request gets its own stream, and each stream starts by naming its protocol.

libp2p does not have to wait for a reply: the initiator sends the protocol id and the first payload bytes together, and reads confirmation later ([multistream-select](https://github.com/multiformats/multistream-select)).
What every stream still carries is the id, a UTF-8 path with an unsigned varint length, tens of bytes ahead of the payload.

`ethp2p` assigns each protocol a fixed id in its registry, so the per-stream prefix is an unsigned varint.
Each peer sends its own set once per connection, on its first unidirectional stream.
A receiver intersects the set it receives with the one it sent, so the shared set is computed locally on both ends and never travels.

The cost is one exchange at connection setup.
The saving is the protocol string on every stream that follows.

## Technical details

```text
first uni stream (each way):
  varint(0) || tlp_frame(type=1, Hello) || FIN   # <= 16 KiB
```

### One-shot exchange

Both peers open protocol `0` on their first unidirectional stream and write a single `HELLO` frame before waiting on the other side, so the two messages cross in flight instead of taking turns.

The frame is capped at `16 KiB` before the decoder allocates anything, which bounds what a hostile peer can make a receiver buffer.

Each side closes its send half after the write.
The stream is then done: QUIC returns its credit when the peer consumes it and the stream closes.
No control loop stays open, and no shutdown ordering is left for a later reader to get wrong.

### Encoding & validation

`Hello` uses proto3 wire encoding: field `1` is a packed run of varints and field `2` the raw ENR bytes.
Decoders skip unknown fields, so a later version can add metadata without changing the ALPN.

Field `1` holds up to `1,024` protocol ids, strictly ascending and 32 bits wide.
Ids `0` and `19` are rejected.
`0` is `HELLO` itself, and `19` is `0x13`, the first byte of every `multistream-select` header, which is how a receiver tells libp2p streams from native ones.

Field `2` is optional: a signed [ENR](https://eips.ethereum.org/EIPS/eip-778) of at most `300 B`, carrying reachable QUIC endpoints and `ethp2p` capability bits.

If an ENR is attached, its signature must verify and its peer id must equal the identity TLS 1.3 authenticated ([libp2p TLS](https://github.com/libp2p/specs/blob/master/tls/tls.md)).
A record signed by another key closes the connection rather than being ignored.

Malformed frames, unsorted or reserved ids, an invalid record, and trailing bytes close with `ControlViolation` (`22`).
A peer that does not finish within `5 s` closes with `Timeout` (`4`).

### Protocol intersection

The id-to-protocol mapping is fixed by the registry and is not negotiated.
Each side sends only its own ids and intersects the received list with the one it sent.

Intersection is commutative, so both peers compute the same shared set, deterministically and symmetrically: the result does not depend on who dialed, and no third message confirms it.

Direction-split (`ethp2p_0d`) connections omit protocols that need native bidirectional streams, because `HELLO` sends raw ids with no direction metadata.

Closing a local registration removes its id from later `HELLO` exchanges and tears down the routes it already holds.
An empty intersection closes with `NoSharedProtocols` (`24`) before application admission or duplicate tie-breaking runs.

## Limits & caveats

The active set is fixed for the connection's lifetime, so adding a protocol needs a new connection.

`HELLO` advertises ids only: no versions, no capability flags, no direction.
A protocol that needs richer negotiation carries it in its own first frame.

An attached ENR is advisory addressing.
A record that goes stale mid-connection cannot be refreshed in place, and identity stays whatever TLS authenticated.

We have not measured the saving in wall-clock terms.
It is header bytes per stream, not a round trip, so the case rests on the number of streams a node opens, which this note does not measure.

## Implementation notes

`hello.go`, `conn.go`, `peer.go`, and `stack.go` implement `HELLO` via hand-coded `protowire` (`HelloTimeout = 5 s`).

`Stack.Register` and `Stack.RegisterBidi` freeze once `Accept`, `Serve`, or `Dial` begins; `Stack.RegisterBidi` excludes bidi-required protocols from `HELLO` on `ProfileDirection` (`ethp2p_0d`) connections, and `Registration.Close()` stops advertising closed protocols in future `HELLO` exchanges while closing existing routes.
