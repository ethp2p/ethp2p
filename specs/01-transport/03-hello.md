---
status: shipped
---

# HELLO & protocol intersection

Two peers finish the QUIC and TLS handshake knowing each other's identity, but not which protocols both speak.
Each sends one `HELLO` listing its protocol IDs and both intersect the two lists, so every later stream and datagram names its protocol with an unsigned varint prefix instead of a string.

## Motivation

A stack that multiplexes protocols on one connection answers two questions: which protocols a peer speaks, and which protocol a given stream carries.

libp2p answers the first per connection with [Identify](https://github.com/libp2p/specs/blob/master/identify/README.md) and the second per stream with [multistream-select](https://github.com/multiformats/multistream-select).
The initiator sends the protocol string with its first payload and reads the echo later: bytes, not a round trip.

For the consensus `Status` request that is `64 B` in each direction: `20 B` for `/multistream/1.0.0` and `44 B` for the protocol path, each with a length prefix and a newline.
A receiver buffers a variable-length string before it can route the stream.

`ethp2p` assigns protocol IDs outside the connection, so the per-stream answer is a prefix of `1 B` for IDs below `128` and at most `5 B`, which a receiver routes on without allocating.
`HELLO` is the per-connection answer: one message each way, after which both peers hold the shared set.

Header bytes alone do not justify it: on a `128 KiB` shard (a `2 MiB` block at `k = 16`), `64 B` is under `0.1%` of the stream.
Nor does learning a mismatch at setup, which Identify also provides.
The case rests on the bounded header, and on admission seeing the shared set and a verified record before the connection is committed.

The price is a wait at setup: a peer opens no application stream until the other side's `HELLO` has arrived and passed validation.

## Technical details

```text
first uni stream, each direction:
  varint(0) || varint(1) || varint(len) || Hello || FIN

message Hello {
  repeated uint32 protocols = 1;  // ascending
  optional bytes  enr       = 2;  // signed, <= 300 B
}

A lists {1,2,3}:  00 01 05 0a 03 01 02 03
B lists {1,3,7}:  00 01 05 0a 03 01 03 07
shared set on both sides: {1,3}
```

### One-shot exchange

Each peer opens its first unidirectional stream, writes protocol ID `0` and one type-length-payload frame of type `1` holding `Hello`, then closes its send side.
Neither waits for the other before writing, so the two messages cross in flight.

The stream is finished once read, and no control stream stays open for the life of the connection, which is why the shared set cannot change later.
A receiver rejects a payload length above `16 KiB` before it allocates.
The largest valid `HELLO`, `1,024` five-byte IDs and a `300 B` record, is about `5.3 KiB`.

### Encoding & validation

`Hello` uses proto3 wire encoding; the prefix, frame type, and length are minimal [unsigned varints](https://github.com/multiformats/unsigned-varint) ([wire framing](../00-foundations/04-wire-and-outcomes.md)).
A decoder accepts field `1` packed or unpacked and skips unknown fields, so a later version can add fields without a new ALPN.

IDs `0` and `19` never appear in the list: `0` is `HELLO` itself, and `19` is `0x13`, the first byte of a `multistream-select` header, which is how a receiver tells libp2p streams from native ones.

An attached [ENR](../00-foundations/05-enr.md) has to verify, and its peer ID has to equal the identity TLS 1.3 authenticated ([libp2p TLS](https://github.com/libp2p/specs/blob/master/tls/tls.md)).
The record adds addresses and capability bits and never establishes identity.

| Received | Connection closes with |
| --- | --- |
| First stream's prefix is not `0`, or its frame type is not `1` | `ControlViolation` (`22`) |
| Length above `16 KiB`, truncated or malformed `Hello`, or any byte after the frame | `ControlViolation` (`22`) |
| ID `0`, `19`, or above `2^32 - 1`; IDs not strictly ascending; more than `1,024` IDs | `ControlViolation` (`22`) |
| ENR above `300 B`, failing verification, or signed by another identity | `ControlViolation` (`22`) |
| No complete `HELLO` within `5 s` (the default deadline) | `Timeout` (`4`) |
| Valid `HELLO` but an empty intersection, including an empty list | `NoSharedProtocols` (`24`) |

### Protocol intersection

Each peer intersects the list it received with the list it sent.
Both lists are strictly ascending, so this is one merge pass, and intersection is commutative: both peers reach the same set whoever dialed, and no third message confirms it.

A direction-split (`ethp2p_0d`) connection has no native bidirectional streams, so a peer leaves the protocols that need them out of its list; the sender applies this filter, because `HELLO` carries no direction field.

The intersection is an upper bound, not a promise.
A peer that stops serving a protocol drops it locally without telling the other side, which learns of it from stream resets: `UnsupportedProtocol` if the drop came before the connection was admitted, `Closing` after.

Admission then sees the shared set and the record; duplicate tie-breaking and the libp2p handoff follow ([connection lifecycle](04-connection-lifecycle.md)).

## Limits & caveats

`HELLO` carries IDs, not names.
Only `0`, `1`, and `19` are fixed globally, so two deployments that assign one ID to different protocols intersect successfully and fail later, inside the protocol.

The shared set is fixed for the connection.
A protocol added later needs a new connection, and an updated ENR reaches a peer only on the next `HELLO`.
`HELLO` has no versions, capability flags, or direction; a protocol that needs them uses its own first frame.

How long the setup wait lasts depends on when the listener first sends, which the protocol leaves open.
Neither side of the trade is measured: not the setup wait, and not the bytes saved, which scale with streams opened per connection.

## Upcoming work

Two measurements would settle the trade: time from handshake completion to the first application stream on a fresh connection, and streams opened per connection per slot.
If the wait is a visible share of first-shard latency, the alternative is to open streams against the local list at once and keep `HELLO` for admission and the record.

## Implementation notes

`hello.go` holds the encoder, decoder, and intersection, and is the source of truth for the bytes above: there is no schema file.
`conn.go` runs the exchange before admission and filters the shared set again at commit; `HelloTimeout` (`5 s` default) is set in `stack.go`.

`Stack.Register` and `Stack.RegisterBidi` freeze once `Accept`, `Serve`, or `Dial` begins.
`RegisterBidi` protocols are left out of `HELLO` on `ProfileDirection` (`ethp2p_0d`) connections, and `Registration.Close()` closes existing routes and drops the ID from later exchanges.

`stack_test.go` covers unknown fields and the failure table, except an over-length frame, an ID above `2^32 - 1`, an oversize ENR, and an empty list.

The reference listener sends `HELLO` only after the dialer's `Finished` arrives, so the dialer waits about one round trip beyond its own handshake (derived, not measured).
`go-libp2p` `v0.51.0` also waits for Identify before its host opens a stream, so the baseline has a setup wait too.
