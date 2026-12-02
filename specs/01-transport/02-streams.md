---
status: implemented
requires:
  - 01-quic-and-tls.md
  - ../00-foundations/06-outcome-codes.md
---

# Streams

This document defines how a stream names its protocol, how bytes on a stream are framed, how two peers agree on the protocols they share, the bounds on streams waiting to be read, and how a stream ends.
It builds on [QUIC and TLS](01-quic-and-tls.md); the protocols a peer serves travel in `Hello` ([Control protocol](../05-control/01-control.md)), and each protocol's frames are defined by its spec, for example [Broadcast protocol](../03-broadcast/02-broadcast-protocol.md).
Assigned numbers are collected in [Registries](../00-foundations/04-registries.md).
Notation and the meaning of MUST and SHOULD are in [Conventions](../00-foundations/02-conventions.md); defined terms are in [Terminology](../00-foundations/03-terminology.md).

## Goals

- A stream names its protocol in its first bytes, with no negotiation round trip.
- A reader finds where each frame ends and what it carries without decoding its payload.
- Two peers learn which protocols they share from one `HELLO` each.
- Streams waiting to be classified or accepted stay bounded in memory, whether the peer is slow or hostile.
- A peer can tell why each stream ended.

## Stream header

Every ethp2p stream, unidirectional or bidirectional, begins with a stream header: the stream's protocol id as one minimal uvarint.
Every byte after it belongs to the protocol the header names.
On a direction-profile (`ethp2p_0d`) connection, all bidirectional streams belong exclusively to libp2p and ethp2p opens and accepts unidirectional streams only ([libp2p compatibility](04-libp2p-compat.md)).

```text
stream        = stream_header || protocol_bytes
stream_header = uvarint(protocol)   # minimal and at most 32 bits: 1 to 5 bytes
```

Protocols are the only registered, announced and negotiated unit: there is no grouping of protocols on the wire.
Protocol id 19 is reserved (`wire.ReservedProtocol`) and never assigned while `ethp2p_0p` is supported, because its encoding, `0x13`, is the first byte of every libp2p multistream-select stream ([libp2p compatibility](04-libp2p-compat.md)).

```text
00                       protocol 0 (control)
01                       protocol 1 (broadcast)
ac 02                    protocol 300
ff ff ff ff 0f           protocol 2^32-1: the longest header
```

These headers are rejected with `BadHeader`:

```text
13                       protocol 19: reserved
80 00                    protocol 0 encoded in two bytes: not minimal
80 80 80 80 10           protocol 2^32: above 32 bits
                         FIN before the header: truncated
```

### Reading a stream header

A receiver MUST read and validate the whole stream header before handing the stream to a protocol.
A field that is not a minimal uvarint, a field above 32 bits, protocol 19, or FIN before the header completes is `BadHeader`.
A receiver MUST NOT read past the header, so the protocol receives every byte after it.

A stream MUST finish its stream header within `HEADER_TIMEOUT` (5 seconds, `DefaultHeaderTimeout`) of when the dispatcher starts reading it; otherwise the receiver resets it with `Timeout`.
A receiver MUST NOT read more than `MAX_HEADER_READS` (4) stream headers concurrently per direction on one connection, and the unidirectional and bidirectional loops MUST NOT share slots.
On dual `ethp2p_0p` connections, bidirectional `0x13` prefix classification in `transport` runs beforehand with its own `MAX_STREAMS_PENDING_CLASSIFY` (4) slots and `CLASSIFY_TIMEOUT` (5 seconds) ([libp2p compatibility](04-libp2p-compat.md)).
A receiver MUST release a slot as soon as its stream is queued to a protocol or reset.
Streams beyond the slots wait unread, holding their QUIC stream credit.

## Frames

After the stream header (and any protocol-defined kind byte), structured stream payloads use type-length-payload (TLP) framing (`frame` package):

```text
frame = uvarint(type) || prefixed(payload)   # minimal uvarint(type) || minimal uvarint(len(payload)) || payload
```

The type names what the payload carries; types are numbered within each protocol (or kind), so the same number means different frames in different protocols.
Each frame type's payload is a protobuf message or fixed binary layout as defined by its protocol spec.
Frames are carried in a stream's bytes and are unrelated to QUIC frames ([RFC 9000]).

For example, a control `HELLO` frame advertising protocol 1 (broadcast):

```text
01                       type 1 (HELLO)
03                       length: 3 bytes follow
0a 01 01                 Hello field 1 (protocols, packed): [1]
```

These frames are malformed (`frame.ErrEncoding` or `io.ErrUnexpectedEOF`):

```text
80 00 00                 type 0 encoded in two bytes: not minimal
01 80 00                 length 0 encoded in two bytes: not minimal
01 02 aa                 type 1, length 2, then FIN after one byte: truncated
01                       type 1, then FIN: truncated
```

### Reading a frame

A receiver MUST treat a frame as malformed (`frame.ErrEncoding`) if its type or length is not a minimal uvarint or overflows 64 bits, or as truncated (`io.ErrUnexpectedEOF`) if FIN arrives after the first byte and before the payload completes.
A receiver MUST compare the decoded length against the caller's payload limit before allocating memory, returning `frame.ErrTooLarge` without allocating if it exceeds the limit.
A receiver MUST NOT read past the end of a frame.
Each protocol defines its payload limits and the error action on malformed or oversized frames.

### Frame types

Each protocol's spec lists its frame types and the order in which they may appear on a stream.
A receiver MUST treat a frame whose type the protocol does not define, or whose type is not allowed at its position on the stream, as an error; the protocol's spec names the outcome code.

## Protocols

A protocol is the wire behavior of the streams and datagrams carrying one protocol id.
The spec that defines a protocol assigns its id ([Registries](../00-foundations/04-registries.md)).
Broadcast is protocol 1: one protocol whose streams and datagrams it classifies itself with a minimal uvarint kind immediately after the stream or datagram header ([Broadcast protocol](../03-broadcast/02-broadcast-protocol.md)).

Control is protocol 0, the [control protocol](../05-control/01-control.md).
Every native connection runs protocol 0 on the first unidirectional stream in each direction for `HELLO`, without announcing 0 in `Hello.protocols`.

### Announcing protocols

A node registers protocols with `Stack.Register(id)` before the first `Accept`, `Serve`, or `Dial`, which freezes the sorted protocol set (`ErrAlreadyActive` afterwards).
A node MUST list in its `Hello` every registered protocol id, and MUST NOT list a protocol it does not serve.
The list in `Hello.protocols` MUST be strictly ascending, contain neither 0 nor 19, and have at most `MAX_PROTOCOLS` (1024) entries; any other form is a control violation ([Control protocol](../05-control/01-control.md)).

### Shared protocols

Once it has accepted the peer's `Hello`, a node computes `shared = intersect(localProtocols, remoteProtocols)`:

1. Any registered protocol present in both `localProtocols` and `remoteProtocols` is shared.
2. Any other protocol is not shared.

A node computes the shared set once per connection and MUST NOT change it for the life of the connection.
If `len(shared) == 0`, the node MUST close the physical connection with `NoSharedProtocols` before calling `Admission`, applying the duplicate rule, or releasing any coexisting libp2p view ([Connection lifecycle](03-connection-lifecycle.md)).

For example, node A serves broadcast (1) and a protocol X (7), and node B serves broadcast only:

```text
A's Hello.protocols   1 7
B's Hello.protocols   1
A shares              1 (broadcast)
B shares              1 (broadcast)
```

Because both peers intersect the same two lists, both agree on the shared protocols with no further round trip.

## Routing streams

After a connection commits, the per-connection dispatcher reads each incoming stream's header and pushes the raw stream into the matching `*Peer`'s bounded queue (`MAX_QUEUED_UNI_STREAMS = 256` for unidirectional streams, `MAX_QUEUED_BIDI_STREAMS = 64` for bidirectional streams).
A receiver MUST reset a stream with `UnsupportedProtocol` if its protocol is not in `shared` (including any stray protocol 0 stream opened after `HELLO`).
A receiver MUST reset a stream with `Closing` if the matching protocol route was stopped or its bounded queue is full.

The stack routes protocols only; it MUST NOT read past the stream header.
How a protocol classifies its own streams (such as broadcast kinds 0, 1, 2) is the protocol's responsibility.

### Stopping a protocol route

A protocol consumer MAY stop its local route for one peer via `Peer.Stop()`.
`Peer.Stop()` cancels that `*Peer`'s context, marks its route closed, and resets any unread queued streams for that protocol with `Closing`.
`Peer.Stop()` MUST NOT close the underlying physical QUIC connection, even if it was the last active protocol route on the connection; connection termination is owned by the caller via `Stack.Disconnect(peerID, connID)` or `Stack.Close()`.

## Ending a stream

Each direction of a stream ends on its own, with FIN or with a reset carrying an outcome code ([Outcome codes](../00-foundations/06-outcome-codes.md)).
The receiving side of either direction may also send `STOP_SENDING` with an outcome code.

| Stream | Each sending direction carries |
| ------ | ------------------------------ |
| Unidirectional | stream header, protocol payload/frames, then FIN or `RESET_STREAM` |
| Bidirectional, opener to peer | stream header, protocol payload/frames, then FIN or `RESET_STREAM` |
| Bidirectional, peer to opener | protocol payload/frames, then FIN or `RESET_STREAM` |

A protocol MUST end every stream it holds, finishing it or resetting each direction it abandons, including after a decode or I/O error.
A stream that is never ended holds QUIC stream credit shared across all protocols on the connection.

### Resets by the stack dispatcher

Before a protocol accepts a stream from `Peer.AcceptUniStream` or `Peer.AcceptStream`, the dispatcher resets it in these cases:

| Condition | Effect on the stream |
| --------- | -------------------- |
| Stream header not finished within `HEADER_TIMEOUT` | Reset with `Timeout`. |
| Invalid stream header (non-minimal, >32 bits, protocol 19, truncated) | Reset with `BadHeader`. |
| Protocol not in `shared` (including stray protocol 0 after `HELLO`) | Reset with `UnsupportedProtocol`. |
| Protocol route stopped (`Peer.Stop`), connection closing, or per-protocol queue full | Reset with `Closing`. |
| Peer reset a bidirectional stream while reading its stream header | Write side reset with `Unspecified`. |

No reset is sent once the connection is closed.

## Changes

The stream header and TLP frame layout have no extension points; a malformed frame or unknown frame type is an error, not a value to skip.
A change to the stream header or frame layout ships with a new application protocol name ([QUIC and TLS](01-quic-and-tls.md)).
A protocol versions itself with a new protocol id; within a protocol, new stream or datagram kinds use new kind numbers and new frames use new type numbers.

## Constants

| Name | Value |
| ---- | ----- |
| `DEFAULT_HEADER_TIMEOUT` (`HEADER_TIMEOUT`) | 5 seconds |
| `MAX_HEADER_READS` | 4 per direction on one connection |
| `MAX_QUEUED_UNI_STREAMS` | 256 per `(conn, protocol)` |
| `MAX_QUEUED_BIDI_STREAMS` | 64 per `(conn, protocol)` |
| `MAX_PROTOCOLS` | 1024 |

## Failure modes

### Slowloris

A peer that opens streams and stalls before finishing a stream header holds at most `MAX_HEADER_READS` (4) slots per direction on one connection, each for at most `HEADER_TIMEOUT` (5 seconds).
Further streams wait unread, holding the peer's QUIC stream credit rather than consuming receiver goroutines.

### Unannounced protocols

A stream for a protocol not in `shared` is reset with `UnsupportedProtocol` before any protocol code sees it.

### Queue saturation

Per-`(conn, protocol)` unread stream queues are strictly bounded (`MAX_QUEUED_UNI_STREAMS = 256`, `MAX_QUEUED_BIDI_STREAMS = 64`), preventing an idle protocol registration from accumulating unbounded stream handles in memory.

### Protocol that stops reading

Streams already accepted by a protocol still hold QUIC stream credit shared across the connection, so every protocol must finish or reset streams promptly.

## Rationale

### Numbers instead of names

Announcing protocol ids once in `HELLO` means every stream carries a 1-byte minimal uvarint header with zero negotiation round trips, which is essential at thousands of broadcast shard streams per slot.

### One header, two layers

The stack demultiplexes protocols by a single leading uvarint and never parses protocol internals; broadcast classifies its own kinds (`0`, `1`, `2`, `3`) and schedules them with full awareness of topic priority and RFC 9218 urgency.

### Route-only `Peer.Stop`

Separating `Peer.Stop()` (local protocol route teardown) from `Stack.Disconnect(peerID, connID)` (physical connection close) ensures one protocol stopping or detaching a peer can never accidentally drop another protocol or a coexisting libp2p session on the same connection.

## Reference implementation

Package `wire` (`wire/wire.go`), package `frame` (`frame/frame.go`), package `transport` (`transport/prefix.go`), and root package `ethp2p` (`conn.go`, `peer.go`, `stack.go`) ([wire docs], [frame docs], [ethp2p docs]).
Tests that check this spec: `wire/wire_test.go`, `frame/frame_test.go`, `transport/transport_test.go`, and `stack_test.go`.

[RFC 9000]: https://www.rfc-editor.org/rfc/rfc9000
[wire docs]: https://pkg.go.dev/github.com/ethp2p/ethp2p/wire
[frame docs]: https://pkg.go.dev/github.com/ethp2p/ethp2p/frame
[ethp2p docs]: https://pkg.go.dev/github.com/ethp2p/ethp2p
