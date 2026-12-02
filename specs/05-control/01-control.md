---
status: implemented
requires:
  - ../01-transport/02-streams.md
  - ../00-foundations/05-identity.md
  - ../00-foundations/06-outcome-codes.md
  - ../00-foundations/07-enr.md
---

# Control protocol

This document defines the control protocol, protocol 0, which runs once at the start of every native ethp2p connection.
Each peer opens its first unidirectional stream, writes a single `HELLO` frame announcing the protocols it serves and optionally its signed Ethereum Node Record, and immediately closes the send side (`FIN`).
Connection termination uses QUIC `CONNECTION_CLOSE` directly ([Connection lifecycle](../01-transport/03-connection-lifecycle.md)); there is no shutdown frame on the control stream.
It builds on [Streams](../01-transport/02-streams.md) and [ENR](../00-foundations/07-enr.md).
Notation and the meaning of MUST and SHOULD are in [Conventions](../00-foundations/02-conventions.md); defined terms are in [Terminology](../00-foundations/03-terminology.md).

## Goals

- Both peers learn the protocols the other serves from one message each, concurrently, before any protocol stream or datagram is used.
- Forward-compatible proto3 decoding lets future fields be added to `Hello` without breaking older peers.
- Closing the control stream immediately with `FIN` frees its unidirectional stream slot for protocol traffic and eliminates long-lived control-stream state.
- A peer that sends nothing, invalid data, or oversized input costs strictly bounded time and memory.

## Wire format

### Control stream

Each peer opens unidirectional stream 0 with stream header `00` (protocol 0), writes one `HELLO` frame, and immediately sends `FIN`; it accepts and reads the peer's unidirectional control stream concurrently.
Two unidirectional streams let both peers send immediately with no opener tie-break.

```text
control_stream = stream_header(0) || HELLO   # followed immediately by FIN
```

The `HELLO` frame follows [Frames](../01-transport/02-streams.md#frames), with payload limit `MAX_HELLO_FRAME` (16384 bytes):

| Type | Name | Payload | Allowed |
| ---: | ---- | ------- | ------- |
| 1 | `HELLO` | `Hello` (proto3) | First and only frame, followed immediately by FIN |

Protobuf wire schema (hand-encoded with `protowire` in `hello.go`, zero `.pb.go` codegen):

```protobuf
syntax = "proto3";

message Hello {
  repeated uint32 protocols = 1; // strictly ascending, len <= 1024, excludes 0 and 19
  bytes           record    = 2; // optional EIP-778 RLP ENR (len <= 300)
}
```

### `HELLO`

`HELLO` announces the protocols the sender serves and, optionally, its signed node record.

| Field | Wire type | Constraint |
| ----- | --------- | ---------- |
| `Hello.protocols` (1) | Packed `bytes` (encoded) or unpacked `varint` (also accepted on decode) | Strictly ascending `uint32` values, excluding `0` (control) and `19` (reserved), at most `MAX_PROTOCOLS` (1024) entries ([Streams](../01-transport/02-streams.md#announcing-protocols)). |
| `Hello.record` (2) | `bytes` | Empty, or one signed [EIP-778] v4 RLP record of at most `MAX_RECORD_SIZE` (300) bytes matching the TLS-authenticated remote peer ID ([ENR](../00-foundations/07-enr.md)). |

Unknown proto3 fields in `Hello` MUST be skipped and ignored cleanly (standard proto3 forward compatibility).

### Reader states

| State | Permitted | Next state |
| ----- | --------- | ---------- |
| Awaiting `HELLO` | `stream_header(0)` then `HELLO` (frame type 1) | Awaiting EOF |
| Awaiting EOF | Immediate `FIN` (`io.EOF`) | Done |

Any other stream header, frame type, malformed frame, invalid `Hello`, bad ENR, or trailing byte after `HELLO` is a `ControlViolation`.

### Examples

A control stream from a node serving broadcast (protocol 1) with no ENR:

```text
00                       stream header: protocol 0 (control)
01                       frame type 1 (HELLO)
03                       frame length: 3 bytes follow
0a 01                    Hello field 1 (protocols, packed), length 1
01                       protocol 1
                         FIN
```

A control stream serving protocol 1 with the 143-byte signed ENR from [ENR](../00-foundations/07-enr.md#example) (153 bytes total):

```text
00                       stream header: protocol 0 (control)
01                       frame type 1 (HELLO)
95 01                    frame length: 149 bytes follow
0a 01 01                 Hello field 1 (protocols, packed): [1]
12 8f 01                 Hello field 2 (record), length 143
f8 8d b8 40 ...          signed EIP-778 v4 RLP record
                         FIN
```

### Constants

| Name | Value |
| ---- | ----- |
| `MAX_HELLO_FRAME` | 16384 bytes (`16 KiB`) |
| `MAX_PROTOCOLS` | 1024 |
| `MAX_RECORD_SIZE` | 300 bytes |
| `DEFAULT_HELLO_TIMEOUT` | 5 seconds |

## Behavior

### Concurrent `HELLO + FIN` exchange

On every newly handshaked native ethp2p connection, both sides run send and receive concurrently under a single `DEFAULT_HELLO_TIMEOUT` (5 seconds, configurable via `Config.HelloTimeout`):

- **Send:** Open a unidirectional stream, write `stream_header(0) || HELLO`, and immediately close the send side (`FIN`).
  On write error or timeout, cancel the write side with `Timeout` or `Closing`.
- **Receive:** Accept the peer's first unidirectional stream, read `stream_header` and require `0`, read one TLP frame bounded by `MAX_HELLO_FRAME` (16384 bytes) and require type `1`, decode `Hello`, verify the optional ENR, and read until `io.EOF` confirming zero trailing bytes.

Neither side may deliver streams or datagrams to any registered protocol until both halves of the `HELLO` exchange succeed and the connection commits ([Connection lifecycle](../01-transport/03-connection-lifecycle.md)).

### Validating `Hello` and the optional ENR

A receiver MUST reject `Hello` with `ControlViolation` if:

1. The stream header is not `0`, the frame is malformed or exceeds `MAX_HELLO_FRAME` (16384 bytes), or the frame type is not `1`.
2. Wire protobuf parsing fails (malformed tag, varint, or length-delimited field).
3. Any protocol value exceeds `uint32`, equals `0` or `19`, is not strictly greater than the previous entry, or total protocol count exceeds `MAX_PROTOCOLS` (1024).
4. `record` is non-empty and either exceeds `MAX_RECORD_SIZE` (300 bytes), fails `enr.Decode`, or yields `rec.PeerID() != conn.RemotePeer()`.
5. Any byte appears on the control stream after the `HELLO` frame instead of immediate `io.EOF`.

A receiver MUST ignore unknown protobuf field numbers in `Hello` by consuming their wire values according to proto3 wire types.
The optional ENR supplies reachable QUIC endpoints and capability flags (`ethp2p`) and NEVER determines peer identity—identity comes strictly from the TLS 1.3 certificate binding ([Identity](../00-foundations/05-identity.md)).

### Protocol intersection

After valid `HELLO` exchange, both peers compute `shared = intersect(localProtocols, remoteProtocols)`.
If `len(shared) == 0`, the node MUST close the physical QUIC connection with `NoSharedProtocols` (before `Admission` or `ReleaseLibp2p()`).

### Violations and timeouts

- Any control violation closes the physical QUIC connection directly with `CONNECTION_CLOSE(ControlViolation)` (`22`).
- Failing to complete the `HELLO` exchange within `HelloTimeout` closes the physical QUIC connection directly with `CONNECTION_CLOSE(Timeout)` (`4`).
- Connection loss (application close, transport error, stateless reset, idle timeout) interrupting `HELLO` is treated as connection closure, not a violation.

### Changes

`Hello` is forward-compatible via proto3 unknown-field skipping: optional metadata fields MAY be added to `Hello` without bumping the ALPN.
Breaking changes to the control stream framing or required handshake semantics ship with a new ALPN name ([QUIC and TLS](../01-transport/01-quic-and-tls.md)).
Node records extend independently through new EIP-778 keys ([ENR](../00-foundations/07-enr.md)).

## Failure modes

### No `HELLO`

A peer that stalls before completing `HELLO + FIN` holds resources for at most `HelloTimeout` (5 seconds) and is closed with `Timeout` before ever reaching `Admission` or `go-libp2p`.

### Large frames or protocol floods

`frame.Read` checks the frame length against `MAX_HELLO_FRAME` (16384 bytes) before allocating; `decodeHello` caps `protocols` at `MAX_PROTOCOLS` (1024) and `record` at `MAX_RECORD_SIZE` (300 bytes) before RLP decoding.

### Foreign or tampered ENR

Requiring `enr.Decode` signature verification AND `rec.PeerID() == conn.RemotePeer()` prevents a peer from replaying another node's signed record.

### Trailing bytes

Checking for immediate `io.EOF` after `HELLO` rejects unexpected extra frames (including legacy or bogus follow-up frames) deterministically with `ControlViolation`.

### Disclosure

`Hello.protocols` reveals which ethp2p protocols the node serves, and `Hello.record` reveals its signed ENR; both are encrypted inside TLS 1.3 and visible only to the authenticated peer.

## Rationale

### `HELLO + FIN` instead of a long-lived control stream

Closing the control stream immediately after `HELLO` returns its QUIC unidirectional stream credit immediately, removes per-connection control-reader goroutines after handshake, and leaves zero shutdown-frame ordering races.
Connection closure already has an atomic, reliable QUIC primitive (`CONNECTION_CLOSE`).

### Proto3 unknown-field skipping

Ignoring unknown fields in `Hello` allows rolling out non-breaking metadata (such as client hints or optional capabilities) across heterogeneous Ethereum clients without coordinating an ALPN flag day.
Hand-encoding with `google.golang.org/protobuf/encoding/protowire` eliminates `.pb.go` code generation while preserving 100% standard proto3 wire compatibility.

## Reference implementation

Root package `ethp2p` (`hello.go`, `conn.go`, `stack.go`) and package `enr` (`enr/enr.go`) ([ethp2p docs], [enr docs]).
Tests that check this spec: `stack_test.go` (`TestHelloForwardCompatIgnoresUnknownFields`, `TestHelloRejectsTrailingBytesAndBadENR`, `TestSetLocalRecordReflectedInSubsequentHello`) and `enr/enr_test.go`.
The example bytes were verified with `wire.AppendHeader`, `frame.Append`, `protowire`, and `enr.Sign`.

[EIP-778]: https://eips.ethereum.org/EIPS/eip-778
[ethp2p docs]: https://pkg.go.dev/github.com/ethp2p/ethp2p
[enr docs]: https://pkg.go.dev/github.com/ethp2p/ethp2p/enr
