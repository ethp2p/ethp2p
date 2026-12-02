---
status: implemented
requires:
  - ../01-transport/01-quic-and-tls.md
---

# Outcome codes

A physical QUIC connection is shared between protocol stacks, and streams belong to protocols, so a peer needs to tell "unsupported", "refused", "timed out", "redundant" and "not interested" apart.
Every stream reset and connection close that ethp2p sends therefore carries an outcome code: a QUIC application error code with a defined layout.
This document defines the code space, the stack codes, and how receivers and protocol authors use codes.
Notation and the meaning of MUST and SHOULD are in [Conventions](02-conventions.md); defined terms are in [Terminology](03-terminology.md).

## Goals

- A peer can tell why a stream or a connection ended.
- Every code fits in one byte.
- A new code never breaks an older peer.

## Wire format

An outcome code is a QUIC application error code with this layout:

```text
wire_code = value << 1 | namespace   # namespace 0: stack (even), 1: protocol (odd)
```

A wire code is a QUIC variable-length integer.
A value below 32 encodes in one byte and a value below 8192 in two.

| Signal | Carries |
| ------ | ------- |
| `RESET_STREAM` or `STOP_SENDING` | A full wire code, either namespace. |
| Application `CONNECTION_CLOSE` (`0x1d`) | A full wire code in the stack namespace (even); the reason phrase is the code's name. |

There is no control-stream shutdown frame; connection termination always travels in QUIC `CONNECTION_CLOSE`.
A protocol code is interpreted by the protocol that owns the stream it resets, as named by its stream header; the protocol is not encoded, because both endpoints already know it.
Protocol code `0` means "no protocol-specific reason".

Stack codes (namespace 0):

| Value | Wire code | Name | Sent by | Meaning |
| ----: | --------: | ---- | ------- | ------- |
| 0 | 0 | `Unspecified` | anyone | No specific reason, including ordinary cancellation. |
| 1 | 2 | `Refused` | anyone | The receiver will not process this stream or denied admission. |
| 2 | 4 | `Timeout` | anyone | A deadline expired. |
| 3-7 | 6-14 | unassigned | none | |
| 8 | 16 | `BadHeader` | stack | The stream header was invalid. |
| 9 | 18 | `UnsupportedProtocol` | stack | The stream's protocol is not shared on this connection. |
| 10 | 20 | `Closing` | stack | The stack connection or protocol route is closing. |
| 11 | 22 | `ControlViolation` | stack | The control stream protocol was violated. |
| 12 | 24 | `NoSharedProtocols` | stack | No protocol other than control is shared on the connection. |
| 13 | 26 | `Duplicate` | stack | Another connection to the same peer was kept. |
| 14-31 | 28-62 | reserved | none | Future stack codes, each one byte. |

Normative broadcast protocol codes (namespace 1, `value<<1 | 1`; defined in [Broadcast framework](../03-broadcast/01-broadcast-framework.md#outcome-codes)):

| Value | Wire code | Name | Meaning |
| ----: | --------: | ---- | ------- |
| 1 | 3 (`0x03`) | `Redundant` | The receiver already holds the piece or has enough pieces to decode. |
| 2 | 5 (`0x05`) | `NotInterested` | The receiver is not subscribed to the topic or does not want the object. |

Application codes of a closing physical connection that are not ethp2p stack codes:

| Code | Meaning |
| ---: | ------- |
| 0 | Normal close by plain `libp2p`, or an unclaimed legacy connection. |
| 1 | Generic transport failure, unsupported negotiated ALPN, or a libp2p delivery queue overflow. |

Examples: `ControlViolation` is value 11, wire code 22 (`0x16`).
The same value 1 is wire code 2 (`0x02`, `Refused`) in the stack namespace and wire code 3 (`0x03`, broadcast `Redundant`) in the protocol namespace.

## Behavior

1. A receiver MUST read a stack value that is unassigned or unknown on a stream reset as `Unspecified`.
   An odd or unknown application error code in a `CONNECTION_CLOSE` MUST be treated as a plain connection error, not a defined stack close.
2. A connection rejected because the transport accept queue is full MUST be closed with `Unspecified`.
   There is no overload code, so a peer cannot probe receiver load from connection closes.
3. Protocols SHOULD use the shared stack codes `Refused` and `Timeout` instead of defining equivalents, so senders handle refusal and timeouts uniformly.
   Values 0 to 2 are shared: either endpoint MAY send them on any stream.
   Values 8 to 31 describe stack outcomes and SHOULD be used only for those.
4. The stack MUST preserve every received protocol value and hand it to the protocol that owns the stream, which applies its own fallback for values it does not define.
5. A protocol specification SHOULD:
   - give the most frequent outcomes the lowest values, so they encode in one byte;
   - keep its code set below 32 values, without sparse, bit-field or category-range layouts;
   - never give value `0` a meaning;
   - use codes for why a stream ended, not for structured data;
   - publish its code table, add values only at the end, and never renumber or reuse a value.
6. The code space is extended in place.
   New stack codes take the reserved values 14 to 31 or the unassigned values 3 to 7.
   A protocol adds protocol codes at the end of its own table.

**Non-normative concurrent races.**
Outcome codes are normative in deterministic single-cause scenarios.
When local cancellation, deadline expiry, and remote reset or connection close race concurrently, any valid terminal error is acceptable, and implementations are not required to serialize cancellation just to force a particular winner.

## Failure modes

- **Unknown value.**
  A new stack code never breaks an older peer: on stream resets it reads as `Unspecified`, and on `CONNECTION_CLOSE` it reads as a plain connection error.
- **Load probing.**
  Because transport accept overflow carries `Unspecified`, a peer cannot learn the receiver's load from closes.
- **Odd or forged close codes.**
  A `CONNECTION_CLOSE` carrying an odd (protocol-namespace) or unassigned code never maps to a stack close code, preventing a peer from spoofing undefined stack reasons or confusing libp2p's application code 1 with a stack code.

## Rationale

**Small codes.**
Keeping stack and protocol values below 32 keeps every code to one byte, and the guidance to protocol authors derives from this.

**Direct QUIC `CONNECTION_CLOSE`.**
Because closing ethp2p closes the physical QUIC connection directly, carrying the stack code in `CONNECTION_CLOSE` is both immediate and atomic, eliminating separate control-stream shutdown framing and its race conditions.

**The protocol is not encoded in a code.**
Both endpoints already know the protocol from the stream's header, so a protocol code needs only a value.

**No overload code.**
A dedicated overload stack code would tell a peer how loaded the receiver is.

## Reference implementation

Package `wire` ([docs]) and `transport.ConnError` (`transport/errors.go`).
Tests that check this spec: `wire/wire_test.go` and `transport/transport_test.go`.
The values were produced with `wire.Code.Wire` and `wire.ParseCode`.

[docs]: https://pkg.go.dev/github.com/ethp2p/ethp2p/wire
