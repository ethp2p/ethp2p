---
status: implemented
requires:
  - 02-streams.md
  - ../05-control/01-control.md
---

# Datagrams

Some Ethereum messages are small, frequent, ephemeral, and lose their value faster than a retransmission RTT—broadcast completion hints (`ENOUGH`), unaggregated or batched attestations, idempotent routing snapshots, and RTT probes.
Streams add stream-open credit, flow-control state, and reliable retransmission where none is wanted.
QUIC datagrams ([RFC 9221]) travel inside the authenticated, encrypted, congestion-controlled QUIC connection without retransmission or head-of-line blocking.
This document defines ethp2p's implemented RFC 9221 datagram framing, demultiplexing, bounded drop-on-overflow buffering, and usage policy.
Notation and the meaning of MUST and SHOULD are in [Conventions](../00-foundations/02-conventions.md); defined terms are in [Terminology](../00-foundations/03-terminology.md).

## Goals

- Multiple protocols share one connection's QUIC datagram channel with a single leading protocol header, matching stream routing.
- A slow or flooded datagram consumer never stalls QUIC packet processing or other protocols.
- A clear usage policy keeps datagrams strictly within single-packet, ephemeral workloads where unreliability is an advantage.

## Wire format

Datagrams are unidirectional, unordered, and unacknowledged.
Each QUIC `DATAGRAM` frame begins with a minimal uvarint protocol header (identical to [Streams](02-streams.md#stream-header)), followed immediately by the protocol's payload:

```text
datagram        = protocol_header || [kind] || payload   # kind present only for protocols that define kinds
protocol_header = uvarint(protocol_id)                   # minimal, 1..5 bytes; excludes 0 and 19
```

| Field | Width | Constraint |
| ----- | ----- | ---------- |
| `protocol_header` | 1 to 5 bytes | MUST be a valid stream header (`wire.ParseHeader`); protocol `0` and protocol `19` are invalid. |
| `kind` | 1 or more bytes | Owned and parsed by the receiving protocol where defined (for example, broadcast kind `3` = `ENOUGH`). |
| `payload` | Remainder of `DATAGRAM` frame | Owned by the named protocol; may be empty. |

The stack MUST NOT read past `protocol_header`.
For protocol ids below 128, `protocol_header` is 1 byte.
Announcing a protocol in `Hello.protocols` announces both its stream and datagram traffic; no separate control negotiation exists beyond QUIC's `max_datagram_frame_size` transport parameter.

### Constants

| Name | Value | Meaning |
| ---- | ----- | ------- |
| `DEFAULT_MAX_DATAGRAM_SIZE` | 1152 bytes | Default transport-level QUIC `DATAGRAM` payload budget (fits safely inside RFC 9000's 1200-byte minimum QUIC packet: `1200 - 25 - 16 - 3`); dynamically clamped downward if `quic-go` reports a smaller path limit. |
| `DATAGRAM_RING_SIZE` | 128 entries | Bounded per-`(conn, protocol)` receive queue capacity; drops newest on overflow. |
| Policy soft ceiling | `< 1100` bytes | Recommended maximum protocol payload so messages stay comfortably below single-packet MTU after headers. |

### Examples

Examples in hexadecimal:

```text
01 03 06 62 6c 6f 63 6b 73  protocol 1 (broadcast), kind 3 (ENOUGH), topic "blocks",
2c f2 4d ba ...             followed by 32-byte object_id (41 bytes total)

07 aa bb                    protocol 7 (no kinds), payload aa bb

ac 02                       protocol 300 (no kinds), empty payload
```

## Behavior

**Availability.**
Every ethp2p endpoint sets `EnableDatagrams: true` in its QUIC configuration ([QUIC and TLS](01-quic-and-tls.md)).
`Conn.MaxDatagramSize()` returns `0` if either side did not negotiate RFC 9221 datagrams (`!SupportsDatagrams.Local || !SupportsDatagrams.Remote`), and otherwise returns the current transport budget (initialized to `DEFAULT_MAX_DATAGRAM_SIZE` = 1152 bytes and monotonically clamped downward if `SendDatagram` encounters `*quic.DatagramTooLargeError`).
`Peer.MaxDatagramSize()` subtracts `len(wire.AppendHeader(nil, protoID))` from `Conn.MaxDatagramSize()` (returning `0` if datagrams are disabled or the budget cannot fit the header).
Protocols that use datagrams MUST function gracefully when `MaxDatagramSize() == 0` (for example, broadcast falls back to `STOP_SENDING(Redundant)` when datagrams are unavailable).

**Sending.**
A sender MUST NOT send datagrams before `HELLO` completes or for a protocol not in `shared`.
`Peer.SendDatagram(payload)` returns:

- `ErrPeerClosed` (wrapping close cause) if the peer route or connection is closed;
- `ErrDatagramsDisabled` if `Peer.MaxDatagramSize() == 0`;
- `ErrDatagramTooLarge` if `len(payload) > Peer.MaxDatagramSize()` or `quic-go` returns `*quic.DatagramTooLargeError`.

Otherwise it prepends `wire.AppendHeader(nil, protoID)` and sends one QUIC `DATAGRAM` frame.
Datagrams are never fragmented and never retransmitted.

**Receiving and demultiplexing.**
Each admitted connection runs one `readDatagrams` goroutine looping `conn.ReceiveDatagram(ctx)`.
For every received `DATAGRAM` frame, the receiver MUST:

1. Parse `protocol_header` via `wire.ParseHeader(raw)`.
   If parsing fails, returns incomplete (`n == 0`), or yields protocol `0` (`control`), silently discard the datagram.
2. Look up the matching `*Peer` in the connection's immutable `shared` route table.
   If the protocol is not shared (or stopped), silently discard the datagram.
3. Push `raw[n:]` into the `*Peer`'s bounded receive queue (`DATAGRAM_RING_SIZE = 128`).
   If the queue is full, drop the newly arrived datagram and increment the drop counter—NEVER block `readDatagrams`.

Receiving a malformed, unshared, or overflowed datagram MUST NOT close the connection, reset any stream, or signal the peer.
`Peer.ReceiveDatagram(ctx)` pops the next queued payload for that protocol.

**Shared connections.**
Stock `go-libp2p` does not use QUIC datagrams, so all `DATAGRAM` frames on a dual connection (`ethp2p_0p` or `ethp2p_0d`) belong exclusively to ethp2p without classification.

**Ordering.**
Datagrams are unordered relative to each other and relative to stream data.

## Usage policy

Datagrams are NOT a general-purpose replacement for QUIC streams.
Protocols built on ethp2p MUST follow this usage policy:

- **Allowed:** small (`< 1,100` bytes), ephemeral, fire-and-forget messages where a dropped packet is harmless or quickly superseded:
  - Soft-state broadcast `ENOUGH(topic, objectID)` tail-suppression hints ([Broadcast protocol](../03-broadcast/02-broadcast-protocol.md#enough-kind))
  - Unaggregated or compact batched attestations ([Attestation propagation](../03-broadcast/07-attestation-propagation.md), [Committee attestation broadcast](../03-broadcast/08-committee-attestation.md))
  - Idempotent routing or rank snapshots
  - RTT and liveness probes
- **Forbidden:**
  - Large erasure-coded shards or objects exceeding one MTU (which cannot fit in an unfragmented `DATAGRAM` frame and benefit from QUIC stream flow control and loss recovery)
  - Hard-state control messages whose loss corrupts protocol state (`HELLO`, `SUB`, `UNSUB`)

## Failure modes

- **Slow consumer.**
  Because each `(conn, protocol)` queue is bounded at `DATAGRAM_RING_SIZE` (128) and drops newest on overflow without blocking `readDatagrams`, a stalled protocol cannot back-pressure QUIC packet processing or starve other protocols' datagrams.
- **Malformed or unshared datagrams.**
  Invalid headers, protocol `0`, and unshared protocol ids are silently discarded and never close the connection, preventing cross-protocol DoS.
- **Lost datagrams.**
  Under packet loss, datagrams are never retransmitted; protocols such as broadcast handle this with soft-state fallbacks (per-`(peer, objectID)` 100 ms `ENOUGH` re-hint cooldown plus `STOP_SENDING(Redundant)`).
- **Path MTU shrinkage.**
  If path MTU decreases mid-connection and `quic-go` raises `*quic.DatagramTooLargeError`, `Conn.SendDatagram` atomically clamps `maxDatagram` downward so subsequent `MaxDatagramSize()` queries reflect the tighter budget.

## Rationale

**Protocol-prefixed datagrams matching stream headers.**
Reusing `wire.AppendHeader` / `wire.ParseHeader` lets streams and datagrams share one protocol registry and one `Hello.protocols` negotiation with 1-byte overhead for standard protocols.

**Bounded drop-on-overflow ring.**
Datagrams are explicitly unreliable; blocking the demux goroutine would convert one slow consumer into connection-wide head-of-line blocking, defeating the purpose of RFC 9221.

**Validated by Phase 1 broadcast bake-off.**
In `sim/BAKEOFF.md`, enabling RFC 9221 datagram `ENOUGH` hints reduced wasted tail bytes by 11.4% in `VerifiedCutThrough` and 57.5% in `AfterValidation` without per-object session streams, confirming datagrams as a first-class transport primitive in ethp2p.

## Reference implementation

Package `transport` (`transport/conn.go`, `transport/config.go`) and root package `ethp2p` (`datagram.go`, `peer.go`, `conn.go`) ([transport docs], [ethp2p docs]).
Tests that check this spec: `transport/transport_test.go` (`TestPureDialAcceptAndDatagrams`), `stack_test.go` (`TestDatagramSendReceiveAndDropOnOverflow`), and `compat/libp2p/interop_test.go` (`TestStockLibp2pDualSharedSingleConn`).

[RFC 9221]: https://www.rfc-editor.org/rfc/rfc9221
[transport docs]: https://pkg.go.dev/github.com/ethp2p/ethp2p/transport
[ethp2p docs]: https://pkg.go.dev/github.com/ethp2p/ethp2p
