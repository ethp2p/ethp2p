---
status: implemented
requires: []
---

# Terminology

Every term the specs define, in one place.
Each entry gives a short definition and links to the spec that owns the concept.
A spec links here for a term and does not define it again.
A spec that introduces a new term adds an entry here.

## Identity, ENR and QUIC

| Term | Meaning | Spec |
| ---- | ------- | ---- |
| Identity key | The secp256k1 key pair that identifies a node. | [Identity](05-identity.md) |
| Peer ID | The binary form of the libp2p `peer.ID` of the identity key, not the base-encoded string. | [Identity](05-identity.md) |
| Signed key | The certificate extension that binds the identity key to the certificate key. | [Identity](05-identity.md) |
| Certificate key | The throwaway P-256 key pair whose public key the TLS certificate carries. | [QUIC and TLS](../01-transport/01-quic-and-tls.md) |
| Node record (ENR) | An immutable, signature-verified [EIP-778] v4 record carrying identity, QUIC endpoints, and optional ethp2p capability flags. | [ENR](07-enr.md) |
| Application protocol name | The ALPN identifier the TLS 1.3 handshake negotiates: `ethp2p_0p`, `ethp2p_0d`, or `libp2p`. | [QUIC and TLS](../01-transport/01-quic-and-tls.md) |
| ALPN profile | The bidirectional stream multiplexing mode selected by ALPN: prefix (`ethp2p_0p`) or direction (`ethp2p_0d`). | [libp2p compatibility](../01-transport/04-libp2p-compat.md) |
| Deployment preset | The local QUIC parameter preset (`Interop` or `Shadow`): stream limits, receive windows, keep-alive, idle timeout, and path MTU discovery. | [QUIC and TLS](../01-transport/01-quic-and-tls.md) |
| QUIC frame | A unit of a QUIC packet, such as `STREAM`, `DATAGRAM` or `CONNECTION_CLOSE` ([RFC 9000]). The specs always say "QUIC frame" or name its type; "frame" alone means an ethp2p frame. | [QUIC and TLS](../01-transport/01-quic-and-tls.md) |
| Stream credit | The number of streams of one kind a peer may still open, as limited by the receiver's `MAX_STREAMS` QUIC frames. | [QUIC and TLS](../01-transport/01-quic-and-tls.md) |
| Outcome code | A QUIC application error code that states why a stream or connection ended: a value plus a one-bit namespace. | [Outcome codes](06-outcome-codes.md) |
| Stack code | An outcome code in the stack namespace (even wire values), for example `Closing`, `Refused`, or `BadHeader`. | [Outcome codes](06-outcome-codes.md) |
| Protocol code | An outcome code in the protocol namespace (odd wire values); the protocol that owns the stream gives it meaning. | [Outcome codes](06-outcome-codes.md) |

## Protocols and connections

| Term | Meaning | Spec |
| ---- | ------- | ---- |
| View | One stack's handle onto a shared physical QUIC connection. On a dual connection, closing the libp2p view leaves ethp2p alive, while closing ethp2p closes the physical QUIC connection. | [libp2p compatibility](../01-transport/04-libp2p-compat.md) |
| Stream header | The byte or bytes that begin every ethp2p stream: its protocol id, one minimal uvarint. Example: `01` begins a broadcast stream. | [Streams](../01-transport/02-streams.md) |
| Protocol id | The number that names a protocol on the wire, in stream headers, in datagram headers and in `Hello.protocols`. Id 19 (`0x13`) is reserved under `ethp2p_0p`. Example: broadcast is protocol 1. | [Streams](../01-transport/02-streams.md) |
| Protocol | The wire behavior of the streams and datagrams with one protocol id. Protocols are the only registered, announced and negotiated unit. | [Streams](../01-transport/02-streams.md) |
| Kind | A protocol's own minimal uvarint naming what a stream or datagram carries, written after the protocol header. Example: broadcast kind 2 is a self-contained coded shard stream and kind 3 is an `ENOUGH` datagram. | [Broadcast protocol](../03-broadcast/02-broadcast-protocol.md) |
| Frame | `uvarint(type) \|\| prefixed(payload)`: the unit a reader delimits on a stream after the stream header. Example: a `Hello` travels in one `HELLO` frame. | [Streams](../01-transport/02-streams.md) |
| Frame type | The minimal uvarint at the start of a frame that names what its payload carries, numbered within each protocol or kind. | [Streams](../01-transport/02-streams.md) |
| Payload limit | The largest frame payload a protocol accepts, such as `MAX_HELLO_FRAME` or `MAX_SHARD_HEAD_FRAME`. | [Streams](../01-transport/02-streams.md) |
| `Hello` | The proto3 message of the sole control frame, `HELLO` (type 1), followed immediately by FIN; it lists the protocols the sender serves and may carry its node record. | [Control protocol](../05-control/01-control.md) |
| Control violation | Any departure from the control protocol; the receiver closes the connection with `ControlViolation`. | [Control protocol](../05-control/01-control.md) |
| Admission | The caller-supplied check run after `HELLO` and outside stack locks before committing a peer or releasing a coexisting libp2p view. | [Connection lifecycle](../01-transport/03-connection-lifecycle.md) |
| Post-admission release | Holding a dual connection's libp2p view until native `HELLO`, admission, capacity, and duplicate checks commit (`ReleaseLibp2p`). | [libp2p compatibility](../01-transport/04-libp2p-compat.md) |
| Capacity decline | Switching a dual endpoint's advertised ALPNs to plain `libp2p` when native ethp2p is at `MaxPeers`, so libp2p continues unaffected. | [libp2p compatibility](../01-transport/04-libp2p-compat.md) |
| Duplicate | A second connection between the same two peers; tie-breaking keeps one and closes the other with `Duplicate`. | [Connection lifecycle](../01-transport/03-connection-lifecycle.md) |
| Classification | Peeking the first byte of an incoming bidirectional stream on a dual `ethp2p_0p` connection to decide whether libp2p (`0x13`) or ethp2p owns it. | [libp2p compatibility](../01-transport/04-libp2p-compat.md) |
| Legacy peer | A peer that negotiated `libp2p` instead of `ethp2p_0p` or `ethp2p_0d`. Its connection has no ethp2p view. | [libp2p compatibility](../01-transport/04-libp2p-compat.md) |
| Datagram | The payload of one RFC 9221 QUIC `DATAGRAM` frame carrying `uvarint(protocol_id) \|\| payload`. | [Datagrams](../01-transport/05-datagrams.md) |

## Broadcast

| Term | Meaning | Spec |
| ---- | ------- | ---- |
| Topic | A named broadcast interest (`TopicID`) bound to one coding scheme, one relay mode, and one single-goroutine actor. | [Broadcast framework](../03-broadcast/01-broadcast-framework.md) |
| Object | An application payload published to a topic, identified by `ObjectID` (32 bytes). Example: one execution payload or header. | [Broadcast framework](../03-broadcast/01-broadcast-framework.md) |
| Manifest | Immutable coding metadata carried in a self-contained header (`ObjectID`, `Commitment`, `SchemeID`, `ObjectLength`, `Params`). | [Broadcast framework](../03-broadcast/01-broadcast-framework.md) |
| Piece | One verifiable transmission unit (`Header`, `Body`) produced by a coding scheme; a whole object has one piece, an RS object has `n` shards. | [Broadcast framework](../03-broadcast/01-broadcast-framework.md) |
| Evidence | Optional application-defined bytes carried in an object or shard header (for example, a signed builder bid or commitment attestation) checked by `Admit`. | [Broadcast framework](../03-broadcast/01-broadcast-framework.md) |
| Offer | The pre-body admission summary (`From`, `ID`, `Size`, `Commitment`, `Evidence`) presented to `TopicConfig.Admit`. | [Broadcast framework](../03-broadcast/01-broadcast-framework.md) |
| Relay mode | Whether a relay holds forwarding until full decode and `Delivery.Accept()` (`AfterValidation`) or forwards each verified piece immediately (`VerifiedCutThrough`). | [Broadcast framework](../03-broadcast/01-broadcast-framework.md) |
| Delivery | A decoded object pulled from `Topic.Receive(ctx)` whose application verdict is resolved via `Accept()`, `Reject(err)`, or `Ignore()`. | [Broadcast framework](../03-broadcast/01-broadcast-framework.md) |
| Scheme | A non-generic coding plugin (`ID`, `Encode`, `Open`) that produces per-object sessions without importing `ethp2p`. | [Broadcast framework](../03-broadcast/01-broadcast-framework.md) |
| Session | Per-object coding state (`Verify`, `Wants`, `Add`, `Next`, `Sent`, `Detach`, `Decode`) owned exclusively by the topic's single actor goroutine. | [Broadcast framework](../03-broadcast/01-broadcast-framework.md) |
| Verdict | The session's classification of a verified piece: `VerdictAccepted`, `VerdictRedundant`, or `VerdictInvalid`. | [Broadcast framework](../03-broadcast/01-broadcast-framework.md) |
| Send outcome | The reported result of an outbound piece send: `SendWritten`, `SendRemoteRedundant`, `SendCancelled`, or `SendFailed`. | [Broadcast framework](../03-broadcast/01-broadcast-framework.md) |
| `ENOUGH` hint | A soft-state RFC 9221 datagram (`kind=3`) telling active peers that this node already has enough pieces for `(topicID, objectID)`. | [Broadcast protocol](../03-broadcast/02-broadcast-protocol.md) |
| Fault | An attributable peer protocol or validation violation (`FaultBadOffer`, `FaultBadPieceProof`, `FaultMalformedWire`, `FaultInvalidObject`) reported off-actor to `OnFault`. | [Broadcast framework](../03-broadcast/01-broadcast-framework.md) |
| Observer | A non-blocking local sink for broadcast metrics and events (`OnPublish`, `OnPieceRecv`, `OnPieceSent`, `OnDecoded`); not on the wire. | [Broadcast framework](../03-broadcast/01-broadcast-framework.md) |

## Reed-Solomon

| Term | Meaning | Spec |
| ---- | ------- | ---- |
| Shard | An RS piece with index `i` in `0..n-1`; indices `0..k-1` are systematic data shards and `k..n-1` are parity shards. | [Reed-Solomon](../03-broadcast/05-reed-solomon.md) |
| Merkle commitment | The 32-byte root of the deterministic domain-separated SHA-256 Merkle tree over all `n` shards (padded to `nextPow2(n)`). | [Reed-Solomon](../03-broadcast/05-reed-solomon.md) |
| Inclusion proof | The `log2(nextPow2(n))` 32-byte sibling hashes authenticating one shard against the Merkle commitment. | [Reed-Solomon](../03-broadcast/05-reed-solomon.md) |
| Monotonic peer inventory | Per-peer record of known held shards that is never cleared on send cancellation, preventing redundant re-offers. | [Reed-Solomon](../03-broadcast/05-reed-solomon.md) |
| Allocation count | Per shard, the outbound dispatches started and not failed; shards with the lowest allocation count are offered first. | [Reed-Solomon](../03-broadcast/05-reed-solomon.md) |
| Forward count | Per shard, the confirmed written sends by a relay, bounded by the forward multiplier (`SendRemoteRedundant` does not consume it). | [Reed-Solomon](../03-broadcast/05-reed-solomon.md) |
| Forward multiplier | The configuration bound on each shard's relay forward count (default 4). | [Reed-Solomon](../03-broadcast/05-reed-solomon.md) |

## RLNC

| Term | Meaning | Spec |
| ---- | ------- | ---- |
| Generation | A partition of the message that is coded independently. | [RLNC](../03-broadcast/06-rlnc.md) |
| Basis | The linearly independent pieces a node holds for a generation, in echelon form. | [RLNC](../03-broadcast/06-rlnc.md) |
| Coefficient vector | Per piece, the scalars recording the combination that produced it; its length is the generation size. | [RLNC](../03-broadcast/06-rlnc.md) |
| Rank | The size of a node's basis for a generation; at the generation size it decodes. | [RLNC](../03-broadcast/06-rlnc.md) |
| Recoding | Producing a new random linear combination from a generation's basis. | [RLNC](../03-broadcast/06-rlnc.md) |
| Have-list | The RLNC routing snapshot: the sender's rank for each generation it has progressed in. | [RLNC](../03-broadcast/06-rlnc.md) |

[EIP-778]: https://eips.ethereum.org/EIPS/eip-778
[RFC 9000]: https://www.rfc-editor.org/rfc/rfc9000
