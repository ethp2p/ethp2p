---
status: implemented
requires:
  - ../01-transport/02-streams.md
  - ../01-transport/05-datagrams.md
---

# Broadcast framework

Store-and-forward broadcast forces every relay to receive, decode, and validate an entire object before forwarding the first byte, so multi-hop latency grows linearly with object size and constrained uplinks bottleneck the mesh.
ethp2p v2 broadcast unifies whole-object and erasure-coded parallel dissemination behind one protocol (protocol 1), one non-generic `Scheme`/`Session` SPI, one pull-based bounded delivery model, and explicit trust modes (`AfterValidation` vs `VerifiedCutThrough`).
This document defines the architecture, trust model, admission and pull delivery contracts, outcome codes, goroutine ownership, and the `Scheme`/`Session` SPI.
The concrete wire grammar, RFC 9218 non-incremental priority rules, and resource bounds are in [Broadcast protocol](02-broadcast-protocol.md); concrete schemes are [Reed-Solomon](05-reed-solomon.md) and proposed [RLNC](06-rlnc.md).
Notation and the meaning of MUST and SHOULD are in [Conventions](../00-foundations/02-conventions.md); defined terms are in [Terminology](../00-foundations/03-terminology.md).

## Goals

- Support both store-and-forward (`AfterValidation`) and authenticated cut-through (`VerifiedCutThrough`) relaying without ever forwarding unauthenticated data.
- Keep topic state strictly single-threaded per `Topic` actor while running cryptographic verification, encoding, decoding, admission, and QUIC I/O off-actor on bounded workers.
- Never silently drop decoded deliveries under application backpressure: reserve queue slots and bytes before admitting inbound offers and refuse observably at capacity.
- Decouple coding schemes (`broadcast/whole`, `broadcast/rs`, or out-of-tree schemes) cleanly from `ethp2p` and QUIC via a non-generic `Scheme`/`Session` SPI.

## Architecture and roles

Broadcast attaches to `ethp2p.Stack` as protocol 1 (`broadcast.Protocol = 1`).
An `Engine` registers protocol 1 once via `broadcast.New(stack, limits)`, accepts admitted `*ethp2p.Peer` handles from the stack, and multiplexes them across joined `Topic` instances (`Engine.Join(id, cfg)`).
Each `Topic` owns one `TopicID`, one `Scheme`, one `RelayMode`, one `Admit` callback, one `OnFault` callback, one scheduling `Priority`, and bounded delivery limits (`MaxPending`, `MaxBytes`).

```text
origin                           relay                            peer
  | -- Shard (self-contained) ---> |                                |
  |                                | -- Admit + Verify (off-actor)  |
  |                                | -- Shard (VerifiedCutThrough)->|
  |                                | <- ENOUGH datagram (kind 3) ---|
  | <- ENOUGH datagram (kind 3) ---|                                |
```

In `AfterValidation` mode, the relay waits until `k` verified pieces arrive, decodes the full object, delivers `*Delivery` via `Topic.Receive(ctx)`, and forwards zero outbound data streams until the application calls `Delivery.Accept()`.

## Trust model and relay modes

Every topic MUST select one of two explicit `RelayMode` policies:

| Mode | Forwarding gate | Required commitment authority | Recommended workload |
| ---- | --------------- | ----------------------------- | -------------------- |
| `AfterValidation` | Relay MUST NOT transmit any piece or whole object to any peer until full decode completes AND the application calls `Delivery.Accept()`. | None beyond full-object application validation. | Small topics (`<= 64 KiB`, headers, compact gossip) or topics without a trusted commitment authority. |
| `VerifiedCutThrough` | Relay MAY forward each piece immediately after (1) `TopicConfig.Admit` accepts the `Offer` (manifest + `evidence`) AND (2) `Session.Verify(header, body)` passes for that piece. | Mandatory: `Admit` MUST cryptographically verify that `Offer.Commitment` is bound to an authorized publisher (for example, a signed builder bid or proposer commitment in `Offer.Evidence`). | Large latency-critical objects (`>= 256 KiB` to `2 MiB`, such as execution payloads and blobs) where store-and-forward misses slot deadlines. |

Unauthenticated cut-through relaying is forbidden: under `VerifiedCutThrough`, a piece that fails `Admit` or `Session.Verify` MUST be rejected, reported via `OnFault`, and NEVER stored or forwarded.
Phase 1 real-QUIC bake-off measurements (`sim/BAKEOFF.md`) confirmed that `AfterValidation` misses 4-second deadlines on 2 MiB payloads across multi-hop and constrained-uplink topologies (0–71% hit rate), whereas `VerifiedCutThrough` with Merkle-verified RS shards delivers 100% within deadline (`1.40s` chain-8, `2.56s` mesh-20, `3.01s` 10 Mbps constrained origin).

## Outcome codes

Broadcast uses protocol 1 and defines two protocol-namespace outcome codes (`value<<1 | 1`) alongside shared stack codes ([Outcome codes](../00-foundations/06-outcome-codes.md)):

| Value | Wire code | Name | Meaning |
| ----: | --------: | ---- | ------- |
| 1 | `0x03` | `Redundant` | Receiver already holds the piece, already has enough pieces to decode, or has retired/completed the object. |
| 2 | `0x05` | `NotInterested` | Receiver is not joined to the topic, or `Admit` refused the offer without peer fault (`ErrNotWanted`). |

Broadcast also uses stack codes `Unspecified` (`0x00`), `Refused` (`0x02`, malformed frames, invalid offers/proofs, or overloaded delivery queue), `Timeout` (`0x04`, header or body read deadline exceeded), `BadHeader` (`0x10`, invalid or unknown stream kind), `Closing` (`0x14`, peer or topic shutdown), and `ControlViolation` (`0x16`, duplicate or malformed control stream).

## Pull delivery and verdicts

Application consumption is pull-based via `Topic.Receive(ctx) (*Delivery, error)` with strictly bounded memory and zero silent drops:

1. **Backpressure reservation:** Before admitting a new inbound object for local delivery, the topic reserves one slot against `MaxPending` (default 32) and `Offer.Size` against `MaxBytes` (default 64 MiB).
   At capacity, new inbound offers MUST be refused observably (incrementing `TopicStats.RefusedOverloaded` and resetting with `Refused` / `ErrOverloaded`), NEVER silently dropping an already-decoded delivery.
2. **Cancel safety:** If `ctx` cancels while waiting in `Topic.Receive(ctx)`, no queued `*Delivery` is lost; it remains in the queue for the next `Receive` caller.
3. **Read-only payload:** `Delivery.ID` and `Delivery.Data` expose the decoded object as a shared read-only slice; callers MUST NOT mutate `Delivery.Data`.
4. **Explicit verdicts (first verdict wins):**
   - `Delivery.Accept() error`: transitions an `AfterValidation` session to serveable and wakes outbound peer workers.
     Returns `ErrExpired` if `now > serveUntil` or `ErrRetired` if `Topic.Retire(id)` was called (never resurrects serving; bytes remain readable for local import).
   - `Delivery.Reject(err error)`: discards the candidate object, stops serving it, and dispatches `FaultInvalidObject` off-actor to `OnFault` for attributable suppliers (for example, a single-source whole object or faulty piece supplier).
   - `Delivery.Ignore()`: discards the candidate object with no peer fault.
5. **Expiry:** Unresolved deliveries expire at `serveUntil`, releasing their queue reservation and incrementing `TopicStats.ExpiredUnresolved`.
   Subsequent verdict calls on an already-resolved delivery are idempotent no-ops.

## Publishing, admission and retirement

**Publishing (`Topic.Publish`).**
`Topic.Publish(ctx, obj, opts)` copies `obj.Data` via `bytes.Clone` before returning so callers may safely reuse their buffer.
`Scheme.Encode(obj.ID, data)` and optional `opts.Attest(ctx, manifest)` run on the caller's goroutine (off-actor), then the origin session is registered with `opts.ServeUntil`.
Publishing does not echo locally to `Topic.Receive`; re-publishing an identical `(ObjectID, Commitment)` is idempotent.

**Pre-body offer admission (`TopicConfig.Admit`).**
For every unknown inbound object, the peer reader parses the bounded header (`HEADER` or `SHARD_HEAD`), validates topic subscription and size bounds, and invokes `Admit(ctx, Offer{From, ID, Size, Commitment, SchemeID, Params, Evidence})` off-actor BEFORE allocating or reading the payload body:

- Returning `(serveUntil, nil)` admits the object for serving until `serveUntil`. For `AfterValidation`, a `nil` `Admit` admits objects with a default 30-second TTL; `Engine.Join` MUST reject `VerifiedCutThrough` with a `nil` `Admit`.
- Returning `ErrNotWanted` refuses the stream with `NotInterested` and zero peer fault.
- Returning `broadcast.Invalid(err)` refuses the stream with `Refused` and reports `FaultBadOffer` to `OnFault` for `Offer.From`.

**Retirement (`Topic.Retire`).**
`Topic.Retire(id)` immediately stops serving `id`, cancels active outbound sends for `id`, and suppresses subsequent inbound pieces for `id` with `Redundant` (preventing expired slots or superseded blocks from wasting bandwidth).

## Coding schemes

Coding logic sits behind the non-generic `Scheme` and `Session` interfaces in package `broadcast`, keeping `broadcast` independent of concrete schemes and keeping scheme packages independent of `ethp2p` and QUIC (`PeerKey uint64` abstracts `ethp2p.ConnID`):

```go
type Manifest struct {
    ObjectID     ObjectID
    Commitment   [32]byte
    SchemeID     uint8
    ObjectLength uint32
    Params       []byte
}

type Piece struct {
    Header []byte
    Body   []byte
}

type Scheme interface {
    ID() uint8
    Encode(id ObjectID, data []byte) (Manifest, Session, error)
    Open(m Manifest) (Session, error)
}

type Session interface {
    Verify(header, body []byte) (Piece, error)             // pure over immutable manifest; reader/verify workers
    Wants(header []byte) bool                              // Topic actor ONLY
    Add(from PeerKey, p Piece) (v Verdict, decodable bool) // Topic actor ONLY
    Next(to PeerKey) (header, body []byte, ok bool)        // Topic actor ONLY
    Sent(to PeerKey, header []byte, r SendResult)          // Topic actor ONLY
    Detach(PeerKey)                                        // Topic actor ONLY
    Decode(context.Context) ([]byte, error)                // decode worker once; inputs frozen
}

type PieceSizer interface {
    PieceSize(m Manifest, header []byte) (int, error)      // optional pre-body header validation & exact body length
}

type Routing interface {
    Snapshot() []byte
    Observe(from PeerKey, snapshot []byte) error
}
```

### Concrete scheme pairing

Two concrete schemes ship in their own subpackages:

| Package | `SchemeID` | Description | Recommended use (`sim/BAKEOFF.md`) |
| ------- | ---------: | ----------- | ---------------------------------- |
| `broadcast/whole` | `1` | Single-piece whole object (`k=1, n=1`); `Commitment = SHA256(data)`. | Small `AfterValidation` topics (`<= 64 KiB`), saving ~17% total QUIC bytes with minimal heap and zero coding overhead. |
| `broadcast/rs` | `2` | Reed-Solomon with domain-separated SHA-256 Merkle proofs and monotonic peer inventory ([Reed-Solomon](05-reed-solomon.md)). | Medium-to-large topics (`>= 256 KiB`) and ALL `VerifiedCutThrough` topics. |

### Verdicts and send outcomes

| Verdict | Meaning |
| ------- | ------- |
| `VerdictAccepted` | Verified piece added new information toward decoding. |
| `VerdictRedundant` | Piece already held or session already decodable/complete. |
| `VerdictInvalid` | Piece rejected by session validation. |

| SendOutcome | Meaning |
| ----------- | ------- |
| `SendWritten` | Piece stream written cleanly to FIN. |
| `SendRemoteRedundant` | Remote cancelled read with `Redundant` (peer already has piece or object). |
| `SendCancelled` | Local send aborted before completion (for example, `ENOUGH` received, `Retire`, or shutdown). |
| `SendFailed` | Transport or stream write error; delivery to peer is unknown. |

## Concurrency and goroutine ownership

Every `Topic` enforces strict single-goroutine actor ownership so `Session` implementations require zero mutexes:

| Goroutine | Exclusively owns | MUST NOT do |
| --------- | ---------------- | ----------- |
| `Engine.acceptPeers` (1 per `Engine`) | Accepting `*ethp2p.Peer` from `Registration`, spawning peer loops, notifying topics of peer connect/disconnect | Hold `Engine.mu` while posting to topic inboxes |
| `Topic.run` (1 per `Topic`) | `members`, `sessions`, `retired`, `pending` deliveries, and ALL `Session.{Wants,Add,Next,Sent,Detach}` calls | Call `Admit`, `OnFault`, `Encode`, `Verify`, `Decode`, or QUIC I/O |
| Peer inbound reader + bounded verify workers (`MaxVerifyWorkers`) | Reading uni streams & datagrams, checking header bounds, invoking `Admit` and `Session.Verify`, posting fenced `(sessionID, connID)` completions to `Topic.inbox` | Mutate `Topic` or `Session` state |
| Peer outbound workers (`MaxOutboundPerPeer`, default 8) | Pulling next `(topic, session, header, body)` in strict `Topic.Priority` order (round-robin within equal priority), setting RFC 9218 non-incremental priority, writing uni stream, reporting `SendResult` | Block other peers or hold topic actor |
| Decode workers (`MaxDecodeWorkers`) | Running `Session.Decode(ctx)` once on frozen inputs, posting decoded payload to `Topic.inbox` | Mutate `Session` or call `Delivery` callbacks |

Off-actor completions MUST be fenced by `(sessionID, connID)` so stale results from a retired session or replaced connection are silently ignored.

## Fault reporting and observability

Library hot paths MUST NOT emit `slog` logs.
Instead:

- Peer faults (`FaultBadOffer`, `FaultBadPieceProof`, `FaultMalformedWire`, `FaultInvalidObject`) are reported reliably off-actor via `TopicConfig.OnFault(Fault)`. `Topic.Close()` drains already-queued faults before returning (callers MUST NOT invoke `Topic.Close()` or `Engine.Close()` synchronously inside `OnFault`).
- Counters are exposed via `Topic.Stats()` (`Peers`, `ActiveSessions`, `PendingDeliveries`, `PendingBytes`, `UnresolvedDeliveries`, `Published`, `Delivered`, `RefusedOverloaded`, `ExpiredUnresolved`, `PayloadBytesSent`, `PayloadBytesRecv`, `WastedBytesSent`).
- Real-time simulation and telemetry hooks plug into non-blocking `Observer` (`OnPublish`, `OnPieceRecv`, `OnPieceSent`, `OnDecoded`).

## Shutdown

All spawned goroutines are tracked by `sync.WaitGroup` and joined before `Close()` returns.
Closing `Engine` before `Stack` OR closing `Stack` before `Engine` MUST both terminate cleanly without deadlock or goroutine leaks.

## Reference implementation

Packages `broadcast`, `broadcast/whole`, and `broadcast/rs` ([broadcast docs], [whole docs], [rs docs]).
Empirical wire bake-off methodology and results: `sim/BAKEOFF.md`.

[broadcast docs]: https://pkg.go.dev/github.com/ethp2p/ethp2p/broadcast
[whole docs]: https://pkg.go.dev/github.com/ethp2p/ethp2p/broadcast/whole
[rs docs]: https://pkg.go.dev/github.com/ethp2p/ethp2p/broadcast/rs
