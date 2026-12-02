# 03 — Behavioral Constraints & Dependency Interactions

Opaque behavior IDs resolve to [`02-inventory.md`](02-inventory.md) and [`inventory/`](inventory/). Conflict IDs (`C-xxx`) resolve to [`01-coverage.md`](01-coverage.md); counterfactual clusters (`CF-xxx`) resolve to [`04-renegotiation.md`](04-renegotiation.md).

---

## 1. High-Pressure Dependency & Constraint Graph

Isolated `Local`/`Negligible` leaves are omitted from the diagram for readability; all edges appear in the Typed Dependency Register below.

```mermaid
flowchart TD
  B008["B-008: QUIC v1 + TLS 1.3 Substrate"]
  B009["B-009: Concrete quic-go Stream Exposure"]
  B033["B-033: Explicit Stream Cancel Discipline"]
  B001["B-001: Secp256k1 Shared Identity"]
  B002["B-002: Libp2p X.509 Cert + PeerID"]
  B024["B-024: Single Conn Per Peer"]

  B011["B-011: Dual-View Libp2p Coexistence"]
  B012["B-012: 0x13 Bidi Stream Classifier"]
  B013["B-013: Protocol 19 Ban"]
  B014["B-014: Dial Libp2p Side Effect"]
  B018["B-018: Late Uni Stream Drainer"]
  B056["B-056: 6-to-8-Step Shutdown Order"]
  B058["B-058: Whole-Conn Byte Stats"]
  B059["B-059: Root go-libp2p Fork Dep"]

  B019["B-019: Control HELLO + GOAWAY"]
  B020["B-020: Reject Unknown Proto Fields"]
  B021["B-021: Startup-Frozen Protocols"]
  B005["B-005: Static Startup Local ENR"]

  B045["B-045: EC Partial Relaying"]
  B046["B-046: Ephemeral Chunk Uni Streams"]
  B047["B-047: Serial 1-Goroutine Chunk Writer"]
  B048["B-048: RS + O-of-N Hash Preamble"]
  B049["B-049: RS Validation & Leopard Gaps"]
  B050["B-050: Dead RS Relay Bitmaps + Origin Leak"]
  B051["B-051: ChunkSent Unset on Cancel"]
  B052["B-052: RS Emit Planner + Multiplier"]
  B054["B-054: Unvalidated Routing Updates"]
  B055["B-055: Generic Pull-Poll Strategy"]

  B029["B-029: Byte-by-Byte Stream Header"]
  B034["B-034: Single-Proto Broadcast Mux"]
  B036["B-036: Dynamic Subs + 6-Phase outState"]
  B038["B-038: Unauth First-Opener Lock-In"]
  B039["B-039: Monotonic 4-Stage + 0x03 Reset"]
  B040["B-040: Mid-Decode Drop + 5m TTL"]
  B041["B-041: Pre-OPEN Chunk Parking"]
  B043["B-043: Single-Goroutine Channel Actor"]
  B057["B-057: Inline Sync Observers"]
  B016["B-016: Interop vs Shadow Presets"]

  B008 -->|necessitates| B009
  B009 -->|necessitates| B033
  B001 -->|necessitates| B002
  B001 -->|shares_assumption A-005| B024

  B011 -->|necessitates| B012
  B012 -->|necessitates| B013
  B011 -->|necessitates| B002
  B011 -->|necessitates| B014
  B011 -->|necessitates| B018
  B011 -->|necessitates| B056
  B011 -->|necessitates| B059
  B019 -->|accommodates GOAWAY| B011
  B011 -.->|overlaps_constraint| B012
  B011 -.->|shares_assumption A-001| B058

  B020 -.->|overlaps_constraint| B021
  B005 -.->|overlaps_constraint| B019
  B005 -.->|shares_assumption A-006| B021

  B045 -->|necessitates| B046
  B045 -->|necessitates| B048
  B045 -->|necessitates| B052
  B045 -->|necessitates| B055
  B046 -->|necessitates| B029
  B046 -->|necessitates| B034
  B046 -->|necessitates| B016
  B041 -->|accommodates| B046
  B046 <-->|interacts_with| B047
  B046 <-->|interacts_with| B033

  B039 -->|necessitates| B048
  B038 -->|necessitates| B039
  B038 <-->|interacts_with| B040
  B038 -.->|overlaps_constraint| B049
  B038 -.->|shares_assumption A-002| B054
  B040 <-->|interacts_with| B041

  B036 <-->|interacts_with Phase 5/6| B050
  B050 -.->|overlaps_constraint| B051
  B055 -->|accommodates| B043
  B036 <-->|interacts_with Engine.mu| B043
  B043 <-->|interacts_with| B057
```

---

## 2. Typed Dependency Register

| Source | Relationship | Target | Epistemic Basis | Mechanism & Evidence |
|---|---|---|---|---|
| `B-011` | `necessitates` | `B-012` | `Necessary` | Sharing one physical QUIC connection with `go-libp2p` requires peeking inbound bidi streams to separate multistream-select from `ethp2p` (`transport/libp2p.go:191-261`). |
| `B-012` | `necessitates` | `B-013` | `Necessary` | First-byte `0x13` classification requires banning `0x13` (`19`) from every `ethp2p` stream header (`wire/wire.go:12-15`). |
| `B-011` | `necessitates` | `B-002` | `Necessary` | Coexisting inside `go-libp2p` TLS handshakes requires the `1.3.6.1.4.1.53594.1.1` X.509 extension and multihash `PeerID` (`transport/cert.go:26`). |
| `B-011` | `necessitates` | `B-014` | `Necessary` | Exposing dual views on outbound `ethp2p_0` dials requires delivering the secondary `*libp2pConn` to `libp2pListener` and falling back on `AlpnLibp2p` (`transport/ethp2p.go:64-80`). |
| `B-011` | `necessitates` | `B-018` | `Necessary` | Keeping the physical QUIC connection alive after closing `ethp2p` forces background draining of late uni streams (`transport/libp2p.go:169-189`). |
| `B-011` | `necessitates` | `B-059` | `Contingent` | Embedding `quicreuse.QUICTransport`/`LendTransport` directly inside `transport` binds root `go.mod` to the custom `go-libp2p` fork (`go.mod:8,99`, `transport/libp2p.go:15`). |
| `B-011` | `necessitates` | `B-056` | `Contingent` | Shared-socket/shared-connection teardown requires applications to orchestrate exact closing order across `Stack`, `go-libp2p`, `Endpoint`, and `PacketConn` (`transport/doc.go:60-71`). |
| `B-019` | `accommodates` | `B-011` | `Contingent` | Control `GOAWAY` exists largely to signal logical `ethp2p` disconnect when `B-011` keeps the underlying QUIC connection open (`connection_test.go:90,150,185`). |
| `B-018` | `accommodates` | `B-011` | `Necessary` | `rejectUniAfterClose` exists solely to stop peer stream-credit starvation after `ethp2p` closes on a surviving dual-view connection (`transport/libp2p.go:169-174`). |
| `B-008` | `necessitates` | `B-009` | `Contingent` | Choosing a `quic-go`-native API (`transport/doc.go:9-10`) led to exposing raw `*quic.*Stream` types directly across `transport` and `ethp2p`. |
| `B-009` | `necessitates` | `B-033` | `Necessary` | Exposing raw `quic-go` streams whose `Read`/`Write`/`Close` never auto-cancel forces `streamio.Do` and manual `CancelRead`/`CancelWrite` everywhere (`doc.go:100-103`). |
| `B-024` | `necessitates` | `B-025` | `Necessary` | Enforcing 1 active connection per `PeerID` requires strict old-close-before-new-push ordering to avoid handle lifecycle races (`conn.go:134-135`, `connection_test.go:551-623`). |
| `B-029` | `necessitates` | `B-030` | `Necessary` | Zero-RTT per-stream uvarint headers without interactive framing require bounded concurrent header readers to prevent slowloris head-of-line stalls (`conn.go:251-278`). |
| `B-045` | `necessitates` | `B-046` | `Contingent` | Partial EC dissemination currently uses ephemeral unidirectional QUIC streams per chunk (`broadcast/peer_out.go:281-312`) rather than datagrams or pooled lanes. |
| `B-045` | `necessitates` | `B-048` | `Contingent` | Partial relaying without waiting for full reconstruction requires per-chunk authentication before forwarding (currently RS + flat preamble hashes, `broadcast/rs/strategy.go:328-337`). |
| `B-045` | `necessitates` | `B-052` | `Contingent` | Relaying non-recodable RS shards requires an emit planner + Fibonacci tie-breaking + amplification multiplier (`broadcast/rs/emit.go`). |
| `B-045` | `necessitates` | `B-055` | `Contingent` | Decoupling coding policies from stream transport led to the generic `Strategy[CI, R]` pull-poll abstraction (`broadcast/types.go:159`). |
| `B-046` | `necessitates` | `B-029` | `Necessary` | Opening thousands of ephemeral streams per slot requires 0-RTT per-stream protocol identification (`specs/001:122-123`). |
| `B-046` | `necessitates` | `B-034` | `Necessary` | Dispatching ephemeral chunk streams alongside session/control streams under one protocol (`1`) requires opening-frame multiplexing (`broadcast/peer.go:315-350`). |
| `B-046` | `necessitates` | `B-016` | `Contingent` | Sending one QUIC stream per chunk forces transport presets (`Interop()`=256, `Shadow()`=16384) far above stock libp2p's 5-uni-stream limit (`transport/config.go:43-47`). |
| `B-041` | `accommodates` | `B-046` | `Necessary` | Independent QUIC streams for `OPEN` vs `HEADER` can arrive out of order, requiring pre-`OPEN` chunk stream parking (`broadcast/channel.go:294-309`). |
| `B-039` | `necessitates` | `B-048` | `Necessary` | Signalling `Reconstructed` before `Decode()` under non-recoverable completeness requires cryptographic per-chunk validity *before* `TakeChunk` (`broadcast/session.go:317-335`). |
| `B-048` | `necessitates` | `B-034` | `Contingent` | Carrying `O(n)` chunk hashes inside `Preamble` pushes preambles up to `1 MiB` (`maxBroadcastFrame`), exceeding the `16 KiB` opening-frame bound (`broadcast/wire.go:12-18`, `C-017`). |
| `B-055` | `accommodates` | `B-043` | `Contingent` | Asynchronous `Verified()` channel and non-blocking contract exist solely to prevent `Strategy` verification from stalling the single-goroutine `Channel` actor (`broadcast/types.go:104-129`). |
| `B-060` | `accommodates` | `B-016` | `Contingent` | `transport.Shadow()` exists solely to accommodate Shadow simulation quirks (no PMTUD, 365d idle timeout, qlog, 16k streams; `transport/config.go:59-71`). |
| `B-011` | `shares_assumption` | `B-058` | `Unestablished` | Both assume (`A-001`) shared dual-view QUIC connections need no ethp2p-vs-libp2p traffic separation in `Stack.Stats()` (`stack.go:571-572`). |
| `B-038` | `shares_assumption` | `B-054` | `Unestablished` | Both assume (`A-002`) connected peers are semi-honest regarding session creation preambles and routing bitmaps (`specs/002:722-731`). |
| `B-040` | `shares_assumption` | `B-041` | `Contingent` | Both share `A-003` (`activeSessionTTL = 5m`, `broadcast/channel.go:19`) regardless of 6s/12s slot duration. |
| `B-005` | `shares_assumption` | `B-021` | `Contingent` | Both share `A-006` (peer identity/ENR/protocol metadata are static after `Stack.Start()`, `stack.go:150-185`). |
| `B-001` | `shares_assumption` | `B-003` | `Necessary` | Both share `A-005` (EIP-778 `secp256k1` v4 identity & low-S rules). |
| `B-008` | `shares_assumption` | `B-007` | `Contingent` | Both share `A-005`/`A-004` (peers are reachable via UDP QUIC v1 endpoints advertised in ENRs without NAT/TCP fallback). |
| `B-043` | `shares_assumption` | `B-057` | `Contingent` | Both share `A-007` (actors and inline observers never block or re-enter `Engine`). |
| `B-009` | `shares_assumption` | `B-012` | `Contingent` | Both share `A-008` (all QUIC streams stay unread inside `quic-go` credit queues until consumed). |
| `B-011` | `overlaps_constraint` | `B-012` | `Necessary` | Removing either same-connection sharing (`B-011`) or peeking (`B-012`) alone cannot lift `0x13` (`B-013`) or `GOAWAY` (`B-019`) until bundled in `CF-001`. |
| `B-020` | `overlaps_constraint` | `B-021` | `Contingent` | Runtime control evolution is jointly blocked by unknown-field rejection (`B-020`), startup protocol freeze (`B-021`), and static ENR freeze (`B-005`) (`CF-004`). |
| `B-050` | `overlaps_constraint` | `B-051` | `Contingent` | RS relay bitmap routing is broken by *both* `BitmapThreshold`+Phase-5/6 (`B-050`) and `ChunkSent` `Unset` on `ErrChunkCancelled` (`B-051`) (`CF-005`). |
| `B-038` | `overlaps_constraint` | `B-049` | `Contingent` | Preamble DoS is jointly enabled by unauthenticated first-opener lock-in (`B-038`) and missing preamble shard/length validation (`B-049`) (`CF-003`). |
| `B-046` | `interacts_with` | `B-047` | `Contingent` | Ephemeral per-chunk streams (`B-046`) combined with one serial un-cancellable chunk writer goroutine per peer (`B-047`) recreate HoL blocking across concurrent sessions (`CF-002`). |
| `B-046` | `interacts_with` | `B-033` | `Necessary` | High-frequency ephemeral streams (`B-046`) + manual non-auto-cancelling raw streams (`B-033`) turn any missed error-branch `CancelRead`/`CancelWrite` into silent QUIC stream-credit exhaustion. |
| `B-046` | `interacts_with` | `B-041` | `Contingent` | Per-chunk streams (`B-046`) + unbounded-key `5m` pre-`OPEN` parking (`B-041`) + `5m` TTL (`B-040`) allow peers to hoard inbound stream credit across fake `MessageID`s (`CF-006`). |
| `B-038` | `interacts_with` | `B-040` | `Necessary` | Unauthenticated first-opener lock-in (`B-038`) + `5m` un-cancellable TTL (`B-040`) lets one malicious `OPEN` squat a `(channel, object_id)` for 25–50 Ethereum slots (`CF-003`, `CF-006`). |
| `B-036` | `interacts_with` | `B-043` | `Contingent` | `Engine.mu`-held topology sends (`B-043`) + dynamic channel churn (`B-036`) + inline observers (`B-057`) allow one saturated channel or reentrant observer to stall all channels globally (`CF-007`). |
| `B-036` | `interacts_with` | `B-050` | `Contingent` | `outState` Phase 5 (`peerCloseStream`) before Phase 6 (`peerSendRouting`) (`B-036`) + `BitmapThreshold >= 50%` (`B-050`) silently deletes every relay routing update at `k/n = 0.5` (`CF-005`). |
| `B-027` | `interacts_with` | `B-034` | `Contingent` | Single-protocol broadcast (`B-034`) passing `wire.Unspecified` to isolated `Peer.Close` (`B-027`) maps `ErrPeerViolation` on single-protocol connections to `wire.NoSharedProtocols` rather than a protocol violation signal. |

---

## 3. Root Commitments & Cascades

1. **Same-Connection Libp2p Coexistence Cascade (`B-011`):**
   `B-011` (`Architectural`) $\to$ forces `B-012` (peeking classifier) $\to$ forces `B-013` (global `19`/`0x13` protocol ban); forces `B-002` (X.509 P-256 certs + multihash PeerID); forces `B-014` (outbound dial view injection); forces `B-018` (late uni drainer); drives `B-019` (`GOAWAY` teardown semantics); drives `B-056` (complex shutdown ordering); forces `B-059` (root `go.mod` `go-libp2p` fork dependency).
2. **Erasure-Coded Partial Relaying & Ephemeral Stream Cascade (`B-045` $\to$ `B-046`):**
   `B-045` (`Architectural`) $\to$ drives `B-046` (ephemeral uni stream per chunk) $\to$ forces `B-029` (0-RTT uvarint stream headers) + `B-034` (single-protocol opening dispatch) + `B-016` (256/16384 stream limits) + `B-041` (out-of-order chunk parking) $\to$ interacts with `B-033` (manual raw stream cancellation) and `B-047` (serial chunk writer bottleneck).
3. **Unauthenticated Preamble & Non-Recoverable Session Cascade (`B-038`, `B-039`, `B-048`):**
   `B-045` $\to$ drives `B-039` (pre-decode `Reconstructed` `0x03`) + `B-048` (`O(n)` SHA-256 preamble hashes) $\to$ pushes preambles up to `1 MiB` (`B-034`) $\to$ combined with `B-038` (unauthenticated first-opener lock-in, pre-lookup `1 MiB` read) + `B-049` (missing shard/hash caps) + `B-040` (`5m` slot-blind TTL) creates a multi-layer Byzantine DoS trap.
4. **Channel Actor & `Engine.mu` Serialization Cascade (`B-043`, `B-036`, `B-057`):**
   `B-043` (`Cross-cutting`) forces `B-055` (`Verified()` async workaround) and `B-057` (non-blocking inline observers), and interacts with `B-036` (`Engine.mu`-held inbox sends and Phase 5/6 priority ordering) to couple cross-channel liveness and kill RS relay bitmaps (`B-050`).
5. **Startup-Frozen Wire Schema Cascade (`B-019`, `B-020`, `B-021`, `B-005`):**
   `B-020` (strict unknown-field rejection) + `B-021` (startup-frozen registrations) + `B-005` (startup-frozen ENR) jointly prevent rolling wire upgrades and dynamic node capability/address changes without ALPN version bumps (`ethp2p_0`) or full reconnects.

---

## 4. Shared Assumptions Register (`A-001`–`A-008`)

| ID | Unverified Premise | Epistemic Status | Behaviors That Break If Falsified |
|---|---|---|---|
| `A-001` | Ethereum clients require sharing **both** the UDP socket and the **same physical QUIC connection** with `go-libp2p` (as opposed to a distinct ALPN connection or separate UDP port), and do not need ethp2p-only byte stats on shared connections. | `Unverified` (`Unobservable from Available Evidence`; `specs2/` absent `C-007`) | `B-011`, `B-012`, `B-013`, `B-014`, `B-018`, `B-019` (`GOAWAY`), `B-056`, `B-058`, `B-059` |
| `A-002` | Broadcast peers are semi-honest: peers will not spoof the first `OPEN`/`PREAMBLE` (`B-038`), flood unsubscribed `1 MiB` preambles (`C-017`), send `32k`-shard preambles (`B-049`), or poison `Sess_Update` bitmaps (`B-054`). | `Falsified in Adversarial Threat Model` (flagged open in `specs/002:722-731`) | `B-038`, `B-039`, `B-048`, `B-049`, `B-054` |
| `A-003` | Hardcoded `5 minute` session/parked TTL (`activeSessionTTL`) suffices for bounded memory and cross-slot hygiene without application cancellation or slot-tag disposal. | `Contested` (contradicts 6s/12s slot rationale in `specs/002:77-82`, `C-011`) | `B-040`, `B-041`, `B-037` |
| `A-004` | Pure UDP QUIC v1 without 0-RTT resumption, ECH, or TCP/QMux fallback is sufficient for target Ethereum environments (no UDP blocking, no resumption latency budget). | `Contested` (`specs/001:92-120` assumes fallback/0-RTT/ECH are needed, `C-005`) | `B-008`, `B-009`, `B-010`, `B-016` |
| `A-005` | All peers identify solely via `secp256k1` keys and dialable EIP-778 ENR IPv4/IPv6 QUIC endpoints (never wildcard-only `B-005`/`C-019`). | `Verified` for EIP-778/secp256k1; `Contested` for wildcard ENR (`C-019`) | `B-001`, `B-003`, `B-005`, `B-007` |
| `A-006` | Registered protocols (`B-021`) and local ENR/endpoints (`B-005`) remain immutable for the lifetime of a `Stack` instance after `Start()`. | `Unverified` (blocks NAT discovery & runtime upgrades) | `B-005`, `B-019`, `B-020`, `B-021` |
| `A-007` | A single `Channel` actor goroutine (1024 inbox), synchronous inline `Observer`s, and `Engine.mu`-held channel sends never stall across concurrent channels or high-rate slots. | `Unverified` (sensitive to CPU verification or slow observers) | `B-036`, `B-043`, `B-055`, `B-057` |
| `A-008` | Unbounded `internal/queue` FIFOs and `64`/`32` parking caps safely delegate backpressure to `quic-go` stream credit without OOM or cross-message stream starvation. | `Partially Verified` (true per-stream; vulnerable across unbounded fake `MessageID`s `B-041` & `Registration.peers` `B-028`) | `B-017`, `B-028`, `B-035`, `B-041`, `B-046` |

---

## 5. Constraint Traps

### A. Overlapping Constraints (Solo Ablation Yields Zero Relief)

1. **Dual-View Sharing & Classifier Trap (`B-011` + `B-012` + `B-013` + `B-014` + `B-018` + `B-019` + `B-059`):**
   Eliminating protocol `19` ban (`B-013`) or `0x13` peeking (`B-012`) alone is impossible while `B-011` shares one QUIC connection with `go-libp2p`; conversely, dropping `B-012` while keeping `go.mod`'s `quicreuse` import (`B-059`) still breaks downstream builds. Full relief requires bundling into `CF-001` (or isolating `go.mod` via `CF-008` first).
2. **RS Relay Bitmap Dead-Code Trap (`B-050` + `B-051` + `B-036`):**
   Lowering `BitmapThreshold` (`B-050`) alone *still* fails to fix RS relay bitmap routing because (a) `outState` Phase 5 (`closeStream`) still drops any bitmap queued on the `k`-th chunk (`B-036`, `C-002`), and (b) `ChunkSent` still wipes the peer's inventory bit via `ps.bitmap.Unset` whenever `RoutingUpdate` cancels an in-flight chunk (`B-051`, `C-003`). Must be bundled in `CF-005`.
3. **Wire Evolution Lock-In Trap (`B-020` + `B-021` + `B-005`):**
   Allowing post-start local ENR updates (`B-005`) or dynamic protocols (`B-021`) cannot update already-connected peers unless `control` supports post-HELLO frames or extensions—which `B-020` rejects with `ControlViolation`. Must be bundled in `CF-004`.

### B. Super-Additive Interactions (`interacts_with`)

1. **Ephemeral Chunk Streams × Serial Outbound Writer (`B-046` × `B-047`):**
   `B-046` creates independent QUIC streams per chunk specifically to avoid cross-chunk head-of-line blocking, yet `B-047` funnels every chunk across every session onto a single synchronous `runChunkWriter` goroutine per peer (`chunkWriteTimeout = 5s`). A single stream-credit stall in session A freezes all chunk writes for session B to that peer, and an active write cannot be cancelled by `RoutingUpdate` (`CF-002`).
2. **Ephemeral Chunk Streams × Manual Stream Cancellation (`B-046` × `B-033`):**
   Per-chunk stream proliferation (`B-046`) multiplies the blast radius of `B-033`: every error or early-exit path on raw `*quic.*Stream` handles must explicitly execute `CancelRead`/`CancelWrite` or leak stream credit until peer disconnection.
3. **First-Opener Preamble Lock-In × Slot-Blind 5m TTL × RS Validation Gaps (`B-038` × `B-040` × `B-049`):**
   Individually, first-opener lock-in (`B-038`) only picks a preamble, `5m` TTL (`B-040`) only retains idle state, and missing shard validation (`B-049`) only allows odd preambles. Together, a single Byzantine peer can send a malformed or bogus `OPEN` + `1 MiB` preamble for an upcoming `(channel, object_id)`, poisoning that session across relays for 5 full minutes (~25–50 Ethereum slots) without any application disposal escape hatch (`CF-003`, `CF-006`).
4. **Pre-`OPEN` Chunk Parking × Slot-Blind 5m TTL × Ephemeral Stream Credit (`B-041` × `B-040` × `B-046`):**
   `B-041` caps parked chunks at 32 per `MessageID`, **not** across distinct `MessageID`s. Combined with `5m` TTL (`B-040`) and credit-holding raw streams (`B-046`), sending 1 chunk each for 256 fake `MessageID`s exhausts a peer's `Interop()` `maxIncomingUniStreams = 256` budget for 5 minutes (`CF-006`).
5. **Channel Actor Serialization × `Engine.mu`-Held Sends × Inline Observers (`B-043` × `B-036` × `B-057`):**
   `Channel.run()` (`B-043`) is safe alone, and `Engine.mu` (`B-036`) is a short lock alone; sending to `h.inbox` *while holding `Engine.mu`* lets one slow channel inbox (e.g., slow observer `B-057` or heavy sync verification) block topology operations and handshakes across *all* channels (`CF-007`).
6. **Per-Protocol Silent Close × Single-Protocol Broadcast Violations (`B-027` × `B-034`):**
   `B-027` intentionally hides per-protocol close reasons (`Peer.Close`) from the wire until `active == 0`, when it sends `wire.NoSharedProtocols`; meanwhile `B-034` triggers `PeerConn` violation teardown passing `wire.Unspecified` (`broadcast/peer.go:169`). Thus, on single-protocol nodes, broadcast protocol violations look on the wire like `NoSharedProtocols` rather than a protocol error (`CF-001`/protocol error cleanup).
