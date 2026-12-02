# Behavioral Inventory — Domain 6: Erasure Coding & Chunk Dissemination (`B-045`–`B-055`)

Master index: [`02-inventory.md`](../02-inventory.md) · Coverage & conflicts: [`01-coverage.md`](../01-coverage.md)

---

### B-045: Erasure-coded parallel dissemination with partial relaying prior to full reconstruction
- **Parent / Children:** `None` / `B-046, B-048, B-052, B-055`
- **Scope & Type:** `External Contract` · `Capability`
- **Statement:** Broadcast splits published messages into coded chunks and relays each verified inbound chunk immediately upon acceptance—before collecting `k` chunks to decode the full payload—enabling concurrent multi-path dissemination across peer edges.
- **Evidence:** `specs/001-ethp2p.md:190-196`, `specs/002-ec-broadcast.md:13-27,449-456`, `e2e/publish_test.go:10-35` (`TestMultiPeerFanOut`), `e2e/relay_test.go:10-30` (`TestRelayForwardsChunksToTwoPeers`), commit `1a6a9f0` simnet benchmarks (250–1000 nodes vs gossipsub). (Observed)
- **Conflicts:** `C-010`
- **Assessments:**
  - Necessity: `Essential` — Core value proposition of `ethp2p` (`README.md:5,75`), transforming large-block propagation from sequential store-and-forward latency into parallel multi-path transfer.
  - Legitimacy: `Verified` — Explicitly documented in `README.md`, `specs/001`, `specs/002`, and empirically validated across 250–1000-node simnet benchmarks in commit `1a6a9f0`.
  - Design Pressure: `Architectural` — Requires per-chunk authentication before decode (`B-048`), out-of-order chunk dispatch (`B-046`), relay redundancy budgeting (`B-052`), and scheme abstractions (`B-055`).
  - Renegotiability: `Fixed` — Reverting to full-message store-and-forward abandons the primary purpose of the broadcast subsystem.
  - Counterfactual Dividend: `Transformative` — Dropping partial erasure-coded relaying reverts the system to gossipsub-class store-and-forward behavior.
- **Disposition:** `Preserve` (Ref: `None`)

### B-046: Ephemeral unidirectional QUIC stream per chunk (`HEADER` + `DATA` ≤1 MiB + FIN) with `Redundant` (`0x05`) early abort and dedup-group read cancellation (cap 64)
- **Parent / Children:** `B-045, B-034` / `B-041, B-047`
- **Scope & Type:** `External Contract` · `Capability`
- **Statement:** Every single chunk transmission opens a fresh unidirectional QUIC stream carrying `HEADER` (≤16 KiB) followed by one `DATA` frame (exact `data_length` ≤ `1 MiB`) and `FIN`; receivers skip reading `DATA` via `HaveChunk`/`stageDecoding` and reset with `Redundant` (`ProtocolCode(2)`, wire `0x05`), cap active payload readers per session at `maxConcurrentReads = 64` (`chunkReadTimeout = 5s`, queued in unbounded `readQueue`), and share a cancellation context per `DedupKey` so accepting one chunk cancels concurrent in-flight reads for that key.
- **Evidence:** `broadcast/peer_out.go:265-312` (`doSendChunk`), `broadcast/session.go:17,146-271,339-356` (`maxConcurrentReads`, `handleChunkStream`, `enqueueOrStartRead`, `buildDedupCancel`), `broadcast/wire.go:77-101` (`readChunkData`), `broadcast/session_test.go:225-337`, `broadcast/protocol_test.go:74-90`. (Observed)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Valuable` — Per-chunk ephemeral streams avoid cross-chunk head-of-line blocking and allow receiver-side mid-transfer `STOP_SENDING` (`Redundant`) cancellation, though opening one QUIC stream per chunk may incur excessive stream-open/credit overhead on small objects (like attestations) or high-fanout large blocks.
  - Legitimacy: `Verified` — Matches `specs/002-ec-broadcast.md:140-152,350-388` (though small-object QUIC datagrams in `specs/001:93,257` are unimplemented, `C-005`).
  - Design Pressure: `Architectural` — Forces `Interop`/`Shadow` stream-limit inflation (`B-016`: 256/16384 vs libp2p's 5), out-of-order stream parking (`B-041`), byte-by-byte stream header dispatch (`B-029`, `B-034`), manual cancellation (`B-033`), and interacts with `B-047`'s serial sender bottleneck (`CF-002`).
  - Renegotiability: `Substitutable` — Could be substituted or complemented by QUIC datagrams (for small/single-packet chunks), bounded worker pools (`CF-002` Option A), or persistent chunk lanes (`CF-002` Option B) if empirical benchmarks justify.
  - Counterfactual Dividend: `Transformative` — Coupled with `B-047` and `B-034` in `CF-002`, replacing or augmenting ephemeral per-chunk streams transforms QUIC stream-limit requirements, outbound serialization bottlenecks, and per-chunk header framing overhead.
- **Disposition:** `Challenge` (Ref: `CF-002`)

### B-047: Single-goroutine serial outbound chunk writer per peer (`chunkWriteTimeout = 5s`) with un-cancellable in-flight writes
- **Parent / Children:** `B-046` / `None`
- **Scope & Type:** `Internal Boundary` · `Operational`
- **Statement:** Each `PeerConn` drains all outbound chunk sends across every active channel/session (`maxOutboundChunksPerPeer = 16` queued per session) using a **single** `runChunkWriter` goroutine in round-robin session order, waiting synchronously for `OpenUniStream`, `Write(head)`, `Write(payload)`, and `Close()` (up to `5s`) per chunk; once `nextChunk()` pops a chunk, neither `RoutingUpdate` (`cancelChunks`), `handlePeerCompleted` (`dropSessionChunks`), nor `disposeSession` can cancel the in-flight write.
- **Evidence:** `broadcast/peer_out.go:19,119-137,254-312` (`chunkWriteTimeout`, `runChunkWriter`, `doSendChunk`), `broadcast/session.go:18,88-91,505-524` (`maxOutboundChunksPerPeer`, `sendChunk`), `broadcast/out_state.go:342-401` (`nextChunk`, `cancelChunks`), `broadcast/out_state_test.go:221-261`. (Observed for RR & queued cancellation; serial stall & un-cancellable in-flight write Statically Inferred)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Incidental` — One writer goroutine simplifies `PeerConn`, but strictly serializes per-chunk QUIC writes across all concurrent sessions to a peer, nullifying QUIC's parallel per-stream chunk independence (`B-046`) whenever stream credit stalls (`5s` head-of-line stall) or large chunks are written.
  - Legitimacy: `Assumed` — Introduced in `cd96e27` refactor without a multi-session concurrency benchmark proving 1-goroutine-per-peer avoids HoL blocking under flow-control pressure.
  - Design Pressure: `Cross-cutting` — Interacts super-additively with `B-046` (defeats parallel chunk multiplexing on a peer when one session/stream stalls) and renders `cancelChunks`/`dropSessionChunks` ineffective for the active write (`CF-002`).
  - Renegotiability: `Substitutable` — Replacing `runChunkWriter` with a small bounded per-peer worker pool keyed by cancellable contexts (`CF-002` Option A) preserves single-connection pacing while enabling parallel stream progress and in-flight cancellation.
  - Counterfactual Dividend: `Substantial` — Eliminates multi-session HoL blocking on `OpenUniStream`/`Write` stalls and unlocks true mid-write cancellation when peers reconstruct (`CF-002`).
- **Disposition:** `Substitute` (Ref: `CF-002`)

### B-048: Systematic Reed-Solomon coding with provisional O(n) flat SHA-256 shard hashes in `Preamble` and post-decode full-message SHA-256 verification
- **Parent / Children:** `B-045` / `B-049`
- **Scope & Type:** `External Contract` · `Capability`
- **Statement:** Origin RS encoding splits messages into `k` systematic data shards and `n-k` parity shards (switching internally to Leopard-RS inside `klauspost/reedsolomon` when `n >= 256`), embeds all `n` raw 32-byte SHA-256 shard hashes plus the full-message SHA-256 hash in `rs.Preamble`, verifies each arriving shard synchronously before entering strategy state (`VerifyChunk`), and checks the decoded output against `MessageHash` in `Decode()`.
- **Evidence:** `broadcast/rs/strategy.go:45-94,328-372` (`newOriginStrategy`, `verifyChunk`, `tryDecode`), `broadcast/rs/types.go:89-146` (`Preamble`, `initPreamble`), `broadcast/rs/pb/rs.proto:7-21`, `broadcast/rs/strategy_test.go:34-139`. (Observed)
- **Conflicts:** `C-015, C-016`
- **Assessments:**
  - Necessity: `Essential` — Systematic RS coding and pre-forward per-chunk authentication are load-bearing for `B-045` and `B-039`, whereas carrying all `n` shard hashes inside every `Preamble` (`O(n)` overhead) is `Incidental`.
  - Legitimacy: `Verified` — RS coding + per-chunk auth is verified (`specs/003`), while the flat `ChunkHashes` list is explicitly marked provisional in both `broadcast/rs/pb/rs.proto:15-16` and `specs/003-ec-broadcast-rs.md:81,121-155` ("TODO: will be replaced with Merkle commitment or builder signatures").
  - Design Pressure: `Architectural` — Forces `Preamble` size to grow linearly with total shard count `n` (creating a DoS/amplification surface under `B-038` when `n` is large, up to `1 MiB`), blocks streaming origin emission until all shards are encoded/hashed (`specs/003:151`), and lacks publisher authentication (`CF-003`).
  - Renegotiability: `Substitutable` — Can be substituted with builder signatures per chunk (for known-proposer/ePBS slots, enabling origin streaming) or a compact 32-byte Merkle root in `Preamble` + per-chunk inclusion proofs (`CF-003`).
  - Counterfactual Dividend: `Substantial` — Compresses `Preamble` from `O(n)` to `O(1)` (`32–96 bytes`), unlocks origin chunk streaming (if builder-signed), and supports authenticated session keys (`CF-003`).
- **Disposition:** `Substitute` (Ref: `CF-003`)

### B-049: RS non-empty payload panic, unaligned `ChunkLen > 0` Leopard gap, out-of-range `HaveChunk` misverdict, and unvalidated relay preamble hash lengths/shard caps
- **Parent / Children:** `B-048` / `None`
- **Scope & Type:** `External Contract` · `Failure`
- **Statement:** `rs` exhibits four edge/validation defects: (1) `newOriginStrategy` with `len(payload) == 0` and `ChunkLen == 0` computes `chunkLen = 0` and panics/fails, while `tryDecode` explicitly rejects `MessageLength <= 0`; (2) `initPreamble` with `ChunkLen > 0` and `TotalChunks() >= 256` skips the 64-byte Leopard alignment applied in the `ChunkLen == 0` branch; (3) `HaveChunk` returns `true` for out-of-range shard indices (`idx < 0 || idx >= totalChunks`), masking `VerdictInvalid` as `VerdictRedundant`; and (4) `newRelayStrategy` accepts arbitrary `DataChunks` + `ParityChunks` (up to `32,768` hashes in a `1 MiB` preamble) and arbitrary `MessageLength` / empty/non-32-byte hash entries without upfront validation.
- **Evidence:** `broadcast/rs/strategy.go:46-64,96-133,361-363`, `broadcast/rs/types.go:126-146` (`initPreamble`), `broadcast/rs/strategy_test.go:172-196` (`TestRelayRejectsMalformedPreamble`). (Statically Inferred; tested subset Observed)
- **Conflicts:** `C-015, C-016`
- **Assessments:**
  - Necessity: `Incidental` — Pure validation gaps and edge-case bugs.
  - Legitimacy: `Unfounded` — Accidental gaps contradicting `specs/003-ec-broadcast-rs.md:236` (`C-015`) and `rs.VerifyChunk` (`C-016`).
  - Design Pressure: `Local` — Self-contained in `broadcast/rs`, though unvalidated huge shard counts amplify CPU/memory DoS when combined with `B-038` (`CF-003`).
  - Renegotiability: `Eliminable` — Straightforward validation fixes (`MessageLength > 0`, 64B alignment for Leopard, `HaveChunk` bounds check, `len(h)==32`, shard count & `MessageLength` consistency checks).
  - Counterfactual Dividend: `Local` — Closes RS malformed-preamble/crash bugs cleanly as part of `CF-003`.
- **Disposition:** `Eliminate` (Ref: `CF-003`)

### B-050: RS bitmap routing threshold & Phase 5/6 precedence making relay bitmaps dead under defaults while leaking origin identity
- **Parent / Children:** `B-045` / `None`
- **Scope & Type:** `Cross-Service` · `Quirk`
- **Statement:** Origin sessions emit an all-ones shard bitmap inside every peer's `Sess_Open.initial_update` (revealing direct origin identity), while RS relay sessions suppress routing emission until `have.OnesCount()*100/totalChunks >= BitmapThreshold` (default `50` in Go, `100` in `simctl`); at `50%` under default `16+16` shards (`k=16`), the 16th chunk simultaneously triggers `complete=true` (`closeStream=true` in `outState`) and sets `routingDirty=true`, whereupon `outState.nextCtrl()` executes Phase 5 (`peerCloseStream`) before Phase 6 (`peerSendRouting`), deleting the outbound session stream and silently discarding every RS relay bitmap.
- **Evidence:** `broadcast/rs/strategy.go:245-252,379-388` (`PollRouting`, `shouldEmitRouting`), `broadcast/rs/types.go:30-37`, `broadcast/session.go:317-336,409-419` (`acceptChunk`, `handlePeerAttached`), `broadcast/out_state.go:284-295`, `broadcast/peer_out.go:163-168,234-252`, `sim/cli/simctl/config.py:35`. (Statically Inferred)
- **Conflicts:** `C-002, C-004, C-012`
- **Assessments:**
  - Necessity: `Redundant` — Under all active defaults (`50` in `rs`, `100` in `simctl`), relay bitmap emission never executes, proving the network can already disseminate without relay bitmaps (or has never actually measured relay bitmaps in default runs!).
  - Legitimacy: `Contested` — Simultaneously violates `specs/003:21-26,160-166` (intended coupon-collector mitigation, `C-002`), `specs/003:170-171` (25ms timer, `C-004`), and `specs/001` privacy by default (`C-012`).
  - Design Pressure: `Cross-cutting` — Spans `rs` threshold math, `session` completion signaling, `outState` phase priority (`B-036`), and origin privacy (`C-012`), while overlapping with `B-051` (`CF-005`).
  - Renegotiability: `Substitutable` — Either remove relay bitmaps completely (relying on Fibonacci hashing + `Redundant` early abort) OR fix Phase 5/6 + threshold + `B-051` and suppress origin's all-ones `initial_update` (`CF-005`).
  - Counterfactual Dividend: `Substantial` — Resolving this in `CF-005` eliminates dead routing machinery or unlocks genuine bitmap-guided dedup, plus removes the origin deanonymization leak.
- **Disposition:** `Substitute` (Ref: `CF-005`)

### B-051: RS `ChunkSent` failure handler wipes peer bitmap ownership bit (`Unset`) even on `ErrChunkCancelled`
- **Parent / Children:** `B-050` / `None`
- **Scope & Type:** `Internal Boundary` · `Quirk`
- **Statement:** When `rs.strategy.ChunkSent(peer, handle, err)` receives any non-nil `err`—including `ErrChunkCancelled` produced when `RoutingUpdate` just confirmed the remote peer already holds that shard—it unconditionally calls `ps.bitmap.Unset(idx)`, erasing the peer's advertised ownership bit and permitting `allocate` to pick that same shard again.
- **Evidence:** `broadcast/rs/strategy.go:209-224,291-320` (`RoutingUpdate`, `ChunkSent`), `broadcast/session.go:358-385` (`cancelPeerHandles`, `handleRoutingUpdate`), `broadcast/rs/strategy_test.go:141-168`. (Statically Inferred)
- **Conflicts:** `C-003`
- **Assessments:**
  - Necessity: `Incidental` — Unambiguous defect masked because `B-050` suppresses relay bitmaps under default configurations.
  - Legitimacy: `Unfounded` — Directly contradicts `ChunkSent` comment (`broadcast/rs/strategy.go:313-317`) and `RoutingUpdate` semantics (`C-003`).
  - Design Pressure: `Local` — Confined to `rs.strategy.ChunkSent`, though it overlaps with `B-050` to suppress any solo benefit of fixing `BitmapThreshold` (`CF-005`).
  - Renegotiability: `Eliminable` — Do not call `ps.bitmap.Unset(idx)` when `errors.Is(err, broadcast.ErrChunkCancelled)` (`CF-005`).
  - Counterfactual Dividend: `Local` — Essential companion fix in `CF-005` whenever bitmap routing is active.
- **Disposition:** `Eliminate` (Ref: `CF-005`)

### B-052: RS least-allocated-first emit planner with per-relay Fibonacci-hash tie-breaking and non-disableable `ForwardMultiplier` (default 4)
- **Parent / Children:** `B-045` / `None`
- **Scope & Type:** `Cross-Service` · `Capability`
- **Statement:** `rs` selects outbound shards per peer via a min-heap ordered by total allocation count `Times` across peers, breaking ties deterministically per relay using a random 64-bit seed and Fibonacci hashing (`(seed ^ uint64(idx)*0x9E3779B97F4A7C15) >> 32`); origin sessions send each shard unlimited times, while relay sessions bound successful sends per shard to `ForwardMultiplier` (silently coerced from `<= 0` to `4` in `newRelayStrategy`).
- **Evidence:** `broadcast/rs/emit.go:1-126` (`emitPlanner`), `broadcast/rs/strategy.go:107-110,226-289,374-377` (`newRelayStrategy`, `PollChunks`, `allocate`, `chunkPriority`), `broadcast/rs/emit_test.go:5-53`, `e2e/relay_test.go:10-30`. (Observed)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Valuable` — Least-allocated-first + decentralized Fibonacci priority mitigates coupon-collector tails without coordination overhead (`specs/003:23-26`), and `ForwardMultiplier` caps per-relay amplification.
  - Legitimacy: `Verified` — Matches `specs/003-ec-broadcast-rs.md:179-202` (though silent `<= 0 -> 4` fallback prevents `ForwardMultiplier: 0` non-forwarding relays).
  - Design Pressure: `Local` — Self-contained inside `broadcast/rs/emit.go` and `strategy.go` (`allocate` does O(skipped) pop-and-reinsert per peer per poll).
  - Renegotiability: `Relaxable` — `ForwardMultiplier: 0` could be honored explicitly, and `allocate` can be optimized locally without altering dispatch policy.
  - Counterfactual Dividend: `Local` — Preserving core decentralized planner while only tuning multiplier/re-encoding (`B-053`) keeps amplification bounded.
- **Disposition:** `Preserve` (Ref: `None`)

### B-053: RS relays discard reconstructed shards after `Decode()` and retain `ForwardMultiplier` cap
- **Parent / Children:** `B-045` / `None`
- **Scope & Type:** `Cross-Service` · `Lifecycle`
- **Statement:** When an RS relay achieves completeness (`k` shards) and `Decode()` reconstructs the missing `n-k` shards via `enc.ReconstructData(slices.Clone(s.chunks))`, it discards the reconstructed shards (returning only the decoded payload) and continues enforcing `ForwardMultiplier` strictly on the `>= k` shards it happened to receive from upstream.
- **Evidence:** `broadcast/rs/strategy.go:262-263,343-372` (`allocate`, `tryDecode`). (Statically Inferred)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Incidental` — Discarding reconstructed shards preserves `ForwardMultiplier` bandwidth discipline and avoids mutating `s.chunks` concurrently during `Decode()`, but leaves downstream peers potentially starved of the missing `n-k` shards if upstream relays dropped or hit their budgets (unlike `RLNC` decoded relays in `specs/004:188-191`).
  - Legitimacy: `Assumed` — Never explicitly specified in `specs/003`, which leaves post-decode relay behavior unaddressed (`specs/003:203-228`).
  - Design Pressure: `Local` — Contained within `broadcast/rs` (`Decode` -> `channelDecoded`).
  - Renegotiability: `Relaxable` — Reconstructed relays could optionally serve newly reconstructed parity/data shards (with a configurable post-decode multiplier) to eliminate tail starvation in sparse graphs (`CF-005`).
  - Counterfactual Dividend: `Local` — Could accelerate p99/tail delivery in sparse topologies if `sim` experiments validate the bandwidth tradeoff (`CF-005`).
- **Disposition:** `Challenge` (Ref: `CF-005`)

### B-054: Unvalidated remote routing updates accepted into peer inventory bitmaps
- **Parent / Children:** `B-050` / `None`
- **Scope & Type:** `External Contract` · `Assumption`
- **Statement:** `rs.strategy.RoutingUpdate` OR-merges any received peer bitmap unconditionally into `ps.bitmap` (up to `min(len(b), len(other))`) without verifying whether the peer actually sent or holds those shards or bounding `Sess_Update` frequency/length (`maxBroadcastFrame = 1 MiB`), trusting remote routing claims completely.
- **Evidence:** `broadcast/session.go:367-385` (`handleRoutingUpdate`), `broadcast/rs/strategy.go:209-224` (`RoutingUpdate`), `broadcast/rs/bitmap.go:63-76`, `specs/002-ec-broadcast.md:722-727`. (Statically Inferred)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Incidental` — Trusting remote inventory avoids cryptographic proof-of-custody per routing frame, at the cost of allowing a Byzantine peer to advertise an all-ones bitmap (`eclipse/suppression`) or zero bitmap (`amplification` up to `ForwardMultiplier` and `maxBroadcastFrame` spam).
  - Legitimacy: `Assumed` — Explicitly flagged as an unresolved open security question in `specs/002-ec-broadcast.md:722-727` ("Routing updates are accepted without validation").
  - Design Pressure: `Local` — Affects RS peer dispatch accuracy (`B-050`) and shares `A-002` (semi-trusted peers) with `B-038`.
  - Renegotiability: `Relaxable` — Consistency checks, rate limiting, or eliminating relay bitmaps altogether (`CF-005`) removes or bounds this poisoning surface.
  - Counterfactual Dividend: `Local` — Eliminating relay bitmaps (Option A in `CF-005`) eliminates the routing-poisoning attack surface completely; otherwise requires per-update bounds/validation.
- **Disposition:** `Challenge` (Ref: `CF-005`)

### B-055: Scheme-agnostic generic `Strategy[CI, R]` pull-poll & sync/async verification contract
- **Parent / Children:** `B-045` / `None`
- **Scope & Type:** `Internal Boundary` · `Capability`
- **Statement:** `session` delegates all coding, inventory deduplication (`HaveChunk`, `DedupKey`), verification (synchronous `VerifyChunk` or asynchronous `Verified()` channel), state tracking (`TakeChunk`, `RoutingUpdate`, `ChunkSent`), dispatch polling (`PollRouting` before `PollChunks` after every mutating event), and background decoding (`Decode()`) to a Go-generic `Strategy[CI, R]` interface parameterized by `ChunkIdent` and `Wire`, with `Scheme` encoding preambles as opaque `[]byte`.
- **Evidence:** `broadcast/types.go:33-294` (`Wire`, `ChunkIdent`, `Strategy`, `Scheme`), `broadcast/session.go:275-337,481-489` (`handleChunkData`, `acceptChunk`, `drainPolls`), `broadcast/session_test.go:387-501` (`TestSessionDecodesChunkIdentOnceAcrossAllPaths`). (Observed)
- **Conflicts:** `C-009, C-010`
- **Assessments:**
  - Necessity: `Valuable` — Cleanly isolates coding schemes from QUIC stream/session machinery and already supports async verification (`Verified()` for future KZG/BLS schemes), even though `RS` is currently the sole surviving strategy (`C-010`).
  - Legitimacy: `Verified` — Grounded in `specs/002-ec-broadcast.md` §8 (recently simplified in `c410618` by dropping `P` type param and decoding `CI` once).
  - Design Pressure: `Cross-cutting` — Accommodates `B-043` single-goroutine actor model (no internal locking needed by `Strategy`, but prohibits blocking or async chunk generation without restoring `Work()` `C-009`) and constrains strategies from accessing peer RTT/bandwidth metrics (`C-009`).
  - Renegotiability: `Relaxable` — Restoring optional peer-stats/RTT hooks (`AttachPeer`) or `Work()` for future rateless/R10 encoders (`specs/001:79-82,227-232`) is cleanly additive.
  - Counterfactual Dividend: `Local` — Keep the clean pull-poll boundary while extending only if rateless/latency-tiered strategies are implemented.
- **Disposition:** `Preserve` (Ref: `None`)
