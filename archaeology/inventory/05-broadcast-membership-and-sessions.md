# Behavioral Inventory — Domain 5: Broadcast Membership & Session Lifecycle (`B-035`–`B-044`)

Master index: [`02-inventory.md`](../02-inventory.md) · Coverage & conflicts: [`01-coverage.md`](../01-coverage.md)

---

### B-035: Symmetric concurrent broadcast handshake (`handshakeTimeout = 10s`) with 64-stream pre-handshake parking cap
- **Parent / Children:** `B-034` / `None`
- **Scope & Type:** `External Contract` · `Lifecycle`
- **Statement:** Upon admitting a `Protocol = 1` peer, `PeerConn` concurrently opens an outbound control uni stream writing `Bcast.Handshake` (announcing currently attached local channels, bounded only by `1 MiB`) and awaits the peer's inbound `HANDSHAKE` within `10s`; any `OPEN` or `HEADER` stream arriving before handshake completion is parked behind `earlySem` (capped at `64` streams, rejecting excess with `wire.Unspecified`) and dispatched only once `onPeerReady` finishes.
- **Evidence:** `broadcast/peer.go:23-24,57,86,141-262,353-372` (`handshakeTimeout`, `streamQueueCap`, `serve`, `writeHandshake`, `dispatchOpening`), `broadcast/peer_in_test.go:50-107` (`TestHandshakeOver16KiBIsAccepted`, `TestOpeningsBeforeHandshakeAreProcessedAfterIt`), `e2e/subscription_test.go:29-49` (`TestHandshakeCompletesWhenBothHellosExceedStreamWindow`). (Observed)
- **Conflicts:** `C-008`
- **Assessments:**
  - Necessity: `Valuable` — Concurrent bidirectional handshake avoids QUIC initial stream window deadlocks on large channel lists (`e2e/subscription_test.go:29-49`), and parking early streams avoids spurious channel rejections on packet reordering.
  - Legitimacy: `Contested` — Concurrent handshake is verified by tests, whereas the `64`-stream `earlySem` cap directly violates `specs/002-ec-broadcast.md:225-228` ("bounded by QUIC stream credit, not by a separate limit", `C-008`).
  - Design Pressure: `Local` — Contained inside `PeerConn` startup.
  - Renegotiability: `Relaxable` — `earlySem` could be raised/eliminated in favor of QUIC stream credit (or `B-034` could skip pre-handshake parking if handshake completes before session streams).
  - Counterfactual Dividend: `Local` — Aligns code with spec or avoids silent stream drops under concurrent multi-channel bursts.
- **Disposition:** `Relax` (Ref: `None`)

### B-036: Dynamic string-keyed channel subscription convergence via coalesced 6-phase outbound priority ordering
- **Parent / Children:** `None` / `B-037`
- **Scope & Type:** `Cross-Service` · `Consistency`
- **Statement:** Peers attach/drop string-keyed `ChannelID`s dynamically at runtime; `Engine.syncLocal` reconciles local channel mutations occurring during an in-flight handshake, and `outState` coalesces subsequent channel/session transitions per peer—retaining only the latest routing update per session, eliding close of unopened sessions, and draining transitions strictly in 6 phases (`1: peerCloseSession` → `2: peerUnsubscribe` → `3: peerSubscribe` → `4: peerOpenSession` → `5: peerCloseStream` → `6: peerSendRouting`).
- **Evidence:** `broadcast/engine.go:116-258` (`addChannel`, `removeChannelLocked`, `onPeerReady`, `onPeerSub`, `onPeerUnsub`), `broadcast/out_state.go:8-298` (`syncLocal`, `announceLocked`, `nextCtrl`), `broadcast/out_state_test.go:18-181`, `broadcast/engine_test.go:55-245`, `e2e/subscription_test.go:51-69`. (Observed)
- **Conflicts:** `C-002`
- **Assessments:**
  - Necessity: `Valuable` — Coalescing prevents unbounded control queue growth under slow peers (`broadcast/engine_test.go:131-187`), and dynamic channel subscription decouples Ethereum topic churn from QUIC reconnects.
  - Legitimacy: `Justified` — Well-verified against state churn tests, *except* Phase 5 (`peerCloseStream`) before Phase 6 (`peerSendRouting`) breaks RS relay bitmap emission (`C-002`) and arbitrary string `ChannelID`s deviate from `specs/001:212-213`'s ordinal IDs (`broadcast/types.go:50`).
  - Design Pressure: `Cross-cutting` — Interacts fatally with `B-050` via Phase 5/6 ordering (`CF-005`) and shares `Engine.mu` locking across `B-043` (`CF-007`).
  - Renegotiability: `Relaxable` — Swapping Phase 5 and Phase 6 (or abandoning relay bitmaps) and using ordinal/integer channel tokens post-handshake are backwards-evolvable changes.
  - Counterfactual Dividend: `Local` — Phase reorder fixes a subtle routing bug (`CF-005`); `Engine.mu` lock refactoring reduces channel-engine contention (`CF-007`).
- **Disposition:** `Relax` (Ref: `CF-005, CF-007`)

### B-037: Retroactive enrollment of newly connected or subscribed peers into active sessions
- **Parent / Children:** `B-036` / `None`
- **Scope & Type:** `Cross-Service` · `Capability`
- **Statement:** Whenever a peer newly binds to a channel (via initial `HANDSHAKE`, `SUBSCRIBE`, or local `AttachChannel`), `Channel` iterates every currently active `session` (including origin and reconstructed relay sessions) and calls `handlePeerAttached`, sending `Sess_Open`, `Sess_Preamble`, and initial routing state so late-joining peers immediately receive needed chunks.
- **Evidence:** `broadcast/channel.go:328-336` (`handlePeerBound`), `broadcast/session.go:398-427` (`handlePeerAttached`), `specs/002-ec-broadcast.md:249-250`. (Observed via `channel_test.go` / `session_test.go`; runtime multi-peer join behavior also covered by unit state transitions)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Valuable` — Allows peers joining or reconnecting mid-slot (or immediately after `Publish`) to assist dissemination and receive in-flight objects.
  - Legitimacy: `Verified` — Explicitly mandated by `specs/002-ec-broadcast.md:249-250`.
  - Design Pressure: `Local` — Minor loop over `tr.sessions` on `channelPeerChange`; requires sessions to remain valid targets while alive (`B-040`).
  - Renegotiability: `Relaxable` — Could be gated by session age or role if slot-expiry semantics (`CF-006`) reject stale late joins.
  - Counterfactual Dividend: `Negligible` — Preserving retroactive enrollment costs almost nothing once session lifetime is bounded.
- **Disposition:** `Preserve` (Ref: `None`)

### B-038: Unauthenticated first-opener-wins relay session creation with preamble lock-in and pre-lookup 1 MiB preamble read
- **Parent / Children:** `B-034` / `None`
- **Scope & Type:** `External Contract` · `Consistency`
- **Statement:** For any `(channel, object_id)` without an active local session, `PeerConn.runInboundSession` first reads up to `1 MiB` (`maxBroadcastFrame`) of `PREAMBLE` *before* checking channel subscription, then `Channel.handleSessionOpen` creates a relay session from the **first** peer's `OPEN` + `PREAMBLE` (`scheme.NewRelay`) and silently ignores `PREAMBLE` payloads on all subsequent `OPEN` frames for the same `(channel, object_id)`, permanently binding decoding, chunk hashes, and strategy state to the first opener.
- **Evidence:** `broadcast/peer.go:403-433` (`runInboundSession`), `broadcast/channel.go:311-326,394-422` (`handleSessionOpen`, `createRelaySession`), `broadcast/channel_test.go:137-165` (`TestLateSessionOpenAppliesInitialRouting`). (Observed for first-opener & initial routing; unsubscribed 1 MiB read & squatting attack Statically Inferred)
- **Conflicts:** `C-017`
- **Assessments:**
  - Necessity: `Incidental` — First-opener-wins avoids multi-preamble consensus in honest networks, while pre-lookup 1 MiB preamble reading is an implementation bug (`C-017`).
  - Legitimacy: `Contested` — Unauthenticated first-opener preamble lock-in (`B-038`) creates a trivial Byzantine eclipse/DoS vector when combined with `B-040` (`5m` TTL) and `B-048` (unauthenticated preamble), and pre-lookup 1 MiB reads contradict `specs/002:287-292` (`C-017`).
  - Design Pressure: `Architectural` — Forces `B-039` non-recoverable completeness, pins relay verification to an unauthenticated preamble, and interacts with `B-040`/`B-048`/`B-049` to allow single-message session squatting across the network (`CF-003`).
  - Renegotiability: `Substitutable` — Keying sessions by cryptographic commitment/builder signature (or digest of preamble) and validating channel + preamble sanity *before* reading/locking eliminates squatting (`CF-003`).
  - Counterfactual Dividend: `Substantial` — Eliminates network-wide session squatting DoS and 64 MiB unsubscribed preamble memory amplification (`CF-003`).
- **Disposition:** `Substitute` (Ref: `CF-003`)

### B-039: Monotonic four-stage session lifecycle with immediate pre-decode `Reconstructed` (`0x03`) outbound stream reset and non-recoverable decode
- **Parent / Children:** `None` / `None`
- **Scope & Type:** `External Contract` · `Lifecycle`
- **Statement:** Every broadcast session progresses strictly monotonically across `stageConsuming` → `stageDecoding` → `stageReconstructed` (or starts in `stageOrigin` without consuming/decoding); as soon as `TakeChunk` returns `complete=true`, the session transitions to `stageDecoding`, rejects further chunks as `VerdictDecoding`/`VerdictSurplus`, immediately cancels all peers' **outbound** session streams with `Reconstructed` (`wire.ProtocolCode(1)`, wire `0x03`) *before* `Decode()` runs, and treats decode failure as permanent and non-recoverable.
- **Evidence:** `broadcast/session.go:42-52,126-131,317-335` (`sessionStage`, `notifyPeersComplete`, `acceptChunk`), `broadcast/peer_out.go:163-168` (`peerCloseStream`), `broadcast/peer.go:483-492` (`runInboundSession`), `broadcast/protocol.go:33`, `broadcast/protocol_test.go:54-73`. (Observed)
- **Conflicts:** `C-001, C-018`
- **Assessments:**
  - Necessity: `Valuable` — Stopping inbound chunk traffic immediately upon receiving `k` valid shards minimizes tail bandwidth amplification, and monotonic state avoids unbounded re-verification loops.
  - Legitimacy: `Contested` — Pre-decode completion notification relies on per-chunk verification being sound (which holds for SHA-256 RS `B-048`, *not* unauthenticated RLNC), and wire signaling direction/code directly conflicts with `specs/002:323-326` (`C-001`).
  - Design Pressure: `Cross-cutting` — Forces `B-048` pre-acceptance verification (no unverified chunk can enter `TakeChunk`), splits outbound session stream teardown from chunk-slot retention (`outState.closeStream`), and interacts with `B-040` mid-decode disposal (`C-018`).
  - Renegotiability: `Relaxable` — Harmonizing spec vs wire signal (`C-001`) and preserving session until `Decode()` finishes (`C-018`) are low-risk refinements (`CF-003`/`CF-006`).
  - Counterfactual Dividend: `Local` — Aligns spec/wire interoperability and eliminates mid-decode message loss under peer churn.
- **Disposition:** `Challenge` (Ref: `CF-003`)

### B-040: Idle-peer disposal (including mid-decode) plus hardcoded 5-minute TTL with no application disposal API
- **Parent / Children:** `None` / `None`
- **Scope & Type:** `Operational` · `Lifecycle`
- **Statement:** A session has no application-callable cancel/dispose method and is disposed only when either `activeSessionTTL` (`5 minutes` from creation) expires or `session.idle()` returns `true`—which occurs if `everHadPeers` is set and either `stage >= stageReconstructed` with all peers `completed`, OR `stage < stageReconstructed` (including `stageDecoding`!) with `len(peers) == 0`; disposal cancels `sessCtx`, drops queued reads, and closes the strategy.
- **Evidence:** `broadcast/channel.go:19,134,362-366,459-497` (`activeSessionTTL`, `disposeIfIdle`, `disposeSession`, `expireDue`), `broadcast/session.go:464-477` (`idle`), `broadcast/channel_test.go:69-135,167-201`, `broadcast/session_test.go:121-191`. (Observed for TTL & idle disposal; mid-decode drop Statically Inferred)
- **Conflicts:** `C-011, C-018`
- **Assessments:**
  - Necessity: `Incidental` — Automatic cleanup is necessary, but a fixed 5-minute TTL with no slot-aware disposal and mid-decode `len(peers) == 0` teardown directly conflict with Ethereum's 6s/12s slot lifecycle and delivery guarantees.
  - Legitimacy: `Contested` — Directly contradicts `specs/002:59-60,77-82,706-709` (slot-bounded disposal, `C-011`) and `specs/002:458-473` (delivery after completeness, `C-018`).
  - Design Pressure: `Cross-cutting` — Shares `A-003` (slot-blind 5-min TTL) with `B-041`; interacts super-additively with `B-038` (5-min squatting lock-in) and `B-041`/`B-046` (5-min parked chunk credit hoarding) in `CF-006`.
  - Renegotiability: `Substitutable` — Adding explicit `Channel.Dispose(MessageID)` / prefix-tagged disposal (`broadcast/types.go:48`), shorter configurable TTLs, and `stage != stageDecoding` guard in `idle()` resolves both `C-011` and `C-018` (`CF-006`).
  - Counterfactual Dividend: `Substantial` — Prevents cross-slot stale traffic accumulation, bounds parked stream credit leaks, and stops mid-decode drops (`CF-006`).
- **Disposition:** `Substitute` (Ref: `CF-006`)

### B-041: Out-of-order chunk stream parking before `OPEN` (32/message cap, unbounded distinct messages, 5-minute TTL)
- **Parent / Children:** `B-046` / `None`
- **Scope & Type:** `Cross-Service` · `Failure`
- **Statement:** When a chunk stream (`HEADER`) arrives for a subscribed channel before any `OPEN` stream creates the session, `Channel.handleChunk` parks up to `maxParkedChunks = 32` unread `*quic.ReceiveStream` handles per `MessageID` (cancelling the 33rd+ with `wire.Unspecified`), tracks unlimited distinct `MessageID` keys in `tr.parked` for up to `activeSessionTTL` (`5m`), cancels a peer's parked streams on peer unbind, and flushes them into the new session once `OPEN` arrives.
- **Evidence:** `broadcast/channel.go:17,286-309,340-355,413-418,489-496` (`maxParkedChunks`, `handleChunk`, `handlePeerUnbound`, `createRelaySession`, `expireDue`), `broadcast/channel_test.go:87-105,253-301`. (Observed)
- **Conflicts:** `C-011`
- **Assessments:**
  - Necessity: `Valuable` — Tolerating QUIC stream racing between `OPEN` and early `HEADER` streams prevents dropping valid first-hop chunks (`specs/002:386-388`).
  - Legitimacy: `Justified` — Reordering tolerance across independent QUIC streams is real (`Necessary` under `B-046`), but holding parked streams for `5m` across unbounded `MessageID`s (`A-003`) allows peers to saturate `MaxIncomingUniStreams` with fake `MessageID`s.
  - Design Pressure: `Cross-cutting` — Interacts with `B-040` (`5m` TTL) and `B-046` (per-chunk QUIC stream credit) to permit credit starvation across messages (`CF-006`).
  - Renegotiability: `Relaxable` — Shortening parked-group TTL (e.g. `openingTimeout = 5s` vs `5m`) and bounding total parked messages/streams per peer preserves reordering tolerance safely (`CF-006`).
  - Counterfactual Dividend: `Local` — Part of `CF-006` hardening bounded resource consumption.
- **Disposition:** `Relax` (Ref: `CF-006`)

### B-042: Single-subscriber lossy buffered delivery and fire-and-forget `Publish` replacing existing relay sessions
- **Parent / Children:** `None` / `None`
- **Scope & Type:** `External Contract` · `Capability`
- **Statement:** Each `Channel` allows at most one `Subscribe(ch)` call (`ErrAlreadySubscribed` on second), requires a buffered channel (`cap(ch) > 0`), silently drops decoded messages when `ch` is full (logging a warning), and closes `ch` on `Stop()`; `Channel.Publish` returns `nil` as soon as the origin session is registered (not on delivery) and unconditionally disposes/replaces any existing relay or prior session sharing that `MessageID` (`"replaced"`).
- **Evidence:** `broadcast/channel.go:85-105,161-199,368-386,527-529` (`Subscribe`, `Publish`, `deliverMessage`, `handlePublish`, `shutdown`), `broadcast/channel_test.go:19-67` (`TestChannelReceive`). (Observed)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Valuable` — Non-blocking delivery prevents slow application consumers from wedging the channel actor loop (`B-043`), and async `Publish` keeps encoding off the actor goroutine.
  - Legitimacy: `Assumed` — Single-subscriber cap and silent drop-on-full are simple internal defaults; `Publish` replacing an existing session protects an origin against `B-038` pre-squatting locally, though without exposing replacement observability to the caller.
  - Design Pressure: `Local` — Confined to `Channel` consumer boundary.
  - Renegotiability: `Relaxable` — Supporting multiple subscribers or backpressure/error return on duplicate `Publish` is localized to `Channel`.
  - Counterfactual Dividend: `Negligible` — Low impact on core dissemination or transport.
- **Disposition:** `Relax` (Ref: `None`)

### B-043: Per-channel single-goroutine actor serialization (1024 inbox) with `Engine.mu`-held topology sends
- **Parent / Children:** `None` / `None`
- **Scope & Type:** `Internal Boundary` · `Consistency`
- **Statement:** Every `Channel` processes all session, peer-membership, routing, verification, chunk-read-done, chunk-sent-done, and decode-done events sequentially inside one actor goroutine reading a `1024`-capacity `inbox` channel; `Engine` sends `channelPeerChange` events into every affected channel's `inbox` **while holding `Engine.mu`**, blocking only against `h.done` and `e.ctx.Done()`, while `Channel.run()` never acquires `Engine.mu`.
- **Evidence:** `broadcast/channel.go:16,22-25,201-284` (`channelInboxCap`, `run`, `handle`), `broadcast/engine.go:19-21,137,211,235,254,267,275-281` (`sendChannelChange`), `broadcast/types.go:102-129`, `broadcast/engine_test.go:249-296` (`TestTopologyEventsSkipStoppedChannel`). (Observed; cross-channel stall under `Engine.mu` Statically Inferred)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Valuable` — Lock-free `Strategy` access (`B-055`) eliminates fine-grained per-session locking bugs on the hot path.
  - Legitimacy: `Justified` — Explicit lock hierarchy documented (`broadcast/engine.go:20-21`), recently migrated in `cd96e27` from an Engine actor to `Engine.mu`, though holding `Engine.mu` while pushing to a `1024`-slot channel actor inbox allows one CPU-saturated channel (e.g., synchronous SHA-256 verification/encoding or slow observer `B-057`) to stall `Engine.mu` across all channels and peer handshakes (`A-007`).
  - Design Pressure: `Cross-cutting` — Forces `Strategy.Verified()` async workaround (`B-055`), forces `Observer` callbacks (`B-057`) to remain non-blocking, serializes all sessions on one channel onto 1 core, and couples `Engine.mu` latency to channel inbox backpressure (`CF-007`).
  - Renegotiability: `Substitutable` — Releasing `Engine.mu` before sending to channel handles (snapshotting targets under lock) removes cross-channel head-of-line stalls, and per-session actors/sharding parallelize multi-object slots (`CF-007`).
  - Counterfactual Dividend: `Substantial` — Decouples multi-channel liveness from `Engine.mu` and removes the single-goroutine bottleneck when multiple slots/blobs/BALs verify concurrently (`CF-007`).
- **Disposition:** `Challenge` (Ref: `CF-007`)

### B-044: Per-peer caps on concurrent opening reads (`8`) and inbound session streams (`64`) with non-reattachable session drop on FIN
- **Parent / Children:** `B-034` / `None`
- **Scope & Type:** `Cross-Service` · `Failure`
- **Statement:** Each `PeerConn` limits concurrent opening-frame reads (`HANDSHAKE`/`OPEN`/`HEADER`) to `maxOpeningReads = 8`, caps concurrent open inbound `Sess` streams at `sessionSem = 64` (rejecting the 65th with `wire.Unspecified`), and permanently drops the peer from that session (`channelPeerSessionEnded`) if its inbound session stream closes (`EOF`), resets non-`Reconstructed`, or errors while live—preventing re-attachment if the peer opens the same `MessageID` again.
- **Evidence:** `broadcast/peer.go:24-27,58,87,265,373-383,449-459` (`maxOpeningReads`, `sessionSem`, `runInboundAccept`, `dispatchOpening`, `runInboundSession`), `broadcast/events.go:64-74`, `broadcast/peer_in_test.go:129-146` (`TestAcceptSessionRejectsFullHandlerBudgetAsUnspecified`). (Observed)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Valuable` — Bounds per-peer goroutine/memory fanout from slow or spammed stream openings (`openSem` and `sessionSem`).
  - Legitimacy: `Assumed` — Numbers `8` and `64` and non-reattachable drop semantics are local design heuristics (`broadcast/events.go:67-69`); note `64` concurrent sessions per peer (`64 * 1 MiB` preambles under `C-017`) is generous for slot-scoped traffic.
  - Design Pressure: `Local` — Confined to `PeerConn` inbound stream accept/session loops.
  - Renegotiability: `Relaxable` — Constants and re-open behavior are easily adjustable locally.
  - Counterfactual Dividend: `Negligible` — Minor tuning only.
- **Disposition:** `Preserve` (Ref: `None`)
