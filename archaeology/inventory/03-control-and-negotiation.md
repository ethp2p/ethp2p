# Behavioral Inventory — Domain 3: Control Handshake, Admission & Protocol Multiplexing (`B-019`–`B-028`)

Master index: [`02-inventory.md`](../02-inventory.md) · Coverage & conflicts: [`01-coverage.md`](../01-coverage.md)

---

### B-019: Mandatory first-uni-stream control protocol (`0`) exchanging `HELLO` (≤16 KiB, `HELLO_TIMEOUT = 5s`) and `GOAWAY` (`GOAWAY_TIMEOUT = 1s`)
- **Parent / Children:** `None` / `B-020, B-021, B-022`
- **Scope & Type:** `External Contract` · `Capability`
- **Statement:** On every `ethp2p_0` connection, each peer MUST open its very first unidirectional stream for `ControlProtocol` (`0`), write its static `HELLO` frame (≤16 KiB, ≤1024 strictly ascending non-0/non-19 protocol IDs plus optional ENR), await the peer's valid `HELLO` within `HELLO_TIMEOUT` (default `5s`), and keep the stream open so `Close` sends a `GOAWAY(code)` frame + FIN within `goAwayTimeout` (`1s`) before closing the transport view.
- **Evidence:** `control/control.go:19-149`, `control/session.go:18-242`, `transport/conn.go:118-121`, `control_test.go:73-98,456-464` (`TestDisconnectSendsGoAway`). (Observed)
- **Conflicts:** `C-006, C-007`
- **Assessments:**
  - Necessity: `Valuable` — `HELLO` exchanges supported protocols and authenticated ENR; `GOAWAY` notifies peers of logical ethp2p closure while `libp2p` keeps the physical QUIC connection open.
  - Legitimacy: `Assumed` — Written spec (`specs2/`) never landed (`C-007`), and `GOAWAY` is largely redundant with QUIC `CONNECTION_CLOSE` (`ethp2pError`) except for `B-011` dual-view survival (`connection_test.go:90,150,185,434`).
  - Design Pressure: `Cross-cutting` — Pins first uni stream ID `0`/`3` to control across `transport` stream ordering, `control`, and `Stack`; forces an extra `1s` write-timeout drain path (`goAwayTimeout`) on teardown.
  - Renegotiability: `Substitutable` — `GOAWAY` becomes `Eliminable` if `B-011` is removed (`CF-001`), relying directly on QUIC `CONNECTION_CLOSE`; `HELLO` could evolve to allow runtime updates or extensible capabilities (`CF-004`).
  - Counterfactual Dividend: `Substantial` — Removing `GOAWAY` (when bundled with `CF-001`) eliminates two background goroutines (`watchGoAway`, `AwaitGoAway`) and async `1s` close stalls per peer; relaxing `HELLO` schema unlocks evolution (`CF-004`).
- **Disposition:** `Challenge` (Ref: `CF-001, CF-004`)

### B-020: Strict rejection of unknown protobuf fields on control `HELLO` and `GOAWAY` frames
- **Parent / Children:** `B-019` / `None`
- **Scope & Type:** `External Contract` · `Prohibition`
- **Statement:** When unmarshalling a peer's `control.Hello` or `control.GoAway` protobuf payload, `readControlFrame` checks `len(message.ProtoReflect().GetUnknown()) != 0` and immediately terminates the connection with `wire.ControlViolation` if any unknown protobuf field is present.
- **Evidence:** `control/control.go:145-147` (`readControlFrame`, `errUnknownControlField`), `control_test.go:254,304` (`TestControlViolations`: `"unknown field"`, `"unknown GOAWAY field"`). (Observed)
- **Conflicts:** `C-007`
- **Assessments:**
  - Necessity: `Incidental` — Breaks standard Protobuf forward compatibility without documented security or domain benefit.
  - Legitimacy: `Unfounded` — Circular provenance only (`control_test.go:254,304`); directly prevents rolling-upgrade addition of optional fields to `Hello` or `GoAway`.
  - Design Pressure: `Cross-cutting` — Forces an incompatible `AlpnEthp2p` bump (`ethp2p_0` → `ethp2p_1`) for any new optional `HELLO`/`GOAWAY` field (`CF-004`).
  - Renegotiability: `Eliminable` — Ignoring unknown protobuf fields restores standard proto3 forward compatibility at zero cost.
  - Counterfactual Dividend: `Substantial` — Unlocks non-breaking handshake evolution (e.g., capability flags, privacy/version hints, slot info) across rolling client upgrades (`CF-004`).
- **Disposition:** `Eliminate` (Ref: `CF-004`)

### B-021: Static protocol registration frozen at `Stack.Start()` with non-empty shared-protocol requirement
- **Parent / Children:** `B-019` / `None`
- **Scope & Type:** `Operational` · `Lifecycle`
- **Statement:** Protocols can only be registered via `Stack.Register(id)` before `Stack.Start()` (up to 1024 unique IDs excluding `0` and `19`); `Stack.Start()` permanently freezes the registration list and `HELLO` bytes, and any peer whose `HELLO` shares zero registered protocols with the local stack is immediately rejected with `wire.NoSharedProtocols` (connection-level close).
- **Evidence:** `stack.go:150-185,270-280` (`Start`, `validateHello`), `protocol.go:70-96` (`Register`), `stack_test.go:212-258` (`TestStackRegistrationAndLifecycle`), `protocol_test.go:17-81` (`TestProtocolsSharedByCode`). (Observed)
- **Conflicts:** `C-007`
- **Assessments:**
  - Necessity: `Incidental` — Freezing at startup simplifies immutable HELLO caching, and rejecting disjoint peers prevents idle zero-protocol connections, but prevents dynamic protocol attachment or connection reuse when protocols activate lazily.
  - Legitimacy: `Assumed` — Design convenience without external spec (`C-007`); `broadcast` itself decouples connection setup from dynamic channel attachment (`B-036`), showing dynamic registration is feasible.
  - Design Pressure: `Local` — Constrains application startup ordering (`B-056`) and forces peers with temporarily non-overlapping protocols to disconnect rather than re-negotiate (`CF-004`).
  - Renegotiability: `Relaxable` — Could allow optional post-start capability announcements or make zero shared protocols a caller policy in `PendingConn`.
  - Counterfactual Dividend: `Local` — Part of `CF-004` making connection negotiation evolvable at runtime.
- **Disposition:** `Relax` (Ref: `CF-004`)

### B-022: Asymmetric control-violation escalation (read timeout & second/bidi stream `0` → `ControlViolation`, write timeout → `Timeout`)
- **Parent / Children:** `B-019` / `None`
- **Scope & Type:** `External Contract` · `Failure`
- **Statement:** If a peer fails to deliver a valid `HELLO` before `HELLO_TIMEOUT`, sends a non-0 first uni stream, opens a second uni or any bidi stream with header `0`, sends a non-`GOAWAY` frame post-`HELLO`, or resets the control stream with an odd (protocol-namespace) error code, the stack closes the connection with `wire.ControlViolation` and sends `GOAWAY`; conversely, if writing our own `HELLO` stalls past `HELLO_TIMEOUT`, the connection closes without `GOAWAY` using `wire.Timeout` (or `wire.Closing` on caller cancel).
- **Evidence:** `control/session.go:83-134,184-200` (`openSession`, `helloWriteCode`, `awaitHello`, `classifyReadError`), `conn.go:285-289`, `control_test.go:237-409` (`TestControlViolations`, `TestControlTimeoutAndPeerClosure`, `TestControlHelloWriteTimeout`). (Observed)
- **Conflicts:** `C-007`
- **Assessments:**
  - Necessity: `Valuable` — Distinguishes malicious/broken protocol peers from local congestion or normal shutdown (`Closing`/`FIN`), though treating a slow peer's read timeout as `ControlViolation` (rather than `Timeout`) conflates packet loss with malice.
  - Legitimacy: `Assumed` — Enshrined by internal tests (`control_test.go:333-384`), not by an external spec (`C-007`).
  - Design Pressure: `Local` — Confined to `control/session.go` error mapping and `conn.go:285-289`.
  - Renegotiability: `Relaxable` — `HELLO` read timeout could report `wire.Timeout` cleanly without affecting the protocol structure.
  - Counterfactual Dividend: `Negligible` — Only improves peer-scoring signal fidelity if circuit breakers later distinguish timeouts from protocol violations.
- **Disposition:** `Relax` (Ref: `None`)

### B-023: Passive `Stack.Accept` returning `*PendingConn` admission gate vs unbounded concurrent `Serve`
- **Parent / Children:** `None` / `None`
- **Scope & Type:** `External Contract` · `Lifecycle`
- **Statement:** `Stack` runs no internal accept loop; `Stack.Accept` returns a `*PendingConn` sequentially only after QUIC handshake, `HELLO`, ENR verification, and shared-protocol validation pass, leaving the connection uncommitted until the caller invokes `PendingConn.Admit()` or `Reject(code)`; `Serve` wraps this by spawning an unbounded goroutine per accepted QUIC connection to run `handshakeInbound` concurrently and apply an optional `admit` callback.
- **Evidence:** `stack.go:283-380` (`PendingConn`, `Accept`, `handshakeInbound`), `serve.go:15-43` (`Serve`), `connection_test.go:457-521` (`TestPendingConnRejectRefusesWithoutDisplacing`), `serve_test.go:16-130` (`TestServeConcurrentSlowHelloDoesNotBlock`, `TestServeAdmitRejectsWithoutDisturbingExisting`). (Observed)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Valuable` — Prevents unauthenticated or unshared peers from displacing active peer connections before admission policy runs, and avoids slow-loris `Accept` head-of-line blocking when `Serve` is used.
  - Legitimacy: `Justified` — Clean separation between validation and peer-table admission (introduced in `fb2c5bd`/`1fb3810`), though `Serve` lacks a semaphore capping concurrent in-flight inbound handshakes.
  - Design Pressure: `Local` — Localized to `stack.go` and `serve.go`.
  - Renegotiability: `Relaxable` — Bounding concurrent `Serve` handshakes (and exposing remote IP before `Admit`) is straightforward and backward-compatible.
  - Counterfactual Dividend: `Local` — Adds DoS protection against connection-flooding without changing stack semantics.
- **Disposition:** `Preserve` (Ref: `None`)

### B-024: Single admitted connection per peer with deterministic lower-PeerID duplicate tie-breaker
- **Parent / Children:** `None` / `B-025`
- **Scope & Type:** `Cross-Service` · `Consistency`
- **Statement:** `Stack` admits at most one active connection per `identity.PeerID`: if an existing connection has the opposite direction (`old.outbound != conn.Outbound()`), both sides keep the connection dialed by the lexicographically smaller `PeerID` (`s.transport.PeerID() < id`) and close the loser with `wire.Duplicate`; if directions match (e.g., peer restart or concurrent same-direction dials), the newly admitted connection unconditionally replaces the older connection, which closes with `wire.Duplicate`.
- **Evidence:** `conn.go:113-138,202-208` (`admit`), `connection_test.go:263-284,397-430` (`TestSimultaneousConnectConverges`, `TestRestartReplacesConnection`). (Observed)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Essential` — Ensures both nodes converge on a single bidirectional connection under simultaneous dial without breaking protocol-level PeerID uniqueness (`B-001`).
  - Legitimacy: `Justified` — Deterministic lower-PeerID tie-break is standard symmetric convergence logic (`connection_test.go:263-284`).
  - Design Pressure: `Cross-cutting` — Drives `B-025` strict replacement ordering, `Registration`/`Peer` handle lifecycle, and broadcast `onPeerReady` replacement cleanup (`broadcast/engine.go:184-190`).
  - Renegotiability: `Fixed` — Multiple simultaneous connections per PeerID would undermine `Stack.peers` uniqueness, `Disconnect(PeerID)`, and per-peer broadcast flow control.
  - Counterfactual Dividend: `Local` — Multi-connection pooling per peer would complicate every downstream protocol without clear benefit (QUIC already multiplexes streams).
- **Disposition:** `Preserve` (Ref: `None`)

### B-025: Strict sequential handle replacement ordering under `Stack.mu` with closed-peer skipping in `AcceptPeer`
- **Parent / Children:** `B-024` / `None`
- **Scope & Type:** `Internal Boundary` · `Consistency`
- **Statement:** When an existing `peerConn` is replaced or evicted under `Stack.mu`, `admit` executes `old.closeHandlesLocked` (cancelling all old `*Peer` contexts and closing their stream queues) strictly *before* pushing the replacement `*Peer` handles into `Registration.peers`, and `Registration.AcceptPeer` skips any already-cancelled `*Peer` handles so consumers never observe an active duplicate peer handle for the same protocol.
- **Evidence:** `conn.go:134-135,191-199` (`admit`), `protocol.go:102-116` (`AcceptPeer`), `connection_test.go:523-623` (`TestAcceptPeerSkipsClosedPeer`, `TestTripleSimultaneousReconnectStrictOrdering`). (Observed)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Valuable` — Prevents protocol state machines (like `broadcast.Engine`) from observing a new peer handle while its predecessor handle's context is still live during rapid reconnect races.
  - Legitimacy: `Justified` — Directly proved necessary by `TestTripleSimultaneousReconnectStrictOrdering` (`connection_test.go:551-623`).
  - Design Pressure: `Local` — Enforced locally inside `Stack.admit` and `Registration.AcceptPeer`.
  - Renegotiability: `Fixed` — Relaxing this ordering reintroduces out-of-order peer lifecycle races in every protocol consumer.
  - Counterfactual Dividend: `Negligible` — Low-overhead ordering invariant under `Stack.mu`.
- **Disposition:** `Preserve` (Ref: `None`)

### B-026: Passive dialer without coalescing or automatic retries, and non-ban admitted-only `Disconnect`
- **Parent / Children:** `None` / `None`
- **Scope & Type:** `External Contract` · `Lifecycle`
- **Statement:** `Stack.Dial` returns `nil` immediately if the peer already has an admitted connection (or loses the simultaneous tie-break cleanly) without coalescing concurrent dials to the same un-admitted peer or retrying failed dials; `Stack.Disconnect(id)` closes only currently admitted connections with `wire.Closing` (ignoring pending/unknown peers) and imposes no reconnection ban.
- **Evidence:** `stack.go:387-415,481-507` (`Dial`, `Disconnect`), `doc.go:27-29,70-89`, `connection_test.go:238-261,319-363` (`TestDialContextCancellationAbortsDial`, `TestStackCloseAbortsPendingAndDisconnectRequiresAdmitted`). (Observed)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Valuable` — Keeps dial coalescing, backoff, and peer banning/scoring policies in the higher peering/control layer rather than hardcoding them in `Stack` (`doc.go:27-29`).
  - Legitimacy: `Justified` — Deliberately simplified in `fb2c5bd` / `78fd359` to remove hidden background retry/coalescing machinery from `Stack`.
  - Design Pressure: `Local` — Clean boundary; requires external dial managers to coalesce if desired, while `B-024` handles any concurrent dial races that occur.
  - Renegotiability: `Relaxable` — Higher peering layers can wrap `Stack.Dial` with singleflight/retries without changing `Stack`.
  - Counterfactual Dividend: `Negligible` — Already minimal.
- **Disposition:** `Preserve` (Ref: `None`)

### B-027: Per-protocol `Peer.Close(code)` isolation with silent remote non-notification until last protocol closes (`NoSharedProtocols`)
- **Parent / Children:** `None` / `None`
- **Scope & Type:** `Cross-Service` · `Lifecycle`
- **Statement:** Calling `Peer.Close(code)` ends only that protocol's handle locally (setting its `Context()` cause to `&ConnClosedError{Code: code}` and resetting queued inbound streams with `wire.UnsupportedProtocol`), leaving other shared protocols active and sending no wire message to the peer until the last active protocol handle on that `peerConn` closes (`active.Add(-1) == 0`), at which point the connection closes with `wire.NoSharedProtocols`.
- **Evidence:** `protocol.go:281-294` (`Peer.Close`), `conn.go:290-294`, `protocol_test.go:83-157` (`TestPeerCloseKeepsOtherProtocol`, `TestPeerCloseLastProtocolClosesConnection`), `e2e/lifecycle_test.go:15-99` (`TestEngineCloseCleanup`). (Observed)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Valuable` — Lets one protocol (e.g., `broadcast.Engine`) drop or violate-close a peer binding without tearing down unrelated protocols sharing the same QUIC connection (`e2e/lifecycle_test.go`).
  - Legitimacy: `Justified` — Essential for multi-protocol connection sharing on `ethp2p`, though silently closing the last protocol with `NoSharedProtocols` (ignoring `code`) masks *why* a single-protocol peer violated the protocol (e.g., `broadcast` `ErrPeerViolation` resets the wire connection with `NoSharedProtocols` rather than a violation code!).
  - Design Pressure: `Cross-cutting` — Affects error telemetry between `Stack` (`Peer.Close`) and protocol engines (`broadcast/peer.go:169` always passes `wire.Unspecified` to `p.handle.Close`).
  - Renegotiability: `Relaxable` — Allowing `Peer.Close(code)` to propagate `code` (or a protocol violation signal) when closing the last handle or informing the remote of per-protocol shutdown is low-cost.
  - Counterfactual Dividend: `Local` — Improves remote misbehavior attribution (`NoSharedProtocols` vs `Refused`/`ControlViolation`) without changing multi-protocol isolation.
- **Disposition:** `Challenge` (Ref: `None`)

### B-028: Three-level blocking Accept API (`Stack` → `Registration` → `Peer`) backed by unbounded credit-gated queues
- **Parent / Children:** `None` / `None`
- **Scope & Type:** `External Contract` · `Capability`
- **Statement:** The stack organizes delivery across three nested Go-stdlib blocking levels—`Stack.Accept` (connections), `Registration.AcceptPeer` (protocol-bound peer handles), and `Peer.AcceptStream`/`AcceptUniStream` (header-stripped raw QUIC streams)—backed by `internal/queue.Queue`, which stores arbitrarily many items without internal capacity limits under the invariant that each queued unread QUIC stream retains QUIC flow-control stream credit until popped or closed.
- **Evidence:** `doc.go:6-29`, `internal/queue/queue.go:1-111`, `protocol.go:55-198`, `control_test.go:411-454` (`TestControlEarlyStreamWaitsForHello`), `delivery_test.go:39-138` (`TestDeliveryQueuedStreamsResetOnDown`). (Observed)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Valuable` — Eliminates callback/actor boilerplate and turns QUIC stream limits (`MaxIncomingStreams`/`MaxIncomingUniStreams`) directly into per-peer backpressure without extra per-queue bounds.
  - Legitimacy: `Justified` — Clean idiomatic Go model landed in `fb2c5bd` / `6b6e8b1`; relies safely on `quic-go` stream credit bounds *except* `Registration.peers` (`Peer` handles), which is bounded only by total active connections (`maxHeaderReads` / `transport` queue).
  - Design Pressure: `Local` — Decouples consumers cleanly via standard `Accept` loops.
  - Renegotiability: `Relaxable` — Consumers can wrap `Accept*` with timeouts or rate limits without modifying `ethp2p`.
  - Counterfactual Dividend: `Local` — Adding optional bounds or metrics on `Registration.peers` requires minimal localized effort.
- **Disposition:** `Preserve` (Ref: `None`)
