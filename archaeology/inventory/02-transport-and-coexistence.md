# Behavioral Inventory — Domain 2: Transport & Libp2p Coexistence (`B-008`–`B-018`)

Master index: [`02-inventory.md`](../02-inventory.md) · Coverage & conflicts: [`01-coverage.md`](../01-coverage.md)

---

### B-008: QUIC v1 + TLS 1.3 primary multiplexed transport (datagrams & partial-reset delivery negotiated)
- **Parent / Children:** `None` / `B-009, B-010, B-011, B-015, B-016`
- **Scope & Type:** `External Contract` · `Capability`
- **Statement:** Every ethp2p endpoint runs exclusively over UDP using QUIC v1 (`quic.Version1`) and TLS 1.3 (`MinVersion: tls.VersionTLS13`), always negotiating `EnableDatagrams: true` and `EnableStreamResetPartialDelivery: true`, while leaving QUIC datagrams, RTT telemetry, congestion-control tuning, ECH, and TCP fallback unexposed/unimplemented.
- **Evidence:** `transport/config.go:79-92` (`quicConfig`), `transport/handshake.go:62`, `transport/doc.go:4-12,119-120`, `transport/ethp2p_test.go:80-82`. (Observed)
- **Conflicts:** `C-005`
- **Assessments:**
  - Necessity: `Essential` — Native stream multiplexing without head-of-line blocking and per-stream reset/credit backpressure are core premises of the entire stack.
  - Legitimacy: `Verified` — Directly aligned with RFC 9000 and `specs/001-ethp2p.md:92-120` (though advanced QUIC/fallback features remain unbuilt).
  - Design Pressure: `Architectural` — Drives `B-009` (stream API), `B-029` (zero-RTT per-stream header), `B-031` (QUIC error-code namespace), `B-033` (manual stream cancellation), and `B-046` (ephemeral chunk streams holding QUIC stream credit).
  - Renegotiability: `Fixed` — Removing QUIC native multiplexing invalidates the stack's entire stream and backpressure model.
  - Counterfactual Dividend: `Transformative` — Abandoning QUIC v1 would force replacing the entire stack, transport, framing, and broadcast engine.
- **Disposition:** `Preserve` (Ref: `None`)

### B-009: Direct exposure of concrete `quic-go` stream types across `transport` and `ethp2p` public APIs
- **Parent / Children:** `B-008` / `B-033`
- **Scope & Type:** `External Contract` · `Capability`
- **Statement:** `transport.Conn` and `ethp2p.Peer` expose concrete `*quic.Stream`, `*quic.SendStream`, and `*quic.ReceiveStream` pointers directly from `Accept*` and `Open*` methods rather than Go interfaces (`io.ReadWriteCloser` or custom stream wrappers), pinning callers to `quic-go` method signatures (`CancelRead`, `CancelWrite`, `SetReadDeadline`, `*quic.StreamError`).
- **Evidence:** `transport/conn.go:57-138` (`OpenStream`, `OpenUniStream`, `AcceptStream`, `AcceptUniStream`), `protocol.go:184-242` (`Peer.AcceptUniStream`, `AcceptStream`, `OpenUniStream`, `OpenStream`), `doc.go:100-103`, commit `78fd359`. (Observed)
- **Conflicts:** `C-005`
- **Assessments:**
  - Necessity: `Incidental` — Eliminates wrapper allocations and leverages `quic-go` directly, but prevents swapping in non-`quic-go` transports (such as TCP/QMux fallback planned in `specs/001:100-101`).
  - Legitimacy: `Justified` — Deliberate choice documented in `transport/doc.go:9-10` ("The API is QUIC-native, not an abstraction over multiple network transports"), though in tension with `specs/001` TCP/QMux fallback.
  - Design Pressure: `Cross-cutting` — Propagates concrete `*quic.*Stream` types through `transport`, `control`, `ethp2p`, `broadcast`, `e2e`, and tests, necessitating `B-033` (`streamio.Do`).
  - Renegotiability: `Substitutable` — Could be replaced with minimal narrow stream interfaces if multi-transport fallback (Fork 5) becomes required.
  - Counterfactual Dividend: `Local` — Under pure QUIC, interfaces add wrapping overhead with little gain; dividend becomes `Substantial` only if TCP/QMux fallback is adopted.
- **Disposition:** `Challenge` (Ref: `None`)

### B-010: Disabled TLS session tickets (no 0-RTT connection resumption)
- **Parent / Children:** `B-008` / `None`
- **Scope & Type:** `External Contract` · `Prohibition`
- **Statement:** Every TLS configuration built by `transport` sets `SessionTicketsDisabled: true`, prohibiting TLS session resumption and 0-RTT early data on reconnections.
- **Evidence:** `transport/handshake.go:67` (`newHandshaker`), `transport/doc.go:10`. (Statically Inferred)
- **Conflicts:** `C-005`
- **Assessments:**
  - Necessity: `Incidental` — Simplifies authentication state (`remoteIdentitySlot` runs on every handshake), while blocking the proactive connection warming / 0-RTT resumption planned in `specs/001`.
  - Legitimacy: `Contested` — Directly contradicts `specs/001-ethp2p.md:93,119,138,181` ("0-RTT session resumption" / "rapid session resumption") without an explicit security ADR explaining why resumption is disabled.
  - Design Pressure: `Local` — Confined to `transport/handshake.go` and `Endpoint.Start()` / `Dial()` TLS setup (though enabling 0-RTT would require carrying authenticated PeerID in session state).
  - Renegotiability: `Relaxable` — Session tickets can be re-enabled in `transport` once resumption identity caching and replay protections for `HELLO` are specified.
  - Counterfactual Dividend: `Local` — Unlocks 1-RTT savings on warm reconnects, without changing protocol framing or broadcast logic.
- **Disposition:** `Challenge` (Ref: `None`)

### B-011: Single-socket, single-QUIC-connection dual-view coexistence with `go-libp2p` (`ethp2p_0` split views)
- **Parent / Children:** `B-008` / `B-012, B-013, B-014, B-018, B-059`
- **Scope & Type:** `External Contract` · `Capability`
- **Statement:** When `Endpoint.Libp2p()` is wired alongside `Endpoint.Ethp2p()` prior to `Start()`, every QUIC connection negotiating ALPN `"ethp2p_0"` is split into two independently closable views (`*transport.Conn` and `*libp2pConn`) sharing one UDP socket and physical QUIC connection; closing one view leaves the physical QUIC connection open until both views close, whereas pure-ethp2p mode advertises only `"ethp2p_0"` and delegates `AcceptStream`/`AcceptUniStream` straight to `*quic.Conn`.
- **Evidence:** `transport/endpoint.go:113-140,208-242` (`Libp2p`, `Ethp2p`, `acceptLoop`), `transport/libp2p.go:30-407` (`dualView`, `libp2pState`, `libp2pConn`), `transport/ethp2p.go:64-80`, `transport/interop_test.go:42-87`, `transport/conn_test.go:368-406`. (Observed)
- **Conflicts:** `C-007`
- **Assessments:**
  - Necessity: `Unknown` — External Ethereum CL clients may require shared single-port dual-stack migration, or may be able to run `ethp2p` on a dedicated UDP port/separate QUIC connection (`Unobservable from Available Evidence`).
  - Legitimacy: `Assumed` — Implemented as a complex coexistence architecture in PR #25 (`4b205a4`), with `specs2/` never landed (`C-007`) and zero external client migration spec confirming same-connection sharing is mandatory.
  - Design Pressure: `Architectural` — Forces `B-012` (bidirectional stream peeking classifier), `B-013` (global reservation of protocol `19`), `B-014` (dial side-effect to `libp2pListener`), `B-018` (late uni stream drainer), `B-019` (`GOAWAY` needed because closing ethp2p view does not close the physical QUIC conn), `B-056` (strict multi-step shutdown), `B-058` (shared byte stats), and `B-059` (custom `go-libp2p` fork dependency).
  - Renegotiability: `Unknown` — If Ethereum clients can allocate a second UDP socket (or separate QUIC connections on the same UDP socket using distinct ALPNs without sharing one connection), same-connection dual-view splitting is completely `Eliminable`; if NAT/port-forwarding mandates sharing one connection, it is `Fixed`.
  - Counterfactual Dividend: `Transformative` — Eliminating same-connection dual-view sharing in `CF-001` collapses `dualView`, `drainBidi`, `classifyBi`, `Protocol 19` reservation, `libp2p` `go.mod` fork coupling, and `GOAWAY` necessity.
- **Disposition:** `Challenge` (Ref: `CF-001`)

### B-012: First-byte (`0x13`) bidirectional stream peeking classifier (`CLASSIFY_TIMEOUT = 5s`, cap 4)
- **Parent / Children:** `B-011` / `B-013`
- **Scope & Type:** `Cross-Service` · `Capability`
- **Statement:** On any dual-view connection, `dualView.drainBidi` accepts up to 4 concurrent bidirectional streams (`maxStreamsPendingClassify`), peeks byte `0` within `5s` (`defaultClassifyTimeout`) without consuming it, routes streams starting with `0x13` to `libp2pStreams` and all others to `ethp2pBidi` in classification-completion order, and resets silent (`Timeout`), EOF (`BadHeader`), or peer-reset (`Unspecified`) streams.
- **Evidence:** `transport/libp2p.go:21-28,191-261` (`maxStreamsPendingClassify`, `multistreamFirstByte`, `drainBidi`, `classifyBi`), `transport/conn_test.go:19-152` (`TestBidirectionalClassification`, `TestBidirectionalClassificationFailures`, `TestPendingClassifyBound`). (Observed)
- **Conflicts:** `C-007, C-013`
- **Assessments:**
  - Necessity: `Incidental` — Pure artifact of sharing one physical QUIC connection between two unrelated stream protocols (`B-011`); in pure-ethp2p mode this entire machinery is bypassed (`transport/conn.go:99-100`).
  - Legitimacy: `Assumed` — Relies on `0x13` distinguishing multistream-select from all ethp2p uvarint headers (`C-007`); uses fixed cap `4` and `5s` timeout without documented justification.
  - Design Pressure: `Architectural` — Forces `B-013` (banning protocol `19` globally even for pure-ethp2p nodes), introduces intermediate queues (`ethp2pBidi`, `libp2pStreams`) and goroutines per connection, reorders inbound streams relative to QUIC stream IDs, and requires `B-009`/`transport.Config` `classifyTimeout` (`C-013`).
  - Renegotiability: `Unknown` — `Eliminable` immediately if `B-011` drops same-connection sharing (`CF-001`); `Fixed` if same-connection dual-view coexistence is retained.
  - Counterfactual Dividend: `Substantial` — Solo removal is blocked by `B-011`, but removing both in `CF-001` eliminates per-connection classifier goroutines, intermediate queues, reordering, and protocol `19` reservation.
- **Disposition:** `Eliminate` (Ref: `CF-001`)

### B-013: Global reservation of protocol number `19` (`0x13`) across all ethp2p connections
- **Parent / Children:** `B-012` / `None`
- **Scope & Type:** `External Contract` · `Prohibition`
- **Statement:** Protocol number `19` (`wire.ReservedProtocol`, encoded as `0x13` matching multistream-select's length byte) is permanently forbidden in `wire.ParseHeader`/`ReadHeader` (rejected immediately on the first byte), `control.ValidateProtocols`, and `Stack.Register`, even on pure-ethp2p endpoints where libp2p coexistence is disabled.
- **Evidence:** `wire/wire.go:12-15,134-143`, `control/control.go:35-37`, `protocol.go:79-81`, `wire/wire_test.go:108-111,133-138`, `control_test.go:250`, `stack_test.go:221-224`. (Observed)
- **Conflicts:** `C-007`
- **Assessments:**
  - Necessity: `Incidental` — Needed solely to guarantee `ethp2p` stream headers never start with `0x13` under `B-012` dual-view classification.
  - Legitimacy: `Assumed` — Leak of dual-view transport internals into the global wire protocol number registry.
  - Design Pressure: `Cross-cutting` — Enforced across 3 independent layers (`wire`, `control`, `ethp2p`), leaking transport coexistence assumptions into protocol numbering (`header_test.go:174-179`).
  - Renegotiability: `Unknown` — `Eliminable` with `CF-001` (though harmless to keep if backwards wire compat matters); `Fixed` while `B-012` exists.
  - Counterfactual Dividend: `Local` — Unlocks protocol ID 19 and removes special-case guards across `wire`, `control`, and `Stack.Register` (bundled in `CF-001`).
- **Disposition:** `Eliminate` (Ref: `CF-001`)

### B-014: Outbound `ethp2p_0` dial side-effect delivery to local `libp2pListener` and legacy ALPN fallback
- **Parent / Children:** `B-011` / `None`
- **Scope & Type:** `Cross-Service` · `Capability`
- **Statement:** When `Endpoint.Libp2p()` is enabled, `Ethp2pTransport.Dial` advertises `["ethp2p_0", "libp2p"]`: if `"ethp2p_0"` is negotiated, it silently enqueues a `*libp2pConn` view onto the local `libp2pListener` accept queue alongside returning the `*transport.Conn`; if `"libp2p"` is negotiated, it enqueues the raw connection onto `libp2pListener` and returns `ErrDialLegacyPeer` (causing `Stack.Dial` to abort remaining ENR endpoints).
- **Evidence:** `transport/ethp2p.go:53-80` (`Dial`), `transport/libp2p.go:64-81` (`offer`), `stack.go:440-442`, `transport/ethp2p_test.go:10-83` (`TestEthp2pDialFallsBackToLegacyLibp2p`, `TestEthp2pDialPublishesBothViews`). (Observed)
- **Conflicts:** `C-007`
- **Assessments:**
  - Necessity: `Incidental` — Couples outbound `ethp2p` dialing to the local libp2p host accept loop so dual-view connections surface to both stacks.
  - Legitimacy: `Assumed` — Assumes a `go-libp2p` host is actively draining `libp2pListener.Accept` whenever `Endpoint.Libp2p()` is wired; otherwise 17 dials silently overflow `lib.queue` (`transport/transport_test.go:225-268`).
  - Design Pressure: `Cross-cutting` — Couples `Stack.Dial` error semantics (`ErrDialLegacyPeer` halting multi-endpoint dialing) and `libp2pListener` lifecycle to `Ethp2pTransport.Dial`.
  - Renegotiability: `Unknown` — `Eliminable` if same-connection libp2p coexistence (`B-011`) is dropped in `CF-001`.
  - Counterfactual Dividend: `Local` — Part of `CF-001` cleanup removing dual-view dial side effects and queue-overflow coupling.
- **Disposition:** `Eliminate` (Ref: `CF-001`)

### B-015: Deterministic HKDF-SHA256 QUIC stateless reset key derived from identity key
- **Parent / Children:** `B-008` / `None`
- **Scope & Type:** `Operational` · `Capability`
- **Statement:** `NewEndpoint` derives a 32-byte `quic.StatelessResetKey` deterministically from `key.Bytes()` via `HKDF-SHA256` with info string `"ethp2p stateless reset"`, enabling peers holding connections from before a node restart to receive immediate `StatelessResetError` notifications upon sending ≥43-byte packets to the restarted endpoint.
- **Evidence:** `transport/endpoint.go:84-93` (`NewEndpoint`), `transport/transport_test.go:174-250` (`TestStatelessResetAfterEndpointRestart`). (Observed)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Valuable` — Prevents half-open zombie QUIC connections from stalling until idle timeout across node restarts.
  - Legitimacy: `Justified` — Sound use of RFC 9000 stateless resets and deterministic key derivation so restarts preserve reset capability without persistent state files.
  - Design Pressure: `Local` — Isolated to 8 lines inside `transport.NewEndpoint`.
  - Renegotiability: `Relaxable` — Could use an explicit persisted/configured reset key instead of HKDF from the identity key, if rotation is desired.
  - Counterfactual Dividend: `Negligible` — Low-complexity, high-value operational hygiene.
- **Disposition:** `Preserve` (Ref: `None`)

### B-016: Closed two-profile transport configuration (`Interop` vs `Shadow`) with unexported fields
- **Parent / Children:** `B-008` / `None`
- **Scope & Type:** `Operational` · `Capability`
- **Statement:** `transport.Config` exposes no exported struct fields and provides only two preset constructors (`Interop()` with 256 uni/bidi streams, 10/15 MiB windows, 15s keepalive, PMTUD on; `Shadow()` with 16,384 streams, 365d idle timeout, PMTUD off, qlog on), while a zero-value `transport.Config{}` sets `classifyTimeout = 0`.
- **Evidence:** `transport/config.go:12-71` (`Config`, `Interop`, `Shadow`), `serve_test.go:190` (`transport.Config{}` usage), `transport/libp2p.go:249-260`. (Observed; zero-`Config` dual-view timeout hazard Statically Inferred)
- **Conflicts:** `C-013`
- **Assessments:**
  - Necessity: `Incidental` — Preset defaults help avoid bad libp2p stream limits (256/5 deadlock noted in `transport/config.go:43-47`), but unexported fields prevent operators from tuning stream limits, windows, idle timeouts, or qlog independently.
  - Legitimacy: `Contested` — `transport/config.go:18` claims zero `Config` is unusable, yet no constructor validates it and `serve_test.go:190` passes `transport.Config{}` (`C-013`).
  - Design Pressure: `Local` — Confined to `transport/config.go`, though `broadcast`'s high ephemeral stream concurrency (`B-046`) relies on `Interop()`/`Shadow()` raising `MaxIncomingUniStreams` far above libp2p's 5-stream default.
  - Renegotiability: `Substitutable` — Replace closed presets with validated explicit options/defaults (ensuring `classifyTimeout > 0` if dual-view stays).
  - Counterfactual Dividend: `Local` — Enables production tuning (e.g. disabling qlog or adjusting flow windows) and removes the `Config{}` trap.
- **Disposition:** `Substitute` (Ref: `None`)

### B-017: Single-use endpoint/libp2p listener lifecycle with 16-slot delivery queues and silent view drop on overflow
- **Parent / Children:** `B-008` / `None`
- **Scope & Type:** `Operational` · `Lifecycle`
- **Statement:** `Endpoint.Start()` requires at least one wired view and succeeds at most once (returning `ErrClosed` after `Close` and panicking if `Ethp2p()`/`Libp2p()` is newly wired post-`Start`), `Libp2pTransport.Listen()` succeeds at most once permanently, and `acceptLoop` buffers accepted connections in 16-slot per-view queues (`maxConnsPendingDelivery`), silently releasing an overflowing view (`wire.Unspecified` for ethp2p, `appFailure` for libp2p) without closing the other view.
- **Evidence:** `transport/endpoint.go:21,113-140,163-206`, `transport/libp2p.go:54-106,310`, `transport/endpoint_test.go:16-42,225-323`, `transport/transport_test.go:63-142`, `transport/libp2p_test.go:13-31`. (Observed)
- **Conflicts:** `C-007`
- **Assessments:**
  - Necessity: `Incidental` — Single-use start/listen prevents mid-flight ALPN mismatch, while the 16-slot queue protects against stalled `Accept` loops, though silently dropping `ethp2p` with `Unspecified` leaves a slow peer until `HELLO_TIMEOUT` when libp2p holds the connection (`transport/doc.go:51-53`).
  - Legitimacy: `Assumed` — Queue cap `16` and `panic` vs `error` wiring semantics are undocumented design choices (`C-007`).
  - Design Pressure: `Local` — Self-contained in `transport/endpoint.go` and `transport/libp2p.go`.
  - Renegotiability: `Relaxable` — `Ethp2p()`/`Libp2p()` could return errors instead of panicking post-`Start`, and queue sizes/overflow diagnostics could be configurable or backpressured via QUIC max-conns.
  - Counterfactual Dividend: `Local` — Improves error ergonomics and avoids silent drops under connection bursts.
- **Disposition:** `Relax` (Ref: `None`)

### B-018: Late unidirectional stream drainer after ethp2p view release on surviving dual-view connection
- **Parent / Children:** `B-011` / `None`
- **Scope & Type:** `Internal Boundary` · `Failure`
- **Statement:** When an ethp2p view is closed while the libp2p view keeps the shared QUIC connection alive (`!last`), `dualView.closeSide` spawns a background `rejectUniAfterClose` goroutine tracked in `Endpoint.wg` that accepts and `CancelRead(wire.Closing)`-cancels all subsequent inbound unidirectional streams until the physical QUIC connection terminates.
- **Evidence:** `transport/libp2p.go:169-189` (`closeSide`, `rejectUniAfterClose`), `transport/conn_test.go:278-336` (`TestClosedEthp2pViewResetsQueuedAndNewStreams`). (Observed)
- **Conflicts:** `C-007`
- **Assessments:**
  - Necessity: `Incidental` — Required only so a peer ignoring `GOAWAY` on a surviving dual-view connection cannot exhaust QUIC flow control or hang waiting on unread uni streams (`transport/libp2p.go:169-171`).
  - Legitimacy: `Justified` — Necessary defensive compensation if `B-011` keeps the physical connection open after ethp2p closes.
  - Design Pressure: `Local` — Extra per-connection goroutine and `wgMu` synchronization on `Endpoint`.
  - Renegotiability: `Unknown` — `Eliminable` immediately if `B-011` is eliminated (`CF-001`), since closing the ethp2p view closes the physical QUIC connection directly.
  - Counterfactual Dividend: `Negligible` — Minor cleanup on its own; vanishes automatically under `CF-001`.
- **Disposition:** `Eliminate` (Ref: `CF-001`)
