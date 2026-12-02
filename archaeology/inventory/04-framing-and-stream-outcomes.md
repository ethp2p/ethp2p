# Behavioral Inventory — Domain 4: Framing & Stream Outcomes (`B-029`–`B-034`)

Master index: [`02-inventory.md`](../02-inventory.md) · Coverage & conflicts: [`01-coverage.md`](../01-coverage.md)

---

### B-029: Minimal 32-bit uvarint per-stream protocol header read byte-by-byte without multistream-select
- **Parent / Children:** `None` / `B-030`
- **Scope & Type:** `External Contract` · `Capability`
- **Statement:** Every ethp2p stream begins with a minimal unsigned varint encoding a ≤32-bit protocol ID (`MaxHeaderLen = 5` bytes, rejecting overlong encodings, >32-bit values, and `19`), read strictly one byte at a time (`wire.ReadHeader`) with zero buffering past the header so the remaining stream bytes belong intact to the target protocol without any per-stream round-trip negotiation.
- **Evidence:** `wire/wire.go:17-28,117-188` (`MaxHeaderLen`, `ParseHeader`, `ReadHeader`, `WriteHeader`), `header_test.go:90-108` (`TestHeaderReadLeavesPayload`), `wire/wire_test.go:50-148` (`TestReadHeaderDoesNotReadPastHeader`). (Observed)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Essential` — Eliminating multistream-select round trips per ephemeral stream is a core latency optimization (`specs/001-ethp2p.md:122-123`) when opening thousands of chunk streams per slot.
  - Legitimacy: `Verified` — Grounded directly in `specs/001` performance rationale and zero-RTT stream multiplexing requirements.
  - Design Pressure: `Cross-cutting` — Forces every `ethp2p` stream consumer (`control`, `broadcast`, `Stack`) to write/read raw headers and preserves non-peeking, unbuffered boundary discipline across `Peer` and `frame`.
  - Renegotiability: `Fixed` — Reintroducing per-stream interactive negotiation would destroy ephemeral chunk stream latency (`B-046`).
  - Counterfactual Dividend: `Local` — Changing header width (e.g., 16-bit vs 32-bit uvarint) has minor effect while keeping non-interactive prefix framing.
- **Disposition:** `Preserve` (Ref: `None`)

### B-030: Per-direction bounded concurrent stream header classification (`maxHeaderReads = 4`, `HeaderTimeout = 5s`) with completion-order delivery
- **Parent / Children:** `B-029` / `None`
- **Scope & Type:** `Cross-Service` · `Failure`
- **Statement:** After a connection is admitted, `peerConn` pumps unidirectional and bidirectional streams independently (`uniSem` and `bidiSem`, each capped at `maxHeaderReads = 4`), reading each header within `HeaderTimeout` (`5s`) and delivering streams to `Peer.uniQ`/`bidiQ` in **header-completion order** (allowing later complete streams to overtake stalled earlier ones); bad/truncated headers cancel with `wire.BadHeader`, timeouts with `wire.Timeout`, unshared protocols with `wire.UnsupportedProtocol`, and protocol `0` with `wire.ControlViolation` connection teardown.
- **Evidence:** `conn.go:19-26,251-341` (`maxHeaderReads`, `pumpHeaders`, `handleStreamHeader`, `readHeader`), `header_test.go:110-241` (`TestHeaderErrors`, `TestLaterCompletedHeaderCanBeDeliveredFirst`, `TestHeaderDirectionsAreIndependent`). (Observed)
- **Conflicts:** `C-007`
- **Assessments:**
  - Necessity: `Valuable` — Prevents slowloris header stalls from blocking subsequent streams or exhausting per-connection goroutines while keeping uni and bidi credit independent.
  - Legitimacy: `Justified` — Well-reasoned anti-head-of-line-blocking mechanism verified by tests (`header_test.go:191-241`), though the constant `4` is undocumented (`C-007`).
  - Design Pressure: `Local` — Contained inside `conn.go`; protocols must tolerate out-of-order stream arrival relative to peer `Open*Stream` order (which `B-041` handles for chunks).
  - Renegotiability: `Relaxable` — `maxHeaderReads` and `HeaderTimeout` can be exposed as tunable config without altering protocol semantics.
  - Counterfactual Dividend: `Negligible` — Tuning the semaphore limit or removing `bidiSem` if no bidi protocols exist leaves the architecture intact.
- **Disposition:** `Preserve` (Ref: `None`)

### B-031: Bit-0 namespace-partitioned QUIC application/stream error codes (`value<<1 | namespace`)
- **Parent / Children:** `None` / `None`
- **Scope & Type:** `External Contract` · `Capability`
- **Statement:** Every QUIC application close code and stream reset code transmitted by `ethp2p` encodes a 64-bit integer with bit `0 == 0` for stack codes (`Unspecified=0`, `Refused=1`, `Timeout=2`, `BadHeader=8`, `UnsupportedProtocol=9`, `Closing=10`, `ControlViolation=11`, `NoSharedProtocols=12`, `Duplicate=13`) and bit `0 == 1` for 16-bit protocol-defined codes (`ProtocolCode(v) -> v<<1 | 1`); `ParseCode` maps unknown even values to `Unspecified`, and `ethp2pError` treats only recognized remote even codes as `*ConnClosedError` while keeping odd/unknown/transport/idle/stateless-reset QUIC errors untouched.
- **Evidence:** `wire/wire.go:30-115` (`Code`, `ProtocolCode`, `Wire`, `ParseCode`), `transport/errors.go:55-73` (`ethp2pError`), `wire/wire_test.go:11-48` (`TestCodeWireMapping`), `transport/transport_test.go:19-49,144-172` (`TestCloseCodeFromConnectionClose`, `TestRawConnectionClosureKeepsQuicCause`). (Observed)
- **Conflicts:** `C-007`
- **Assessments:**
  - Necessity: `Valuable` — Prevents protocol-level stream cancellation codes (such as `Reconstructed = 0x03`, `Redundant = 0x05`) from colliding with stack/transport errors or being misclassified as `ConnClosedError`.
  - Legitimacy: `Assumed` — Clean wire partitioning, though `specs2/` documenting the code table is missing (`C-007`), and `specs/002` §5.3 conflicts on `Reconstructed` (`C-001`).
  - Design Pressure: `Cross-cutting` — Shared across `wire`, `transport`, `control`, `ethp2p`, and `broadcast` (`Reconstructed`/`Redundant`).
  - Renegotiability: `Substitutable` — Any unambiguous partition (e.g. MSB range split instead of LSB parity bit) provides equivalent separation, though bit-0 parity is already compact.
  - Counterfactual Dividend: `Local` — Changing the encoding format saves nothing architectural, and preserving clean stack-vs-protocol separation avoids subtle error-mapping bugs.
- **Disposition:** `Preserve` (Ref: `None`)

### B-032: Minimal-uvarint Type-Length-Payload (`frame`) framing with pre-allocation per-type bounds
- **Parent / Children:** `None` / `None`
- **Scope & Type:** `External Contract` · `Capability`
- **Statement:** Control (`Protocol = 0`) and broadcast (`Protocol = 1`) streams exchange frames formatted as `minimal_uvarint(type) || minimal_uvarint(length) || raw_bytes`; `frame.ReadLimit` reads `type` and `length` byte-by-byte without over-reading, evaluates `maxLen(type)` **before** allocating the payload buffer (returning `ErrTooLarge`), and rejects non-minimal or >64-bit uvarints with `ErrEncoding` and mid-frame EOFs with `io.ErrUnexpectedEOF`.
- **Evidence:** `frame/frame.go:1-108` (`Append`, `AppendHead`, `Read`, `ReadLimit`, `readMinimalUvarint`), `frame/frame_test.go:11-114` (`TestReadRejectsOversizeBeforeAllocation`, `TestReadRejectsTruncatedAndInvalidFrames`). (Observed)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Essential` — Unbuffered, length-bounded framing prevents OOM amplification from malicious length prefixes and allows zero-copy payload writes (`AppendHead` in `broadcast/peer_out.go:278`).
  - Legitimacy: `Verified` — Directly aligned with `specs/002-ec-broadcast.md:160-163` and verified against pre-allocation tests (`frame/frame_test.go:62-84`).
  - Design Pressure: `Local` — Shared self-contained framing primitive used by `control` and `broadcast`.
  - Renegotiability: `Substitutable` — Another binary framing codec (e.g. fixed header or SSZ length prefix) could substitute with equivalent zero-allocation properties.
  - Counterfactual Dividend: `Negligible` — Simple, allocation-safe, shared across only two protocols.
- **Disposition:** `Preserve` (Ref: `None`)

### B-033: Explicit non-auto-cancelling raw stream lifecycle discipline (`streamio.Do`)
- **Parent / Children:** `B-009` / `None`
- **Scope & Type:** `Internal Boundary` · `Failure`
- **Statement:** Because `Read`/`Write`/`Close` on raw `*quic.Stream` handles never automatically cancel the stream on error or context cancellation, every caller performing bounded stream I/O must explicitly invoke `CancelRead`/`CancelWrite` (or wrap I/O with `streamio.Do`), which enforces pre-cancelled short-circuiting, optional non-zero `Set*Deadline` management, deterministic synchronous joining of `AfterFunc` cancellation callbacks before clearing deadlines, and error joining on mid-call cancellation.
- **Evidence:** `doc.go:100-103`, `internal/streamio/streamio.go:1-71` (`Do`), `internal/streamio/streamio_test.go:54-143`, commit `27f9270` (`fix(transport,streamio): prevent AfterFunc leak and duplicate cancel`), commit `460b7c6`. (Observed)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Valuable` — Prevents leaked `AfterFunc` goroutines, dangling stream credit, and stale read/write deadlines when contexts cancel mid-I/O on raw `quic-go` streams.
  - Legitimacy: `Justified` — Directly born out of fixing real `AfterFunc` and duplicate-cancel bugs in `27f9270` and `460b7c6`.
  - Design Pressure: `Cross-cutting` — Every raw-stream I/O site in `ethp2p` (`protocol.go`, `conn.go`) and `broadcast` (`peer.go`, `peer_out.go`, `session.go`) must manually follow `streamio.Do` and cancellation discipline (`B-009`).
  - Renegotiability: `Substitutable` — Wrapping streams at the `Peer` boundary with context-aware adapters could internalize this discipline, at the cost of breaking raw `*quic.*Stream` exposure (`B-009`).
  - Counterfactual Dividend: `Local` — While raw `*quic.*Stream` exposure stays (`B-009`), `streamio.Do` is a clean shared helper eliminating duplicated deadline/AfterFunc bugs.
- **Disposition:** `Preserve` (Ref: `None`)

### B-034: Single-protocol (`Protocol = 1`) unidirectional broadcast multiplexing via opening frame type (`HANDSHAKE` ≤1 MiB, `OPEN`/`HEADER` ≤16 KiB, 5s timeout)
- **Parent / Children:** `None` / `B-035, B-038, B-046`
- **Scope & Type:** `External Contract` · `Capability`
- **Statement:** All broadcast traffic shares one ethp2p protocol number (`Protocol = 1`) over unidirectional QUIC streams (`Bidi` streams are not accepted by `broadcast`); each stream's first frame within `openingTimeout` (`5s`) dispatches its role (`0: HANDSHAKE` ≤1 MiB control stream, `3: OPEN` ≤16 KiB session stream, `6: HEADER` ≤16 KiB chunk stream), and any malformed/non-opening/oversized opening frame or duplicate `HANDSHAKE` resets the stream with `wire.Refused` and tears down the peer's broadcast binding (`ErrPeerViolation`).
- **Evidence:** `broadcast/protocol.go:11-43`, `broadcast/wire.go:12-35`, `broadcast/peer.go:22-398` (`openWithRelease`, `dispatchOpening`, `violate`), `broadcast/peer_in_test.go:20-125` (`TestOpeningViolationsEndBinding`, `TestHandshakeOver16KiBIsAccepted`), `broadcast/protocol_test.go:13-52`. (Observed)
- **Conflicts:** `C-009, C-017`
- **Assessments:**
  - Necessity: `Essential` — Consolidates all broadcast channels, session gossip, and chunk delivery onto one protocol registration so `Stack` registration does not freeze per-channel (`B-021`, commit `8968ddb`).
  - Legitimacy: `Verified` — Matches `specs/002-ec-broadcast.md` §3.1 (except `B-035` parking cap `C-008` and `B-038` preamble check `C-017`).
  - Design Pressure: `Cross-cutting` — Couples channel strings, session control, and chunk traffic into one `PeerConn` lifecycle; requires an extra frame-type dispatch read on every ephemeral chunk stream (`B-046`) and exposes one shared `ErrPeerViolation` fate across all channels.
  - Renegotiability: `Substitutable` — Splitting chunk traffic vs control, using separate ethp2p protocols per object class, or moving chunks to datagrams/pooled streams (`CF-002`) are viable alternatives.
  - Counterfactual Dividend: `Substantial` — Bundled with `B-046`/`B-047` in `CF-002`, replacing per-chunk unidirectional stream opening with pooled streams or datagrams transforms per-chunk framing overhead and stream-credit pressure.
- **Disposition:** `Challenge` (Ref: `CF-002`)
