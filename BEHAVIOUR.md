# ethp2p Behaviour

This document distills **everything the system currently does**, grouped by functional area and
stripped of implementation mechanics (no Go types, goroutines, locks, or package structure).

It is meant to serve three purposes during heavy refactoring:

1. **Snapshot & contract** — a complete inventory of observable behaviours so nothing is dropped by
   accident.
2. **Trade-off ledger** — every behaviour has a stable ID (`§1.1`, `§6.4`, …) so it can be kept,
   relaxed, or replaced deliberately.
3. **Pruning lens** — [§9 Design Pressure & Pruning Candidates](#9-design-pressure--pruning-candidates)
   highlights behaviours that look off, speculative, or disproportionately expensive, and the
   degrees of freedom unlocked by changing or removing them.

> **Relationship to `specs/`:** [`specs/`](specs/) capture long-term vision and exploratory coding
> schemes, not the ground-truth contract. Unimplemented roadmap layers (discovery/peering, 0-RTT,
> congestion control selection, multipath, TCP/QMux fallback, ECH, privacy/mixnets, slot-phase
> traffic shaping, latency tiers, rateless codes, attestation batching, datagram protocols) are
> intentionally omitted here.

---

## 1. Identity & Node Records

### 1.1 Cryptographic Node Identity
- **Key algorithm:** Nodes use secp256k1 keys exclusively.
- **Canonical key strictness:**
  - Secret keys must be 32-byte non-zero scalars strictly below the curve order (out-of-range
    inputs are rejected, never reduced modulo the order).
  - Public keys have one canonical encoding: 33-byte compressed SEC1, wrapped in the libp2p
    protobuf `PublicKey` envelope (`type = 2`). Other key types and uncompressed keys are rejected.
- **Peer ID:** Derived deterministically as the binary inline identity-multihash of the marshalled
  public key (`0x00 || uvarint(len) || protoPubKey`), wire-compatible with libp2p peer IDs.
- **Two non-interchangeable signature schemes** on the same identity key:
  - *Message signing (for TLS handshake binding):* SHA-256 of message, DER-encoded ECDSA.
  - *Hash signing (for ENR v4):* caller-computed 32-byte hash, 64-byte `r || s` compact signature
    with **low-S strictly enforced** (high-S signatures are rejected so every hash has a unique
    valid signature).

### 1.2 Ethereum Node Records (ENR v4)
- **Format & verification:** Wire-compatible with EIP-778 ENR v4 (`id = "v4"`, `secp256k1`,
  Keccak-256 over the RLP list `[seq, k1, v1, ...]`, 64-byte low-S signature).
- **Hard parsing limits:**
  - Maximum record size of `300` bytes enforced before RLP parsing.
  - Strictly canonical RLP (minimal length prefixes, no leading zeros in integers, no trailing
    bytes) with strictly ascending unique byte-string keys.
- **Authenticity & immutability:** Every decoded or signed record is signature-verified and
  immutable; no unverified or mutable record state exists. Re-encoding returns the exact original
  bytes so unknown application entries survive intact without breaking the signature.
- **Extensible typed entries:** Applications can define custom entry keys; built-in endpoint entries
  validate semantics in both directions:
  - `ip` (4-byte IPv4; accepts and unmaps IPv4-mapped IPv6) and `ip6` (16-byte IPv6; rejects
    IPv4-mapped IPv6) both reject invalid, unspecified, and multicast addresses.
  - `quic` and `quic6` reject port `0`.
- **Endpoint extraction:** Yields reachable QUIC `(addr, port)` pairs ordered **IPv4 before IPv6**,
  silently skipping any family whose address or port is missing or invalid.

---

## 2. Wire Addressing, Framing & Error Codes

### 2.1 Stream Protocol Header
- Every ethp2p stream begins with a single minimal unsigned varint protocol number (`uint32`,
  1–5 bytes).
- Reading a header never consumes bytes past it. Non-minimal varints and values exceeding 32 bits
  are rejected.
- **Protocol `19` (`0x13`) is permanently reserved and rejected on its first byte** so no ethp2p
  stream can start with `0x13`, which begins every libp2p multistream-select header
  (`0x13 "/multistream/1.0.0\n"`).
- Clean EOF before byte 0 is distinguished from mid-header truncation.

### 2.2 Type-Length-Payload Framing
- Control and broadcast protocols share a uniform frame format:
  `uvarint(type) || uvarint(length) || payload[length]`.
- Both `type` and `length` must be minimal uvarints (≤ 64 bits).
- Readers never consume past a frame, check `length` against a per-type limit **before allocating**,
  and distinguish clean EOF before byte 0 from mid-frame truncation.

### 2.3 Error / Outcome Code Namespace
- QUIC's 62-bit application/stream error codes are partitioned by their least significant bit:
  - **Even codes (`value << 1`) — stack namespace:**
    - `0` (`0x00`): `Unspecified` (generic / ordinary cancellation; also fallback for unknown even
      codes)
    - `1` (`0x02`): `Refused` (receiver will not process stream)
    - `2` (`0x04`): `Timeout` (deadline expired)
    - `8` (`0x10`): `BadHeader` (malformed stream header)
    - `9` (`0x12`): `UnsupportedProtocol` (protocol not shared or no longer served)
    - `10` (`0x14`): `Closing` (connection or endpoint shutting down)
    - `11` (`0x16`): `ControlViolation` (control protocol violated)
    - `12` (`0x18`): `NoSharedProtocols` (no shared protocol on connection, or none remaining)
    - `13` (`0x1a`): `Duplicate` (another connection to the same peer kept)
  - **Odd codes (`value << 1 | 1`) — protocol namespace:** 16-bit protocol-specific codes preserved
    verbatim (scoped to the protocol of the stream carrying them).
- Any timeout error (deadline exceeded, QUIC stream/idle timeout) classifies as `Timeout`.

---

## 3. Transport, Authentication & libp2p Coexistence

### 3.1 Endpoint Operating Modes & QUIC Parameters
- **Socket ownership:** The transport runs over a caller-provided UDP socket and never closes it.
- **Two operating modes** (fixed before listening starts; listening starts once and cannot restart
  after shutdown):
  - *Pure ethp2p:* Advertises ALPN `ethp2p_0` only; no bidirectional stream peeking or dual-view
    machinery.
  - *Dual-protocol coexistence with libp2p:* Advertises ALPNs `[ethp2p_0, libp2p]` (preferring
    `ethp2p_0`) and exposes a libp2p-compatible transport/listener interface over the same socket,
    including non-QUIC UDP packet passthrough (reading non-QUIC packets and writing raw packets on
    the shared socket).
- **QUIC invariants:**
  - Pinned to QUIC v1 (required for libp2p interop).
  - Deterministic stateless reset key derived from the node's identity private key via HKDF-SHA256
    so restarts can cleanly reset orphaned peer state.
  - Datagrams and stream-reset partial delivery enabled at the QUIC layer (datagrams not yet exposed
    to protocols).
- **Deployment profiles:**
  - *Interop:* Symmetric `256` bidirectional and `256` unidirectional incoming streams (deliberately
    higher than stock libp2p's `256 / 5` which starves concurrent broadcasts), `10 MiB` stream /
    `15 MiB` connection receive windows, `15 s` keepalive.
  - *Simulation (Shadow):* `16384 / 16384` stream limits, 365-day idle timeout, path MTU discovery
    disabled, qlog tracing enabled.

### 3.2 Mutual TLS 1.3 Identity Authentication
- Every connection uses mutual TLS 1.3 with session tickets disabled and a single self-signed
  ephemeral P-256 certificate (100-year validity).
- The certificate carries the libp2p identity extension (`OID 1.3.6.1.4.1.53594.1.1`) binding the
  long-lived secp256k1 identity key to the ephemeral certificate public key via
  `Sign("libp2p-tls-handshake:" || PKIX(certPubKey))`.
- Both sides authenticate the peer's secp256k1 identity during TLS verification (rejecting chain
  length ≠ 1, missing extension, non-secp256k1 keys, invalid signature).
- Outbound ethp2p dials optionally pin an expected remote peer ID and abort during TLS verification
  on mismatch.

### 3.3 ALPN Negotiation & Legacy Peer Fallback
- **Negotiated `ethp2p_0`:**
  - In pure-ethp2p mode: yields an ethp2p connection only.
  - In coexistence mode (for **both** inbound accepts and outbound ethp2p dials): splits the single
    physical QUIC connection into **two independent views** — one for ethp2p and one offered to the
    libp2p listener (reporting negotiated ALPN `"libp2p"` to libp2p).
- **Negotiated `libp2p` (legacy peer):**
  - Inbound: delivered only to libp2p (rejected if coexistence is disabled).
  - Outbound from ethp2p: handed to the libp2p listener (if coexistence is enabled) and fails the
    ethp2p dial with a dedicated "legacy peer" error so the caller does not retry other addresses.
- **Outbound from libp2p:** Opens a libp2p-only QUIC connection using libp2p's TLS config and the
  endpoint's QUIC policy.
- **Bounded pending-acceptance queues:** Each side (ethp2p and libp2p) buffers up to `16` accepted
  views. A full queue drops only that side's view without blocking the other side or stalling new
  connections.

### 3.4 Stream Routing & Backpressure
- Transport never consumes ethp2p stream headers.
- **Unidirectional streams:** Always belong to ethp2p and are delivered in QUIC stream-ID order
  (guaranteeing the peer's first unidirectional stream is its control stream).
- **Bidirectional streams (coexistence mode only):**
  - The first byte is peeked (left unread) within `5 s` (`CLASSIFY_TIMEOUT`), with up to `4`
    streams classified concurrently per connection (excess streams wait in QUIC's accept queue).
  - First byte `0x13` → routed to libp2p; any other byte → routed to ethp2p (delivered in
    classification completion order).
  - Failed peeks reset the stream: `Timeout` on deadline, `BadHeader` on EOF/error, or write-side
    reset `Unspecified` if the peer reset first.
- **Credit backpressure:** Unaccepted streams remain open and hold QUIC stream credit rather than
  buffering unboundedly in memory.

### 3.5 Independent View Lifecycles & Shutdown
- In coexistence mode, ethp2p and libp2p close their views of a shared connection independently:
  - Closing one view cancels its pending/future accepts and opens, resets streams still queued for
    that view with `Closing`, and leaves already-accepted streams and the other view operational.
  - If ethp2p closes while libp2p keeps the physical connection alive, subsequent incoming
    unidirectional streams are continuously drained and cancelled with `Closing` so the remote peer
    does not stall on flow control.
  - The underlying physical QUIC connection closes only when **both** views have been released
    (immediately in pure-ethp2p mode), sending `CONNECTION_CLOSE` with the last view's error code
    **before** resetting queued streams so resets cannot grant new stream credit.
- Closing the libp2p listener (single-use) detaches libp2p and releases its queued views without
  stopping ethp2p. Closing the libp2p transport handle itself is a no-op; the application owns
  endpoint shutdown.
- **Closure error reporting:** A remote `CONNECTION_CLOSE` carrying a recognized even stack code is
  surfaced as a structured stack-close error; odd/unknown codes, transport errors, stateless resets,
  and idle timeouts remain raw QUIC errors, distinguishable from stream-level errors.
- **Strict shutdown sequence:** Cancel application loops → close stack → close protocol engines and
  libp2p host/listener → close endpoint (waits for in-flight dials and classifiers) → close UDP
  socket.

---

## 4. Connection Control Protocol

### 4.1 Control Stream & Wire Rules
- Protocol `0` is the built-in control protocol (never announced in `HELLO` and never registerable).
- It must be each side's **first unidirectional stream** on a connection, opened and written before
  any other ethp2p stream.
- Maximum control frame payload is `16 KiB`. **Unknown protobuf fields are rejected.**
- Frame sequence:
  1. Stream header `0`, followed by `HELLO` (type `0`):
     - `protocols`: strictly ascending list of at most `1024` protocol numbers, excluding `0` and
       `19`.
     - `record`: optional raw EIP-778 ENR bytes.
  2. Zero or one `GOAWAY` (type `1`): a stack-namespace outcome code value.

### 4.2 Handshake Behaviour
- Opening the local control stream + writing `HELLO`, and accepting the peer's first uni stream +
  reading its `HELLO`, share a single `HELLO_TIMEOUT` (default `5 s`).
- If writing the local `HELLO` fails, the connection is closed **without** sending `GOAWAY`
  (`Closing` on caller cancel, `Timeout` on deadline, `Unspecified` otherwise).
- If receiving the peer's `HELLO` times out, has a non-`0` protocol header, is malformed/oversized,
  has unknown protobuf fields, has invalid/unsorted/forbidden protocols, or begins with another
  frame type, the connection closes with `ControlViolation` (sending `GOAWAY` unless the peer
  already ended the stream).
- Incoming bidirectional streams arriving before `HELLO` completes wait in QUIC/transport until
  admission.

### 4.3 In-Band `GOAWAY` & Teardown
- After `HELLO`, `GOAWAY` is the only valid frame on the control stream.
- Receiving `GOAWAY(code)` tears down the local ethp2p connection view with `code` (without echoing
  `GOAWAY`).
- Clean FIN after `HELLO` tears down with `Unspecified` (no `GOAWAY`).
- Peer resetting the control stream with an even stack code tears down with that code (no `GOAWAY`);
  resetting with an odd protocol code or sending any malformed/unexpected frame tears down with
  `ControlViolation` and sends `GOAWAY`.
- Local teardown is idempotent: optionally writes `GOAWAY(code)` + FIN bounded by `GOAWAY_TIMEOUT`
  (`1 s`), cancels reading the peer's control stream when locally initiated (`ControlViolation` for
  violations, `Closing` otherwise), and releases the transport view with `code`.

---

## 5. Connection Admission, Peer Lifecycle & Protocol Multiplexing

### 5.1 Static Registration & Local ENR Advertisement
- Protocols are registered before the stack starts; registration freezes permanently on start
  (rejecting `0`, `19`, duplicates, and > `1024` protocols).
- Local ENR advertised in `HELLO`: uses an explicitly supplied ENR if provided (must match local
  identity), or auto-signs a `seq = 1` ENR from the local private key and listening address (if the
  bound IP is wildcard or multicast, advertises only the QUIC port entry).

### 5.2 Validation, Admission & Dialing
- **Common validation pipeline** (both inbound and outbound):
  1. QUIC/TLS authentication.
  2. Control `HELLO` exchange within `HELLO_TIMEOUT`.
  3. Optional ENR check: if present in `HELLO`, must decode as valid ENR whose derived peer ID
     matches the TLS-authenticated peer ID (else reject with `GOAWAY(ControlViolation)`).
  4. Protocol intersection: must share at least one protocol besides `0` (else reject with
     `GOAWAY(NoSharedProtocols)`).
  5. Stack must still be open (else `GOAWAY(Closing)`).
- **Two inbound admission modes:**
  - *Concurrent serving:* Accepts connections and runs handshakes concurrently so one slow peer
    never stalls others; invokes an optional synchronous admission callback after validation where
    returning any non-`Unspecified` code rejects the connection with `GOAWAY(code)` without
    disturbing any existing connection to that peer.
  - *Blocking passive accept:* Returns an undecided pending-connection handle exposing peer ID,
    ENR, and shared protocols for explicit admit/reject later. Handshakes run sequentially inside
    this loop (up to `HELLO_TIMEOUT` per stalled peer). Undecided handles are tracked and aborted
    with `GOAWAY(Closing)` on shutdown.
- **Explicit outbound dialing:**
  - Rejects nil record, self-dial, or record with no QUIC endpoints.
  - If the peer already has an admitted connection, updates its stored ENR (if newer `Seq`) and
    succeeds immediately without dialing.
  - Otherwise dials the record's QUIC endpoints in order (IPv4 then IPv6), pinning the target peer
    ID. Stops immediately on legacy-peer fallback, caller cancel, or stack close.
  - Performs **no** hidden dial coalescing and **no** autonomous reconnect/retry loops.
  - Succeeds whenever the peer ends up with an active connection, including when a simultaneous
    inbound connection won the duplicate tie-breaker.

### 5.3 Single-Connection-Per-Peer & Replacement Ordering
- At most one admitted connection exists per peer ID at any time:
  - **Opposite directions** (simultaneous dial and accept): keep the connection **dialed by the
    lexicographically smaller peer ID**; reject the loser with `GOAWAY(Duplicate)` while merging
    the highest-`Seq` ENR onto the survivor.
  - **Same direction** (reconnect / peer restart): the new connection replaces the old one, which is
    closed with `GOAWAY(Duplicate)`.
- **Strict replacement ordering:** On replacement, all per-protocol peer handles for the old
  connection have their lifetimes ended and queued streams reset strictly **before** the new
  connection's peer handles are made available to protocol consumers.
- Protocol consumers automatically skip peer handles whose connections already closed before being
  accepted.
- Each admitted peer retains the **highest-`Seq` ENR** seen across previous connections, dial
  targets, and `HELLO` messages.

### 5.4 Protocol Stream Routing & Per-Protocol Handles
- Every shared protocol on an admitted connection receives an independent peer handle exposing raw
  unidirectional and bidirectional QUIC streams.
- **Outbound streams:** Opening a stream waits for QUIC stream credit (bounded by caller and handle
  lifetimes), writes the protocol header, and hands the raw stream to the caller; any failure or
  concurrent handle close cancels the stream before returning.
- **Inbound stream demuxing:** Unidirectional and bidirectional streams are header-read concurrently
  and independently (up to `4` concurrent header reads per direction per connection, each bounded by
  a `5 s` header read timeout):
  - Header read failure: `Timeout` on deadline, `BadHeader` on malformed/EOF, or write-side reset
    `Unspecified` on remote bidi reset.
  - Protocol `0` on any post-`HELLO` stream: cancels stream and tears down the entire connection
    with `GOAWAY(ControlViolation)`.
  - Unshared or locally closed protocol: cancels stream with `UnsupportedProtocol` (or `Closing` if
    connection closing).
  - Valid shared protocol: delivers the stream (positioned immediately after the header) to that
    protocol's peer handle, in header-completion order (not necessarily QUIC stream-ID order).
- **Per-protocol closure:** A protocol may stop serving a peer independently: its queued streams are
  reset with `UnsupportedProtocol`, its handle ends, and other shared protocols continue using the
  connection. When the **last** active protocol closes its handle, the connection itself is torn
  down with `GOAWAY(NoSharedProtocols)`. Already-accepted streams stay owned by their consumer.

### 5.5 Disconnect, Shutdown & Traffic Accounting
- **Disconnect:** Closes any admitted connection for a peer ID with `GOAWAY(Closing)` and waits for
  release; no-op for unknown or undecided pending peers; does not ban reconnection.
- **Stack shutdown:** Idempotent; aborts undecided pending connections, closes all admitted
  connections with `GOAWAY(Closing)`, terminates protocol peer queues, and waits for cleanup; never
  closes the underlying transport.
- **Stats:** Reports active connections ordered by monotonic local connection ID plus cumulative
  QUIC bytes sent and received across active and closed connections (on shared connections, totals
  include libp2p traffic).

---

## 6. Broadcast Protocol & Channel Membership

### 6.1 Wire Protocol (Protocol `1`)
- Uses unidirectional QUIC streams exclusively under ethp2p protocol `1`, carrying framed protobuf
  messages (`1 MiB` general frame and chunk-data cap; `16 KiB` opening-message cap for `OPEN` and
  `HEADER`, `1 MiB` for `HANDSHAKE`).
- **Protocol error codes:**
  - `Reconstructed` (protocol value `1`, wire `0x03`): sender has enough chunks for this session;
    remote should stop sending chunks for it.
  - `Redundant` (protocol value `2`, wire `0x05`): receiver does not need this chunk.
- **Three stream kinds** (determined by the stream's first frame):
  1. *Control stream* (1 per direction, connection-lived): `HANDSHAKE (0)` → zero or more
     `SUBSCRIBE (1)` / `UNSUBSCRIBE (2)`.
  2. *Session stream* (1 per `(session, direction)`): `OPEN (3)` (`channel`, `object_id`, optional
     `initial_update`) → `PREAMBLE (4)` → zero or more `UPDATE (5)`. Reset with `Reconstructed`
     stops inbound chunks while keeping the session open for serving; clean FIN ends participation
     in that session.
  3. *Chunk stream* (ephemeral, 1 per chunk): `HEADER (6)` (`channel`, `object_id`, `chunk_id`,
     `data_length`) → exactly one `DATA (7)` frame of `data_length` raw bytes → FIN.

### 6.2 Wire Fault & Violation Policy
- Opening-frame reads and the `PREAMBLE` frame following `OPEN` are each bounded by `5 s`; expiry
  cancels only that stream with `Timeout` (not a peer violation).
- **Binding-ending peer violations** (cancel offending stream with `Refused` and terminate only this
  peer's broadcast binding, leaving other ethp2p protocols on the connection alive):
  - Malformed, oversized, non-minimal, or truncated opening frame, or FIN before opening frame.
  - First frame other than `HANDSHAKE`, `OPEN`, or `HEADER`.
  - Second `HANDSHAKE` on the same peer binding.
  - Malformed, oversized, or non-`SUBSCRIBE`/`UNSUBSCRIBE` frame on the control stream after
    `HANDSHAKE`.
- Clean FIN between frames on the control stream ends the broadcast binding cleanly without fault.
- **Stream-scoped rejections** (cancel stream, keep broadcast binding alive):
  - Missing or malformed `PREAMBLE` after `OPEN` (`Refused` / `Timeout`).
  - `OPEN` or `HEADER` for a channel that is not **mutually subscribed** (both locally attached and
    advertised by the remote peer) → `Refused` (no retry).
  - Chunk `DATA` wrong frame type, length mismatch with `HEADER.data_length`, trailing bytes after
    `DATA`, or FIN before `DATA` → `Refused`; chunk read timeout (`5 s`) → `Timeout`.

### 6.3 Symmetric Handshake & Dynamic Subscriptions
- **Concurrent symmetric handshake (`10 s` timeout):** Each side opens its outbound control stream
  and writes `HANDSHAKE(local channels)` concurrently with accepting inbound streams and reading the
  remote `HANDSHAKE` (essential so large channel lists exceeding QUIC's initial stream window never
  deadlock).
- **Bounded per-peer inbound stream budgets:**
  - Up to `8` opening-frame reads run concurrently per peer (excess streams wait unread, holding
    QUIC stream credit rather than imposing a count cap on unread streams).
  - Up to `64` early streams (`OPEN` / `HEADER`) may wait for handshake completion per peer
    (overflow cancelled with `Unspecified`).
  - Up to `64` concurrent inbound session streams may run per peer (overflow cancelled with
    `Unspecified`).
- **Mid-handshake delta sync:** Local channels attached or dropped while a peer's handshake was in
  flight are reconciled via `SUBSCRIBE` / `UNSUBSCRIBE` immediately after handshake completion.
- **Dynamic channel lifecycle:**
  - Channels are uniquely named per engine; duplicate attach or attach after engine close fails.
  - Attaching a channel sends `SUBSCRIBE` to all handshook peers and binds any peer already
    interested in that channel.
  - Dropping/stopping a channel sends `UNSUBSCRIBE` to all handshook peers, unbinds peers, cancels
    buffered/parked chunks, and closes the local message delivery channel.
  - Remote `SUBSCRIBE` binds the peer to the local channel (if attached) and **retroactively
    enrolls** it in every active session on that channel (opening outbound session streams with
    preamble and initial routing).
  - Remote `UNSUBSCRIBE` detaches the peer from the channel and all its active sessions, cancelling
    its parked/queued chunks.
- **Strict replacement ordering:** Reconnecting peers must be unbound from all channels on the old
  connection strictly before being bound on the new connection; stale session-end notifications from
  a replaced connection are ignored.

### 6.4 Outbound Control & Chunk Scheduling (Current Behaviour)
- **Channel transition coalescing & retirement:** Rapid local attach/drop toggles coalesce; dropping
  and re-attaching an already-announced channel forces an explicit `UNSUBSCRIBE` followed by a fresh
  `SUBSCRIBE` ("retire").
- **6-phase outbound control priority per peer:**
  1. Session closes (elided entirely if `OPEN` was never written)
  2. Channel `UNSUBSCRIBE`s
  3. Channel `SUBSCRIBE`s
  4. Session `OPEN + PREAMBLE` (written together in one write; replaces any prior stream for the
     same key)
  5. Session stream `Reconstructed` resets (retaining session state to keep serving chunks)
  6. Coalesced routing `UPDATE`s (superseded updates overwritten by latest)
- **Chunk gating & fairness:**
  - Chunks for a session are never sent to a peer until that session's `OPEN + PREAMBLE` has been
    written.
  - Ready sessions share outbound chunk writes in fair round-robin order per peer, capped at `16`
    in-flight chunks per `(session, peer)`, with a `5 s` write timeout per chunk.
  - Routing updates are always scheduled before newly dispatched chunks.
- **Bounded state under churn:** Closed sessions and unsubscribed channels are evicted from per-peer
  outbound tracking so continuous channel and session churn does not accumulate unbounded state.
- **Current stall behaviour:** Outbound session opens and routing updates share one sequential
  control writer with `SUBSCRIBE`/`UNSUBSCRIBE` and have no per-write timeout, so a stalled session
  stream blocks channel announcements for that peer.

---

## 7. Broadcast Sessions, Delivery & Strategy Boundary

### 7.1 Session Stages & Creation
- **Monotonic lifecycle:**
  - *Origin session:* Starts and stays in `Origin`; never consumes inbound chunks (cancels them
    immediately with `Redundant`).
  - *Relay session:* Moves strictly forward through `Consuming → Decoding → Reconstructed`.
- **Publishing (origin):**
  - Encodes the message on the caller's execution path before registering the session.
  - Disposes and replaces any existing session for the same message ID.
  - Attaches all current channel members (sending `OPEN` with forced initial routing + `PREAMBLE`)
    and immediately dispatches chunks.
- **Relay creation & duplicate `OPEN`:**
  - First `OPEN + PREAMBLE` for an unknown `(channel, message_id)` initializes a relay session,
    attaches all current channel members, applies the opener's `initial_update` **before** draining
    parked chunks, and then processes parked chunks.
  - A subsequent `OPEN` for an already-existing session does not recreate it and does **not**
    re-attach a peer that previously left the session, but still applies `initial_update` if present.
- **Early chunk parking:** Chunks arriving before `OPEN` are parked unread (applying QUIC
  backpressure) up to `32` streams per message shared across all peers (overflow cancelled with
  `Unspecified`). Parked groups expire after `5 min` (`Refused`) and are pruned when their sending
  peer unbinds (`Unspecified`).

### 7.2 Chunk Intake, Verification, Deduplication & Reconstruction
- Chunk identifiers are decoded once; announced `data_length > 1 MiB` is rejected before reading.
- **Fast-path rejection:** If the session is `>= Decoding` or the strategy already holds the chunk,
  the stream is immediately cancelled with `Redundant` without reading the payload (reporting
  `Surplus`, `Decoding`, or `Redundant` verdict).
- **Bounded concurrent reads:** Up to `64` concurrent inbound payload reads per session; excess
  streams queue unread.
- **Concurrent duplicate suppression:** In-flight reads belonging to the same strategy-defined dedup
  group share a cancellation context; when one chunk is accepted and satisfies the group, remaining
  in-flight reads in that group are cancelled with `Redundant`.
- **Two-phase verification:** Chunks pass through synchronous verification before acceptance; the
  framework also supports a `Pending` verdict whose result arrives asynchronously on a separate
  verification stream *(currently unused by any in-tree or spec'd strategy)*. Invalid chunks never
  enter strategy state.
- **Completeness, decode & delivery:**
  - As soon as the strategy reports completeness, the session transitions to `Decoding` and resets
    every attached peer's outbound session stream with `Reconstructed` **before** decoding finishes
    (decode failure is non-recoverable).
  - Decoding runs off the session's hot loop.
  - On decode success, the decoded message is delivered non-blockingly to at most one caller-supplied
    buffered delivery channel (unbuffered channels and duplicate subscriptions are rejected; a full
    channel drops the message with a warning). The session transitions to `Reconstructed` and
    continues serving chunks to peers that have not yet reconstructed.

### 7.3 Peer Session Exit & Automatic Disposal
- **Peer reconstructed (`Reconstructed` reset):** Marks the peer completed, cancels queued outbound
  chunks to it (reporting cancellation outcomes **before** detaching), and notifies the strategy so
  it stops dispatching to that peer.
- **Peer session stream ended (FIN or non-`Reconstructed` error while connection lives):** Drops the
  peer from *that session only*, cancelling its queued inbound reads and pending outbound chunks
  (reporting cancellation outcomes **before** detaching).
- **Automatic session disposal:** Triggered when:
  - *All peers done:* the session has attached at least one peer, and either (before reconstruction)
    zero peers remain or (at/after reconstruction) all remaining peers are completed.
  - *TTL expired:* `5 min` elapsed since session creation.
  - Channel stop, engine shutdown, or replacement by local publish.
- Disposal sends FIN on outbound session streams, cancels queued and in-flight inbound chunk reads
  (`Redundant` if `>= Decoding`, `Refused` on TTL expiry, `Unspecified` otherwise), waits for
  in-flight reads/decode to finish, and closes the strategy.

### 7.4 Coding Strategy & Observability Boundaries
- **Strategy contract:**
  - Coding-scheme agnostic (parameterized by chunk identifier and routing update encodings; preamble
    is opaque bytes).
  - All strategy calls per session are serialized except decode (which runs only after completeness
    freezes state) and close (after all activity drains).
  - Pull-driven: after every state mutation (peer attach, chunk accept, routing update, send
    outcome), the framework polls routing updates **before** polling outbound chunk dispatches.
  - Every dispatched chunk receives an **exactly-once** send-outcome callback (success, slot full,
    peer gone, write failure, cancelled, or marshal failure).
- **Observability:** Synchronous inline callbacks report channel attach/drop, peer
  handshake/sub/unsub/gone, session start/decode/dispose, chunk sent/received/error (with verdicts
  `Accepted`, `Redundant`, `Decoding`, `Surplus`, `Invalid`), routing updates, preamble opens, and
  decode progress. Peer-gone fires for every binding ending while running (including failed
  handshakes), but not for bindings closed during engine shutdown.
- **Engine shutdown:** Idempotent; closes only its own per-protocol peer bindings (leaving other
  protocols, the stack, and the transport running) and waits for peer and channel teardown.

---

## 8. Erasure Coding Strategies

### 8.1 Reed-Solomon (In-Tree)
- **Systematic `(k, n - k)` encoding:**
  - *Fixed shard counts* (default `k = 16`, `n - k = 16`): chunk length is `ceil(msgLen / k)`,
    rounded up to a multiple of `64` bytes when `n >= 256` (Leopard RS constraint).
  - *Fixed chunk length (`ChunkLen > 0`):* derives `k = ceil(msgLen / ChunkLen)` and sets
    `n - k = k` (2× expansion).
- **Preamble:** `(num_data, num_parity, unpadded length, SHA-256 per shard, SHA-256 of message)`.
  Relays reject preambles where `num_data <= 0`, `num_parity < 0`, or hash count ≠ `num_data +
  num_parity`.
- **Verification & decode:** Synchronous per-shard SHA-256 against the preamble; decode triggers at
  `have >= k`, reconstructs missing data shards, trims padding to `length`, and verifies the whole
  message's SHA-256. Out-of-range shard indices are rejected as already-held / invalid.
- **Bitmap routing:** Bit `i` indicates holding shard `i`. Emitted once local completion reaches
  `BitmapThreshold`% (default `50%`; `0` always emits; suppressible via `DisableBitmap`). Incoming
  peer bitmaps are OR-merged and return cancel handles for any in-flight sends to that peer whose
  bit is now set.
- **Dispatch & amplification budget:**
  - Selects the least-allocated eligible shard for each incomplete peer, breaking ties via a
    per-relay random Fibonacci hash so neighboring relays diversify shards.
  - Skips shards the peer has, already in-flight to that peer, or (for relays) with confirmed sends
    `>= ForwardMultiplier` (default `4`; origins unlimited).
- **Current send-outcome behaviour (contains known bugs):**
  - Success marks the peer's bit and increments relay confirmed-send count.
  - *Quirk/bug:* Any send error — including cancellation triggered by a routing update — clears the
    peer's bit (erasing newly learned knowledge and causing immediate re-dispatch), and remote
    `Redundant` stream resets are collapsed into generic write failures instead of marking the peer's
    bit without consuming relay budget.

### 8.2 RLNC (Out-of-Tree Compatibility Boundary)
- Maintained out-of-tree for benchmarking (patent-encumbered; see IP stance).
- Relies on generation-based coding, rank-based `HaveList` routing, relay recoding bounded by a
  forward budget and per-(peer, generation) interaction count, and cancelling concurrent duplicate
  reads once a generation reaches full rank.

---

## 9. Design Pressure & Pruning Candidates

Looking across the entire behavioural snapshot above, these are the behaviours exerting the highest
design pressure — or exhibiting contradictions/quirks — and the degrees of freedom unlocked if
pruned or relaxed:

| # | Behaviour Putting Pressure on the System | Why It Feels Off / What It Forces | Degrees of Freedom If Pruned or Relaxed |
| --- | --- | --- | --- |
| **1** | **Sharing one *physical QUIC connection* with libp2p + in-band `GOAWAY`** (§3.3–§3.5, §4.3) | Forces dual independent connection lifecycles, `0x13` bidi peeking + classification timeouts, post-close uni-stream draining, an entire in-band `GOAWAY` protocol + flush timeouts + async teardown, because QUIC `CONNECTION_CLOSE` cannot fire while libp2p stays open. *(Note: previously marked off-limits; listed here because it is by far the single largest complexity multiplier in the system.)* | Sharing only the **UDP socket via ALPN** (separate QUIC connections per ALPN) eliminates dual-view splitting, `0x13` peeking, `GOAWAY`, control-stream watchers, and async teardown — closing a peer becomes an instant `CONNECTION_CLOSE(code)`. |
| **2** | **Exact per-race wire reset-code matrix on every stream I/O** (§2.3, §3.4, §5.4, §6.2) | Almost no remote peer acts on fine-grained stream codes (only `Reconstructed` and `Redundant` drive remote state; `GOAWAY`/`CONNECTION_CLOSE` codes are mostly diagnostic), yet enforcing race-free emission of 9 exact codes wraps every QUIC read/write in cancel-synchronization barriers and spawns massive race-window test surfaces. | Restrict normative wire codes to state-changing protocol codes (`Reconstructed`, `Redundant`) + coarse connection/stream errors (`ControlViolation`, `UnsupportedProtocol`, `Duplicate`, `NoSharedProtocols`, `Closing`, `Timeout`, `Refused`, `Unspecified`), dropping exact-code assertions on benign concurrent races. |
| **3** | **6-phase cross-stream outbound scheduler + channel `retire` + `OPEN`-before-chunk vs. mutual-sub `OPEN` refusal** (§6.2, §6.4, §7.1) | QUIC already reorders independent streams on the wire, yet outbound control enforces a 6-phase cross-stream priority machine (mixing `SUB/UNSUB` with per-session streams, causing stalled session writes to block `SUB/UNSUB`), while the receiver refuses `OPEN` with no retry if `SUB` arrived late and shares a 32-stream park cap across all peers (3 peers × 16 chunks overflows it!). | Separate `SUB/UNSUB` control writes from per-session outbound state; keep only the two genuinely load-bearing causal gates (`SUB` before `OPEN`, `OPEN + PREAMBLE` before chunks) — or relax the receiver to tolerate/buffer `OPEN` briefly or bound parked chunks per-peer instead of globally per-message. |
| **4** | **Two inbound admission models (undecided-connection handoff vs. concurrent admission callback)** (§5.2) | Blocking passive accept head-of-line blocks on slow `HELLO`s (so real callers use concurrent serving), yet keeping undecided pending-connection handles forces pending-connection tracking, double-decision guards, and abort-on-close plumbing. | Standardize on concurrent serving with an admission callback, eliminating undecided-connection state and the HoL-blocking API hazard. |
| **5** | **Full multi-protocol host machinery + always-on bidi stream pumping for a single uni-only protocol** (§5.4) | Every connection runs permanent bidirectional stream acceptance/header-reading machinery and per-protocol reference-counted close → `NoSharedProtocols` teardown even when only unidirectional broadcast is registered. | Make bidirectional stream acceptance opt-in per protocol (or lazy on first bidi consumer), and reassess whether partial per-protocol teardown is needed vs. connection-scoped lifecycle. |
| **6** | **Strict global `unbind(old)`-before-`bind(new)` serialization across layers** (§5.3, §6.3) | Forces tight cross-layer coupling (holding engine-wide coordination across channel delivery) because downstream sessions/channels key peers solely by peer ID and assume no stale unbind or reordered bind can arrive. | Tagging peer bindings with connection identity (or letting sessions atomically swap a peer's connection handle) decouples connection churn from channel processing and eliminates head-of-line stalls across channels. |
| **7** | **Unused / over-hooked strategy features: async `Pending` verification & explicit dedup-group handles** (§7.2, §7.4) | Async chunk verification has zero callers (neither RS nor RLNC uses it). Strategy-managed dedup groups leak cancellation-handle plumbing into the strategy boundary even though cancelling redundant in-flight reads is a framework concern once a strategy reports a chunk/generation is already satisfied. | Remove async verification until a KZG/BLS strategy actually needs it; replace strategy dedup handles with framework-side re-checking of active reads against the strategy's already-have check on accept (provided out-of-tree RLNC reports already-have once a generation reaches full rank). |
| **8** | **Behavioural quirks & contradictions** (§4.1, §6.4, §7.1, §8.1) | - **Strict unknown protobuf field rejection in `HELLO`/`GOAWAY`** (breaks forward compatibility, unlike broadcast frames).<br>- **Non-reattaching late `OPEN` + local publish replacing a relay** (old-stream FIN detaches peer while new `OPEN` refuses to re-attach it).<br>- **5-minute TTL on orphaned parked chunks** (holds streams for 5 min even if `OPEN` never arrives).<br>- **Origin initial all-ones routing update in `OPEN`** (leaks origin identity to first-hop peers).<br>- **RS send-outcome accounting clearing peer bits on cancel & ignoring remote `Redundant`** (actively degrades goodput by re-sending known shards).<br>- **Cumulative stats mixing libp2p and ethp2p bytes** on shared connections. | Fixing or pruning each of these removes real bugs, eliminates surprising edge-case asymmetries, and reduces defensive state-machine complexity. |
