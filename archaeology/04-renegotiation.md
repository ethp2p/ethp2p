# 04 — Counterfactual Renegotiation, Hard Truths & Behavioral Constitution

Opaque behavior IDs (`B-xxx`) resolve to [`02-inventory.md`](02-inventory.md) and [`inventory/`](inventory/). Conflict IDs (`C-xxx`) resolve to [`01-coverage.md`](01-coverage.md); dependency cascades and constraint traps (`A-xxx`) resolve to [`03-constraints.md`](03-constraints.md).

---

## 1. Prioritized Renegotiation Portfolio

Ranked qualitatively by net architectural dividend, legitimate behavioral value preserved, implementation feasibility, and operational risk (no arbitrary numerical weights).

### Tier 1 — Immediate, High-Leverage Safety, Hygiene & Build Isolations

1. **Bundle P1 — Isolate the `go-libp2p` Fork Out of Core Module (`CF-008` | Target: `B-059`)**
   - *Rationale:* Zero wire-protocol change and independent of Decision Fork 1. Moving `quicreuse` coexistence behind an optional adapter sub-module (or narrow transport hook) removes ~65 transitive deps and the downstream-breaking `replace` directive (`go.mod:99`) for every pure-ethp2p consumer immediately.
   - *Feasibility & Risk:* High feasibility, very low risk (`transport/libp2p.go:19` already carries a `TODO` for this).
2. **Bundle P2 — Close Mainnet Byzantine DoS & Slot-Leakage Blockers (`CF-003` + `CF-006` | Targets: `B-038`, `B-039`, `B-040`, `B-041`, `B-048`, `B-049`, `C-017`, `C-018`)**
   - *Rationale:* Current broadcast assumes semi-honest peers (`A-002`) and a slot-blind 5-minute TTL (`A-003`). Bundling preamble authentication/bounds (`CF-003`) with explicit slot disposal, bounded parked-message limits, and fixing mid-decode idle teardown (`CF-006`) eliminates unsubscribed 1 MiB preamble reads, 5-minute session squatting, stream-credit starvation across fake `MessageID`s, and mid-decode message drops.
   - *Feasibility & Risk:* High feasibility for bounds, `C-017`/`C-018`, and `Channel.Dispose`; moderate protocol-design coordination for replacing `B-048` flat hashes (`Fork 2`).
3. **Bundle P3 — Resolve RS Dead-Bitmap Routing, `ChunkSent` `Unset` Bug & Origin Privacy Leak (`CF-005` | Targets: `B-050`, `B-051`, `B-053`, `B-054`, `B-036`, `C-002`, `C-003`, `C-012`)**
   - *Rationale:* Under active defaults, RS relay bitmaps are completely dead due to threshold + Phase-5/6 ordering (`C-002`), while `ChunkSent` erases cancelled inventory (`C-003`) and `OPEN` leaks origin identity via an all-1s bitmap (`C-012`). Either fix the Phase 5/6 + `ChunkSent` + threshold traps and suppress origin leaks, or remove relay bitmaps outright if simulations confirm Fibonacci hashing + `Redundant` aborts already suffice (`Fork 4`).
   - *Feasibility & Risk:* High feasibility; empirical Shadow/Simnet comparison resolves the design fork quickly.

### Tier 2 — Transformative Architectural Unlocks (Contingent on Stakeholder Fork or Benchmark)

4. **Bundle P4 — Eliminate Same-Connection Dual-View Libp2p Sharing (`CF-001` | Targets: `B-011`, `B-012`, `B-013`, `B-014`, `B-018`, `B-019` `GOAWAY`, `B-056`, `B-059`, `B-002`)**
   - *Rationale:* **Transformative** structural simplification if Decision Fork 1 confirms Ethereum clients do not require ethp2p and libp2p to multiplex inside one physical QUIC connection. Removes `dualView`, `drainBidi`, `0x13` peeking, protocol `19` ban, `GOAWAY` drain choreography, late uni drainer, and dual-view `Endpoint.wg` complexity.
   - *Feasibility & Risk:* High implementation simplicity; depends externally on CL client port/NAT migration requirements (`Fork 1`).
5. **Bundle P5 — Replace Serial Chunk Writer & Benchmark Chunk Delivery Modes (`CF-002` | Targets: `B-046`, `B-047`, `B-034`)**
   - *Rationale:* Immediate substitution of `B-047`'s 1-goroutine serial writer with a bounded cancellable worker pool (`CF-002` Option A) removes multi-session head-of-line stalls and honors `RoutingUpdate` cancellations on active sends. Longer-term benchmarking of persistent lanes or QUIC datagrams (`CF-002` Option B/C) determines whether ephemeral per-chunk stream overhead (`B-046`) is justified across small vs large Ethereum objects (`Fork 3`).
   - *Feasibility & Risk:* Option A is local and low-risk; Option B/C alters wire framing (`Protocol = 1`).

### Tier 3 — Concurrency Hardening & Wire Evolution

6. **Bundle P6 — Decouple `Engine.mu` from Channel Actor Inboxes & Parallelize Verification (`CF-007` | Targets: `B-043`, `B-036`, `B-057`)**
   - *Rationale:* Snapshotting channels under `Engine.mu` before sending `channelPeerChange` and firing `OnChannelAttached` outside the lock removes cross-channel deadlock/stall amplification (`A-007`). Further sharding per-session verification/decoding prevents one busy channel from blocking unrelated object classes.
   - *Feasibility & Risk:* High feasibility, purely internal (`broadcast`), zero wire impact.
7. **Bundle P7 — Unlock Non-Breaking Control Evolution & Dynamic Endpoint/Protocol Updates (`CF-004` | Targets: `B-020`, `B-021`, `B-005`, `B-019`)**
   - *Rationale:* Removing unknown-field rejection on `HELLO`/`GOAWAY` (`B-020`) unblocks backward-compatible wire upgrades without bumping `ethp2p_0`, while allowing runtime ENR updates (`B-005`) and relaxing startup registration freeze (`B-021`) unblocks NAT discovery and dynamic duty activation.
   - *Feasibility & Risk:* Removing `B-020` is trivial before mainnet deployment; dynamic runtime announcements require new optional control frames.

---

## 2. Hard Truths (Load-Bearing Skeleton)

Every commitment below is rated `Fixed` with `Architectural` pressure or `Transformative` dividend. Any clean-slate redesign **must** preserve these realities unless the project's foundational mission changes:

1. **`B-008` — QUIC v1 + TLS 1.3 Native Multiplexed Transport Substrate (`Fixed` · `Architectural` · `Transformative`)**
   - Zero-HoL independent stream delivery, per-stream flow-control credit backpressure, and native stream cancellation (`RESET_STREAM` / `STOP_SENDING`) are foundational to `ethp2p`. Replacing QUIC with plain TCP/Yamux forfeits independent per-stream backpressure and fast partial abort.
2. **`B-045` — Erasure-Coded Parallel Dissemination with Partial Relaying (`Fixed` · `Architectural` · `Transformative`)**
   - Splitting large Ethereum objects into coded chunks and relaying verified pieces concurrently before full reconstruction is the core latency/bandwidth breakthrough over sequential store-and-forward gossipsub (validated in commit `1a6a9f0` simnet sweeps).

**Secondary `Fixed` Structural Invariants** (lower scope/dividend, but equally non-negotiable under EIP-778/identity & correctness invariants):
- `B-001` (`Cross-cutting` · `Local`): Unified `secp256k1` key across TLS authentication and ENRs.
- `B-003` (`Local` · `Negligible`): Strict canonical EIP-778 ENR v4 verification and endpoint sanity checks.
- `B-024` & `B-025` (`Cross-cutting` / `Local`): At-most-one active connection per `PeerID` with deterministic lower-PeerID tie-breaking and strict old-before-new handle teardown.
- `B-029` (`Cross-cutting` · `Local`): Non-interactive minimal-uvarint per-stream protocol prefix (eliminating per-stream multistream-select round trips).

---

## 3. Consequential Decision Forks

### Fork 1 — Same-Connection `go-libp2p` Coexistence (`B-011`, `B-012`, `B-013`, `B-014`, `B-019`, `B-059` | `CF-001`, `CF-008`)
- **Unknowns:** `B-011`, `B-012`, `B-013`, `B-014` all carry `Unknown` Renegotiability (and `B-011` carries `Unknown` Necessity) because no external CL client migration contract exists in the repo (`A-001`, `C-007`).
- **Branch A — If `B-011` is `Fixed` (Single-socket + same-QUIC-connection sharing required by CL hosts):**
  - `B-012` (`0x13` classifier), `B-013` (protocol `19` ban), `B-014` (dual dial delivery), `B-018` (late uni drainer), `B-019` (`GOAWAY`), and `B-056` shutdown choreography **all remain forced constraints**.
  - Still execute `CF-008` immediately to move `go-libp2p` imports (`B-059`) out of root `go.mod`, and formalize the `specs2/` dual-view specification (`C-007`).
- **Branch B — If `B-011` is `Eliminable`/`Substitutable` (Ethp2p uses separate UDP port OR separate QUIC connections via ALPN `"ethp2p_0"` on the shared socket):**
  - Execute `CF-001`: eliminates `dualView`, `classifyBi`, `B-013`, `B-014`, `B-018`, `GOAWAY`, `B-059`, and unifies `Stack.Stats()` (`B-058`).
- **Check Required to Resolve:** Confirm with CL client teams (Prysm, Lighthouse, Teku, Lodestar, Grandine) whether NAT/firewall port-forwarding constraints force reusing the existing libp2p QUIC *connection* versus running a distinct `"ethp2p_0"` QUIC connection (or separate port) during migration.

### Fork 2 — Mainnet Threat Model & Preamble Authentication (`B-038`, `B-048`, `B-049`, `B-054` | `CF-003`)
- **Unresolved Trade-Off (`Contested` / `Assumed` `A-002`):** Today's broadcast layer accepts unauthenticated `OPEN` preambles (`B-038`), `O(n)` flat SHA-256 hash lists up to 1 MiB (`B-048`), and unvalidated bitmaps (`B-054`), while `specs/003:140-155` leaves builder signature vs Merkle root undecided.
- **Branch A — Known-proposer / ePBS slots (signed builder chunks):**
  - Replace `O(n)` hash list with `(proposer_pubkey/slot, message_len, k, n)` in preamble + per-chunk signature (enabling streaming origin emission), and authenticate `OPEN` / derive `MessageID` from cryptographic identity + slot.
- **Branch B — Anonymous / multi-publisher objects (Merkle commitment):**
  - Keep `Preamble` at `O(1)` (`32-byte Merkle root + k, n, length`), carry `log2(n)` Merkle inclusion proofs per chunk, and key sessions by `hash(preamble)` or authenticated envelope so first-opener squatting (`B-038`) is impossible.
- **Check Required to Resolve:** Map each target Ethereum channel (`blocks`, `blobs/DAS`, `BALs`, `attestations`, `aggregates`, `FOCIL`) to whether the publisher is deterministically known at slot start (`Branch A`) or anonymous/multi-source (`Branch B`).

### Fork 3 — Per-Chunk Ephemeral QUIC Streams vs Pooled Lanes / Datagrams (`B-046`, `B-047`, `B-034` | `CF-002`)
- **Trade-Off:** `B-046` maximizes HoL isolation and `Redundant` abort granularity, at the cost of stream-ID/credit inflation (`B-016`: 256/16384), `OPEN`/`HEADER` reordering (`B-041`), per-chunk protobuf `Chunk.Header` overhead, and `B-047` serial write bottleneck. Meanwhile `specs/001:93,257` targets QUIC datagrams (`B-008`) for small attestations.
- **Branch A — Keep ephemeral uni streams for large objects (`B-046`):**
  - Fix `B-047` immediately via bounded parallel cancellable workers (`CF-002` Option A) and enforce strict `B-041` global parking bounds (`CF-006`).
- **Branch B — Replace/augment with pooled priority lanes or QUIC datagrams:**
  - Use datagrams (single-packet <~1200B chunks/attestations) or `K` long-lived chunk streams per peer for small/medium payloads, eliminating stream-open credit churn (`B-016`) and `HEADER` parsing bursts (`B-034`).
- **Check Required to Resolve:** Benchmark in Shadow (`1000n`) comparing ephemeral uni streams + parallel `B-047` writers vs `K=8..16` persistent chunk lanes vs QUIC datagrams at `100 KiB`, `256 KiB`, `2 MiB`, and `~512 B` attestation bursts, tracking p99 delivery, CPU, and QUIC frame/retransmit overhead.

### Fork 4 — RS Bitmap Routing vs Decentralized Fibonacci-Only / Re-Encoding (`B-050`, `B-051`, `B-053`, `B-054` | `CF-005`)
- **Trade-Off:** Default configs already run with dead relay bitmaps (`C-002`), and fixing bitmaps activates `B-054` routing-poisoning exposure unless validated; meanwhile `B-053` prevents relays from sharing newly decoded parity shards.
- **Branch A — Keep & Fix RS Bitmaps:**
  - Fix `outState` Phase 5/6 (`C-002`), fix `ChunkSent` `Unset` (`C-003`), lower default `BitmapThreshold` (`< 50` or adaptive), suppress origin's initial all-1s bitmap (`C-012`), and add bitmap sanity/rate checks (`B-054`).
- **Branch B — Eliminate Relay Bitmaps Entirely:**
  - Rely on Fibonacci per-relay prioritization (`B-052`) + ephemeral `Redundant` stream resets (`B-046`) + optional post-decode shard sharing (`B-053`), deleting `Sess_Update` routing frames, bitmap allocations, and `B-054` poisoning surface.
- **Check Required to Resolve:** Run Shadow experiments at 500–1000 nodes comparing (1) current dead-bitmap RS, (2) fixed bitmap RS (`threshold=25`, fixed Phase 5/6 & `ChunkSent`), and (3) zero-bitmap RS + post-decode sharing (`B-053`), measuring p99 latency and duplicate chunk bytes (`Redundant`/`Surplus` counts).

### Fork 5 — Pure-QUIC `quic-go` Exposure vs TCP/QMux Fallback & 0-RTT (`B-008`, `B-009`, `B-010`, `B-016`)
- **Trade-Off (`C-005`):** `transport/doc.go:9-12` explicitly commits to pure QUIC concrete `*quic.*Stream` types and disables session tickets (`B-010`), whereas `specs/001` mandates 0-RTT resumption, ECH, and TCP/QMux fallback where UDP is blocked.
- **Branch A — Pure QUIC v1 remains sole transport:**
  - Keep raw `*quic.*Stream` types (`B-009`) and open up `transport.Config` (`B-016`); focus effort on 0-RTT (`B-010`) and ECH/BBRv3.
- **Branch B — Multi-transport (`TCP/QMux` fallback) required:**
  - Abstract `B-009` behind narrow stream interfaces before external Ethereum clients lock onto concrete `*quic.Stream` signatures (`go-libp2p`/EL adoption).
- **Check Required to Resolve:** Audit real Ethereum validator UDP reachability telemetry (fraction of nodes behind UDP-blocking firewalls) and decide whether TCP/QMux fallback is in v1 scope.

---

## 4. Baseline Behavioral Constitution

Any future code or spec change (human or agentic) **MUST** conform to this baseline contract or explicitly update the affected commitment with provenance and dependency-trap checks:

### Surviving Legitimate Commitments
1. **Identity & Records:** Nodes authenticate via canonical `secp256k1` keys (`B-001`) and verified EIP-778 ENR v4 records (`B-003`) with monotonic `Seq()` retention (`B-006`) and mandatory TLS PeerID pinning on outbound dials (`B-007`).
2. **Transport & Framing:** Communication runs over QUIC v1 + TLS 1.3 (`B-008`) with deterministic stateless resets (`B-015`), non-interactive minimal-uvarint per-stream headers (`B-029`), bounded per-direction header readers (`B-030`), unambiguous stack-vs-protocol error partitioning (`B-031`), and pre-allocation length-bounded TLP framing (`B-032`).
3. **Connection & Protocol Lifecycle:** At most one active connection per `PeerID` with lower-PeerID duplicate convergence (`B-024`) and strict old-before-new handle teardown (`B-025`); passive `PendingConn` admission separation (`B-023`); passive non-coalescing `Dial` and non-ban `Disconnect` (`B-026`); 3-level blocking `Accept` semantics (`B-028`) with explicit stream-credit cancellation hygiene (`B-033`).
4. **Broadcast Dissemination:** Erasure-coded parallel dissemination with partial relaying (`B-045`) via a scheme-agnostic pull-poll strategy (`B-055`), pre-forward cryptographic chunk authentication (`B-048` invariant, substituting flat hashes), decentralized least-allocated-first + Fibonacci dispatch with bounded relay amplification (`B-052`), dynamic channel subscription convergence (`B-036`), retroactive session enrollment (`B-037`), and production-backed Shadow/Simnet verification (`B-060`).
5. **Resource & Adversarial Safety Mandates (Required Additions):** Every session, preamble, parked chunk stream, and inbound handshake must enforce explicit memory, stream-credit, and slot-lifecycle bounds (`CF-003`, `CF-006`), and no cross-channel lock may be held across channel inbox sends (`CF-007`).

### Mandatory Admission Gate for New Behavioral Commitments
Before introducing any *new* behavioral commitment, protocol field, queue, or global invariant, a PR **must** document:
1. **Falsifiable Proposition:** *"When X occurs in state Y, the system guarantees Z."*
2. **Authoritative Provenance:** External spec, consensus requirement, or reproducible benchmark (never code-derived circular docs).
3. **Dependency & Trap Check:** Verification against [`03-constraints.md`](03-constraints.md) that the change introduces no new `overlaps_constraint` or `interacts_with` traps (e.g., `Engine.mu` blocking, `outState` phase inversion, or raw stream credit leaks).
4. **Adversarial & Slot Bound:** Explicit worst-case memory, goroutine, and QUIC stream-credit cap per malicious peer and per Ethereum slot.
5. **Spec Synchronization:** Concurrent update of `specs/` (or removal of stale claims) in the same change.

---

## 5. Full Counterfactual Ablation Catalog (`CF-001`–`CF-008`)

### CF-001: Decouple Same-Connection `go-libp2p` Dual-View Coexistence
- **Target Behavior IDs & Challenged Premise:** Cluster: `B-011`, `B-012`, `B-013`, `B-014`, `B-018`, `B-019` (`GOAWAY`), `B-056`, `B-059` (plus `B-002` optionally). Challenges `A-001`: the assumption that `ethp2p` and `go-libp2p` must multiplex streams inside the **exact same physical QUIC connection** on a shared socket.
- **Proposed Behavioral Shift (Space of Alternative Sufficient Contracts):**
  - *Option A (ALPN-Isolated Coexistence on Same UDP Socket):* Keep a single `quic.Transport` / UDP port if port-sharing is needed, but treat `"ethp2p_0"` connections as **pure-ethp2p only** and `"libp2p"` connections as **pure-libp2p only** (two separate QUIC connections on the same socket, never split views on one connection).
  - *Option B (Separate UDP Port):* Run `ethp2p` purely on its own `net.PacketConn` / UDP port with zero `go-libp2p` transport coupling (`Endpoint` serves `"ethp2p_0"` solely).
- **Constraints & Downstream Obligations That Disappear:**
  - Completely eliminates `dualView`, `drainBidi`, `classifyBi` (`B-012`), `0x13` peeking, `classifyTimeout` (`C-013`), `rejectUniAfterClose` (`B-018`), dual-view `libp2pListener` queue & `ErrDialLegacyPeer` dial side effects (`B-014`), global ban on protocol `19` (`B-013`), and `GOAWAY` frame exchange (`B-019` teardown goroutines `watchGoAway`/`goAwayTimeout`), because closing an ethp2p connection immediately sends QUIC `CONNECTION_CLOSE` (`ethp2pError`).
  - Eliminates root `go.mod` `go-libp2p` fork dependency (`B-059`), simplifies shutdown ordering (`B-056`), and makes `Stack.Stats()` (`B-058`) exact for ethp2p traffic.
  - Unlocks replacing X.509 P-256 certs (`B-002`) with lighter raw-public-key / ECH handshakes in Option B.
- **Constraints That Remain (and Why):**
  - `B-008` (QUIC v1 + TLS 1.3), `B-001` (secp256k1), `B-024` (duplicate rule), `B-029` (per-stream uvarint headers), and `B-019` `HELLO` (protocol list + ENR exchange) remain necessary for connection authentication and stream multiplexing. Under Option A, `quicreuse` socket sharing remains in an optional adapter (`CF-008`).
- **Sacrificed Guarantees & Affected Consumers:**
  - Nodes can no longer run `ethp2p` and `go-libp2p` protocols over *one shared QUIC handshake/connection* (`transport/interop_test.go:67-87`, `e2e/endpoint_test.go`). Option A costs 1 extra UDP/QUIC handshake per dual-stack peer; Option B costs 1 extra UDP listen port.
- **New Obligations or Failure Risks Introduced:**
  - Under Option A, two QUIC connections per dual-stack peer consume slightly more file-descriptor-free kernel UDP state and handshake CPU; under Option B, operators/ENR records must advertise an `ethp2p` UDP port separately or reuse `"quic"` exclusively for `ethp2p`.
- **Newly Viable Classes of Architectural Alternatives:**
  - Zero-dispatcher pure-QUIC `transport` (`transport.Conn` becomes a thin wrapper around `*quic.Conn`), freeing protocol ID `19`, removing intermediate `ethp2pBidi`/`libp2pStreams` queues, and enabling future TLS ECH / raw-key authentication (`specs/001`).
- **Migration, Compatibility, and Reversibility Constraints:**
  - Fully reversible at any pre-mainnet stage while `"ethp2p_0"` has no external production consumers (`01-coverage.md`); Option A preserves backward compatibility with existing `"libp2p"` peers on the same UDP port while keeping `"ethp2p_0"` clean.

### CF-002: Decouple Outbound Serialization & Re-evaluate Ephemeral Per-Chunk QUIC Streams
- **Target Behavior IDs & Challenged Premise:** Cluster: `B-047`, `B-046`, `B-034`. Challenges the assumptions that (1) one serial goroutine per peer (`B-047`) matches QUIC stream parallelism, and (2) opening one fresh unidirectional QUIC stream per chunk (`B-046`) is strictly superior to bounded pooled lanes or QUIC datagrams across all object sizes.
- **Proposed Behavioral Shift (Space of Alternative Sufficient Contracts):**
  - *Option A (Zero-Wire-Change Parallel Cancellable Writers):* Replace `PeerConn.runChunkWriter` (`B-047`) with a small bounded worker pool (e.g., `4–8` workers per peer) tracking active send contexts keyed by `(sessionKey, ChunkHandle)` so `RoutingUpdate` (`cancelChunks`) and `handlePeerCompleted` immediately call `CancelWrite` on active streams.
  - *Option B (Bounded Persistent Chunk Lanes + Datagrams):* Keep ephemeral uni streams for multi-packet chunks, or route chunks across `M` persistent prioritized unidirectional streams (`M = 4..16`), and send single-MTU payloads/attestations over QUIC datagrams (`B-008` already negotiates `EnableDatagrams: true`).
- **Constraints & Downstream Obligations That Disappear:**
  - Option A eliminates cross-session head-of-line blocking on `OpenUniStream`/`Write` stalls and un-cancellable active chunk writes (`B-047`).
  - Option B eliminates per-chunk `wire.WriteHeader` + `frame` `HEADER` parsing overhead, eliminates `Interop()`/`Shadow()` 256/16384 stream-limit inflation (`B-016`), and reduces `B-041` pre-`OPEN` stream credit exhaustion.
- **Constraints That Remain (and Why):**
  - `B-045` (partial erasure-coded relaying), `B-048` (per-chunk verification before forwarding), and `B-033` (explicit stream cancellation for Option A) remain inherent to EC dissemination.
- **Sacrificed Guarantees & Affected Consumers:**
  - Option A sacrifices strict single-chunk round-robin pacing determinism in favor of bounded concurrent throughput. Option B sacrifices mid-chunk receiver `STOP_SENDING` (`Redundant = 0x05`) cancellation granularity (since cancelling a shared lane aborts all chunks queued on that lane).
- **New Obligations or Failure Risks Introduced:**
  - Option A requires per-handle cancellation context tracking inside `outState` and bounds concurrent `OpenUniStream` calls. Option B reintroduces partial intra-lane HoL blocking (bounded by lane count `M`) and requires framing chunk boundaries on persistent lanes or loss tolerance on datagrams.
- **Newly Viable Classes of Architectural Alternatives:**
  - Enables deadline-aware slot traffic shaping (`specs/001` Control Plane) by prioritizing block/BAL chunk workers above background sync, and unlocks zero-stream attestation propagation via QUIC datagrams.
- **Migration, Compatibility, and Reversibility Constraints:**
  - Option A is strictly internal to `broadcast/peer_out.go` and `out_state.go` (zero wire change, instantly reversible). Option B requires bumping broadcast `Protocol` from `1` to `2` via `HELLO` negotiation (`B-029`, `B-034`).

### CF-003: Authenticate & Shrink Session Preambles and Eliminate First-Opener Lock-In
- **Target Behavior IDs & Challenged Premise:** Cluster: `B-038`, `B-039`, `B-048`, `B-049`, `C-017`. Challenges `A-002`: the assumption that connected peers will not exploit `O(n)` unauthenticated `PREAMBLE`s and first-opener `OPEN` lock-in to hijack or OOM relay sessions.
- **Proposed Behavioral Shift (Space of Alternative Sufficient Contracts):**
  - *Option A (O(1) Content-Addressed / Merkle Preamble + Immediate Subscription Check):* Move `p.lookupChannel` check *before* reading `PREAMBLE` (`C-017`), enforce strict RS preamble invariants (`DataChunks`, `ParityChunks`, `MessageLength`, `maxShards`, `len(h)==32`) (`B-049`), replace `ChunkHashes` with a 32-byte Merkle root in `Preamble` (with `log2(n)` proof per chunk) (`B-048`), and bind `(channel, object_id)` to `hash(preamble)` (or allow distinct preambles per commitment root rather than first-opener lock-in `B-038`).
  - *Option B (Builder-Signed Chunks for Known-Proposer Slots):* Derive expected proposer pubkey from CL slot duty schedule; `OPEN` carries `(slot, k, n, length)` + signature, and every chunk carries a builder signature (`specs/003:142-148`), verifying chunks without pre-knowing hashes and enabling streaming origin encoding.
- **Constraints & Downstream Obligations That Disappear:**
  - Eliminates `O(n)` `Preamble` scaling (`B-048` flat hash list), 64 MiB unsubscribed preamble reads (`C-017`), unvalidated shard-count crashes (`B-049`), and single-message session squatting across the network (`B-038`).
- **Constraints That Remain (and Why):**
  - `B-045` (EC partial relaying) and `B-039` (pre-decode `Reconstructed` once `k` verified chunks arrive) still require per-chunk verification prior to `TakeChunk`.
- **Sacrificed Guarantees & Affected Consumers:**
  - Option A adds `O(log n)` bytes per chunk for Merkle proofs (~160 bytes for 32 shards). Option B requires CL proposer-schedule awareness (breaking protocol-agnostic `broadcast` ignorance of Ethereum slots unless passed via channel/strategy validator hooks).
- **New Obligations or Failure Risks Introduced:**
  - Binding sessions by `hash(preamble)` can create parallel sessions if an equivocating proposer signs two conflicting messages for the same slot; upper CL validation/gossip deduplication must drop duplicate slot messages or enforce per-slot equivocation limits.
- **Newly Viable Classes of Architectural Alternatives:**
  - Opens `PREAMBLE` frames to stay within the `16 KiB` opening-frame budget (`maxOpeningFrame`), allowing `OPEN + PREAMBLE` validation in one bounded read and enabling streaming RS origin production under Option B.
- **Migration, Compatibility, and Reversibility Constraints:**
  - Wire-breaking for `rs.proto` / `broadcast.proto` (`Protocol = 2` or new RS scheme version); zero production migration friction pre-mainnet.

### CF-004: Enable Backward-Compatible Wire Evolution & Runtime Metadata Updates
- **Target Behavior IDs & Challenged Premise:** Cluster: `B-020`, `B-021`, `B-005`, `B-019`. Challenges `A-006` and strict unknown-field rejection: the assumptions that `HELLO`/`GOAWAY` cannot ignore unknown protobuf fields and that protocols/ENRs must remain frozen after `Stack.Start()`.
- **Proposed Behavioral Shift (Space of Alternative Sufficient Contracts):**
  - *Step 1 (Proto3 Forward Compatibility):* Remove `GetUnknown()` rejection (`B-020`) from `control/control.go:145-147`.
  - *Step 2 (Dynamic Local ENR & Protocol Refresh):* Allow `Stack.SetRecord(*enr.Record)` / `Stack.UpdateProtocols` (or optional post-`HELLO` `CONTROL_UPDATE` frames) and let `PendingConn` policy decide whether zero shared protocols (`B-021`) are kept idle for future protocols or closed.
- **Constraints & Downstream Obligations That Disappear:**
  - Eliminates forced `AlpnEthp2p` version bumps (`ethp2p_0` → `ethp2p_1`) for additive `Hello`/`GoAway` fields, eliminates wildcard-ENR permanence (`B-005`, `C-019`), and eliminates rigid pre-`Start` protocol freezing (`B-021`).
- **Constraints That Remain (and Why):**
  - `B-019` strict `HELLO` ordering on uni stream 0, `MaxProtocols = 1024`, `maxControlFrame = 16 KiB`, and ENR `PeerID` verification (`B-003`) remain necessary to bound handshake work and authenticate identities.
- **Sacrificed Guarantees & Affected Consumers:**
  - Sacrifices strict rejection of accidental garbage protobuf tags in `HELLO`/`GOAWAY` (`control_test.go:254,304`), which standard proto3 consumers expect to ignore anyway.
- **New Obligations or Failure Risks Introduced:**
  - Any new control fields must preserve backward-compatible defaults when absent, and post-`HELLO` update frames (if added) require rate-limiting to avoid control-stream spam.
- **Newly Viable Classes of Architectural Alternatives:**
  - Rolling multi-version Ethereum client upgrades advertising capability bitfields, ECH configs, or dynamic external NAT endpoints (`discv5` pong/observed-addr updates) over live connections.
- **Migration, Compatibility, and Reversibility Constraints:**
  - Step 1 (`B-020`) is immediately safe and reversible only before deployed peers rely on unknown-field tolerance.

### CF-005: Fix or Ablate RS Relay Bitmap Routing & Remove Origin Leak
- **Target Behavior IDs & Challenged Premise:** Cluster: `B-050`, `B-051`, `B-053`, `B-054`, `B-036` (`Phase 5/6`). Challenges the premise that current RS routing bitmaps are active, safe, and privacy-neutral (in reality they are dead for relays `C-002`, buggy on cancel `C-003`, unvalidated `B-054`, and leak origin identity `C-012`).
- **Proposed Behavioral Shift (Space of Alternative Sufficient Contracts):**
  - *Option A (Zero-Bitmap Decentralized RS + Optional Post-Decode Relaying):* Remove `Sess_Update` bitmap broadcasts and `OPEN.initial_update` entirely (eliminating `B-050`, `B-051`, `B-054`), relying on `B-052` (least-allocated-first + per-relay Fibonacci priority) and `B-046` (`Redundant` `0x05` stream aborts) to avoid duplicate transmissions, optionally allowing decoded relays to serve missing shards (`B-053`).
  - *Option B (Fixed, Privacy-Safe Bitmap RS):* Reorder `outState` Phase 6 (`peerSendRouting`) before Phase 5 (`peerCloseStream`) (or remove `Routing` dependency on `outState.closeStream`), remove `Unset` on `ErrChunkCancelled` (`B-051`), validate `Bitmap` lengths/rates (`B-054`), set `BitmapThreshold < 50` (e.g. 25), and suppress/delay origin's all-1s `initial_update` (`C-012`).
- **Constraints & Downstream Obligations That Disappear:**
  - Option A removes `Sess_Update` frames, `PollRouting`/`RoutingUpdate` bitmap churn, `cancelChunks` complexity, the `ChunkSent` `Unset` defect (`B-051`), routing poisoning (`B-054`), and the origin all-1s identity leak (`C-012`).
  - Option B removes the dead-code trap (`C-002`) and cancel-bit-wipe bug (`C-003`) while eliminating origin's trivial leak (`C-012`).
- **Constraints That Remain (and Why):**
  - `B-045` (partial EC relaying), `B-052` (emit planner + amplification cap), and `B-046` (`Redundant` reset for duplicates already in flight) remain necessary in both options.
- **Sacrificed Guarantees & Affected Consumers:**
  - Option A sacrifices proactive neighbor inventory awareness in late coupon-collector tails (which defaults already operate without today!). Suppressing origin's initial bitmap in Option B removes immediate knowledge that a peer already holds all shards (though origin's `OPEN` still arrives before any peer has shards).
- **New Obligations or Failure Risks Introduced:**
  - Option A relies heavily on `Redundant` stream resets during high-degree coupon-collector tails unless `B-053` post-decode serving fills missing shards. Option B requires explicit rate/size caps on `Sess_Update` against `B-054` flooding.
- **Newly Viable Classes of Architectural Alternatives:**
  - Enables compact Bloom/Golomb or delta bitmaps in Option B, or completely stateless per-peer push-and-reset RS relays in Option A (`sim` experiments can test both directly).
- **Migration, Compatibility, and Reversibility Constraints:**
  - Option B fixes are backward-compatible within `broadcast/rs` and `out_state.go`; Option A simplifies `Strategy` by making `PollRouting`/`RoutingUpdate` no-ops or optional.

### CF-006: Slot-Scoped Session Disposal, Bounded Pre-`OPEN` Parking & Safe Mid-Decode Completion
- **Target Behavior IDs & Challenged Premise:** Cluster: `B-040`, `B-041`, `C-011`, `C-018`. Challenges `A-003`: the assumption that a hardcoded 5-minute TTL with no application cancellation and unbounded `tr.parked` message keys fits a 6s/12s slot-timed consensus protocol.
- **Proposed Behavioral Shift (Space of Alternative Sufficient Contracts):**
  - Expose `Channel.Dispose(MessageID)` / prefix- or slot-tagged disposal (`broadcast/types.go:48`) + configurable `SessionTTL` (e.g., `12s–24s` for slot messages) and shorter `ParkedChunkTTL` (e.g., `openingTimeout = 5s`).
  - Bound `tr.parked` globally and per peer (not just `32` per `MessageID`) so fake `MessageID`s cannot starve `MaxIncomingUniStreams`.
  - Fix `session.idle()` (`C-018`) so `stageDecoding` never disposes a session on `len(peers) == 0` before `channelDecoded` completes delivery.
- **Constraints & Downstream Obligations That Disappear:**
  - Eliminates 5-minute cross-slot state accumulation (`C-011`), unbounded `tr.parked` message-key credit exhaustion (`B-041`), and silent mid-decode message loss under peer churn (`C-018`).
- **Constraints That Remain (and Why):**
  - Bounded pre-`OPEN` stream parking (`B-041`) remains necessary while independent QUIC streams (`B-046`) can arrive before `OPEN`.
- **Sacrificed Guarantees & Affected Consumers:**
  - Late-joining peers arriving after `SessionTTL` / slot disposal will no longer be retroactively enrolled (`B-037`) into expired slots—which is the intended slot-hygiene property (`specs/002:79-82`).
- **New Obligations or Failure Risks Introduced:**
  - Callers (CL clients) must manage slot/epoch message IDs or TTL profiles per channel (`blocks` vs long-lived `sync` objects).
- **Newly Viable Classes of Architectural Alternatives:**
  - Slot-phase-driven garbage collection (`Control` layer notifies `Broadcast` at slot `N+2` to reap all slot `N` sessions atomically).
- **Migration, Compatibility, and Reversibility Constraints:**
  - Strictly local to `broadcast.Channel` and `session`; zero wire changes required.

### CF-007: Decouple `Engine.mu` from Channel Inboxes & Enable Multi-Session Parallelism
- **Target Behavior IDs & Challenged Premise:** Cluster: `B-043`, `B-036`, `B-057`. Challenges `A-007`: the assumption that holding `Engine.mu` across channel inbox sends and serializing an entire channel onto one goroutine scales across concurrent objects and observers.
- **Proposed Behavioral Shift (Space of Alternative Sufficient Contracts):**
  - *Option A (Lock-Free Topology Send + Observer Lock Escape):* Snapshot channel handles under `Engine.mu`, release `Engine.mu`, and *then* send `channelPeerChange` / invoke `OnChannelAttached` (`B-057`), ordering per-peer topology updates via per-peer monotonic sequence numbers or lightweight per-channel delivery queues.
  - *Option B (Sharded Per-Session Actors):* Keep `Channel` for membership/routing lookup and run each active `session` in its own goroutine (eliminating single-actor serialization across concurrent messages on one channel).
- **Constraints & Downstream Obligations That Disappear:**
  - Option A removes cross-channel `Engine.mu` stalls and reentrant `OnChannelAttached` self-deadlocks (`B-057`).
  - Option B removes single-channel CPU bottlenecks when multiple sessions run sync verification (`RS` SHA-256) simultaneously on one channel.
- **Constraints That Remain (and Why):**
  - `Strategy` (`B-055`) still runs single-threaded *per session* (no strategy mutexes needed), and `Observer` callbacks (`B-057`) still must avoid unbounded blocking on session goroutines.
- **Sacrificed Guarantees & Affected Consumers:**
  - Option A sacrifices trivial single-lock ordering between `Engine.mu` and `Channel.inbox` (requiring sequence numbers or per-peer dispatch ordering so `PeerBound` never overtakes `PeerUnbound`). Option B loses shared cross-session mutable state inside one channel goroutine (though `Strategy` is already scoped 1:1 per session!).
- **New Obligations or Failure Risks Introduced:**
  - Option A must preserve per-peer causal order (`bound` vs `unbound`) once `Engine.mu` is released before `sendChannelChange` (e.g., per-peer sequentializer or monotonic peer epoch in `channelPeerChange`).
- **Newly Viable Classes of Architectural Alternatives:**
  - Enables multi-core scaling across concurrent blobs/BALs/attestations in high-throughput slots without changing `Strategy[CI, R]`.
- **Migration, Compatibility, and Reversibility Constraints:**
  - Purely internal to `broadcast/engine.go` and `broadcast/channel.go`; zero wire impact and completely reversible.

### CF-008: Isolate `go-libp2p` `quicreuse` Adapter Out of Root `github.com/ethp2p/ethp2p` Module
- **Target Behavior IDs & Challenged Premise:** Solo target: `B-059` (partial unlock of `B-011`). Challenges the assumption that `transport` must directly import `github.com/libp2p/go-libp2p/p2p/transport/quicreuse` in the root `go.mod` module.
- **Proposed Behavioral Shift (Space of Alternative Sufficient Contracts):**
  - Expose minimal, `libp2p`-free QUIC hook interfaces from `transport` (e.g. `DialRaw`/`AcceptRaw` or an uncoupled `Conn` split callback using only `*quic.Conn` and `net.PacketConn` from stdlib/`quic-go`), and move `Libp2pTransport` / `quicreuse` wrappers into a separate optional Go module (`github.com/ethp2p/ethp2p/libp2p` or downstream adapter).
- **Constraints & Downstream Obligations That Disappear:**
  - Removes `github.com/libp2p/go-libp2p`, its `replace` fork (`go.mod:99`), and ~65 transitive dependencies from every pure-ethp2p consumer module.
- **Constraints That Remain (and Why):**
  - If `B-011` same-connection coexistence is still used via the adapter module, `B-012` (`0x13` classifier), `B-013` (protocol `19` ban), `B-002` (libp2p TLS certs), and `B-019` (`GOAWAY`) remain active on wire connections.
- **Sacrificed Guarantees & Affected Consumers:**
  - Dual-stack callers must import the separate adapter package instead of calling `Endpoint.Libp2p()` directly on `*transport.Endpoint`.
- **New Obligations or Failure Risks Introduced:**
  - Two Go modules (`ethp2p` and `ethp2p/libp2p`) must stay version-synchronized in CI (similar to `sim/go.mod`).
- **Newly Viable Classes of Architectural Alternatives:**
  - Clean embedding of pure `ethp2p` inside Execution Layer clients, light clients, and upstream `go-libp2p` forks without circular module dependencies or `replace` breakage.
- **Migration, Compatibility, and Reversibility Constraints:**
  - Strictly additive/refactorable in Go source layout; zero wire protocol change; immediately actionable before Fork 1 is decided.
