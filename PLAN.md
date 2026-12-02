# ethp2p Clean-Slate Rebuild Plan

Status: **Ready for `/swarm` execution** (awaiting user go-ahead).

## 1. Strategic Verdict

**Rebuild the core (`transport`, root `ethp2p`, `broadcast`) from a clean slate on a fresh branch, while transplanting the clean leaf packages (`identity`, `enr`, `wire`, `frame`), the stock `go-libp2p` adapter (`compat/libp2p`), and the simulator (`sim/`).**

### Why not refactor in place
Two prior in-place simplification waves moved production Go from `9,034` (`4be4113`) -> `9,620` (`bcab463`) -> `8,889` (`4eac1b3`) -> `9,409` (working tree incl. `compat/libp2p`), while tests grew from `10,040` to `12,270` lines. In-place refactoring preserves old behavioral obligations and white-box tests that pin them. Retrofitting the new client API onto the existing 3,395-line 3-stream `broadcast` engine before choosing a wire format would repeat that failure mode and force two rewrites.

### Explicit obligations we are deleting (where the LoC cut comes from)
Every reduction below corresponds to a concrete deleted obligation rather than shuffling code between locks and actors:

1. **Cross-stream broadcast causality** (~1,800 prod LoC): if Phase 1 confirms self-contained shards (with datagram/control `ENOUGH` hints) or whole-object beats the 3-stream wire, delete session streams, `OPEN`-before-chunk gating, pre-`OPEN` chunk parking, `openGen`, stale-FIN-on-same-connection fencing, and the 6-phase `outState` machine.
2. **Legacy strategy & generic channel surface** (~900 prod LoC): delete `Channel[CI, R]` generics, the 14-method `Strategy[CI, R]` interface, `DedupCancel`/`dedupGroups`, `ChunkHandle`, async `VerdictPending` watcher, and dead RS relay bitmaps.
3. **Exact concurrent-race wire error-code matrix** (~600 prod LoC + ~3,000 test LoC): retain only protocol-meaningful and coarse codes (`Duplicate`, `NoSharedProtocols`, `Refused`, `Closing`, `ControlViolation`, `UnsupportedProtocol`, `Redundant`), drop strict unknown-field rejection in `HELLO`, delete `internal/streamio`, fold `HELLO` directly into root `ethp2p`, and test behavioral outcomes instead of exact-code races.
4. **Stack lifecycle bloat** (~600 prod LoC): delete `Stack.Start()`, `stateNew`, `BeforeStart`, exported `PendingConn` & pending map, last-handle refcounted physical close, and `Dial` sleeping on `admittedCh`.
5. **Prefix stream classifier** *(conditional on Decision D2)* (~250 prod LoC + ~1,000 test LoC): if dual-mode native protocols are uni-only, direction-only routing deletes `drainBidi`, `classifyBi`, `biSem`, dual queues, `classifyTimeout`, and the protocol-19 reservation.

**Honest size target:** ~4,400–4,900 production Go lines (core + `compat/libp2p`, excluding `sim/` and generated code) vs. `9,409` today, with >60% smaller, behavior-focused tests.

---

## 2. Decisions & Execution Defaults

| ID | Decision | Default for `/swarm` (override on launch if desired) | Impact |
|---|---|---|---|
| **D1** | **Commitment authority per Ethereum topic** | **Benchmark both modes in Phase 1; support both in Phase 3**: `AfterValidation` (default for ordinary CL blocks without encoding commitments) and `VerifiedCutThrough` (e.g., builder-signed execution payloads per `origin/raulk/site:specs/06-adoption/01-execution-payloads.md` or Merkle-committed catalogs). | Phase 1 measures every candidate in the mode its topic can actually ship (never unauthenticated cut-through). |
| **D2** | **Native bidirectional streams on shared `go-libp2p` connections** | **Default (per `@thread:thr_5i2bjqwj2j#msg=867`): ALPN-negotiated dual profiles** (`ethp2p_0p` prefix default + `ethp2p_0d` direction upstream candidate), with prefix classifier isolated in one deletable file `transport/prefix.go`. *(Override to **direction-only** if no planned shared-mode native protocol needs bidi — deletes `prefix.go` and proto-19 ban immediately.)* | Fixes the proven mixed-classifier stream-leak bug while preserving an easy one-file deletion if direction mode wins upstream. |
| **D3** *(pre-Phase 3 check)* | **Out-of-tree RLNC compatibility** | Verify against private RLNC code before Phase 3: (1) full-rank generation makes remaining pieces unneeded (`Wants`), (2) piece verification reads only immutable manifest state. | Confirms the 8–9 plain-method `Session` SPI supports RS, whole-object, and RLNC with zero legacy hooks. |

### Locked architectural invariants
- **Zero backwards compatibility** with prior `ethp2p_0` wire or Go APIs.
- **Same physical QUIC v1 connection** shared with **stock `go-libp2p`** (`compat/libp2p` in its own Go module; zero `go-libp2p` deps in root `go.mod`; align versions with Prysm `develop`: `quic-go v0.64.1` + stock `go-libp2p v0.51.0`).
- **Asymmetric close** (ethp2p close closes QUIC; libp2p close ends only its view; no `GOAWAY`); **either side can dial**.
- **Passive core stack + bounded `Serve` utility + coalescing `DialRecord` utility**; app owns discovery, peer scoring, backoff, eviction, and consensus validation.
- **Go-style single-goroutine actors** with clear ownership for mutable per-topic state; heavy work (encode, verify, decode, `Admit`) runs off-actor.
- **Coding strategy abstraction stays**, completely hidden from application callers behind concrete `*broadcast.Topic`.

---

## 3. Architectural Stances: `discv5` & QUIC Datagrams

### 3.1 `discv5` Integration Stance
`discv5` stays **strictly outside `transport` and core `ethp2p.Stack`**, running on its **own UDP socket**, coupled to the stack solely through `*enr.Record` and `identity.PrivKey`:

1. **Package boundary:** `discv5/` lives as a sibling package/module depending *only* on `identity/` and `enr/` (when imported from Mac branch `feat/discv5-crawler`, commit `465310f1`, deduplicate its local ENR/RLP code against `enr/`). `ethp2p.Stack` never imports `discv5`, never owns crawl loops, and never manages peer tables.
2. **Dedicated UDP port (no socket muxing with QUIC):** Every CL client separates `discv5` (`udp`/`udp6`) from QUIC (`quic`/`quic6`). Multiplexing raw `discv5` packets onto QUIC's `net.PacketConn` breaks `quic-go`'s kernel GSO/GRO fast paths for zero gain.
3. **Capability signaling via ENR, not a `TALKREQ` overlay:** Define a compact `ethp2p` ENR entry (1–2 bytes of version/profile capability flags) in `enr/`. Existing `discv5` relays/bootnodes propagate unknown ENR keys opaquely for free, Prysm can publish it in a few lines on its existing `enode.LocalNode`, and crawlers filter ethp2p-capable peers at zero extra RTT.
4. **Runtime ENR updates on `Stack`:** Provide `Stack.SetLocalRecord(*enr.Record)` (atomic pointer swap, ~10 LoC) so `discv5` external-IP / `attnets` / `cgc` updates take effect for subsequent `HELLO`s without restarting `Stack`.
5. **Dual deployment compatibility:**
   - *Prysm / CL coexistence:* client keeps its existing `discv5` + `peers.Status`, advertises the `ethp2p` ENR key, and passes discovered `*enr.Record`s to `ethp2p.DialRecord`.
   - *Standalone / wide-network-view `peering/`:* composes `discv5/` crawler/table -> in-memory `PeerBook` (~10k ENRs + RTT/ASN/legacy-peer negative cache) -> `Stack.DialRecord` / `Stack.Disconnect`.

### 3.2 QUIC Datagrams (RFC 9221) Stance
Expose QUIC datagrams as a **first-class ~50-LoC primitive on `ethp2p.Peer`** (built right into Phase 2), and restrict their use strictly to **small (<1,100 B), ephemeral, fire-and-forget messages**:

1. **Wire & stack surface (`ethp2p/datagram.go`, ~50 LoC):**
   - Wire format per `origin/raulk/site:specs/01-transport/05-datagrams.md`: `uvarint(protocol_id) || payload` (1-byte prefix for protocol IDs `< 128`).
   - API on `ethp2p.Peer`: `MaxDatagramSize() int`, `SendDatagram(payload []byte) error`, `ReceiveDatagram(ctx context.Context) ([]byte, error)`.
   - **Bounded drop-on-overflow inbound ring per `(conn, protocol)`** (e.g., 64–256 datagrams): because RFC 9221 has no per-protocol flow control, a slow consumer drops datagrams rather than stalling the connection's `ReceiveDatagram` demux loop for other protocols.
   - **Zero libp2p collision:** stock `go-libp2p` does not use QUIC datagrams, so datagrams bypass stream classification entirely even in prefix mode.
2. **Where datagrams SHOULD be used:**
   - **Attestations & small committee votes** (~200–400 B individual votes, single-MTU batches from `origin/sukun/attestation-broadcast`, sync committee messages, proposer bids): avoids stream-open/FIN/retransmit overhead on short-lived votes where mesh fan-out masks 1–3% packet loss.
   - **Soft-state / advisory broadcast hints:**
     - **`ENOUGH(topic, objectID)` hints** — directly addresses wasted tail bytes on self-contained shard streams *without* reintroducing per-object session streams (benchmarked directly in Phase 1).
     - **Idempotent routing/rank snapshots** (e.g., RLNC rank updates) where a newer update supersedes a lost one.
   - **RTT / liveness probes** for future `peering/`.
3. **Where datagrams MUST NOT be used:**
   - **Large EC objects / multi-KB shards (blocks, blobs, BALs):** splitting 64 KiB–2 MiB payloads into ~1,100 B datagrams multiplies per-piece Merkle/signature overhead, forfeits `STOP_SENDING` mid-transfer abort, and reinvents fragmentation/recovery. Ephemeral uni streams remain the transport for large coded shards and whole objects.
   - **Hard-state lifecycle messages (`HELLO`, `SUB`/`UNSUB`):** remain on ordered reliable streams so membership never drifts silently.

---

## 4. Target Codebase Architecture

### 4.1 Dependency DAG

```text
identity ──┐
wire     ──┼──► transport ──► ethp2p (root) ──► broadcast ──► broadcast/rs
frame    ──┤        ▲                                     ├──► broadcast/whole
enr      ──┘        │                                     └──► (out-of-tree RLNC)
   │                │
   ├──► discv5      ├──► compat/libp2p (separate go.mod, stock go-libp2p v0.51.0)
   │   (sibling,    └──► sim           (separate go.mod, Shadow / Simnet / gossipsub)
   │    zero stack
   │    deps)
   └──► peering (future, above Stack + discv5)
```

### 4.2 File Layout (~4,400–4,900 prod LoC)

```text
/data/ethp2p/
├── LICENSE-APACHE, LICENSE-MIT     # [PHASE 0] Dual-license from origin/claude/relicense-ethp2p-sLhgX
├── go.mod                          # ~20 lines: quic-go v0.64.1, secp256k1, reedsolomon, x/crypto, protobuf
├── identity/                       # [TRANSPLANT ~170 LoC] secp256k1 keys & PeerID
├── enr/                            # [TRANSPLANT ~620 LoC] EIP-778 ENR v4 (defensive copies + compact ethp2p key)
├── wire/                           # [TRANSPLANT ~160 LoC] Protocol ID uvarint headers & coarse error codes
├── frame/                          # [TRANSPLANT ~110 LoC] Minimal-uvarint TLP framing
│
├── transport/                      # [REBUILD ~700–900 LoC]
│   ├── cert.go                     #   secp256k1 <-> TLS 1.3 cert gen/verify (reused)
│   ├── config.go                   #   Interop() / Shadow() QUIC configs, ALPN profile list, EnableDatagrams: true
│   ├── handshake.go                #   TLS/ALPN negotiation (ethp2p_0p / ethp2p_0d / libp2p) + capacity decline
│   ├── endpoint.go                 #   Endpoint, Start/Close, acceptLoop, DialRaw, SetNativeAtCapacity
│   ├── conn.go                     #   *Conn wrapping *quic.Conn + ReleaseLibp2p() post-admission handoff
│   ├── dual.go                     #   Asymmetric Libp2pConn/Libp2pListener views + direction routing
│   └── prefix.go                   #   [ONLY IF D2=prefix+dir] Isolated 0x13 bidi classifier (1-file rm later)
│
├── compat/libp2p/                  # [TRANSPLANT ~480 LoC, separate go.mod, stock go-libp2p v0.51.0]
│   ├── endpoint.go                 #   NEW: NewEndpoint(key, udp, cfg) -> (*transport.Endpoint, libp2p.Option, error)
│   ├── transport.go, listener.go, conn.go, stream.go
│   └── interop_test.go             #   Live stock go-libp2p: symmetric dial, trim, denial-before-publish, capacity decline
│
├── (root package ethp2p)           # [REBUILD ~800–900 LoC; absorbs control/]
│   ├── stack.go                    #   NewStack, Register (freeze on first use), Accept(ctx, admit), SetLocalRecord, Disconnect(id, connID), Peers, Stats
│   ├── serve.go                    #   Bounded concurrent Serve(ctx, stack, ServeOptions{MaxPeers, MaxInFlight, Admit})
│   ├── dial.go                     #   Dial(ctx, addr, expected) + single-flight DialRecord(ctx, stack, rec)
│   ├── hello.go                    #   ~90 LoC folded HELLO + FIN exchange (proto3 forward-compat, no GOAWAY)
│   ├── conn.go                     #   Stream dispatch, ConnID generation, duplicate tie-break
│   ├── datagram.go                 #   ~50 LoC RFC 9221 protocol-prefixed datagram send + drop-on-overflow ring
│   └── peer.go                     #   Registration.AcceptPeer, Peer.Open*/Accept* raw *quic streams, *Datagram, route-only Stop()
│
├── broadcast/                      # [REBUILD ~1,200–1,600 LoC, built ONCE after Phase 1 wire winner]
│   ├── engine.go                   #   New(stack, Limits) self-registers & owns peer loop; Join(topic, TopicConfig); Close()
│   ├── topic.go                    #   Single-goroutine actor per Topic: Publish, Receive->*Delivery, Retire, Peers, Stats
│   ├── delivery.go                 #   Bounded pending-delivery queue + Delivery{ID, Data} (Accept/Reject/Ignore + expiry)
│   ├── peer.go                     #   Topic interest sync, inbound stream/datagram reader, bounded concurrent outbound workers (topic Priority)
│   ├── scheme.go                   #   Non-generic 8–9 plain-method Scheme / Session / optional Routing SPI
│   ├── wire.go                     #   Winning Phase 1 wire grammar (self-contained shard + datagram ENOUGH / whole object)
│   ├── observer.go                 #   Typed events + Stats snapshot (payload bytes separate from QUIC bytes)
│   ├── whole/                      #   ~100 LoC whole-object Scheme (k=1, n=1 baseline)
│   └── rs/                         #   ~350 LoC RS + Merkle-proof Scheme (monotonic inventory, clean SendResult)
│
├── e2e/                            # Focused black-box tests (dual-stack, admission, delivery, datagrams, churn)
├── specs/                          # [PHASE 3] Modular layout from origin/raulk/site (CC0) + sukun attestation draft, synced 1:1
└── sim/                            # [TRANSPLANT + sim-fixes, separate go.mod] Shadow / Simnet / gossipsub + Phase 1 bake-off
```

### 4.3 Key Public APIs

#### Transport, Stack & Datagrams
```go
// Dual-stack (or transport.NewEndpoint for native-only):
ep, hostOpt, err := compatlibp2p.NewEndpoint(key, udp, transport.Interop())
host, err := libp2p.New(hostOpt)
stack, err := ethp2p.NewStack(ep, ethp2p.Config{LocalRecord: rec})
bc, err := broadcast.New(stack, broadcast.Limits{...}) // self-registers broadcast.Protocol
blocks, err := bc.Join(blockTopic, cfg)
ep.Start() // once, after wiring, so libp2p listener is attached before packets arrive

// Stack:
type Admission func(context.Context, Candidate) error
func (s *Stack) Register(id wire.Protocol) (*Registration, error) // freezes on first Accept/Serve/Dial
func (s *Stack) SetLocalRecord(rec *enr.Record) error             // atomic swap for discv5 NAT/subnet updates
func (s *Stack) Accept(ctx context.Context, admit Admission) (PeerInfo, error)
func Serve(ctx context.Context, s *Stack, opts ServeOptions) error // MaxPeers -> ALPN decline, MaxInFlight bounded
func (s *Stack) Dial(ctx context.Context, addr netip.AddrPort, expected identity.PeerID) (PeerInfo, error)
func DialRecord(ctx context.Context, s *Stack, rec *enr.Record) (PeerInfo, error) // coalesced single-flight
func (s *Stack) Disconnect(id identity.PeerID, conn ConnID) bool
func (s *Stack) Peers() []PeerInfo
func (s *Stack) Stats() Stats

// Protocol author (streams + datagrams):
func (r *Registration) AcceptPeer(ctx context.Context) (*Peer, error)
func (p *Peer) ID() identity.PeerID
func (p *Peer) ConnID() ConnID
func (p *Peer) Context() context.Context
func (p *Peer) OpenUniStream(ctx context.Context) (*quic.SendStream, error)
func (p *Peer) AcceptUniStream(ctx context.Context) (*quic.ReceiveStream, error)
func (p *Peer) OpenStream(ctx context.Context) (*quic.Stream, error)
func (p *Peer) AcceptStream(ctx context.Context) (*quic.Stream, error)
func (p *Peer) MaxDatagramSize() int
func (p *Peer) SendDatagram(payload []byte) error
func (p *Peer) ReceiveDatagram(ctx context.Context) ([]byte, error)
func (p *Peer) Stop() // retires this protocol route only; never closes physical QUIC
```

#### Broadcast Client & Coding SPI
```go
type RelayMode uint8
const (
    AfterValidation    RelayMode = iota // decode -> app Accept() -> serve/forward
    VerifiedCutThrough                  // forward shards immediately once Admit() + shard proof pass
)

type TopicConfig struct {
    Scheme     Scheme
    Relay      RelayMode
    Admit      func(context.Context, Offer) (serveUntil time.Time, err error)
    MaxPending int
    MaxBytes   int
    Priority   int
    OnFault    func(Fault) // reliable reporting for objective peer faults
}

func (e *Engine) Join(id TopicID, cfg TopicConfig) (*Topic, error)
func (t *Topic) Publish(ctx context.Context, obj Object, opts PublishOptions) error
func (t *Topic) Receive(ctx context.Context) (*Delivery, error)
func (t *Topic) Retire(id ObjectID)
func (t *Topic) Peers() []identity.PeerID
func (t *Topic) Close() error

func (d *Delivery) Accept() error    // nil, ErrExpired, or ErrRetired (d.Data is shared, read-only)
func (d *Delivery) Reject(err error) // drops candidate, reports attributable suppliers via OnFault
func (d *Delivery) Ignore()          // already known / stale, no fault

// Coding SPI (plain methods, stated goroutine affinity, frozen once Phase 1 chooses wire):
type Scheme interface {
    Encode(id ObjectID, data []byte) (Manifest, Session, error)
    Open(m Manifest) (Session, error) // validates geometry/bounds before allocating
}

type Session interface {
    Verify(header, body []byte) (Piece, error)           // pure over immutable manifest; reader goroutines
    Wants(header []byte) bool                            // Topic actor only
    Add(from ConnID, p Piece) (v Verdict, decodable bool)// Topic actor only
    Next(to ConnID) (header, body []byte, ok bool)       // Topic actor only
    Sent(to ConnID, header []byte, r SendResult)         // Topic actor only
    Detach(ConnID)                                       // Topic actor only
    Decode(context.Context) ([]byte, error)              // decode worker once; inputs frozen
}

type Routing interface { // Optional interface on Session (e.g. RLNC rank snapshots)
    Snapshot() []byte
    Observe(from ConnID, snapshot []byte) error
}
```

---

## 5. Disposition of Other Branches & Downstream Work

- **Merged in Phase 0:** `origin/claude/relicense-ethp2p-sLhgX` (Apache-2.0 OR MIT) and `origin/marco/cc0` (CC0 for `specs/`).
- **Folded in Phase 1:** `origin/raulk/sim-fixes` (`sim/warmup.go`, `sim/readiness.go`, per-message observer stats, payload-retention fix).
- **Adopted in Phase 3:** Modular `specs/00-foundations`–`09-roadmap` tree from `origin/raulk/site` (plus `rumdl` lint and `origin/sukun/attestation-broadcast` preserved as a draft spec for datagram attestation propagation).
- **Preserved externally (import post-Phase 3):**
  - `discv5/` (`feat/discv5-crawler`, `465310f1` on Mac) -> import as sibling `discv5/` deduplicated onto `enr/`.
  - `raulk/time-travel-viz` (`f11092ba` on Mac) -> keep `.bctrace` compatibility in `sim/`.
  - Prysm integration -> unblocked directly by Phase 2 (`compat/libp2p` on stock `go-libp2p v0.51.0` + `quic-go v0.64.1`) and Phase 3 (verdict-bearing `Receive()->*Delivery`).
- **Retire after archiving:** `origin/raulk/transport-stack`, `origin/raulk/quic-dispatch-accepter`, and older superseded compat branches (`@thread:thr_vfn5tfq2es`).

---

## 6. Phased `/swarm` Execution Blueprint

Each phase has a hard exit gate. Workers run in isolated `workspace:"share"` worktrees with disjoint file ownership and land cleanly through the coordinator.

### Phase 0 — Freeze Baseline & Branch Setup (Coordinator)
- Commit current working tree (incl. `compat/libp2p`, `BEHAVIOUR.md`, `archaeology/`) onto preserved reference branch/tag `archive/v1-baseline`.
- Create branch `rebuild/v2`, apply Apache-2.0/MIT + CC0 licensing, and verify `archive/v1-baseline` passes `go test -race ./...` in root and `compat/libp2p`.
- **Exit gate:** Clean `archive/v1-baseline` tag + clean `rebuild/v2` branch ready for parallel workers.

### Phase 1 — Wire Bake-Off in `sim/` (Before Rebuilding `broadcast`)
Run on real QUIC (`Simnet` + `Shadow`) across 64 KiB / 256 KiB / 2 MiB payloads, chains + meshes + diamonds, packet loss, churn, constrained uplinks, and equal concurrent outbound stream slots (8/peer). Measure **deadline hit rate (incl. misses), p95/p99 latency, origin/relay bytes per useful delivery, wasted tail bytes, peak memory, verification CPU, and multi-source shard contribution**:

- **Worker `sim-prep`**: Fold `origin/raulk/sim-fixes` (`warmup.go`, `readiness.go`, observer fixes) into `sim/` and build the shared benchmark matrix driver.
- **Worker `bench-legacy`**: Wire frozen `archive/v1-baseline` 3-stream RS (with 1-line `ps.bitmap.Unset(idx)` fix + optional `AfterValidation` relay gate) into the matrix as the apples-to-apples legacy baseline.
- **Worker `proto-whole`**: Build minimal whole-object-per-uni-stream prototype (`proto | topic | objectID | len | evidence | body | FIN`) behind `sim.Node`.
- **Worker `proto-shards`**: Build minimal self-contained RS shard prototype (`proto | topic | manifest+evidence | idx | merkleProof | shard | FIN`), testing both `AfterValidation` and `VerifiedCutThrough`, AND comparing `STOP_SENDING`-only vs. **datagram `ENOUGH(topic, objectID)`** tail-byte suppression.
- **Exit gate:** `sim/BAKEOFF.md` with reproducible numbers selecting the winning wire grammar per topic class (and whether `ENOUGH` datagrams or `OFFER-WANT` earn their keep).

### Phase 2 — Clean-Slate `transport` + `ethp2p` + `compat/libp2p`
Can overlap with late Phase 1 once D2 is confirmed:

- **Worker `leaves-clean`**: Transplant & tighten `identity/`, `enr/` (defensive copies + compact `ethp2p` capability entry), `wire/` (coarse codes; drop proto-19 ban if D2=direction-only), `frame/`, and bump root `go.mod` to `quic-go v0.64.1` (zero `go-libp2p` deps).
- **Worker `transport-core`**: Build fresh `transport/` with ALPN profile negotiation (`ethp2p_0p` / `ethp2p_0d` / `libp2p`), `SetNativeAtCapacity(bool)` ALPN decline, `Conn.ReleaseLibp2p()` post-admission release, asymmetric close + symmetric dial, isolated `prefix.go` (if D2 keeps prefix), and behavioral `-race` tests.
- **Worker `stack-core`**: Build fresh root `ethp2p` (`stack.go`, `serve.go`, `dial.go`, `hello.go`, `conn.go`, `datagram.go`, `peer.go`): self-registration + freeze-on-first-use, folded `HELLO` + FIN (ignore unknown proto3 fields), `SetLocalRecord`, scoped `Accept(ctx, admit)` + bounded `Serve` wired to `SetNativeAtCapacity`, `Dial` + single-flight `DialRecord`, `ConnID`-fenced `Disconnect`, `Peers()`, `Stats()`, RFC 9221 protocol-prefixed datagrams with drop-on-overflow ring, route-only `Peer.Stop()`.
- **Worker `compat-bridge`**: Update `compat/libp2p` to stock `go-libp2p v0.51.0` + `quic-go v0.64.1`, add `NewEndpoint(key, udp, cfg)` helper, and test live stock interop: either-side dial, libp2p trim, native denial before libp2p visibility, native capacity fallback to plain libp2p, mixed-profile ALPN negotiation, and concurrent datagrams alongside stock libp2p streams.
- **Worker `verifier-p2`**: Independent audit + `go test -race` across root and `compat/libp2p` + LoC/complexity gate check (~1,500–1,800 prod LoC for `transport` + `ethp2p`).
- **Exit gate:** Root + `compat/libp2p` pass `-race`, zero `go-libp2p` deps in root `go.mod`, Prysm dependency alignment verified.

### Phase 3 — Clean-Slate `broadcast` + Schemes + `sim/` + `specs/`
Built **once** against the Phase 1 wire winner:

- **Worker `bcast-core`**: Build `broadcast/` (`engine.go`, `topic.go`, `delivery.go`, `peer.go`, `scheme.go`, `wire.go`, `observer.go`): self-registering `broadcast.New(stack, limits)`, per-`Topic` single-goroutine actor with `(sessionID, connID)`-fenced off-actor workers, `Publish` / pull `Receive` -> `*Delivery` (`Accept`/`Reject`/`Ignore`) / `Retire` / `ServeUntil` expiry / bounded `MaxPending` & `MaxBytes`, bounded concurrent outbound workers with strict topic `Priority`, datagram `ENOUGH` hints (if validated in Phase 1), `OnFault`, separate payload vs QUIC byte stats.
- **Worker `bcast-schemes`**: Implement `broadcast/whole` and `broadcast/rs` (Merkle-proof verified shards, monotonic inventory, clean `SendResult` accounting) on the plain-method `Scheme`/`Session` SPI.
- **Worker `sim-e2e`**: Reconnect `sim/` to v2 and write focused black-box `e2e/` tests (full delivery queue backpressure, canceled `Receive`, expiry during decode, peer reconnect during serving window, `Retire` suppression, dual-stack concurrent stock libp2p + datagram traffic, churn).
- **Worker `specs-sync`**: Bring over the modular `specs/` tree from `origin/raulk/site` (+ `sukun/attestation-broadcast` draft + `rumdl` CI check), update every implemented spec to match v2 1:1, and remove obsolete `BEHAVIOUR.md` / `archaeology/` clutter once superseded.
- **Worker `verifier-p3`**: Full `-race` verification across all three Go modules (`root`, `compat/libp2p`, `sim`), confirm final LoC target (~4,400–4,900 prod LoC), and re-run Phase 1 benchmark regression check.
- **Exit gate:** All three modules pass `-race`, Phase 1 benchmark targets held, specs match implementation 1:1.
