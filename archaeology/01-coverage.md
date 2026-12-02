# 01 — Coverage, Provenance, and Source-of-Truth Conflict Log

## 1. Audit Metadata & Scope

- **Repository:** `/data/ethp2p` (`github.com/ethp2p/ethp2p`)
- **Inspected Git Revision:** `4eac1b3` (`docs(transport): update doc reference after ResetError removal`), branch `raulk/simplify-stack` (15 commits ahead of `origin/raulk/single-protocol` at `4be4113`).
- **Working Tree State:** Clean across all tracked files; one pre-existing untracked file `BEHAVIOUR.md` in repository root. **Per explicit user instruction (`do not use BEHAVIOUR.md`), `BEHAVIOUR.md` was strictly excluded from scope and was never read, searched, or inspected.**
- **Toolchain & Key Dependencies (`go.mod`, `sim/go.mod`):**
  - Go `1.27.0`
  - `github.com/quic-go/quic-go v0.62.0`
  - `github.com/klauspost/reedsolomon v1.12.5`
  - `github.com/decred/dcrd/dcrec/secp256k1/v4 v4.4.1`
  - `github.com/marcopolo/simnet v0.0.7`
  - `google.golang.org/protobuf v1.36.11`
  - `github.com/libp2p/go-libp2p v0.50.0` overridden via `replace` to `github.com/libp2p/go-libp2p v0.50.1-0.20261005093136-3a7331e50787` (`go.mod:99`, `sim/go.mod:108`)
- **Observed Test Execution at `4eac1b3`:**
  - `go test -count=1 ./...` passed across all root and internal packages (`ethp2p`, `broadcast`, `broadcast/rs`, `control`, `e2e`, `enr`, `frame`, `identity`, `internal/harness`, `internal/queue`, `internal/streamio`, `transport`, `wire`).
  - `cd sim && go test -count=1 -run 'TestTraceWriter|TestTracingObserver|TestGossipsubTrace|TestBuildTraceHeaderOptions|TestNodeIdentity' ./...` passed.
  - Shadow end-to-end simulation (`.github/workflows/shadow-smoke.yml`) and Python CLI tests (`sim/cli/tests/`) were not executed in this environment.

### Context (Under Documented Uncertainty)

- **System Purpose (Recovered from Repository Evidence):** A QUIC-based P2P networking stack and erasure-coded broadcast engine built for Ethereum consensus/execution propagation under EIP-7870 resource recommendations (`README.md:3-7`, `specs/001-ethp2p.md:3-26`). Today the repository implements: (1) an authenticated QUIC v1 transport with optional `go-libp2p` connection/socket coexistence, (2) a connection-level protocol multiplexer with a `HELLO`/`GOAWAY` control handshake and EIP-778 ENR addressing, (3) a single-protocol (`Protocol = 1`) erasure-coded broadcast framework with a Reed-Solomon (`RS`) strategy, and (4) Shadow and `testing/synctest`-backed `simnet` benchmarking harnesses.
- **In-Scope Paths:** Root package (`*.go`), `identity/`, `wire/`, `enr/`, `frame/`, `control/`, `transport/`, `broadcast/`, `broadcast/rs/`, `broadcast/rlnc/`, `internal/*`, `e2e/`, `sim/`, `specs/`, `README.md`, `go.mod`, `sim/go.mod`, `mise.toml`, `.github/workflows/`.
- **Out-of-Scope / Excluded:** `BEHAVIOUR.md` (excluded per user instruction); generated `*.pb.go` bindings (derived from inspected `.proto` schemas); external downstream Ethereum client repositories (`Unobservable from Available Evidence`).
- **Known Non-Negotiables (Verified External Standards & Constraints):**
  - **QUIC v1 (RFC 9000) & TLS 1.3** wire invariants (`transport/config.go:81`, `transport/handshake.go:62`)
  - **libp2p TLS 1.3 X.509 extension (`1.3.6.1.4.1.53594.1.1`)**, inline identity multihash `PeerID`, `libp2p` ALPN, `multistream-select` (`0x13` = length of `"/multistream/1.0.0\n"`), and `quicreuse.QUICTransport`/`QUICListener`/`QUICConn` contracts (`identity/identity.go:128-142`, `transport/cert.go:18-26`, `transport/libp2p.go:25-34`)
  - **EIP-778** ENR v4 RLP format, `secp256k1` signing, and 300-byte limit (`enr/enr.go:56`)
  - **EIP-7870** bandwidth/hardware ceiling cited as project constraint (`README.md:7`, `specs/001-ethp2p.md:20-26,319`)
  - **CROPS / LGPLv3 IP Policy:** Patent-unencumbered open-source requirement that led to removing the RLNC implementation (`README.md:133-141`, `broadcast/rlnc/README.md:1`)
  - **External Production SLAs / Consumer Contracts:** `Unknown` (`Unobservable from Available Evidence`; no production CL/EL consumer code exists in this repository).
- **Authoritative Provenance Sources:** None confirmed beyond the external standards above. Internal specs (`specs/001`–`004`), GoDoc comments, tests, and implementation are all internally authored (primarily by `raulk`) with substantial recent drift.

---

## 2. Active Configuration Assumptions Audited

| Parameter / Constant | Active Default / Value | Source Location | Scope |
|---|---|---|---|
| `transport.Interop()` | `maxIncomingStreams=256`, `maxIncomingUniStreams=256`, `maxStreamReceiveWindow=10 MiB`, `maxConnectionReceiveWindow=15 MiB`, `keepAlivePeriod=15s`, `classifyTimeout=5s` | `transport/config.go:35-57` | Production/interop profile |
| `transport.Shadow()` | `maxIncomingStreams=16384`, `maxIncomingUniStreams=16384`, `maxIdleTimeout=365d`, `disablePathMTUDiscovery=true`, `tracer=qlog.DefaultConnectionTracer`, `classifyTimeout=5s` | `transport/config.go:24,63-71` | Simulation profile |
| `ethp2p.Config.Effective()` | `HelloTimeout=5s`, `HeaderTimeout=5s` | `stack.go:24,83-90` | Stack connection & header timeouts |
| `control` limits | `MaxProtocols=1024`, `maxControlFrame=16 KiB`, `goAwayTimeout=1s` | `control/control.go:24,46`, `control/session.go:18` | Control handshake & teardown |
| `ethp2p` stream classification | `maxHeaderReads=4` per direction (uni/bidi) | `conn.go:21` | Per-connection header reads |
| `transport` queues & classification | `maxConnsPendingDelivery=16`, `maxStreamsPendingClassify=4`, `defaultClassifyTimeout=5s` | `transport/endpoint.go:21-24`, `transport/libp2p.go:23` | Endpoint delivery & dual-view classifier |
| `broadcast` peer/channel/session bounds | `handshakeTimeout=10s`, `openingTimeout=5s`, `chunkReadTimeout=5s`, `chunkWriteTimeout=5s`, `activeSessionTTL=5m`, `channelInboxCap=1024`, `maxParkedChunks=32`, `streamQueueCap=64`, `maxOpeningReads=8`, `maxConcurrentReads=64`, `maxOutboundChunksPerPeer=16`, `maxBroadcastFrame=1 MiB`, `maxOpeningFrame=16 KiB`, `maxChunkDataSize=1 MiB` | `broadcast/channel.go:15-20`, `broadcast/session.go:16-19`, `broadcast/peer.go:22-34`, `broadcast/peer_out.go:19`, `broadcast/wire.go:13-18` | Broadcast runtime |
| `rs.DefaultConfig()` | `DataShards=16`, `ParityShards=16`, `ChunkLen=0`, `BitmapThreshold=50`, `ForwardMultiplier=4`, `DisableBitmap=false` (`simctl` CLI overrides `bitmap_threshold=100`) | `broadcast/rs/types.go:30-37`, `sim/cli/simctl/config.py:35` | RS erasure coding strategy |

---

## 3. Six-Class Provenance & Epistemic Audit

| Evidence Class | Primary Artifacts | Epistemic Role & Authority Weight |
|---|---|---|
| **1. Implementation** | Root `ethp2p`, `identity`, `wire`, `enr`, `frame`, `control`, `transport`, `broadcast`, `broadcast/rs` | **Ground truth for current system mechanics**, NOT self-authenticating as legitimate requirements. Rapidly refactored across 15 commits on `raulk/simplify-stack` (Nov 30–Dec 1, 2026) after prior rewrites (`1a6a9f0` Oct 19, `8968ddb` Oct 21). Authorship is heavily concentrated: 107 of 116 commits are by `raulk` / `Raúl Kripalani` (plus 5 Marco Munizaga, 3 sukun, 1 Claude). |
| **2. Tests** | `*_test.go`, `e2e/*_test.go`, `internal/harness`, `internal/streamio`, `internal/queue` | **Observed runtime verification** of implemented paths at `4eac1b3`, using real `quic-go` sockets and `testing/synctest` bubbles. High **circular-provenance risk**: almost all tests were written alongside the implementation and sometimes codify unverified quirks (e.g., `control_test.go:254,304` asserting unknown protobuf field rejection; `serve_test.go:190` passing zero `transport.Config{}`). |
| **3. Documentation / ADRs / Specs** | `README.md`, `doc.go`, `transport/doc.go`, `specs/001..004.md`, `sim/README.md` | **Intended behavior & stale design history.** `specs/001`, `003`, `004` date from Mar–Apr 2026; `specs/002` was last touched Oct 21, 2026 (`8968ddb`); zero spec updates landed during the Nov 30–Dec 1 refactor. PR #27 (`1a6a9f0`) deferred `specs2/` transport/control specs that never merged, leaving GoDoc references to unlanded specs (`C-007`). |
| **4. Explicit Requirements** | External specs cited: RFC 9000, TLS 1.3, EIP-778, EIP-7870, libp2p TLS/multistream-select/`quicreuse`, LGPLv3 | **Highest independent authority** for external wire/cryptographic/IP boundaries where verified directly in code (`enr` EIP-778 test vectors at `enr/enr_test.go:20-64`, libp2p interop tests at `transport/interop_test.go:42-87`, CROPS RLNC removal at `broadcast/rlnc/README.md:1`). |
| **5. Consumer Usage** | `internal/harness/node.go`, `e2e/*.go`, `sim/node.go` | **Internal consumers only.** External Ethereum CL/EL client consumers are absent from the repo (`Unobservable from Available Evidence`), making compatibility expectations outside internal tests uncertain. |
| **6. Operational Evidence** | Commit `1a6a9f0` simnet summary, `.github/workflows/ci.yml`, `.github/workflows/shadow-smoke.yml`, `sim/configs/*.yaml` | **Synthetic benchmark & smoke evidence only.** Real-world Ethereum mainnet/testnet operation, adversarial peers, packet-loss tails, and long-lived churn remain `Unobservable from Available Evidence`. |

---

## 4. Auditable Coverage Ledger

| Subsystem / Boundary | Key Entry Points & Files | Coverage Status | Verification Basis |
|---|---|---|---|
| Node identity & secp256k1 key codec | `identity/identity.go`, `identity/identity_test.go` | `Inspected` | Read 100%; tests pass (`Observed`) |
| ENR v4 RLP codec & validation | `enr/enr.go`, `enr/entry.go`, `enr/rlp.go`, `enr/enr_test.go` | `Inspected` | Read source & tests; tests pass (`Observed`) |
| Wire headers & error code namespace | `wire/wire.go`, `wire/wire_test.go` | `Inspected` | Read 100%; tests pass (`Observed`) |
| Type-Length-Payload (TLP) framing | `frame/frame.go`, `frame/frame_test.go` | `Inspected` | Read 100%; tests pass (`Observed`) |
| Control handshake & session (`HELLO`/`GOAWAY`) | `control/control.proto`, `control/control.go`, `control/session.go`, `control/control_test.go`, `control_test.go` | `Inspected` | Read 100%; tests pass (`Observed`) |
| QUIC endpoint, TLS handshake, & libp2p coexistence | `transport/doc.go`, `transport/config.go`, `transport/cert.go`, `transport/handshake.go`, `transport/conn.go`, `transport/endpoint.go`, `transport/ethp2p.go`, `transport/libp2p.go`, `transport/errors.go`, `transport/*_test.go` | `Inspected` | Read 100% of source & core tests; tests pass (`Observed`) |
| Stack admission, duplicate tie-breaking & stream routing | `doc.go`, `stack.go`, `conn.go`, `protocol.go`, `serve.go`, `connection_test.go`, `header_test.go`, `protocol_test.go`, `delivery_test.go`, `serve_test.go`, `stack_test.go` | `Inspected` | Read 100%; tests pass (`Observed`) |
| Credit queue & context-bound stream cancellation | `internal/queue/queue.go`, `internal/streamio/streamio.go`, `internal/streamio/streamio_test.go` | `Inspected` | Read source & tests; tests pass (`Observed`) |
| Broadcast engine, channel actor, `PeerConn`, `outState`, & sessions | `broadcast/pb/broadcast.proto`, `broadcast/*.go`, `broadcast/*_test.go` | `Inspected` | Read 100% of source & key tests; tests pass (`Observed`) |
| Reed-Solomon coding, bitmap routing, & emit planner | `broadcast/rs/pb/rs.proto`, `broadcast/rs/*.go`, `broadcast/rs/*_test.go` | `Inspected` | Read 100%; tests pass (`Observed`) |
| RLNC strategy documentation | `broadcast/rlnc/README.md`, `specs/004-ec-broadcast-rlnc.md` | `Inspected` | Read 100%; implementation deleted per IP stance |
| End-to-end tests & `synctest` network harness | `e2e/*.go`, `internal/harness/harness.go`, `internal/harness/node.go`, `internal/trace/broadcast.go` | `Inspected` | Read 100% of `e2e/` & core harness; tests pass (`Observed`) |
| Specs, README, build & CI workflows | `README.md`, `specs/001..004.md`, `go.mod`, `sim/go.mod`, `mise.toml`, `buf.yaml`, `.github/workflows/*.yml` | `Inspected` | Read 100% |
| Simulation drivers, config, & Python CLI | `sim/README.md`, `sim/config.go`, `sim/node.go`, `sim/scenario.go`, `sim/driver_shadow.go`, `sim/driver_simnet.go`, `sim/host.go`, `sim/helpers.go`, `sim/observer.go`, `sim/cmd/shadow/main.go`, `sim/cli/simctl/config.py`, `sim/configs/ci-shadow-smoke.yaml` | `Partially Inspected` | Core Go simulation orchestration & config read; `sim/strategy_gossipsub.go`, `sim/collector.go`, `sim/trace_writer.go`, and remaining Python CLI/notebook files excluded from deep line audit |
| Generated protobuf bindings & `BEHAVIOUR.md` | `control/control.pb.go`, `broadcast/pb/broadcast.pb.go`, `broadcast/rs/pb/rs.pb.go`, `BEHAVIOUR.md` | `Uninspected` | `.pb.go` verified structurally via `.proto`; `BEHAVIOUR.md` explicitly excluded per user prompt |
| External CL/EL adoption, mainnet/testnet telemetry, & `specs2/` | Unlanded `specs2/`, external clients (Prysm/Lighthouse/Teku/Geth/Reth) | `Unobservable from Available Evidence` | Not present in repository or runtime environment |

---

## 5. Source-of-Truth Conflict Log (`C-001`..`C-020`)

### `C-001`: Broadcast completion signaling direction and wire error code
- **Sources in Conflict:** `specs/002-ec-broadcast.md:137-138`, `specs/002-ec-broadcast.md:323-326`, vs `broadcast/session.go:126-131`, `broadcast/peer_out.go:163-168`, `broadcast/peer.go:483-492`, `broadcast/protocol.go:33`, `broadcast/types.go:183-185`, `broadcast/protocol_test.go:54-73`.
- **Conflict:** `specs/002-ec-broadcast.md:323-326` states that a reconstructed node MUST reset its **inbound** session streams (`CancelRead`) with application error code `0x01`, while `specs/002-ec-broadcast.md:137-138` says the **opener** resets the stream. In actual code, the reconstructing node cancels its **outbound** session stream (`s.CancelWrite` via `ethp2p.CancelWrite(s, Reconstructed)`) with `wire.ProtocolCode(1)`, whose wire encoding (`value<<1 | 1`) is `0x03`, and the remote peer's `runInboundSession` reads that `RESET_STREAM` error (`0x03`) to call `handlePeerCompleted`.
- **Behavioral Impact:** External implementations following `specs/002` §5.3 (`CancelRead` / `STOP_SENDING` with `0x01`) will fail to trigger completion signaling against this implementation (or worse, `0x01` decodes as `ProtocolCode(0)`, not `Reconstructed`).

### `C-002`: RS relay routing bitmaps are dead under default configurations
- **Sources in Conflict:** `specs/003-ec-broadcast-rs.md:21-26,160-166` vs `broadcast/rs/types.go:34`, `broadcast/rs/strategy.go:245-252,379-388`, `broadcast/session.go:317-336`, `broadcast/out_state.go:284-295`, `broadcast/peer_out.go:163-168,234-252`, `sim/cli/simctl/config.py:35`.
- **Conflict:** `specs/003` claims bitmap routing mitigates the coupon collector tail once `BitmapThreshold` (default 50%) is crossed. However, under default rate-1/2 RS (`DataShards=16`, `ParityShards=16`, `totalChunks=32`), 50% of `32` is `16 = DataShards` (`simctl` even defaults `bitmap_threshold=100`). At the 16th accepted shard, `TakeChunk` returns `complete=true`, `acceptChunk` queues `closeSessionStream` (`closeStream=true`), and `drainPolls()` runs `PollRouting(false)` *before* `PollChunks()`, placing `routing` on `outState`. Yet `outState.nextCtrl()` executes **Phase 5 (`peerCloseStream`) strictly before Phase 6 (`peerSendRouting`)**, so `runCtrlWriter` runs `CancelWrite(s, Reconstructed)` and deletes `sessions[key]` before `handleSendRoutingUpdate` ever runs, dropping the routing update silently!
- **Behavioral Impact:** Under `rs.DefaultConfig()` (and `simctl`'s `100` threshold), RS relays emit **zero** routing bitmaps for the entire session; only the origin emits its initial all-1s bitmap in `OPEN`.

### `C-003`: RS `ChunkSent` wipes peer inventory bit even on `ErrChunkCancelled`
- **Sources in Conflict:** `broadcast/rs/strategy.go:312-319`, `broadcast/session.go:358-385`, `broadcast/rs/strategy.go:209-224`, `broadcast/rs/strategy_test.go:141-168`.
- **Conflict:** When `RoutingUpdate` reveals a peer already holds an in-flight shard, `session.handleRoutingUpdate` cancels the queued send in `outState` and calls `s.strategy.ChunkSent(peer, handle, ErrChunkCancelled)`. However, `rs.strategy.ChunkSent` unconditionally runs `ps.bitmap.Unset(idx)` whenever `err != nil`, erasing the bit `RoutingUpdate` just OR-merged into `ps.bitmap`! `broadcast/rs/strategy_test.go:141-168` tests `RoutingUpdate` directly without feeding its returned handles to `ChunkSent`.
- **Behavioral Impact:** Whenever bitmap routing *is* enabled (e.g., `BitmapThreshold < 50`), cancelling an in-flight chunk upon receiving a peer's bitmap erases knowledge that the peer has that shard, enabling redundant re-allocation on the next `PollChunks()`.

### `C-004`: Missing 25ms periodic RS routing timer
- **Sources in Conflict:** `specs/003-ec-broadcast-rs.md:170-171` vs `broadcast/rs/strategy.go`, `broadcast/session.go`.
- **Conflict:** `specs/003` states routing updates are also sent every 25ms during development; no timer or periodic polling exists in `broadcast/rs` or `broadcast/session.go`.
- **Behavioral Impact:** Routing state changes propagate solely on `AttachPeer` and dirty `PollRouting(false)` after `drainPolls()` (subject to `C-002`).

### `C-005`: Vision transport capabilities vs minimal QUIC v1 implementation
- **Sources in Conflict:** `README.md:17,48-56`, `specs/001-ethp2p.md:35,88-120` vs `transport/handshake.go:67`, `transport/config.go:79-92`, `transport/doc.go:9-12,119-120`.
- **Conflict:** `README.md` and `specs/001` mandate TLS 1.3 + ECH, 0-RTT resumption, BBRv3/Prague CC, stream prioritization, pacing/flow-control feedback, Multipath QUIC, MASQUE, datagrams, and TCP/QMux fallback. The implementation explicitly disables session tickets (`SessionTicketsDisabled: true`, preventing 0-RTT), pins QUIC v1 only, omits ECH/BBRv3/Prague/Multipath/MASQUE/TCP-QMux/prioritization/flow-control feedback, and negotiates QUIC datagrams without exposing any API to send/receive them.
- **Behavioral Impact:** `ethp2p` currently acts strictly as a QUIC v1 stream-multiplexing layer without privacy transport primitives, 0-RTT connection warming, or fallback transport.

### `C-006`: Semantic clash over the term "Control"
- **Sources in Conflict:** `specs/001-ethp2p.md:39,55,315-344`, `README.md:21,99-108` vs `control/control.go`, `control/session.go`, `control/control.proto`.
- **Conflict:** Architecture docs define the "Control" layer as an EL/CL slot-phase traffic shaper, duty scheduler, and circuit breaker. The implemented `control` package is solely the per-connection protocol-0 wire handshake (`HELLO`/`GOAWAY`).
- **Behavioral Impact:** Risk of architectural confusion when assessing "Control" readiness or adding slot-phase scheduling later.

### `C-007`: Missing `specs2/` specifications referenced as authoritative by GoDoc
- **Sources in Conflict:** `doc.go:34-51`, `transport/doc.go:14-27,104-105,120`, commit `1a6a9f0` vs repository file tree (`specs/`).
- **Conflict:** `transport/doc.go` explicitly claims to implement "the transport specs (QUIC and TLS, streams, connection lifecycle, libp2p compatibility)" and defers datagrams to "the Datagrams spec", while commit `1a6a9f0` noted `specs2/` would land in a separate docs PR. No `specs2/` directory exists.
- **Behavioral Impact:** Every behavior in `transport`, `control`, `wire`, `frame`, and `ethp2p` Stack lacks an external or reviewed written specification (`Assumed` provenance unless tied to external standards).

### `C-008`: Pre-handshake stream parking cap contradicts "no separate limit" spec
- **Sources in Conflict:** `specs/002-ec-broadcast.md:225-228` vs `broadcast/peer.go:24,57,86,358-362`, `broadcast/peer_in_test.go:127-146`.
- **Conflict:** `specs/002` states streams arriving before `HANDSHAKE` MUST be held and their count is bounded only by QUIC stream credit ("not by a separate limit"). Code enforces `earlySem` with capacity `streamQueueCap = 64` and rejects the 65th pre-handshake stream (`CancelRead(s, wire.Unspecified)`).
- **Behavioral Impact:** Under `Shadow()` (`maxIncomingUniStreams = 16384`) or `Interop()` (`256`), a peer sending >64 streams concurrently with a delayed `HANDSHAKE` gets its excess streams silently dropped (`Unspecified`) rather than parked by QUIC credit.

### `C-009`: `Strategy`, `Scheme`, and Protobuf schema drift from `specs/002`
- **Sources in Conflict:** `specs/002-ec-broadcast.md:261,341,501-504,550-653` vs `broadcast/pb/broadcast.proto:33,57`, `broadcast/types.go:159-286`, commit `c410618`.
- **Conflict:** `specs/002` specifies `message_id` in `Sess.Open`/`Chunk.Header`, `AttachPeer(PeerID, *PeerSessionStats)`, `Work() <-chan struct{}`, and `Scheme[CI, R, P]`. Code uses proto field `object_id`, `AttachPeer(identity.PeerID)` (no RTT/stats), no `Work()` channel, and `Scheme[CI, R]` (opaque `[]byte` preambles).
- **Behavioral Impact:** Broadcast strategies cannot receive peer RTT/latency tier signals (documented in `specs/001:234-240`) or produce chunks asynchronously via `Strategy` without rewriting the `Strategy` interface.

### `C-010`: RLNC documented as supported/implemented but removed from codebase
- **Sources in Conflict:** `README.md:19,34`, `specs/002-ec-broadcast.md:35,453`, `specs/004-ec-broadcast-rlnc.md:3`, `sim/README.md:80-81,195-201`, `sim/configs/*rlnc*.yaml` vs `broadcast/rlnc/README.md:1`, `sim/config.go:83-91`, `sim/cli/simctl/config.py:21`.
- **Conflict:** Docs and 5 shipped `sim/configs/*.yaml` files still reference `RLNC` / `RLNC-ChunkLen`, while all RLNC code was removed due to patent encumbrance and `sim` rejects any strategy other than `"RS"` or `"gossipsub"`.
- **Behavioral Impact:** Shipped RLNC YAML benchmarks fail validation; `Strategy` generalization (`DedupKey`, `VerifyChunk`/`Verified()`, `NewCI`/`NewR`) currently exists for a single remaining coding scheme (`RS`).

### `C-011`: Application-driven slot disposal vs hardcoded 5-minute TTL
- **Sources in Conflict:** `specs/002-ec-broadcast.md:59-60,77-82,706-709`, `broadcast/types.go:48` vs `broadcast/channel.go:19,134,306,482-497`.
- **Conflict:** `specs/002` motivates explicit session disposal so Ethereum slot messages do not leak into the next slot (6s or 12s). In code, there is no application `Dispose`/`CancelSession` API, `MessageID` is an unstructured string, and sessions/parked groups live up to `activeSessionTTL = 5 * time.Minute`.
- **Behavioral Impact:** Stale or unfinished slot sessions and parked chunk streams persist for up to 5 minutes (~25–50 Ethereum slots).

### `C-012`: "Privacy by default" vs direct origin identity leak in `OPEN`
- **Sources in Conflict:** `README.md:3`, `specs/001-ethp2p.md:4-5,265-295` vs `broadcast/session.go:409-419`, `broadcast/rs/strategy.go:91`.
- **Conflict:** Architecture declares "privacy by default", yet `session.handlePeerAttached` explicitly calls `PollRouting(true)` and embeds an all-ones RS bitmap in `Sess_Open.initial_update` (explicitly flagged in `TODO` at `broadcast/session.go:411-414`), immediately revealing to direct peers that the sender is the origin publisher.
- **Behavioral Impact:** Direct peers can trivialize proposer/attester origin deanonymization from the first `OPEN` frame.

### `C-013`: Zero `transport.Config{}` declared unusable but used in tests
- **Sources in Conflict:** `transport/config.go:18` vs `serve_test.go:190` and `transport/libp2p.go:249-260`.
- **Conflict:** `transport/config.go:18` states "The zero Config is not usable; construct one with Interop or Shadow", yet `serve_test.go:190` constructs an endpoint with `transport.Config{}`. Because `quicConfig()` passes zeros to `quic-go` (which fills defaults) and `serve_test.go:190` runs pure-ethp2p, it succeeds—whereas in dual-view mode `classifyTimeout == 0` would set an immediately expired `time.Now()` read deadline on every bidirectional stream!
- **Behavioral Impact:** Silent footgun for callers constructing `transport.Config{}` with `Endpoint.Libp2p()` enabled.

### `C-014`: Teardown ordering inconsistencies across documentation, harness, and simulation
- **Sources in Conflict:** `doc.go:65-67`, `transport/doc.go:60-65` vs `internal/harness/node.go:110-128`, `sim/node.go:66-78`.
- **Conflict:** `doc.go` and `transport/doc.go` mandate: cancel app loops → `Stack.Close` → libp2p host/listener → `Endpoint.Close` → `PacketConn.Close`. `internal/harness/node.go` instead disconnects links, closes libp2p conns & listener *before* `Stack.Close()`, stops channels & `Engine.Close()`, closes `Endpoint` and `PacketConn`, and *then* calls `nd.wg.Wait()` (`Serve` loops). `sim/node.go` stops `Stack` → `Channel` → `Engine` → `Endpoint` → `PacketConn` → `wg.Wait()`.
- **Behavioral Impact:** Calling `wg.Wait()` after `Stack.Close()` and `Endpoint.Close()` leaves teardown sequencing fragile; violating `Stack.Close()` before `libListener.Close()` flips which side sends `CONNECTION_CLOSE` vs `GOAWAY`.

### `C-015`: RS `ChunkLen > 0` omits Leopard-RS 64-byte alignment
- **Sources in Conflict:** `specs/003-ec-broadcast-rs.md:236` vs `broadcast/rs/types.go:130-143`.
- **Conflict:** `initPreamble` aligns `chunkLen` to a multiple of 64 bytes when `TotalChunks() >= 256` ONLY in the `chunkLen == 0` branch (`broadcast/rs/types.go:137-139`), skipping alignment in the `chunkLen > 0` branch (`broadcast/rs/types.go:140-143`). `klauspost/reedsolomon` Leopard-RS (>=256 total shards) requires 64-byte-aligned shard sizes.
- **Behavioral Impact:** Large messages with non-64-byte-multiple `ChunkLen` when `TotalChunks() >= 256` fail inside `enc.Encode` (`Statically Inferred` from `broadcast/rs/types.go:134-143`).

### `C-016`: RS `HaveChunk` misclassifies negative/out-of-range shard indices as `VerdictRedundant`
- **Sources in Conflict:** `broadcast/rs/strategy.go:127-133` vs `broadcast/rs/strategy.go:161-166`, `broadcast/session.go:184-188`.
- **Conflict:** `HaveChunk` returns `true` for `idx < 0 || idx >= s.totalChunks`, so `session.enqueueOrStartRead` short-circuits before reading/verifying and emits `OnChunkRcvd(..., VerdictRedundant)` with `Redundant` (`0x05`) instead of letting `VerifyChunk` classify out-of-range indices as `VerdictInvalid`.
- **Behavioral Impact:** Malicious peers sending out-of-range shard indices in `Chunk_Header` look like benign duplicate traffic in metrics (`Observer`) instead of invalid chunks.

### `C-017`: `runInboundSession` reads up to 1 MiB `PREAMBLE` before checking channel subscription
- **Sources in Conflict:** `specs/002-ec-broadcast.md:287-292` vs `broadcast/peer.go:403-433`, `broadcast/wire.go:60`.
- **Conflict:** `specs/002` explains `OPEN` is kept under 16 KiB so receivers validate channel subscription before reading the larger `PREAMBLE`. However, `PeerConn.runInboundSession` (`broadcast/peer.go:404-425`) reads `PREAMBLE` via `readFrame(..., maxBroadcastFrame)` (up to 1 MiB) *before* checking `p.lookupChannel(channelID)`. Contrast `CHUNK_HEADER` (`broadcast/peer.go:385-390`), which checks `lookupChannel` immediately after the 16 KiB header.
- **Behavioral Impact:** A remote peer can force up to 1 MiB × 64 (`sessionSem`) = 64 MiB of unsubscribed preamble allocations per peer before subscription rejection.

### `C-018`: Relay session drops mid-`Decode()` if all peers disconnect
- **Sources in Conflict:** `specs/002-ec-broadcast.md:458-473` vs `broadcast/session.go:464-477`, `broadcast/channel.go:255-264,356-359`.
- **Conflict:** `specs/002` §7.4 states completeness is monotonic and triggers decode delivery to the application. However, `session.idle()` (`broadcast/session.go:468-470`) returns `len(s.peers) == 0` whenever `s.stage < stageReconstructed`, which includes `stageDecoding`. If the last attached peer drops or unsubscribes while the background `Decode()` goroutine is running, `disposeIfIdle` calls `disposeSession`, cancels `sessCtx`, and deletes `tr.sessions[messageID]`—silently discarding the `channelDecoded` result!
- **Behavioral Impact:** A relay that has already collected `k` valid shards and signalled `Reconstructed` can drop local delivery under concurrent peer churn.

### `C-019`: Wildcard bind & ENR validity divergence
- **Sources in Conflict:** `sim/driver_shadow.go:28-30` vs `stack.go:187-208`, `serve_test.go:180-209`.
- **Conflict:** `sim/driver_shadow.go:28-30` avoids wildcard bind claiming `localENR` rejects unspecified addresses; in reality `stack.go:198-205` skips `EntryIP`/`EntryIP6` for unspecified addresses and signs an ENR containing only `quic`/`quic6` (so `Start()` succeeds, as tested in `serve_test.go`, but `Record.QUIC()` returns empty slice `nil`).
- **Behavioral Impact:** Nodes binding wildcard sockets without explicit external `Config.ENR` silently advertise non-dialable records in `HELLO`.

### `C-020`: Stale Go version and `GOEXPERIMENT=synctest` docs
- **Sources in Conflict:** `sim/README.md:8,208,211,246` vs `go.mod:3`, `sim/go.mod:3`, `.github/workflows/ci.yml:28,53-96`.
- **Conflict:** `sim/README.md` specifies `Go 1.25+` and `GOEXPERIMENT=synctest`, while the project targets `go 1.27.0` where `testing/synctest` is standard without experiment flags.
- **Behavioral Impact:** Misleads contributors debugging `simnet` test execution.
