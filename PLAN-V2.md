# ethp2p v2 — Self-Contained Architecture & Build Specification

## 0. Document Contract

This document is the **sole, self-contained specification** for rebuilding `ethp2p` v2 from scratch on a clean branch while transplanting selected leaf packages, the stock `go-libp2p` adapter, and the simulator.

**Rules for executing agents:**
1. **Treat every `MUST`, `MUST NOT`, type signature, wire layout, constant, and test case in this document as binding.** Do not invent extra packages, exported symbols, config knobs, generic parameters, or compatibility shims not listed here.
2. **Zero backwards compatibility** with v1 wire protocols or v1 Go APIs. Delete all superseded v1 files completely; never wrap v1 internals behind a v2 facade.
3. **Stop and report a blocker** if any requirement here conflicts with a dependency API, compiler error, or benchmark finding. Never silently relax an invariant, disable a check, or weaken a test to make a phase pass.
4. **Toolchain & dependency versions (pinned across all modules):**
   - Go: `1.27.0` (idiomatic Go 1.27: `sync.WaitGroup.Go`, `errors.AsType`, `cmp.Or`, `slices`, `maps`, `bytes.Clone`, generic methods where used in `enr`).
   - `github.com/quic-go/quic-go`: `v0.64.1` (all three `go.mod` files).
   - `github.com/libp2p/go-libp2p`: `v0.51.0` stock upstream release (ONLY in `compat/libp2p/go.mod` and `sim/go.mod`; **NEVER** a fork, **NEVER** in root `go.mod`).

---

## 1. Architectural Guardrails & Anti-Gaming Rules

Agents naturally optimize for passing tests quickly. Every rule below explicitly closes a shortcut that would corrupt the intended design. A phase **FAILS** review if any guardrail is violated, even if `go test` passes.

### 1.1 Hard Structural Invariants (MUST)

| ID | Invariant | Mechanical Verification / Falsifier |
|---|---|---|
| **G1** | **Single physical QUIC connection shared with stock `go-libp2p`.** In dual mode, ethp2p and `go-libp2p` MUST multiplex streams on the **same `*quic.Conn`** (never two separate QUIC connections to the same peer). | `compat/libp2p` test verifies ethp2p stream traffic and stock `go-libp2p` stream traffic share identical local/remote `UDPAddr` and QUIC connection pointer/TLS handshake count (1 handshake, 1 connection). |
| **G2** | **Asymmetric fate sharing.** Closing an ethp2p connection closes the physical QUIC connection. Closing the `go-libp2p` view (`Libp2pConn.CloseWithError`) MUST close only the libp2p view and MUST NOT close the physical QUIC connection or disrupt active ethp2p streams. No `GOAWAY` protocol exists. | `compat/libp2p` test closes the `go-libp2p` `network.Conn` (trim) and proves an active ethp2p stream on the same connection continues exchanging data; then closes ethp2p and proves the `go-libp2p` view observes closure. |
| **G3** | **Post-admission libp2p publication & ALPN-time capacity decline.** On a negotiated dual connection, the libp2p view MUST NOT be delivered to `Libp2pListener.Accept` until native `HELLO` + `Admission` succeed (`Conn.ReleaseLibp2p()`). If native admission denies the peer, the physical connection closes before libp2p ever sees it. When native is at `MaxPeers`, `Endpoint.SetNativeAtCapacity(true)` causes inbound handshakes and libp2p dials to negotiate plain `"libp2p"` so libp2p keeps working unaffected. | Dedicated tests: (a) native `Admit` denies peer -> libp2p listener receives nothing; (b) native reaches `MaxPeers` -> new peer connects with ALPN `"libp2p"`, libp2p succeeds while native never sees it. |
| **G4** | **Zero `go-libp2p` and zero `simnet` in root `go.mod`.** Root module direct dependencies are limited to `quic-go`, `secp256k1`, `reedsolomon`, `x/crypto`, and `protobuf`. | `grep -E 'libp2p|simnet' go.mod` MUST return exit code 1 (no matches). |
| **G5** | **Passive core stack.** `ethp2p.Stack` MUST NOT run autonomous accept loops, autonomous dial/retry loops, peer scoring, backoff timers, or discovery (`discv5`). All connection policy lives in the caller (or opt-in helpers `Serve` / `DialRecord`). | Code audit: `ethp2p.NewStack` spawns 0 goroutines; no retry/backoff timers or `discv5` imports exist in root `ethp2p` or `transport`. |
| **G6** | **Pre-allocation adversarial bounds & admission before body reads.** Every untrusted network input MUST check fixed length bounds and local topic interest / `Admit` *before* allocating payload buffers or running expensive decode/verify work. | Negative tests send oversized frames, unknown topics, invalid shard geometry (`k=0`, `n>max`, `objLen` mismatch), and rejected `Offer`s; verify immediate reset/rejection without reading payload or creating session state. |
| **G7** | **Strict single-goroutine actor ownership per `broadcast.Topic`.** All mutable topic state (members, sessions, `Session` calls `Wants`/`Add`/`Next`/`Sent`/`Detach`, delivery queue state) MUST be owned exclusively by the topic's single actor goroutine with zero mutexes inside `Session`. Heavy work (`Admit`, `Encode`, `Verify`, `Decode`, QUIC I/O) MUST run off-actor on bounded workers, with completions fenced by `(sessionID, connID)`. | `go test -race` passes under high concurrency; code audit confirms zero `sync.Mutex` inside `broadcast/rs` or `broadcast/whole` and zero blocking QUIC I/O or `Admit` calls inside `Topic.run()`. |
| **G8** | **Zero silent drops on `Topic.Receive` and bounded memory.** `Topic.Receive(ctx)` returns `*Delivery` from a bounded queue (`MaxPending`, `MaxBytes`). At capacity, new inbound offers MUST be refused observably (incrementing a counter), NEVER silently dropping an already-decoded object. | Test fills `MaxPending` without calling `Receive`, sends another object, verifies first `MaxPending` objects are delivered intact and overflow is counted + refused (never dropped silently). |
| **G9** | **No unauthenticated cut-through relaying.** Under `Relay == AfterValidation`, a relay MUST NOT transmit any piece or full object to any peer until the application calls `Delivery.Accept()`. Under `Relay == VerifiedCutThrough`, a relay MUST NOT accept or forward any piece unless `Admit` accepted the manifest+evidence AND `Session.Verify` passed for that piece. | Test with `AfterValidation` holds `Delivery` unresolved and proves 0 outbound data streams leave the relay until `Accept()` is called. Test with `VerifiedCutThrough` sends a tampered shard and proves it is rejected and never forwarded. |
| **G10** | **Clean, leak-free shutdown.** Every spawned goroutine MUST be tracked by a `sync.WaitGroup` and joined before `Close()` returns. Closing `Engine`, `Stack`, `host`, and `Endpoint` in consumer-first order (or `Stack` before `Engine`) MUST return cleanly without deadlock or goroutine leak. | Shutdown tests check both close orders under `-race` and verify goroutine count returns to baseline after `Close()`. |

### 1.2 Explicit Prohibitions (MUST NOT — Anti-Gaming Checklist)

Agents **MUST NOT**:
1. **Wrap v1 code instead of replacing it.** When Phase 2/3 completes, `control/`, `internal/streamio/`, `internal/harness/`, `broadcast/out_state.go`, `broadcast/pb/`, `broadcast/rs/pb/`, and `PendingConn` MUST NOT exist in the repository.
2. **Add `Stack.Start()`, `PendingConn`, `Channel[CI, R]` generics, or `GOAWAY` back.**
3. **Assert exact wire error codes on concurrent cancel/deadline/reset races.** Only the normative error codes in §3.2 are tested, and only in deterministic single-cause scenarios. Do NOT build `streamio.Do` cancel-synchronization wrappers.
4. **Game the LoC target** by compacting code onto unreadable single lines, omitting `gofmt`, stripping doc comments on exported symbols, deleting tests, or moving logic into generated `.pb.go` files. All Go code MUST pass `gofmt -s` and `go vet`.
5. **Game the Phase 1 wire bake-off** by:
   - running candidates with different outbound stream concurrency limits,
   - omitting Merkle/hash verification or signature verification cost from coded candidates,
   - running `AfterValidation` topics in cut-through mode,
   - omitting missed deliveries from reported latency/delivery tables, or
   - using in-memory pipes instead of real QUIC over `Simnet`/`Shadow`.
6. **Hold any lock across network I/O, user callbacks (`Admit`, `OnFault`), or blocking channel sends.**
7. **Use `time.Sleep` for synchronization in unit tests** (use channels, barriers, or `testing/synctest`).
8. **Use `slog` inside library hot paths** (delivery drops, stream errors, etc. — report via `Stats()`, errors, `Observer`, or `OnFault`).

### 1.3 Mechanical Guardrail Check Script

Every phase verifier MUST run the following checks (in addition to `go test -race`):

```bash
# 1. Formatting & static checks
test -z "$(gofmt -s -l .)"
go vet ./...
(cd compat/libp2p && go vet ./...)
(cd sim && go vet ./...)

# 2. Root module dependency purity (G4)
! grep -qE 'go-libp2p|marcopolo/simnet' go.mod

# 3. Forbidden legacy packages/files absent (after Phase 2/3)
# Phase 2+:
test ! -d control && test ! -d internal/streamio
# Phase 3+:
test ! -d internal/harness && test ! -f broadcast/out_state.go

# 4. Import DAG enforcement (run from repo root)
go list -f '{{.ImportPath}} -> {{.Imports}}' ./...

# 5. Race test suites across all 3 modules
go test -race -count=1 ./...
(cd compat/libp2p && go test -race -count=1 ./...)
(cd sim && go test -race -count=1 ./...)
```

---

## 2. Module Boundaries, Layering & Target Codebase Structure

### 2.1 Allowed Dependency DAG (Strict)

```text
identity ──┐
wire     ──┼──► transport ──► ethp2p (root) ──► broadcast ──► broadcast/rs
frame    ──┤        ▲                                     ├──► broadcast/whole
enr      ──┘        │                                     └──► (out-of-tree RLNC)
   │                │
   ├──► discv5      ├──► compat/libp2p (separate go.mod, stock go-libp2p v0.51.0)
   │   (external    └──► sim           (separate go.mod, Shadow / Simnet / gossipsub)
   │    sibling)
   └──► peering (future, above ethp2p + discv5)
```

| Package | Allowed Internal Imports | Allowed External Imports (non-stdlib) | Forbidden Imports |
|---|---|---|---|
| `identity` | *(none)* | `secp256k1/v4`, `protobuf/encoding/protowire` | all other packages |
| `wire` | *(none)* | *(none — stdlib only)* | all other packages |
| `frame` | *(none)* | *(none — stdlib only)* | all other packages |
| `enr` | `identity` | `x/crypto/sha3` | `transport`, `ethp2p`, `broadcast`, `quic-go` |
| `transport` | `identity`, `wire` | `quic-go` | `enr`, `frame`, `ethp2p`, `broadcast`, `go-libp2p` |
| `ethp2p` (root) | `identity`, `enr`, `wire`, `frame`, `transport` | `quic-go`, `protobuf` (or `protowire`) | `broadcast`, `go-libp2p`, `simnet` |
| `broadcast` | `identity`, `wire`, `frame`, `ethp2p` | `quic-go` | `broadcast/rs`, `broadcast/whole`, `transport`, `go-libp2p` |
| `broadcast/whole` | `broadcast` | *(none — stdlib only)* | `ethp2p`, `transport`, `quic-go`, `broadcast/rs` |
| `broadcast/rs` | `broadcast` | `klauspost/reedsolomon` | `ethp2p`, `transport`, `quic-go`, `broadcast/whole` |
| `compat/libp2p` | `identity`, `transport` | `go-libp2p v0.51.0`, `multiaddr`, `quic-go v0.64.1` | `ethp2p`, `broadcast`, `enr` |
| `sim` | `identity`, `enr`, `transport`, `ethp2p`, `broadcast`, `broadcast/whole`, `broadcast/rs` | `simnet`, `go-libp2p`, `go-libp2p-pubsub`, `quic-go`, `yaml.v3` | *(separate module)* |

**Note on `broadcast` -> `broadcast/rs` / `broadcast/whole`:** `broadcast` MUST NEVER import any concrete scheme package (except in `*_test.go` if needed).

### 2.2 Target File Tree & Production LoC Envelopes

Target total for core + `compat/libp2p` (excluding `sim/` and generated code): **~4,400–4,900 production Go lines**. Envelopes below are sanity guardrails (exceeding any package envelope by >25% requires coordinator review before merge).

```text
/data/ethp2p/
├── LICENSE-APACHE                 # Apache-2.0 (dual license)
├── LICENSE-MIT                    # MIT (dual license)
├── go.mod                         # Go 1.27.0; 5 direct deps max (no libp2p, no simnet)
├── mise.toml                      # Build/test/lint/sim tasks updated for v2 layout
│
├── identity/                      # [TRANSPLANT, ~170 LoC]
│   └── identity.go                #   secp256k1 PrivKey, PubKey, PeerID, Sign/Verify, SignHash/VerifyHash
├── enr/                           # [TRANSPLANT + TIGHTEN, ~620 LoC]
│   ├── enr.go                     #   Immutable Record; MUST bytes.Clone on Decode & Encode
│   ├── entry.go                   #   EntryIP/IP6/QUIC/QUIC6/ID/Secp256k1 + NEW EntryEthp2p
│   └── rlp.go                     #   Canonical strict RLP codec
├── wire/                          # [TRANSPLANT, ~160 LoC]
│   └── wire.go                    #   Protocol uvarint headers + coarse Code namespace
├── frame/                         # [TRANSPLANT, ~110 LoC]
│   └── frame.go                   #   Minimal-uvarint TLP framing (Append, AppendHead, Read, ReadLimit)
│
├── transport/                     # [REBUILD, target 700–950 LoC]
│   ├── cert.go                    #   secp256k1 <-> X.509 P-256 TLS 1.3 cert issuance
│   ├── config.go                  #   Config, Interop(), Shadow(), ALPN profile selection
│   ├── handshake.go               #   Mutual TLS 1.3 verify, ALPN selection + capacity decline
│   ├── errors.go                  #   ErrBidiDisabled, ErrDialLegacyPeer, ErrConnClosed, ErrClosed, ConnClosedError
│   ├── endpoint.go                #   Endpoint, NewEndpoint, Start, Close, Dial, SetNativeAtCapacity
│   ├── conn.go                    #   Conn, raw *quic.Conn ops, ReleaseLibp2p(), CloseWithCode, Stats
│   ├── dual.go                    #   Asymmetric Libp2pConn/Libp2pListener views + direction routing
│   └── prefix.go                  #   Isolated 0x13 bidi prefix classifier (used ONLY on AlpnEthp2pPrefix)
│
├── compat/libp2p/                 # [TRANSPLANT + EXTEND, separate go.mod, ~480 LoC]
│   ├── go.mod                     #   go-libp2p v0.51.0, quic-go v0.64.1, replace ethp2p => ../..
│   ├── endpoint.go                #   NEW: NewEndpoint(key, pc, cfg) -> (*transport.Endpoint, libp2p.Option, error)
│   ├── transport.go               #   Stock tpt.Transport backed by transport.Libp2pTransport
│   ├── listener.go                #   Stock tpt.Listener backed by transport.Libp2pListener
│   ├── conn.go                    #   Stock tpt.CapableConn backed by transport.Libp2pConn
│   ├── stream.go                  #   network.MuxedStream wrapper around *quic.Stream
│   └── interop_test.go            #   Live stock go-libp2p interop suite
│
├── (root package ethp2p)          # [REBUILD, target 750–950 LoC; replaces stack + control]
│   ├── doc.go                     #   Package contract & shutdown ordering
│   ├── stack.go                   #   Stack, NewStack, Register, SetLocalRecord, Accept, Disconnect, Peers, Stats, Close
│   ├── serve.go                   #   Bounded concurrent Serve(ctx, stack, ServeOptions)
│   ├── dial.go                    #   Stack.Dial + coalescing single-flight DialRecord
│   ├── hello.go                   #   HELLO + FIN handshake (~90 LoC; no GOAWAY; ignores unknown proto3 fields)
│   ├── conn.go                    #   Per-connection stream dispatcher, ConnID generation, duplicate tie-break
│   ├── datagram.go                #   RFC 9221 protocol-prefixed datagram send + bounded drop-on-overflow ring
│   └── peer.go                    #   Registration.AcceptPeer, Peer stream & datagram ops, route-only Peer.Stop
│
├── broadcast/                     # [REBUILD AFTER PHASE 1, target 900–1,250 LoC]
│   ├── engine.go                  #   Engine, New(stack, Limits), Join(topic, TopicConfig), Close
│   ├── topic.go                   #   Single-goroutine Topic actor: Publish, Receive, Retire, Peers, Stats, Close
│   ├── delivery.go                #   Bounded pending-delivery queue + Delivery (Accept/Reject/Ignore + expiry)
│   ├── peer.go                    #   Peer control (SUB/UNSUB), inbound stream/datagram reader, concurrent outbound workers
│   ├── scheme.go                  #   Non-generic Scheme, Session, Routing, Manifest, Piece, Verdict, SendResult
│   ├── wire.go                    #   Phase 1 winning wire framing & hard bounds
│   ├── observer.go                #   Stats, Fault, FaultKind, typed non-blocking Observer
│   ├── whole/                     # [REBUILD, ~100 LoC]
│   │   └── whole.go               #   Whole-object Scheme (k=1, n=1 baseline)
│   └── rs/                        # [REBUILD, ~350 LoC]
│       ├── rs.go                  #   Reed-Solomon Scheme + Session (Merkle-verified shards, monotonic peer inventory)
│       └── merkle.go              #   Domain-separated SHA-256 Merkle tree & O(log n) inclusion proof
│
├── e2e/                           # Focused black-box end-to-end tests
├── specs/                         # Modular CC0 specs synced 1:1 with v2 (from origin/raulk/site layout)
└── sim/                           # [TRANSPLANT + sim-fixes, separate go.mod] Shadow/Simnet/gossipsub + bake-off
```

### 2.3 Legacy Files & Packages That MUST Be Deleted

- Delete in Phase 2: `control/`, `internal/streamio/`, `internal/queue/` (if unneeded; a 30-line internal ring inside `transport` or `ethp2p` avoids an extra package), `transport/ethp2p.go` (fold thin dial/accept onto `Endpoint`), `transport/export_test.go`, `header_test.go`, `delivery_test.go`, `control_test.go`.
- Delete in Phase 3: `internal/harness/`, `internal/trace/` (fold any sim-needed trace events cleanly into `sim/` or `broadcast/observer.go`), `broadcast/out_state.go`, `broadcast/peer_out.go`, `broadcast/events.go`, `broadcast/pb/`, `broadcast/rs/pb/`, `broadcast/rs/bitmap.go`, `broadcast/rs/emit.go`, `BEHAVIOUR.md`, `archaeology/`.

---

## 3. Wire Protocols & Hard Bounds

### 3.1 ALPN Profiles & TLS 1.3 Handshake

Three ALPN strings exist (clean break from legacy `"ethp2p_0"`):

| Constant | ALPN String | Meaning |
|---|---|---|
| `transport.AlpnEthp2pPrefix` | `"ethp2p_0p"` | Dual or native connection; bidirectional streams classified by first byte (`0x13` = libp2p multistream-select, else ethp2p header). |
| `transport.AlpnEthp2pDir` | `"ethp2p_0d"` | Dual or native connection; all unidirectional streams belong to ethp2p, all bidirectional streams belong to libp2p (`OpenStream`/`AcceptStream` on ethp2p return `ErrBidiDisabled`). |
| `transport.AlpnLibp2p` | `"libp2p"` | Stock `go-libp2p` connection only; native ethp2p never sees it. |

**ALPN Offer Rules:**
1. **Default profile preference** in `transport.Config`: `[AlpnEthp2pPrefix, AlpnEthp2pDir]` (configurable via `Config.WithProfiles(profiles ...Profile)`; e.g., direction-only deployment passes `ProfileDirection`).
2. **Pure ethp2p endpoint** (libp2p NOT wired): offers only configured ethp2p ALPN(s), never `AlpnLibp2p`.
3. **Dual endpoint, native NOT at capacity:** offers configured ethp2p ALPN(s) followed by `AlpnLibp2p`. Both inbound accept and outbound libp2p dials use this list so either side dialing establishes a shared connection.
4. **Dual endpoint, native AT capacity (`SetNativeAtCapacity(true)`):** offers **`[AlpnLibp2p]` ONLY** for inbound handshakes and libp2p-initiated dials. Native `Endpoint.Dial` still offers ethp2p ALPN(s) (the app explicitly chose to dial).
5. **TLS 1.3 parameters (invariant, non-overridable by callers):**
   - `MinVersion: tls.VersionTLS13`, `ClientAuth: tls.RequireAnyClientCert`, `InsecureSkipVerify: true` (custom `VerifyPeerCertificate` performs full verification), `SessionTicketsDisabled: true`.
   - Self-signed ephemeral P-256 X.509 cert carrying `OID 1.3.6.1.4.1.53594.1.1` with ASN.1 `SEQUENCE { pubKey OCTET STRING, signature OCTET STRING }` where `signature = identityKey.Sign("libp2p-tls-handshake:" || pkixDER(certPubKey))`.
   - QUIC config invariants: `Versions: []quic.Version{quic.Version1}`, `EnableDatagrams: true`, `EnableStreamResetPartialDelivery: true`.
   - Stateless reset key derived deterministically via `HKDF-SHA256(key.Bytes(), nil, "ethp2p stateless reset", 32)`.

### 3.2 Stream Headers, Framing & Normative Error Codes

- **Stream header (`wire`):** single minimal uvarint `Protocol` (max 5 bytes). Protocol `0` is Control (`HELLO`); protocol `1` is Broadcast; protocol `19` (`0x13`) is reserved (`wire.ReservedProtocol = 19`) while `AlpnEthp2pPrefix` is supported.
- **TLP framing (`frame`):** `minimal_uvarint(type) || minimal_uvarint(length) || payload[length]`. Overlong uvarints return `frame.ErrEncoding`; lengths above caller bound return `frame.ErrTooLarge` before allocating.
- **Error code namespace (`wire.Code`):** `wireValue = value<<1 | namespace` (`0` = stack even codes, `1` = protocol odd codes).
  - **Normative Stack Codes:** `Unspecified(0)`, `Refused(1)`, `Timeout(2)`, `BadHeader(8)`, `UnsupportedProtocol(9)`, `Closing(10)`, `ControlViolation(11)`, `NoSharedProtocols(12)`, `Duplicate(13)`.
  - **Normative Broadcast Protocol Codes:** `Redundant = wire.ProtocolCode(1)`, `NotInterested = wire.ProtocolCode(2)`.
  - **Non-normative concurrent races:** When local cancel, deadline expiry, and remote close race concurrently, any valid terminal error is acceptable. Tests MUST NOT assert specific code winners on benign races.

### 3.3 Control Handshake (`HELLO` on First Uni Stream, Protocol 0)

Every native ethp2p connection runs exactly one `HELLO` exchange on each peer's first unidirectional stream:

```text
Send uni stream 0:  uvarint(0) || frame(type=1, proto3(Hello)) || FIN
```

Protobuf wire definition (can be hand-encoded with `protowire` in ~40 lines with zero `.pb.go` codegen, or generated from a 10-line proto):
```protobuf
message Hello {
  repeated uint32 protocols = 1; // strictly ascending, len <= 1024, excludes 0 and 19
  bytes           record    = 2; // optional EIP-778 RLP ENR (len <= 300)
}
```

**Mandatory rules:**
1. Both sides open uni stream 0, write `HELLO`, and immediately close the send side (`FIN`) within `HelloTimeout` (default `5s`).
2. Receiver reads header `0`, reads one TLP frame of type `1` (max `16 KiB`), decodes `Hello`, and verifies immediate `io.EOF` (any trailing byte is `ControlViolation`).
3. **Unknown protobuf fields in `Hello` MUST be ignored** (standard proto3 forward compatibility).
4. If `record` is non-empty, `enr.Decode(record)` MUST succeed and `rec.PeerID()` MUST equal the TLS-authenticated remote `PeerID`; otherwise close with `ControlViolation`.
5. Compute `shared = intersect(localProtocols, remoteProtocols)`. If `len(shared) == 0`, close with `NoSharedProtocols`.
6. **There is NO `GOAWAY` frame.** Connection shutdown always uses QUIC `CONNECTION_CLOSE` carrying the stack `wire.Code`.

### 3.4 QUIC Datagrams (RFC 9221)

```text
QUIC DATAGRAM frame:  minimal_uvarint(protocol_id) || payload
```

- Protocol `0` datagrams are invalid and silently dropped.
- Datagrams whose `protocol_id` is not in the connection's `shared` protocols are silently dropped.
- `MaxDatagramSize()` returns `0` if peer did not negotiate `max_datagram_frame_size`, else `maxFrameSize - len(AppendHeader(nil, protoID))` (capped safely below path MTU).
- **Usage policy:**
  - **Allowed:** small (`< 1,100 B`), ephemeral, fire-and-forget messages — unaggregated/batched attestations, soft-state broadcast `ENOUGH(topic, objectID)` hints, idempotent routing/rank updates, RTT probes.
  - **Forbidden:** large EC shards/objects (`> 1 MTU`) and hard-state control messages (`HELLO`, `SUB`/`UNSUB`).

### 3.5 Broadcast Wire Candidates (Phase 1) & Hard Bounds

All broadcast traffic uses protocol ID `wire.Protocol(1)`.

**Peer-level control uni stream** (1 per direction, long-lived, ordered, reliable):
```text
uvarint(1) || uvarint(kind=0:Control) || *( frame(type=1:Sub, topicID) | frame(type=2:Unsub, topicID) )
```

**Candidate A — Whole Object per Uni Stream:**
```text
uvarint(1) || uvarint(kind=1:Object) ||
  frame(type=1:Header, topicID(uvarint len+bytes) || objectID[32] || objLen(uvarint) || evidence(uvarint len+bytes)) ||
  raw_body[objLen] || FIN
```

**Candidate B — Self-Contained Coded Shard per Uni Stream:**
```text
uvarint(1) || uvarint(kind=2:Shard) ||
  frame(type=1:ShardHead,
    topicID(uvarint len+bytes) ||
    objectID[32] ||
    commitment[32] ||
    schemeID(u8) ||
    objLen(uvarint) ||
    schemeParams(uvarint len+bytes) || // RS: k(u16be), n(u16be)
    evidence(uvarint len+bytes) ||     // optional signed header / commitment attestation
    pieceHeader(uvarint len+bytes)     // RS: shardIdx(u16be) || merkleProof(depth * 32B)
  ) ||
  raw_shard[shardLen] || FIN
```

**Optional Soft-State `ENOUGH` Hint (tested in Phase 1 vs `STOP_SENDING`-only):**
```text
QUIC Datagram:  uvarint(1) || uvarint(kind=3:Enough) || topicID(len+bytes) || objectID[32]
```
*(Receiver fires one `ENOUGH` datagram to active peers as soon as `k` verified pieces arrive, stopping in-flight and queued sends without requiring per-object session streams.)*

**RS Merkle Tree Specification (deterministic):**
- Leaf hash for shard `i` (`0 <= i < n`): `SHA256(0x00 || uint16_be(i) || shardBytes)`.
- Pad leaf count up to next power of two `P = nextPow2(n)` using empty leaf sentinel `SHA256(0x02 || uint16_be(i))` for `i >= n`.
- Internal node: `SHA256(0x01 || left[32] || right[32])`.
- Root (`commitment[32]`) is the top node; inclusion proof is `log2(P)` sibling 32-byte digests (e.g., 5 × 32 = 160 bytes for `n=32`).

### 3.6 Hard Resource Bounds Table

Every implementation MUST enforce these exact defaults (configurable only where explicitly listed in a `Config`/`Limits` struct):

| Constant | Value | Enforced Where |
|---|---|---|
| `enr.MaxRecordSize` | `300 B` | `enr.Decode` & `enr.Sign` |
| `MaxHelloFrame` | `16 KiB` | `ethp2p/hello.go` |
| `MaxProtocols` | `1,024` | `ethp2p/hello.go` |
| `DefaultHelloTimeout` | `5s` | `ethp2p.Config` |
| `DefaultHeaderTimeout` | `5s` | `ethp2p.Config` |
| `DefaultClassifyTimeout` | `5s` | `transport.Config` (`prefix.go` only) |
| `MaxPendingAccepts` | `16` | `transport/endpoint.go` |
| `MaxStreamsPendingClassify` | `4` per conn | `transport/prefix.go` |
| `DatagramRingSize` | `128` per `(conn, proto)` | `ethp2p/datagram.go` |
| `MaxTopicIDLen` | `128 B` | `broadcast/wire.go` |
| `MaxEvidenceLen` | `16 KiB` | `broadcast/wire.go` |
| `MaxShardHeadFrame` | `32 KiB` | `broadcast/wire.go` |
| `MaxObjectSize` | `16 MiB` (default; overridable in `Limits`) | `broadcast/wire.go` |
| `MaxRSShards` (`k + parity`) | `1,024` (`k >= 1`, `n >= k`) | `broadcast/rs` |
| `DefaultOutboundSlotsPerPeer` | `8` concurrent uni streams | `broadcast.Limits` |
| `DefaultMaxActiveObjectsPerTopic` | `256` | `broadcast.Limits` |
| `DefaultMaxVerifyWorkers` | `runtime.GOMAXPROCS(0)` | `broadcast.Limits` |
| `DefaultMaxDecodeWorkers` | `max(2, runtime.GOMAXPROCS(0)/2)` | `broadcast.Limits` |

---

## 4. Package-by-Package Symbols, Invariants & Required Tests

### 4.1 Leaf Packages (`identity`, `enr`, `wire`, `frame`)

- **`identity`:** Transplant existing `identity/identity.go` verbatim. Keep: `PeerID`, `PrivKey`, `PubKey`, `GenPrivKey`, `ParsePrivKey`, `ParsePubKey`, `UnmarshalPubKey`, `ErrInvalidKey`, `ErrUnsupportedKey`.
- **`enr`:** Transplant `enr/{enr,entry,rlp}.go` with **two mandatory changes**:
  1. **Defensive byte ownership:** `Decode(raw []byte)` MUST copy `raw := bytes.Clone(raw)` before storing; `Encode() []byte` MUST return `bytes.Clone(r.raw)`. Mutating caller input or `Encode()` output MUST NOT corrupt `Record`.
  2. **Add compact capability entry `EntryEthp2p`:**
     ```go
     // EntryEthp2p advertises ethp2p transport capability flags under ENR key "ethp2p",
     // RLP-encoded as a canonical unsigned integer (encodeUint / decodeUint[uint8]).
     // Bit 0 (0x01): supports ethp2p_0p (prefix). Bit 1 (0x02): supports ethp2p_0d (direction).
     type EntryEthp2p uint8
     const (
         Ethp2pCapPrefix    EntryEthp2p = 1 << 0
         Ethp2pCapDirection EntryEthp2p = 1 << 1
     )
     func (EntryEthp2p) Key() string // returns "ethp2p"
     ```
     Rejects `0` on marshal/unmarshal.
- **`wire`:** Transplant `wire/wire.go` verbatim (`Protocol`, `ReservedProtocol`, `MaxHeaderLen`, `Code`, stack codes, `ProtocolCode`, `ParseCode`, `AppendHeader`, `ReadHeader`).
- **`frame`:** Transplant `frame/frame.go` verbatim (`Type`, `ErrTooLarge`, `ErrEncoding`, `Append`, `AppendHead`, `Read`, `ReadLimit`).

### 4.2 Package `transport`

**Exported Symbols (complete list):**
```go
const (
    AlpnEthp2pPrefix = "ethp2p_0p"
    AlpnEthp2pDir    = "ethp2p_0d"
    AlpnLibp2p       = "libp2p"
)

type Profile uint8
const (
    ProfilePrefix    Profile = iota // AlpnEthp2pPrefix
    ProfileDirection                // AlpnEthp2pDir
)

type Config struct { /* unexported fields only */ }
func Interop() Config
func Shadow() Config
func (c Config) WithProfiles(profiles ...Profile) Config
func (c Config) WithClassifyTimeout(d time.Duration) Config
func (c Config) Profiles() []Profile

var (
    ErrBidiDisabled   = errors.New(...)
    ErrDialLegacyPeer = errors.New(...)
    ErrConnClosed     = errors.New(...)
    ErrClosed         = errors.New(...)
)
type ConnClosedError struct { Code wire.Code; Remote bool }
func ConnError(err error) error
func ConnectionClosed(err error) bool

type Endpoint struct { /* unexported */ }
func NewEndpoint(key *identity.PrivKey, pc net.PacketConn, cfg Config) (*Endpoint, error)
func (e *Endpoint) EnableLibp2p() *Libp2pTransport // must be called before Start()
func (e *Endpoint) Start() error
func (e *Endpoint) Close() error
func (e *Endpoint) PeerID() identity.PeerID
func (e *Endpoint) Addr() net.Addr
func (e *Endpoint) SetNativeAtCapacity(atCap bool)
func (e *Endpoint) Accept(ctx context.Context) (*Conn, error)
func (e *Endpoint) Dial(ctx context.Context, addr net.Addr, expected identity.PeerID) (*Conn, error)

type Conn struct { /* unexported */ }
func (c *Conn) RemotePeer() identity.PeerID
func (c *Conn) Outbound() bool
func (c *Conn) Profile() Profile
func (c *Conn) Context() context.Context
func (c *Conn) LocalAddr() net.Addr
func (c *Conn) RemoteAddr() net.Addr
func (c *Conn) OpenUniStream(ctx context.Context) (*quic.SendStream, error)
func (c *Conn) AcceptUniStream(ctx context.Context) (*quic.ReceiveStream, error)
func (c *Conn) OpenStream(ctx context.Context) (*quic.Stream, error)
func (c *Conn) AcceptStream(ctx context.Context) (*quic.Stream, error)
func (c *Conn) SendDatagram(b []byte) error
func (c *Conn) ReceiveDatagram(ctx context.Context) ([]byte, error)
func (c *Conn) MaxDatagramSize() int
func (c *Conn) ReleaseLibp2p() // publishes held libp2p view once native admission commits; idempotent no-op if pure/already released
func (c *Conn) CloseWithCode(code wire.Code) error
func (c *Conn) Traffic() (sent, received uint64)

type Libp2pTransport struct { /* unexported */ }
func (t *Libp2pTransport) PeerID() identity.PeerID
func (t *Libp2pTransport) Listen() (Libp2pListener, error)
func (t *Libp2pTransport) Dial(ctx context.Context, addr net.Addr, tlsConf *tls.Config) (Libp2pConn, error)
func (t *Libp2pTransport) Close() error // no-op; caller owns Endpoint.Close

type Libp2pListener interface { Accept(ctx context.Context) (Libp2pConn, error); Close() error; Addr() net.Addr }
type Libp2pConn interface {
    AcceptStream(ctx context.Context) (*quic.Stream, error)
    OpenStreamSync(ctx context.Context) (*quic.Stream, error)
    CloseWithError(code quic.ApplicationErrorCode, reason string) error
    ConnectionState() quic.ConnectionState
    Context() context.Context
    LocalAddr() net.Addr
    RemoteAddr() net.Addr
}
```

**Mandatory Invariants:**
1. **ALPN negotiation & `Endpoint.Accept`:** `Endpoint.acceptLoop` dispatches based on `NegotiatedProtocol`:
   - `AlpnLibp2p` -> offered immediately to `Libp2pListener` as raw `*quic.Conn` (native never sees it).
   - `AlpnEthp2pPrefix` / `AlpnEthp2pDir` -> wraps `*Conn` with `outbound=false`, `pendingLibp2p = libp2pEnabled`, and queues to `ethQ`. **MUST NOT** call `lib.offer(...)` yet! Only `Conn.ReleaseLibp2p()` calls `lib.offer(newLibp2pConn(conn))`. If `Conn.CloseWithCode` runs before `ReleaseLibp2p()`, the libp2p view is discarded unseen.
2. **Outbound `Endpoint.Dial`:**
   - Offers `[configured ethp2p ALPNs..., AlpnLibp2p]` when `libp2pEnabled`, or `[configured ethp2p ALPNs...]` when pure-native.
   - If `NegotiatedProtocol == AlpnLibp2p`: hands `raw` to `lib.offer(raw)` (when `libp2pEnabled`, else closes with `appNoError`) and returns `ErrDialLegacyPeer`.
   - If an ethp2p ALPN is negotiated: wraps `*Conn` with `outbound=true`, `pendingLibp2p = libp2pEnabled`, and returns `*Conn`. Caller (`ethp2p.Stack`) calls `conn.ReleaseLibp2p()` ONLY after `HELLO` and commit succeed.
3. **Outbound `Libp2pTransport.Dial`:**
   - When `SetNativeAtCapacity` is `true`, offers `[AlpnLibp2p]` only and returns raw `*quic.Conn` immediately.
   - When `SetNativeAtCapacity` is `false`, offers `[configured ethp2p ALPNs..., AlpnLibp2p]` using a TLS verifier that runs libp2p's cert check AND populates `remoteIdentitySlot`.
   - If `AlpnLibp2p` is negotiated -> returns raw `*quic.Conn` immediately.
   - If an ethp2p ALPN is negotiated -> wraps `*Conn` with `outbound=true`, queues to `ethQ`, and waits on a per-conn `libReady` channel (bounded by `ctx`) until native calls `ReleaseLibp2p()` (returning `newLibp2pConn(conn)`) or closes `Conn` (returning error).
4. **Direction mode (`ProfileDirection`)** NEVER starts `prefix.go` workers, NEVER allocates stream queues, routes `raw.AcceptStream` straight to `libp2pConn.AcceptStream`, and returns `ErrBidiDisabled` from `Conn.OpenStream`/`Conn.AcceptStream`.
5. **Prefix mode (`ProfilePrefix`)** isolates all `0x13` peeking (`drainBidi`, `classifyBi`, `biSem`, bounded queues) inside `transport/prefix.go`.
6. **Asymmetric close:** `libp2pConn.CloseWithError` cancels `dual.libp2pCtx` and drains/resets queued libp2p streams ONLY — NEVER calls `raw.CloseWithError`. `Conn.CloseWithCode` calls `raw.CloseWithError(code.Wire(), code.String())`.

**Required Unit Tests in `transport/`:**
- `TestPureDialAcceptAndDatagrams`
- `TestALPNProfileNegotiation` (prefix+prefix -> prefix; dir+dir -> dir; mixed [prefix,dir]+dir -> dir; incompatible prefix-only+dir-only -> handshake fails, zero misrouted streams)
- `TestPostAdmissionLibp2pRelease` (deny before `ReleaseLibp2p` -> libp2p listener gets nothing; release -> libp2p listener receives view on same physical QUIC conn)
- `TestCapacityDeclineToPlainLibp2p` (`SetNativeAtCapacity(true)` -> inbound & outbound libp2p dial negotiate `AlpnLibp2p`, native accept queue untouched)
- `TestAsymmetricClose` (libp2p trim leaves ethp2p stream alive; ethp2p close terminates both)
- `TestPrefixStreamClassification` (`0x13` -> libp2p, protocol header -> ethp2p, slow stream hits `ClassifyTimeout`)
- `TestShutdownJoinsAllGoroutines` (`-race`, zero leaks)

### 4.3 Module `compat/libp2p`

**Exported Symbols (complete list):**
```go
// NewEndpoint constructs a shared QUIC endpoint and the matching stock go-libp2p
// Option (identity + custom QUIC transport + virtual listen address on pc.LocalAddr()).
// Call host, err := libp2p.New(hostOpt, ...), wire ethp2p.NewStack(ep, ...), then ep.Start().
func NewEndpoint(key *identity.PrivKey, pc net.PacketConn, cfg transport.Config) (*transport.Endpoint, libp2p.Option, error)

// NewTransport returns the low-level libp2p.Transport constructor backed by lib.
func NewTransport(lib *transport.Libp2pTransport) func(ic.PrivKey, pnet.PSK, connmgr.ConnectionGater, network.ResourceManager) (tpt.Transport, error)
```

**Required Tests in `compat/libp2p/interop_test.go`:**
- `TestStockLibp2pDualSharedSingleConn` (both ethp2p dial and `host.Connect` establish both views over ONE physical QUIC connection; verify bidirectional libp2p ping/echo + native ethp2p uni stream + ethp2p datagram simultaneously)
- `TestStockLibp2pConnTrimKeepsEthp2pAlive`
- `TestNativeDenialHidesConnFromLibp2pHost`
- `TestNativeCapacityFallsBackToPlainLibp2p`
- `TestStockLegacyLibp2pPeerInterop` (plain stock `go-libp2p` host connects to dual node cleanly; native dial returns `transport.ErrDialLegacyPeer`)

### 4.4 Root Package `ethp2p`

**Exported Symbols (complete list):**
```go
var (
    ErrStackClosed      = errors.New(...)
    ErrAlreadyActive    = errors.New(...) // Register called after first Accept/Serve/Dial
    ErrInvalidProtocol  = errors.New(...)
    ErrPeerClosed       = errors.New(...)
    ErrDatagramsDisabled = errors.New(...)
    ErrDatagramTooLarge  = errors.New(...)
)

type ConnID uint64

type Config struct {
    LocalRecord   *enr.Record // optional; if nil and PrivKey != nil, auto-signs from ep.Addr()
    PrivKey       *identity.PrivKey
    HelloTimeout  time.Duration // default 5s
    HeaderTimeout time.Duration // default 5s
}

type Candidate struct {
    ID        identity.PeerID
    Record    *enr.Record // nil if peer sent none; verified to match ID when present
    Protocols []wire.Protocol
    Outbound  bool
}

type Admission func(context.Context, Candidate) error

type PeerInfo struct {
    ID        identity.PeerID
    Conn      ConnID
    Record    *enr.Record
    Protocols []wire.Protocol
    Outbound  bool
    Since     time.Time
}

type ServeOptions struct {
    MaxPeers    int           // > 0 enforces capacity & toggles ep.SetNativeAtCapacity
    MaxInFlight int           // default 32 bounded concurrent handshakes
    Admit       Admission     // nil admits all valid peers
    OnError     func(error)   // optional non-fatal attempt reporter
}

type ConnectionStats struct { ID ConnID; Peer identity.PeerID; Outbound bool; Since time.Time; BytesSent, BytesReceived uint64 }
type Stats struct { Connections []ConnectionStats; ClosedSent, ClosedReceived uint64 }
func (s Stats) Totals() (sent, received uint64)

type Stack struct { /* unexported */ }
func NewStack(ep *transport.Endpoint, cfg Config) (*Stack, error)
func (s *Stack) Register(id wire.Protocol) (*Registration, error)
func (s *Stack) SetLocalRecord(rec *enr.Record) error
func (s *Stack) LocalRecord() *enr.Record
func (s *Stack) PeerID() identity.PeerID
func (s *Stack) Accept(ctx context.Context, admit Admission) (PeerInfo, error)
func (s *Stack) Dial(ctx context.Context, addr netip.AddrPort, expected identity.PeerID) (PeerInfo, error)
func (s *Stack) Disconnect(id identity.PeerID, conn ConnID) bool
func (s *Stack) Peers() []PeerInfo
func (s *Stack) Stats() Stats
func (s *Stack) Close() error

func Serve(ctx context.Context, s *Stack, opts ServeOptions) error
func DialRecord(ctx context.Context, s *Stack, rec *enr.Record) (PeerInfo, error)

type Registration struct { /* unexported */ }
func (r *Registration) Protocol() wire.Protocol
func (r *Registration) AcceptPeer(ctx context.Context) (*Peer, error)

type Peer struct { /* unexported */ }
func (p *Peer) ID() identity.PeerID
func (p *Peer) ConnID() ConnID
func (p *Peer) Record() *enr.Record
func (p *Peer) Context() context.Context
func (p *Peer) OpenUniStream(ctx context.Context) (*quic.SendStream, error)
func (p *Peer) AcceptUniStream(ctx context.Context) (*quic.ReceiveStream, error)
func (p *Peer) OpenStream(ctx context.Context) (*quic.Stream, error)
func (p *Peer) AcceptStream(ctx context.Context) (*quic.Stream, error)
func (p *Peer) MaxDatagramSize() int
func (p *Peer) SendDatagram(payload []byte) error
func (p *Peer) ReceiveDatagram(ctx context.Context) ([]byte, error)
func (p *Peer) Stop()
```

**Mandatory Invariants:**
1. **Freeze on first use:** `Register` succeeds only before the first `Accept`, `Serve`, or `Dial` (which atomically transitions `active = true` and builds the sorted protocol list). Subsequent `Register` calls return `ErrAlreadyActive`. Rejects protocol `0`, protocol `19` (`wire.ReservedProtocol`), and duplicates.
2. **Admission & Commit:**
   - Run `HELLO` + `FIN` outside `Stack.mu`.
   - Call `admit(ctx, candidate)` outside `Stack.mu`. If `admit` returns non-nil error -> `conn.CloseWithCode(wire.Refused)` (before `ReleaseLibp2p()`!) and return the error.
   - Under `Stack.mu`: recheck `closed`, `MaxPeers` capacity, and duplicate peer tie-break (exact truth table):
     - **Opposite directions** (`incumbent.Outbound != incoming.Outbound`): lower-`PeerID` tie-break — if `localPeerID < remotePeerID`, **outbound wins**; if `localPeerID > remotePeerID`, **inbound wins**.
     - **Same direction** (`incumbent.Outbound == incoming.Outbound`): **incoming (newer) wins**, replacing incumbent (handles rapid reconnect after silent remote restart).
     - If incoming loses tie-break -> `conn.CloseWithCode(wire.Duplicate)` before `ReleaseLibp2p()` and return `&transport.ConnClosedError{Code: wire.Duplicate}`.
     - If incumbent loses -> cancel old `peerConn`, close its per-protocol routes, close old transport conn with `wire.Duplicate`, and remove it from `s.peers` BEFORE installing new `peerConn` and delivering to registrations.
     - On commit -> install in `s.peers`, update `ep.SetNativeAtCapacity(maxPeers > 0 && len(s.peers) >= maxPeers)`, call `conn.ReleaseLibp2p()`, start stream & datagram dispatchers, deliver `*Peer` to each shared `Registration`.
3. **Stream opening/accepting:** `OpenUniStream`/`OpenStream` writes `wire.AppendHeader(nil, protoID)` before returning the raw `*quic.SendStream`/`*quic.Stream`. The connection dispatcher reads `wire.ReadHeader` once (bounded by `HeaderTimeout`) and pushes the raw stream into the matching `*Peer`'s bounded queue (or resets with `UnsupportedProtocol` / `Closing`).
4. **Datagrams (`datagram.go`):** One `readDatagrams` goroutine per active `peerConn` loops `conn.ReceiveDatagram(ctx)`, parses leading `wire.Protocol`, and pushes payload into the matching `*Peer`'s bounded ring (`DatagramRingSize = 128`). If ring is full, drop newest and increment drop counter — **never block `readDatagrams`**. `Peer.SendDatagram` prepends `wire.AppendHeader(nil, protoID)` and calls `conn.SendDatagram` (returning `ErrDatagramsDisabled` if `MaxDatagramSize() == 0`, `ErrDatagramTooLarge` if `len(payload) > MaxDatagramSize()`).
5. **`Peer.Stop()`:** Marks that protocol route stopped on the `peerConn` and resets any queued streams for that protocol. **NEVER closes the physical QUIC connection**, even if it was the last active protocol route.
6. **`DialRecord`:** Maintains a per-stack single-flight map keyed by `rec.PeerID()` so concurrent dials to the same peer coalesce into one dial; if the peer is already admitted in `s.peers`, returns its current `PeerInfo` immediately; otherwise tries each `addr` in `rec.QUIC()` in order, stopping immediately on `transport.ErrDialLegacyPeer` or remote `wire.Duplicate`.
7. **`SetLocalRecord`:** Validates `rec != nil && rec.PeerID() == s.PeerID()`, atomically stores `*enr.Record` so subsequent `HELLO`s send the new record.

**Required Unit Tests in root `ethp2p`:**
- `TestStackRegisterFreezeOnFirstUse`
- `TestHelloForwardCompatIgnoresUnknownFields` & `TestHelloRejectsTrailingBytesAndBadENR`
- `TestScopedAdmissionAllowDenyAndCapacity`
- `TestDuplicateCrossedDialDeterministicConvergence`
- `TestPeerReplacementOldStopsBeforeNewDelivered`
- `TestConnIDScopedDisconnectIgnoresStaleConn`
- `TestPeerStopLeavesPhysicalConnAndOtherProtocolsAlive`
- `TestDialRecordSingleFlightCoalescingAndIncumbent`
- `TestSetLocalRecordReflectedInSubsequentHello`
- `TestDatagramSendReceiveAndDropOnOverflow`
- `TestServeBoundedInFlightAndCleanShutdown`

### 4.5 Package `broadcast` + `broadcast/whole` + `broadcast/rs`

**Exported Symbols in `broadcast` (complete list):**
```go
const Protocol wire.Protocol = 1

var (
    Redundant     = wire.ProtocolCode(1)
    NotInterested = wire.ProtocolCode(2)

    ErrClosed      = errors.New(...)
    ErrNotWanted   = errors.New(...) // Admit return: refuse without peer fault
    ErrExpired     = errors.New(...) // Delivery.Accept after ServeUntil
    ErrRetired     = errors.New(...) // Delivery.Accept after Topic.Retire
    ErrDuplicate   = errors.New(...) // Topic already joined
    ErrOverloaded  = errors.New(...) // Local MaxPending / MaxBytes reached
)

// Invalid wraps an Admit error to signal a peer fault for Offer.From.
func Invalid(err error) error

type TopicID string
type ObjectID [32]byte

type Object struct {
    ID   ObjectID
    Data []byte
}

type RelayMode uint8
const (
    AfterValidation RelayMode = iota
    VerifiedCutThrough
)

type Limits struct {
    MaxObjectSize         int // default 16 MiB
    MaxOutboundPerPeer    int // default 8 concurrent uni streams
    MaxActivePerTopic     int // default 256
    MaxVerifyWorkers      int // default GOMAXPROCS
    MaxDecodeWorkers      int // default max(2, GOMAXPROCS/2)
    Observer              Observer
}

type Offer struct {
    From       identity.PeerID
    ID         ObjectID
    Size       uint32
    Commitment [32]byte
    Evidence   []byte
}

type FaultKind uint8
const (
    FaultBadOffer FaultKind = iota + 1
    FaultBadPieceProof
    FaultMalformedWire
    FaultInvalidObject
)

type Fault struct {
    Peer    identity.PeerID
    Topic   TopicID
    Object  ObjectID
    Kind    FaultKind
    Err     error
}

type TopicConfig struct {
    Scheme     Scheme
    Relay      RelayMode
    Admit      func(context.Context, Offer) (serveUntil time.Time, err error) // nil = admit with default 30s TTL
    MaxPending int           // default 32
    MaxBytes   int           // default 64 MiB
    Priority   int           // higher = strictly preferred on busy peers
    OnFault    func(Fault)   // optional reliable fault callback (invoked off-actor)
}

type PublishOptions struct {
    ServeUntil time.Time
    Evidence   []byte
    Attest     func(context.Context, Manifest) ([]byte, error) // optional, called post-Encode
}

type Delivery struct {
    ID   ObjectID
    Data []byte // shared, read-only; caller MUST NOT mutate
    /* unexported verdict state */
}
func (d *Delivery) Accept() error
func (d *Delivery) Reject(err error)
func (d *Delivery) Ignore()

type Engine struct { /* unexported */ }
func New(stack *ethp2p.Stack, limits Limits) (*Engine, error) // calls stack.Register(Protocol) & starts peer accept loop
func (e *Engine) Join(id TopicID, cfg TopicConfig) (*Topic, error)
func (e *Engine) Close() error

type TopicStats struct {
    Peers               int
    ActiveSessions      int
    PendingDeliveries   int
    PendingBytes        int
    UnresolvedDeliveries int
    Published           uint64
    Delivered           uint64
    RefusedOverloaded   uint64
    ExpiredUnresolved   uint64
    PayloadBytesSent    uint64
    PayloadBytesRecv    uint64
    WastedBytesSent     uint64
}

type Observer interface {
    OnPublish(topic TopicID, id ObjectID, size int)
    OnPieceRecv(topic TopicID, id ObjectID, from identity.PeerID, verdict Verdict, bytes int)
    OnPieceSent(topic TopicID, id ObjectID, to identity.PeerID, outcome SendOutcome, bytes int)
    OnDecoded(topic TopicID, id ObjectID, size int)
}

type Topic struct { /* unexported */ }
func (t *Topic) ID() TopicID
func (t *Topic) Publish(ctx context.Context, obj Object, opts PublishOptions) error
func (t *Topic) Receive(ctx context.Context) (*Delivery, error)
func (t *Topic) Retire(id ObjectID)
func (t *Topic) Peers() []identity.PeerID
func (t *Topic) Stats() TopicStats
func (t *Topic) Close() error

// Concrete scheme constructors (in their own subpackages):
// package whole (github.com/ethp2p/ethp2p/broadcast/whole):
//   const SchemeID uint8 = 1
//   func NewScheme() broadcast.Scheme
//
// package rs (github.com/ethp2p/ethp2p/broadcast/rs):
//   const SchemeID uint8 = 2
//   type Config struct { DataShards, ParityShards, ForwardMultiplier int }
//   func DefaultConfig() Config // DataShards: 16, ParityShards: 16, ForwardMultiplier: 4
//   func NewScheme(cfg Config) (broadcast.Scheme, error)

// Coding Scheme SPI:
type Manifest struct {
    ObjectID     ObjectID
    Commitment   [32]byte
    SchemeID     uint8
    ObjectLength uint32
    Params       []byte
}

type Piece struct {
    Header []byte
    Body   []byte
}

type Verdict uint8
const (
    VerdictAccepted Verdict = iota
    VerdictRedundant
    VerdictInvalid
)

type SendOutcome uint8
const (
    SendWritten SendOutcome = iota
    SendRemoteRedundant
    SendCancelled
    SendFailed
)

type SendResult struct {
    Outcome      SendOutcome
    PayloadBytes int
}

type PeerKey uint64 // opaque per-connection peer attachment handle (mapped from ethp2p.ConnID)

type Scheme interface {
    ID() uint8
    Encode(id ObjectID, data []byte) (Manifest, Session, error)
    Open(m Manifest) (Session, error)
}

type Session interface {
    Verify(header, body []byte) (Piece, error)             // pure over immutable manifest; reader goroutines
    Wants(header []byte) bool                              // Topic actor ONLY
    Add(from PeerKey, p Piece) (v Verdict, decodable bool) // Topic actor ONLY
    Next(to PeerKey) (header, body []byte, ok bool)        // Topic actor ONLY
    Sent(to PeerKey, header []byte, r SendResult)          // Topic actor ONLY
    Detach(PeerKey)                                        // Topic actor ONLY
    Decode(context.Context) ([]byte, error)                // decode worker once; inputs frozen
}

type Routing interface {
    Snapshot() []byte
    Observe(from PeerKey, snapshot []byte) error
}
```

**Goroutine Ownership Table (binding):**

| Goroutine | Exclusively Owns | MUST NOT Do |
|---|---|---|
| `Engine.acceptPeers` (1 per `Engine`) | Accepting `*ethp2p.Peer` from `Registration`, spawning `peerLoop` per peer, notifying topics of peer connect/disconnect | Hold `Engine.mu` while sending to topic inboxes |
| `Topic.run` (1 per `Topic`) | `members map[ConnID]*peer`, `sessions map[ObjectID]*session`, `retired map[ObjectID]time.Time`, `pending []*Delivery`, ALL `Session.{Wants,Add,Next,Sent,Detach}` calls | Call `Admit`, `OnFault`, `Encode`, `Verify`, `Decode`, or QUIC I/O |
| Peer inbound reader (1 per peer + bounded verify workers) | Reading uni streams & datagrams, checking `ShardHead` bounds, invoking `Admit` (for unknown objects) and `Session.Verify`, posting fenced `(sessionID, connID)` results to `Topic.inbox` | Mutate `Topic` or `Session` state |
| Peer outbound workers (`MaxOutboundPerPeer`, default 8) | Pulling next `(topic, session, header, body)` in strict `Topic.Priority` order (round-robin within equal priority), writing uni stream, reporting `SendResult` back to `Topic.inbox` | Block other peers or hold topic actor |
| Decode workers (`MaxDecodeWorkers`) | Calling `Session.Decode(ctx)` on frozen inputs, posting decoded bytes back to `Topic.inbox` | Mutate `Session` or call `Delivery` callbacks |

**Mandatory Broadcast & RS Invariants:**
1. **`Publish`:** Copies `obj.Data` (`bytes.Clone`) before returning so caller may reuse its slice; runs `Scheme.Encode` and `opts.Attest` on caller's goroutine (off-actor); registers session with `ServeUntil`; returns `nil` on local acceptance (no local echo to `Receive`). Re-publishing an identical `(ID, Commitment)` is idempotent.
2. **Delivery & Verdicts:**
   - Reserve a `MaxPending` slot and `MaxBytes` allowance before admitting an inbound object for local delivery; if full, refuse new offers and increment `Stats.RefusedOverloaded`.
   - When `Receive(ctx)` is canceled, the `*Delivery` stays queued for the next `Receive` caller.
   - `Accept()` returns `ErrExpired` if `now > serveUntil` or `ErrRetired` if `Retire(id)` was called (never resurrects serving; bytes stay valid for caller import). Under `AfterValidation`, `Accept()` transitions the session to serveable and wakes outbound workers.
   - `Reject(err)` discards the candidate and fires `OnFault` off-actor for attributable suppliers (single-source object or bad shard proof).
   - `Ignore()` drops the candidate with no fault.
   - First verdict wins; subsequent verdicts on the same `*Delivery` are no-ops. Unresolved deliveries expire at `serveUntil` and increment `Stats.ExpiredUnresolved`.
3. **RS (`broadcast/rs`) Specifics:**
   - `rs.NewScheme(cfg rs.Config) (broadcast.Scheme, error)` (validates `DataShards >= 1`, `ParityShards >= 0`, `DataShards+ParityShards <= MaxRSShards`, `ForwardMultiplier >= 1`).
   - `Open(m)` strictly validates `Params` (`k`, `n`), `ObjectLength`, and `n <= MaxRSShards` before allocating.
   - `Verify(header, body)` parses `(idx, merkleProof)` and verifies `body` against `Manifest.Commitment` via §3.5 Merkle tree (pure, goroutine-safe).
   - `Sent(to, header, r)` accounting (**critical correctness invariant**):
     - `SendWritten`: mark peer has `idx`; increment relay sent credit.
     - `SendRemoteRedundant`: mark peer has `idx`; do **NOT** consume relay sent credit.
     - `SendCancelled`: release inflight reservation; do **NOT** clear any previously known peer inventory bit (monotonic inventory!).
     - `SendFailed`: release inflight reservation without marking peer has `idx`.
   - Outbound piece selection uses least-allocated-first with deterministic per-node permutation (Fibonacci/hash-seeded) capped by `ForwardMultiplier`.

**Required Unit & Integration Tests in `broadcast/`:**
- `TestWholeObjectPublishReceiveAndRetire`
- `TestAfterValidationBlocksForwardingUntilAccept`
- `TestVerifiedCutThroughForwardsValidShardsAndRejectsTamperedShard`
- `TestDeliveryBackpressureNeverDropsSilently`
- `TestReceiveCancelPreservesQueuedDelivery`
- `TestDeliveryVerdictsAcceptRejectIgnoreAndLateExpiry`
- `TestAdmitRejectsOversizedOrUnwantedBeforeReadingBody`
- `TestTopicPriorityPreemptsLowerPriorityOnBusyPeer`
- `TestRSSentCancelledPreservesPeerInventory` (regression: canceled/redundant shard is never immediately re-offered to a peer known to hold it)
- `TestRSMerkleVerificationAndReconstruction` (interleaved data+parity, rejects bad bytes & wrong index)
- `TestPeerReconnectDuringServingWindowReceivesObject`
- `TestEngineAndStackCloseBothOrdersNoLeak`

### 4.6 `discv5` External Seam Contract (Post-Phase 3)

Do **not** implement `discv5` in Phases 0–3. Preserve this exact seam so `discv5/` drops in cleanly afterwards with zero changes to `transport` or `ethp2p`:
- `discv5/` imports ONLY `identity/` and `enr/`.
- `discv5/` binds its own UDP `net.PacketConn` (never multiplexed onto QUIC's `net.PacketConn`).
- Nodes advertise ethp2p support via `enr.EntryEthp2p` in their signed ENR; `Stack.SetLocalRecord` updates the live `HELLO` record when `discv5` updates external IP/port or subnet entries.
- Discovery feeds `*enr.Record`s to `ethp2p.DialRecord(ctx, stack, rec)`.

---

## 5. Phased Execution Plan & Disjoint Worker Slices

Execute phases strictly in order (Phase 2 may start in parallel with late Phase 1 once Phase 0 is merged). Each worker runs in its own `workspace:"share"` worktree and touches **only** its assigned paths.

### Phase 0 — Freeze Legacy Baseline & Initialize `rebuild/v2` (Coordinator)

1. Commit current working tree (including `compat/libp2p`, `BEHAVIOUR.md`, `archaeology/`) onto branch `archive/v1-baseline` and tag `v1-baseline`.
2. Verify `v1-baseline`:
   ```bash
   go test -race -count=1 ./...
   (cd compat/libp2p && go test -race -count=1 ./...)
   ```
3. Create branch `rebuild/v2` from `archive/v1-baseline`.
4. Apply Apache-2.0 OR MIT dual-license from `origin/claude/relicense-ethp2p-sLhgX` (`LICENSE-APACHE`, `LICENSE-MIT`, remove LGPL `LICENSE`) and CC0 spec license from `origin/marco/cc0` (`specs/LICENSE`).

**Phase 0 Exit Gate:** Tag `v1-baseline` exists and passes `-race`; branch `rebuild/v2` exists with clean working tree and Apache-2.0/MIT + CC0 licenses.

---

### Phase 1 — Wire Bake-Off in `sim/` (Before Building v2 `broadcast`)

**Branch isolation rule:** Run all Phase 1 workers in worktrees branched off **`v1-baseline`** (NOT on `rebuild/v2` after Phase 2 deletes v1 packages), so `bench-legacy` compiles against the frozen v1 `broadcast/` cleanly while Phase 2 can proceed independently on `rebuild/v2`. Merge ONLY `sim/BAKEOFF.md` and the ported `sim/{warmup,readiness,observer}.go` improvements into `rebuild/v2`.

**Goal:** Produce empirical, apples-to-apples real-QUIC data in `sim/BAKEOFF.md` choosing the wire grammar for Phase 3.

**Mandatory Benchmark Matrix (MUST run every candidate on every cell):**
- **Payloads:** `64 KiB`, `256 KiB`, `2 MiB`.
- **Topologies:** (1) 8-node linear chain (25 ms/hop, 25 Mbps), (2) 20-node random mesh deg=6 (25–80 ms, 25 Mbps), (3) 12-node diamond / constrained-uplink origin (10 Mbps origin, 25 Mbps relays), (4) mesh with 2% packet loss + mid-run peer disconnect/churn.
- **Equal constraints across ALL candidates:** real QUIC over `Simnet` (plus 100-node `Shadow` run if `shadow` binary is installed), identical `8` concurrent outbound uni streams per peer, identical cryptographic verification cost (SHA-256 Merkle/hash verification actually executed), explicit deadline (e.g. `1s` for 64 KiB, `2s` for 256 KiB, `4s` for 2 MiB).
- **Relay modes measured:**
  - `AfterValidation` (wait for full decode before forwarding) — tested for **Whole-Object**, **Self-Contained RS Shards**, and **Legacy 3-Stream RS**.
  - `VerifiedCutThrough` (forward each verified shard immediately) — tested for **Self-Contained RS Shards (STOP_SENDING only)**, **Self-Contained RS Shards (+ datagram `ENOUGH`)**, and **Legacy 3-Stream RS**.
- **Required metrics per cell:** `delivered / eligible` (explicitly listing misses), `p50 / p95 / p99` delivery latency, origin bytes sent, total network QUIC bytes sent, wasted/reset bytes, peak live memory, and `% of deliveries whose first k shards came from >= 2 peers`.

**Workers (disjoint files):**
1. **`sim-prep`** — Owns `sim/warmup.go`, `sim/readiness.go`, `sim/observer.go`, `sim/bakeoff_test.go`:
   - Cherry-pick/port `warmup.go`, `readiness.go`, and per-message observer/no-payload-retention fixes from `origin/raulk/sim-fixes`.
   - Implement the shared benchmark harness & markdown table emitter writing `sim/BAKEOFF.md`.
2. **`bench-legacy`** — Owns `sim/candidate_legacy.go`:
   - Wrap the frozen v1 3-stream RS engine with (a) the 1-line fix removing `ps.bitmap.Unset(idx)` on cancel/error so the baseline isn't crippled by a known bug, (b) 8 concurrent outbound chunk workers for equal concurrency, and (c) an `AfterValidation` gate option.
3. **`proto-whole`** — Owns `sim/candidate_whole.go`:
   - Implement §3.5 Candidate A (whole-object per uni stream) behind `sim.Node` with 8 concurrent outbound workers and full SHA-256 validation before forwarding.
4. **`proto-shards`** — Owns `sim/candidate_shards.go`:
   - Implement §3.5 Candidate B (self-contained RS shard with §3.5 SHA-256 Merkle proofs) behind `sim.Node` with 8 concurrent outbound workers, supporting both `AfterValidation` and `VerifiedCutThrough`, and toggleable datagram `ENOUGH(topic, objectID)` vs `STOP_SENDING`-only.

**Phase 1 Decision Rule & Exit Gate:**
- `sim/BAKEOFF.md` exists with complete raw + median tables across >= 3 repetitions per cell, zero missing metrics, and passes `go test -race` in `sim/`.
- **Selection criteria recorded in `sim/BAKEOFF.md`:**
  - Confirm whether **Self-Contained RS Shards** matches or beats Legacy 3-Stream RS on deadline hit rate & p99 latency without >15% extra wire bytes -> if yes, **permanently delete the 3-stream `OPEN`/parking wire**.
  - Confirm whether **datagram `ENOUGH`** reduces wasted tail bytes by >= 5% -> if yes, enable datagram `ENOUGH` in Phase 3 `broadcast`; otherwise rely on `STOP_SENDING`.
  - Confirm whether **`AfterValidation` whole-object** beats **`AfterValidation` RS** -> informs default scheme pairing per `RelayMode` (both `broadcast/whole` and `broadcast/rs` ship regardless under the `Scheme` SPI).

---

### Phase 2 — Clean-Slate `transport` + `ethp2p` + `compat/libp2p`

**Workers (disjoint files):**
1. **`leaves-clean`** — Owns `go.mod`, `go.sum`, `identity/`, `enr/`, `wire/`, `frame/`:
   - Update root `go.mod` to Go `1.27.0`, `quic-go v0.64.1`, removing `marcopolo/simnet` and any unused indirects.
   - Add `bytes.Clone` defensive copies in `enr.Decode` & `enr.Record.Encode`, add `enr.EntryEthp2p` + unit tests.
   - Verify `identity`, `wire`, `frame` pass `go test -race`.
2. **`transport-core`** — Owns `transport/`:
   - Delete all legacy `transport/*` files and build fresh `cert.go`, `config.go`, `handshake.go`, `errors.go`, `endpoint.go`, `conn.go`, `dual.go`, `prefix.go` matching §3.1 and §4.2 verbatim.
   - Implement all 7 required unit tests in §4.2.
3. **`stack-core`** — Owns root `*.go` (`doc.go`, `stack.go`, `serve.go`, `dial.go`, `hello.go`, `conn.go`, `datagram.go`, `peer.go` + tests); deletes `control/`, `internal/streamio/`, `internal/queue/`:
   - Build fresh root `ethp2p` matching §3.2–§3.4 and §4.4 verbatim.
   - Implement all 11 required unit tests in §4.4.
4. **`compat-bridge`** — Owns `compat/libp2p/`:
   - Bump `compat/libp2p/go.mod` to stock `go-libp2p v0.51.0` and `quic-go v0.64.1`.
   - Add `compat/libp2p/endpoint.go` (`NewEndpoint`) and wire `transport.go`, `listener.go`, `conn.go`, `stream.go` onto v2 `transport`.
   - Implement all 5 required interop tests in §4.3.
5. **`verifier-p2`** (read-only until integration) — Runs §1.3 Guardrail Script, verifies exported symbols via `go doc` against §4.1–§4.4, audits G1–G5 & G10, and verifies `transport` + `ethp2p` production LoC is within 1,450–1,900 lines.

**Phase 2 Exit Gate:**
- `go test -race -count=1 ./identity ./enr ./wire ./frame ./transport .` passes.
- `(cd compat/libp2p && go test -race -count=1 ./...)` passes.
- All §1.3 checks for Phase 2 pass with zero violations.

---

### Phase 3 — Clean-Slate `broadcast` + Schemes + `sim/` + `e2e/` + `specs/`

**Workers (disjoint files):**
1. **`bcast-core`** — Owns `broadcast/*.go` (deletes legacy `broadcast/out_state.go`, `peer_out.go`, `events.go`, `pb/`):
   - Build fresh `engine.go`, `topic.go`, `delivery.go`, `peer.go`, `scheme.go`, `wire.go`, `observer.go` matching §3.5–§3.6, Phase 1 winner, and §4.5 verbatim.
   - Enforce single-goroutine `Topic` actor, bounded `MaxPending`/`MaxBytes`, strict `Topic.Priority` concurrent outbound workers, `AfterValidation` vs `VerifiedCutThrough` gates, and `OnFault`.
2. **`bcast-schemes`** — Owns `broadcast/whole/` and `broadcast/rs/` (deletes legacy `broadcast/rs/{pb,bitmap.go,emit.go}`):
   - Implement `broadcast/whole/whole.go` (`k=1, n=1`) and `broadcast/rs/{rs.go,merkle.go}` matching §3.5 and §4.5 (strict monotonic peer inventory, clean `SendResult` accounting, O(log n) Merkle verification).
   - Implement all required scheme & broadcast tests listed in §4.5.
3. **`sim-e2e`** — Owns `e2e/` and `sim/` (deletes `internal/harness/`, `internal/trace/`):
   - Bump `sim/go.mod` to stock `go-libp2p v0.51.0` + `quic-go v0.64.1`; wire `sim/node.go` onto v2 `ethp2p` + `broadcast` + `broadcast/rs` + `broadcast/whole`; remove temporary Phase 1 prototype files once superseded by real `broadcast`.
   - Write focused black-box `e2e/` tests: dual-stack concurrent stock libp2p + broadcast + datagrams, full delivery queue backpressure, peer churn + reconnect during serving window, `Retire` suppression, `AfterValidation` vs `VerifiedCutThrough`.
4. **`specs-sync`** — Owns `specs/`, `README.md`, `mise.toml` (deletes `BEHAVIOUR.md`, `archaeology/`):
   - Import the modular `specs/00-foundations`–`09-roadmap` directory structure from `origin/raulk/site` plus `origin/sukun/attestation-broadcast` drafts.
   - Update every implemented spec (`00-foundations`, `01-transport`, `03-broadcast`, `05-control`) and `README.md` to match the v2 wire and APIs 1:1 (removing `GOAWAY`, documenting `ethp2p_0p`/`ethp2p_0d`, datagrams, `EntryEthp2p`, and the winning broadcast wire).
   - Verify `rumdl check specs/` passes.
5. **`verifier-p3`** — Runs the full §1.3 Guardrail Script across all three Go modules, audits G1–G10, confirms total core + `compat/libp2p` production LoC is ~4,400–4,900 lines, and re-runs the Phase 1 benchmark matrix against the production v2 `broadcast` implementation to confirm zero latency/bandwidth regression vs `sim/BAKEOFF.md`.

**Phase 3 Exit Gate (Final Release Gate):**
- All three modules (`root`, `compat/libp2p`, `sim`) pass `go vet` and `go test -race -count=1 ./...`.
- Every check in §1.3 passes cleanly (zero `go-libp2p`/`simnet` in root `go.mod`, zero forbidden legacy files, clean import DAG, `gofmt -s` clean).
- Every required test in §4.2–§4.5 exists and passes.
- Production v2 `broadcast` matches or beats Phase 1 `sim/BAKEOFF.md` numbers.
