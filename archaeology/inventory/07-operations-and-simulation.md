# Behavioral Inventory — Domain 7: Operational Lifecycle, Observability & Simulation (`B-056`–`B-060`)

Master index: [`02-inventory.md`](../02-inventory.md) · Coverage & conflicts: [`01-coverage.md`](../01-coverage.md)

---

### B-056: Application-owned 6–8 step startup & teardown choreography across `PacketConn`, `Endpoint`, `Stack`, `Engine`, `Channel`, and optional libp2p host
- **Parent / Children:** `None` / `None`
- **Scope & Type:** `Operational` · `Lifecycle`
- **Statement:** Every node host must manually execute a strict initialization sequence (`NewEndpoint` → `Endpoint.Ethp2p` / optional `Endpoint.Libp2p` + `LendTransport` → `NewStack` → `Stack.Register` → `Endpoint.Start` → `Stack.Start` → spawn `Serve` & `Engine.Serve` → `AttachChannel`/`Subscribe`) and a strict shutdown sequence (`cancel` loops → `Stack.Close` → `Channel.Stop` / `Engine.Close` → libp2p host/listener `Close` → `Endpoint.Close` → `PacketConn.Close`), because `Stack` never closes `Endpoint` and `Libp2pTransport.Close` is a no-op.
- **Evidence:** `doc.go:52-68`, `transport/doc.go:60-71`, `transport/libp2p.go:310`, `sim/node.go:66-78,141-217` (`newBroadcastNode`, `BroadcastNode.Close`), `internal/harness/node.go:110-129` (`Node.Close`). (Observed)
- **Conflicts:** `C-014`
- **Assessments:**
  - Necessity: `Valuable` — Clear ownership prevents `go-libp2p` from accidentally closing a shared UDP socket (`Libp2pTransport.Close` no-op), though the multi-step dependency chain is fragile when replicated manually by applications (`C-014`).
  - Legitimacy: `Contested` — Explicit ownership is reasonable for dual-view sharing (`B-011`), yet internal consumers themselves diverge on exact order (`internal/harness/node.go` vs `sim/node.go`, `C-014`).
  - Design Pressure: `Cross-cutting` — Spans `PacketConn`, `transport`, `ethp2p`, `broadcast`, and `go-libp2p` shutdown invariants across every host bootstrapper.
  - Renegotiability: `Substitutable` — Dropping `B-011` (`CF-001`) eliminates the libp2p interleaving constraint, and a small facade/builder can encapsulate safe startup/teardown ordering without altering lower-layer primitives.
  - Counterfactual Dividend: `Local` — Reduces integration bugs in downstream clients; significantly simpler once `go-libp2p` coexistence is decoupled (`CF-001`).
- **Disposition:** `Relax` (Ref: `CF-001`)

### B-057: Inline synchronous `broadcast.Observer` callbacks on engine, channel, and peer goroutines
- **Parent / Children:** `None` / `None`
- **Scope & Type:** `Internal Boundary` · `Operational`
- **Statement:** Every broadcast lifecycle, chunk, and routing event invokes the configured `Observer` synchronously inline on whichever goroutine produced it (`Engine` callers holding or just after releasing `Engine.mu`, `Channel.run` actor goroutine, or `PeerConn` inbound/outbound goroutines), prohibiting observers from blocking or making reentrant synchronous `broadcast` calls under risk of deadlocking inbox draining.
- **Evidence:** `broadcast/observer.go:16-48` (`Observer`), `broadcast/engine.go:123,130,153,215-218,238,257,272`, `broadcast/channel.go:198,272,324,384,420,479`, `sim/observer.go:25-60`. (Observed)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Valuable` — Zero-allocation inline telemetry enables fine-grained `synctest` assertions (`e2e/`) and simulation metrics (`sim`) without extra queue overhead.
  - Legitimacy: `Justified` — Contract is explicitly documented in `broadcast/observer.go:19-21`, though note `OnChannelAttached` at `broadcast/engine.go:123,130` executes *while holding `Engine.mu`*, making reentrant `Engine` calls inside `OnChannelAttached` an instant self-deadlock (`A-007`).
  - Design Pressure: `Cross-cutting` — Shares `A-007` with `B-043`: any slow or reentrant observer freezes `Channel.run` or deadlocks `Engine.mu`.
  - Renegotiability: `Relaxable` — Moving `OnChannelAttached` outside `Engine.mu` (`CF-007`) preserves inline zero-copy observation while removing the reentrancy deadlock trap.
  - Counterfactual Dividend: `Local` — Prevents accidental observer reentrancy deadlocks (`CF-007`).
- **Disposition:** `Preserve` (Ref: `CF-007`)

### B-058: Whole-QUIC-connection cumulative byte accounting in `Stack.Stats()` (conflating libp2p traffic on shared connections)
- **Parent / Children:** `None` / `None`
- **Scope & Type:** `Operational` · `Capability`
- **Statement:** `Stack.Stats()` returns a snapshot of active admitted connections (sorted by monotonic `ConnID`) plus cumulative `ClosedSent`/`ClosedReceived` counters, reading `quic.Conn.ConnectionStats()` directly—which counts bytes sent and received across the **entire physical QUIC connection**, including any `go-libp2p` traffic on shared dual-view connections—and accumulates closed connections' totals into `Stack` upon `Disconnect`, eviction, replacement, or `Close`.
- **Evidence:** `stack.go:92-122,490-492,533-535,570-596` (`Stats`, `Totals`), `conn.go:129-131,217-219`, `transport/conn.go:160-165` (`ConnectionStats`), `serve_test.go:212-268` (`TestStatsTotalsPreserveClosedTraffic`), `sim/node.go:104-124`. (Observed)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Valuable` — Provides real wire-level QUIC byte metrics (including framing, retransmissions, and headers) for simulations (`sim/node.go:111`) without manual stream byte wrapping.
  - Legitimacy: `Justified` — Explicitly documented at `stack.go:571-572` ("Shared connections include libp2p bytes") and verified by `serve_test.go:212-268`.
  - Design Pressure: `Local` — Shares `A-001` (conflated dual-view metrics) with `B-011`: accurate ethp2p-only bandwidth attribution on live dual-view production nodes is impossible while `quic.Conn.ConnectionStats()` mixes both views.
  - Renegotiability: `Relaxable` — Separating physical connections (`CF-001`) makes `ConnectionStats()` exact for ethp2p automatically; otherwise per-stream byte counters would be needed.
  - Counterfactual Dividend: `Negligible` — Automatically becomes exact under `CF-001`.
- **Disposition:** `Preserve` (Ref: `None`)

### B-059: Core module coupling to custom `go-libp2p` fork (`replace` directive) and ~65 transitive deps even for pure-ethp2p consumers
- **Parent / Children:** `B-011` / `None`
- **Scope & Type:** `Operational` · `Assumption`
- **Statement:** The root `github.com/ethp2p/ethp2p` module imports `github.com/libp2p/go-libp2p/p2p/transport/quicreuse` directly inside `transport/endpoint.go` and `transport/libp2p.go`, pins `go-libp2p v0.50.0` via a root `replace` directive to an unpublished/pre-release fork (`v0.50.1-0.20261005093136-3a7331e50787`), and pulls ~65 transitive dependencies (WebRTC, WebTransport, UPnP, Yamux, Noise, Prometheus, fx) into every downstream build—even pure-ethp2p builds—while Go ignores `replace` directives in external downstream modules.
- **Evidence:** `go.mod:8,16-99`, `transport/endpoint.go:14`, `transport/libp2p.go:15,19` (`// TODO: try to get rid of the libp2p import here`). (Observed in `go.mod` & imports; Go downstream `replace`-ignore semantics verified by Go modules spec)
- **Conflicts:** `None`
- **Assessments:**
  - Necessity: `Incidental` — Purely an artifact of hosting `quicreuse.QUICTransport`/`LendTransport` inside the core `transport` package rather than an optional adapter sub-module (`go.mod` / `transport/libp2p.go:19`).
  - Legitimacy: `Unfounded` — Explicitly marked as unwanted debt in `transport/libp2p.go:19` (`TODO`), and breaks external Go consumers because Go ignores root `replace` directives when `ethp2p` is imported as a dependency!
  - Design Pressure: `Architectural` — Forces every pure-ethp2p consumer (consensus/execution experiments, light clients) to compile the entire `go-libp2p` dependency tree and fails unless downstream repos duplicate the custom `replace` fork (`CF-008`, `CF-001`).
  - Renegotiability: `Eliminable` — Immediately eliminable independently of Fork 1 (`CF-008`) by extracting `Libp2p()` / `quicreuse` types into a tiny separate Go sub-module (`ethp2p/libp2padapter` or narrow interface callback), or completely vanished under `CF-001`.
  - Counterfactual Dividend: `Transformative` — Standalone extraction (`CF-008`) delivers `Substantial` build/supply-chain relief immediately; full removal (`CF-001`) delivers `Transformative` simplification.
- **Disposition:** `Eliminate` (Ref: `CF-001, CF-008`)

### B-060: Dual Shadow/Simnet deterministic simulation harnesses driving production `ethp2p` with UDP serialization (`shadowUDPConn`) and IPv4 canonicalization (`canonicalSimnetConn`)
- **Parent / Children:** `None` / `None`
- **Scope & Type:** `Operational` · `Capability`
- **Statement:** Both `sim` drivers (`ShadowDriver` for 1000+ node discrete-event simulation and `SimnetDriver` for in-process `testing/synctest` up to ~16 nodes) run the real production `ethp2p.Stack` + `broadcast.Engine` + `rs` stack with deterministic ChaCha8 node identities (`nodeIdentity`), wrapping `net.PacketConn` in `shadowUDPConn` (1-token mutex serializing concurrent UDP writes for Shadow compatibility) or `canonicalSimnetConn` (normalizing 4-byte IPv4 addresses across `enr` and `simnet`), and resolving peers statically from `topology.json` (plus a 10s + 2m pre-publish settle wait).
- **Evidence:** `sim/node.go:30-217`, `sim/driver_shadow.go:26-96` (`shadowUDPConn`), `sim/driver_simnet.go:65-135` (`canonicalSimnetConn`), `sim/host.go:17-47` (`nodeIdentity`, `nodeRecord`), `.github/workflows/ci.yml:72-96`, `.github/workflows/shadow-smoke.yml:1-80`. (Observed for `simnet`/trace tests; Shadow execution Statically Inferred)
- **Conflicts:** `C-010, C-019, C-020`
- **Assessments:**
  - Necessity: `Valuable` — Driving the exact production networking stack inside deterministic `synctest` and Shadow topologies prevents mock-network drift and benchmarks real QUIC congestion/stream interactions (`sim/host.go:1-3`).
  - Legitimacy: `Verified` — Exercised by CI (`simnet-rs`, `simnet-gossipsub`) and weekly `shadow-smoke.yml`.
  - Design Pressure: `Local` — Clean harness wrapper around `net.PacketConn` and `Stack`, though hardcoded `10s + 2m` startup waits and static topology dialing bypass peer discovery.
  - Renegotiability: `Relaxable` — `sim` configs/drivers evolve independently of core protocol commitments (e.g., updating `sim/README.md` `C-020` or pruning dead RLNC YAML configs `C-010`).
  - Counterfactual Dividend: `Negligible` — Harness adaptations remain isolated to `sim/`.
- **Disposition:** `Preserve` (Ref: `None`)
