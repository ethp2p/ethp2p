# ethp2p research program

`ethp2p` is a QUIC-native peer-to-peer networking stack and research program built for Ethereum consensus and execution clients.
Full engineering notes, protocol designs, and benchmark reports are published at **[ethp2p.github.io/ethp2p](https://ethp2p.github.io/ethp2p/)** (built from [`specs/`](specs/README.md)).

`ethp2p` runs on QUIC v1 and TLS 1.3 beside stock `go-libp2p` (sharing one UDP socket and one physical QUIC connection per peer) and pairs consensus-timed scheduling and client-owned peering with whole-object and erasure-coded Reed-Solomon broadcast, zero-negotiation RPC, set reconciliation, and private column retrieval.

Design budgets follow [EIP-7870 (Hardware and Bandwidth Recommendations)](https://eips.ethereum.org/EIPS/eip-7870) so home stakers on `25 Mbps` links remain participants alongside higher-bandwidth relays and builders.

<img width="1024" height="792" alt="ethp2p architecture" src="https://github.com/user-attachments/assets/ee3f0878-123b-410b-9caf-6b15b2b10cc0" />

## Architecture and module layout

The repository is organized into three Go modules (`Go 1.27`, `quic-go v0.64.1`) plus the static documentation site:

| Component | Path | Dependencies | Role |
| --- | --- | --- | --- |
| Core stack | `.` (`github.com/ethp2p/ethp2p`) | `quic-go`, `secp256k1`, `reedsolomon`, `x/crypto`, `protobuf` (zero `go-libp2p`, zero `simnet`) | `identity`, `enr`, `wire`, `frame`, `schedule`, `transport`, `ethp2p`, `broadcast`, `broadcast/whole`, `broadcast/rs`, `reqresp`, `peering`, `reconcile`, `obliviouspull` |
| Stock libp2p bridge | `compat/libp2p` | Stock `go-libp2p v0.51.0` (zero forks), `multiaddr`, `quic-go v0.64.1` | Shared-socket dual-stack adapter (`NewEndpoint`, `NewTransport`) and native-backed `stackhost` facade (`compat/libp2p/stackhost`) |
| Simulation suite | `sim` | `simnet`, `go-libp2p`, `go-libp2p-pubsub`, `quic-go`, `yaml.v3` | Multi-process Shadow and deterministic `testing/synctest` Simnet harnesses ([`sim/BAKEOFF.md`](sim/BAKEOFF.md)) |
| Documentation site | `site/` | Vite, React, TypeScript | Static site and editorial/link build gate publishing [`specs/`](specs/README.md) to `https://ethp2p.github.io/ethp2p/` |

### Layers

| Layer | Scope | Status |
| --- | --- | --- |
| Foundations | `secp256k1` wire identity, Classical/PQAI regimes, consensus-timed spans and uplink budgets, minimal varint wire framing, outcome codes, EIP-778 ENR | `5/5` shipped |
| Transport | QUIC v1 + TLS 1.3, hybrid `X25519MLKEM768` key exchange, zero-negotiation streams with non-incremental RFC 9218 priority, one-shot `HELLO`, connection lifecycle events, RFC 9221 datagrams | `5/5` shipped |
| Peering | Client-owned peer table, 128-bit subnet masks, deterministic planning, ASN/IP diversity (`peering`); external Discovery v5 seam proposed | `1/2` shipped |
| Broadcast | Topic framework, store-and-forward and immediate shard forwarding, whole-object and receiver-steered Reed-Solomon schemes (`ENOUGH` and inventory datagrams); 2D RS proposed | `2/3` shipped |
| RPC & sync | Zero-negotiation numeric `(method, version)` streaming RPC (`reqresp`) and `GF(2^64)` BCH PinSketch set reconciliation (`reconcile`) | `2/2` shipped |
| Privacy | 4-peer XOR-PIR oblivious column pull (`obliviouspull`); 2-hop anonymous broadcast proposed | `1/2` shipped |
| Adoption | Shared-socket libp2p coexistence (`ethp2p_0p`, `ethp2p_0d`, `libp2p`) and zero-RTT `stackhost` facade for unmodified GossipSub/RPCs; Prysm shim and ePBS payload rollout proposed | `2/4` shipped |
| PQAI roadmap | Post-Quantum & AI transition map linking shipped primitives and unbuilt extensions | `0/1` shipped |

### Stance on RFC 9221 datagrams

RFC 9221 QUIC datagrams use the same protocol-prefix demultiplexing as native streams (`varint(protocol_id) || payload`) over bounded `128`-slot drop-on-full queues and a `1,152 B` initial MTU payload budget ([RFC 9221 datagrams](specs/01-transport/05-datagrams.md)):

- **Intended uses:** small (`< 1,100 B`), ephemeral, soft-state messages such as broadcast `ENOUGH` tail-suppression hints and Reed-Solomon advisory inventory snapshots, unaggregated attestations, and RTT probes.
- **Excluded uses:** multi-MTU shards or objects and hard-state control messages (`HELLO`, `SUB`, `UNSUB`).

### Stance on `discv5` and ENR

Peer discovery stays outside `transport` and `ethp2p.Stack` as an external sibling seam ([ENR & peer addressing](specs/00-foundations/05-enr.md), [Discovery v5](specs/02-peering/02-discovery-v5.md)):

- Discovery imports only `identity` and `enr` and binds its own UDP socket rather than multiplexing onto QUIC's UDP socket.
- Nodes advertise supported `ethp2p` ALPN profiles under ENR key `"ethp2p"` (`0x01` for `ethp2p_0p`, `0x02` for `ethp2p_0d`, `0x03` for both).
- Updated signed records propagate into later `HELLO` exchanges via `Stack.SetLocalRecord`, and discovered records dial through single-flight coalescing `ethp2p.DialRecord`.

## Specifications

All 27 engineering notes (`20` `shipped`, `7` `proposal`) live in [`specs/`](specs/README.md) under **CC0 1.0** ([`specs/LICENSE`](specs/LICENSE)) and are published online at [ethp2p.github.io/ethp2p](https://ethp2p.github.io/ethp2p/):

| Area | Notes |
| --- | --- |
| Foundations (`5/5`) | [Overview & architecture](specs/00-foundations/01-overview.md), [Identity & cryptographic regimes](specs/00-foundations/02-identity-and-profiles.md), [Spans & uplink budgets](specs/00-foundations/03-spans-and-budgets.md), [Wire framing & outcome codes](specs/00-foundations/04-wire-and-outcomes.md), [ENR & peer addressing](specs/00-foundations/05-enr.md) |
| Transport (`5/5`) | [QUIC v1, TLS 1.3 & hybrid key exchange](specs/01-transport/01-quic-and-tls.md), [Streams & RFC 9218 priorities](specs/01-transport/02-streams-and-priorities.md), [HELLO & protocol intersection](specs/01-transport/03-hello.md), [Connection lifecycle & events](specs/01-transport/04-connection-lifecycle.md), [RFC 9221 datagrams](specs/01-transport/05-datagrams.md) |
| Peering (`1/2`) | [Client-owned peer book & diversity](specs/02-peering/01-peer-book.md), [Discovery v5 (proposal)](specs/02-peering/02-discovery-v5.md) |
| Broadcast (`2/3`) | [Broadcast framework & wire protocol](specs/03-broadcast/01-framework-and-protocol.md), [Reed-Solomon & receiver-steered broadcast](specs/03-broadcast/02-reed-solomon.md), [2D Reed-Solomon (proposal)](specs/03-broadcast/03-2d-reed-solomon.md) |
| RPC & sync (`2/2`) | [Zero-negotiation request/response RPC](specs/04-rpc-and-sync/01-reqresp.md), [GF(2^64) BCH set reconciliation](specs/04-rpc-and-sync/02-reconcile.md) |
| Privacy (`1/2`) | [4-peer XOR-PIR oblivious pull](specs/05-privacy/01-oblivious-pull.md), [Anonymous broadcast exploration (proposal)](specs/05-privacy/02-anonymous-broadcast.md) |
| Adoption (`2/4`) | [Shared-socket libp2p coexistence](specs/06-adoption/01-libp2p-coexistence.md), [Stock GossipSub & RPCs over ethp2p](specs/06-adoption/02-stackhost-gossipsub.md), [Prysm zero-diff sync shim (proposal)](specs/06-adoption/03-prysm-shim.md), [Execution payloads over Reed-Solomon (proposal)](specs/06-adoption/04-execution-payloads.md) |
| Benchmarks (`2/3`) | [500-node Shadow & Tier-1 Simnet benchmarks](specs/07-benchmarks/01-shadow-and-simnet.md), [Faulty-mesh resilience & loss-churn ceiling](specs/07-benchmarks/02-fault-gates-and-churn.md), [Hostile-wire fuzzing & allocation budgets (proposal)](specs/07-benchmarks/03-fuzz-and-alloc-budget.md) |
| PQAI (`0/1`) | [PQAI (Post-Quantum & AI) roadmap (proposal)](specs/08-pqai/01-roadmap.md) |

## Quickstart

A minimal dual-stack node sharing one UDP socket with stock `go-libp2p` and running Reed-Solomon broadcast:

```go
package main

import (
	"context"
	"crypto/sha256"
	"net"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/broadcast/rs"
	compatlibp2p "github.com/ethp2p/ethp2p/compat/libp2p"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
	"github.com/libp2p/go-libp2p"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	key, err := identity.GenPrivKey()
	if err != nil {
		panic(err)
	}
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	defer pc.Close()

	// Shared QUIC endpoint for ethp2p + stock go-libp2p
	// (or transport.NewEndpoint for native-only ethp2p).
	ep, hostOpt, err := compatlibp2p.NewEndpoint(key, pc, transport.Interop())
	if err != nil {
		panic(err)
	}
	defer ep.Close()

	host, err := libp2p.New(hostOpt)
	if err != nil {
		panic(err)
	}
	defer host.Close()

	stack, err := ethp2p.NewStack(ep, ethp2p.Config{PrivKey: key})
	if err != nil {
		panic(err)
	}
	defer stack.Close()

	engine, err := broadcast.New(stack, broadcast.Limits{})
	if err != nil {
		panic(err)
	}
	defer engine.Close()

	scheme, err := rs.NewScheme(rs.DefaultConfig())
	if err != nil {
		panic(err)
	}
	topic, err := engine.Join("blocks", broadcast.TopicConfig{
		Scheme: scheme,
		Relay:  broadcast.AfterValidation,
	})
	if err != nil {
		panic(err)
	}
	defer topic.Close()

	if err := ep.Start(); err != nil {
		panic(err)
	}
	go ethp2p.Serve(ctx, stack, ethp2p.ServeOptions{MaxPeers: 64})

	payload := []byte("example block payload")
	id := sha256.Sum256(payload)
	_ = topic.Publish(ctx, broadcast.Object{ID: id, Data: payload}, broadcast.PublishOptions{
		ServeUntil: time.Now().Add(12 * time.Second),
	})

	// On receivers: pull decoded objects and issue explicit verdicts.
	// d, err := topic.Receive(ctx)
	// if err == nil { _ = d.Accept() }
}
```

For small `<= 64 KiB` `AfterValidation` topics (such as headers or compact gossip), substitute `whole.NewScheme()` from `github.com/ethp2p/ethp2p/broadcast/whole`.

## Benchmarks

### 500-node Shadow benchmark

Multi-process Shadow `3.3.0` run ([`sim/configs/500n-2mb-rs-gossipsub.yaml`](sim/configs/500n-2mb-rs-gossipsub.yaml): `2.0 MiB` payload, degree-10 topology, `5%` supernodes, 2 messages, receiver-steered `RS` `k = 16, p = 16, fm = 4` with immediate shard forwarding vs. stock `go-libp2p` `GossipSub`):

| Metric (`500n`, `2.0 MiB`, msg 0 / msg 1) | `ethp2p RS` | `GossipSub` | Comparison |
| --- | ---: | ---: | ---: |
| Delivery | `499/499` / `499/499` (`100%`) | `499/499` / `499/499` (`100%`) | Parity |
| Latency `p50` | `1,649 ms` / `1,660 ms` | `8,533 ms` / `8,535 ms` | `5.1×–5.2×` faster |
| Latency `p99` | `2,110 ms` / `2,072 ms` | `10,698 ms` / `10,806 ms` | `5.1×–5.2×` faster |
| Origin upload | `9.0 MiB` / `8.8 MiB` | `20.5 MiB` / `20.5 MiB` | `2.3×` lower |
| Relay upload `p99` | `8.2 MiB` / `8.4 MiB` (`4.1–4.2×`) | `18.6 MiB` / `18.5 MiB` (`9.2–9.3×`) | `2.2×` lower |
| Redundant verified shards (`p50` / `p99`) | `0` / `0` | n/a | Zero duplicate bodies |

### Faulty-mesh resilience gate

On a deterministic `20`-node, `6`-regular Simnet mesh (`25 Mbps` symmetric) combining `15%` (`3/20`) simultaneous faulty peers (slow-trickle reservation squatters, corrupted Merkle shards, forged datagram floods), `0.5%` UDP packet loss, and a mid-slot healthy relay disconnect:

- **`256 KiB` (`2 s` cap, 3 reps):** `45/45` healthy deliveries (`100%`), `p99` `531–547 ms`, `0` corrupt, `7/0` fault attributions (bad/healthy).
- **`2.0 MiB` (`4 s` cap, 3 reps):** `44/45` healthy deliveries (`97.8%`), `p50` `2,472–2,807 ms`, `0` corrupt, `12/0` fault attributions.
- **High-loss ceiling (`2%` uniform loss + churn on `mesh-12-loss2-churn`):** `64 KiB` and `256 KiB` deliver `27/27` (`100%`), while `2.0 MiB` drops to `6/27` (`22.2%`) under `quic-go`'s hardcoded Reno congestion control.

Full benchmark tables, caveats, and reproduction commands live in [500-node Shadow & Tier-1 Simnet benchmarks](specs/07-benchmarks/01-shadow-and-simnet.md), [Faulty-mesh resilience & loss-churn ceiling](specs/07-benchmarks/02-fault-gates-and-churn.md), and [`sim/BAKEOFF.md`](sim/BAKEOFF.md).

## Development and testing

Development tools are pinned in [`mise.toml`](mise.toml): run `mise install` once, then `mise tasks` lists available commands.

```bash
# Build all three Go modules
mise run build

# Run go vet across all three modules
mise run vet

# Run race-enabled tests across root, compat/libp2p, and sim
mise run test

# Check / format specifications with rumdl
mise run specs-check
mise run specs
```

## Simulation

```bash
# Install the simulation CLI
mise run install-cli

# Run a single Shadow simulation
mise run shadow -- sim/configs/500n-2mb-rs-gossipsub.yaml

# Run deterministic in-process Simnet tests
mise run test-simnet
```

Two simulation drivers are supported:

- **Shadow:** discrete-event network simulator running each node as a separate process with simulated network I/O ([Shadow](https://shadow.github.io/)).
- **Simnet:** in-process QUIC over `marcopolo/simnet` inside Go's `testing/synctest` virtual time for deterministic runs with zero external dependencies.

## Stance on intellectual property

`ethp2p` is developed in alignment with CROPS principles: censorship and capture resistance, open source, privacy, and security.
Open source is non-negotiable.
We evaluated patent-encumbered coding schemes (such as RLNC) for analytical comparison only; `ethp2p` ships only patent-unencumbered schemes (`broadcast/whole` and `broadcast/rs`).

## License

- **Code:** Dual-licensed under the [Apache License, Version 2.0](LICENSE-APACHE) or the [MIT License](LICENSE-MIT), at your option (see [`LICENSE`](LICENSE)).
- **Specifications (`specs/`):** Dedicated to the public domain under [CC0 1.0 Universal](specs/LICENSE).
