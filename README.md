# ethp2p

ethp2p is a next-generation peer-to-peer networking stack purpose-built for Ethereum.
Its design principles are vertical integration, mechanical sympathy, zero idle resources, privacy by default, and the conviction that in a time-critical protocol, consistent performance *is* an essential part of correctness.

ethp2p runs natively on QUIC v1 and TLS 1.3 beside stock `go-libp2p`—sharing one UDP socket and one physical QUIC connection per peer—and replaces generic sequential store-and-forward propagation with object-specific whole-object and erasure-coded broadcast.
ethp2p is guided by [EIP-7870 (Hardware and Bandwidth Recommendations)](https://eips.ethereum.org/EIPS/eip-7870) so home stakers and constrained nodes remain first-class participants alongside high-bandwidth builders and relays.

<img width="1024" height="792" alt="ethp2p architecture" src="https://github.com/user-attachments/assets/ee3f0878-123b-410b-9caf-6b15b2b10cc0" />

## Architecture and module layout

ethp2p v2 is organized into **three clean Go modules** (Go 1.27, `quic-go v0.64.1`):

| Module | Path | Direct dependencies | Role |
| ------ | ---- | ------------------- | ---- |
| Core stack | `.` (`github.com/ethp2p/ethp2p`) | `quic-go`, `secp256k1`, `reedsolomon`, `x/crypto`, `protobuf` (zero `go-libp2p`, zero `simnet`) | `identity`, `enr`, `wire`, `frame`, `transport`, passive `ethp2p` stack, `broadcast`, `broadcast/whole`, `broadcast/rs` |
| Stock libp2p bridge | `compat/libp2p` | Stock `go-libp2p v0.51.0` (zero forks), `multiaddr`, `quic-go v0.64.1` | Shared-socket dual-stack adapter (`NewEndpoint`, `NewTransport`) |
| Simulation suite | `sim` | `simnet`, `go-libp2p`, `go-libp2p-pubsub`, `quic-go`, `yaml.v3` | Shadow and deterministic `testing/synctest` Simnet driver + wire bake-off ([`sim/BAKEOFF.md`](sim/BAKEOFF.md)) |

### Layers

| Layer | Highlights | Status |
| ----- | ---------- | ------ |
| Transport | QUIC v1 + TLS 1.3 (`quic-go v0.64.1`), ALPN profiles (`ethp2p_0p`, `ethp2p_0d`, `libp2p`), ALPN-time capacity decline, post-admission `ReleaseLibp2p`, asymmetric close, RFC 9221 datagrams | Implemented |
| Control | `HELLO + FIN` on uni stream 0, proto3 forward-compat (unknown fields ignored), verified optional EIP-778 ENR, direct `CONNECTION_CLOSE` shutdown | Implemented |
| Broadcast | Self-contained whole-object (`kind=1`) & Merkle-verified RS shard (`kind=2`) streams, RFC 9218 non-incremental priority, RFC 9221 `ENOUGH` datagrams (`kind=3`), `AfterValidation` vs `VerifiedCutThrough`, bounded pull `Delivery`, non-generic `Scheme`/`Session` SPI | Implemented |
| Peering | Duty-aware peer selection, composite scoring, supernode emergence, external `discv5` integration | Designing |
| Privacy | 2-hop mixnet, RLN spam resistance, proof of validator, decoy traffic | Research |

### Stance on RFC 9221 datagrams

RFC 9221 QUIC datagrams are implemented across `transport` and `ethp2p` (`uvarint(protocol_id) || payload`, bounded drop-on-overflow receive ring of 128 entries per `(conn, protocol)`).
ethp2p enforces a strict usage policy ([Datagrams](specs/01-transport/05-datagrams.md)):

- **Allowed:** small (`< 1,100` bytes), ephemeral, fire-and-forget messages—soft-state broadcast `ENOUGH(topic, objectID)` hints (which reduced wasted tail bytes by 11.4% in `VerifiedCutThrough` and 57.5% in `AfterValidation` in [`sim/BAKEOFF.md`](sim/BAKEOFF.md)), unaggregated or batched attestations, idempotent routing snapshots, and RTT probes.
- **Forbidden:** large erasure-coded shards or objects exceeding one MTU, and hard-state control messages (`HELLO`, `SUB`/`UNSUB`).

### Stance on `discv5` and ENR

Peer discovery (`discv5`) is intentionally kept outside `transport` and the passive core `ethp2p.Stack` as an external sibling seam ([ENR](specs/00-foundations/07-enr.md)):

- `discv5` imports only `identity` and `enr` and binds its own dedicated UDP `net.PacketConn` (never multiplexed onto QUIC's UDP socket).
- Nodes advertise supported ethp2p ALPN profiles in their EIP-778 record under key `"ethp2p"` (`enr.EntryEthp2p`: `Ethp2pCapPrefix`, `Ethp2pCapDirection`).
- Live record updates propagate into subsequent `HELLO` exchanges via `Stack.SetLocalRecord`, and discovered records dial cleanly via single-flight coalescing `ethp2p.DialRecord`.

## Specifications

All specifications live in [`specs/`](specs/README.md) under **CC0 1.0** ([`specs/LICENSE`](specs/LICENSE)):

| Area | Specs |
| ---- | ----- |
| Foundations | [Overview](specs/00-foundations/01-overview.md), [Conventions](specs/00-foundations/02-conventions.md), [Terminology](specs/00-foundations/03-terminology.md), [Registries](specs/00-foundations/04-registries.md), [Identity](specs/00-foundations/05-identity.md), [Outcome codes](specs/00-foundations/06-outcome-codes.md), [ENR](specs/00-foundations/07-enr.md) |
| Transport | [QUIC and TLS](specs/01-transport/01-quic-and-tls.md), [Streams](specs/01-transport/02-streams.md), [Connection lifecycle](specs/01-transport/03-connection-lifecycle.md), [libp2p compatibility](specs/01-transport/04-libp2p-compat.md), [Datagrams](specs/01-transport/05-datagrams.md) |
| Control | [Control protocol](specs/05-control/01-control.md) |
| Broadcast | [Broadcast framework](specs/03-broadcast/01-broadcast-framework.md), [Broadcast protocol](specs/03-broadcast/02-broadcast-protocol.md), [Reed-Solomon](specs/03-broadcast/05-reed-solomon.md), [RLNC (proposed)](specs/03-broadcast/06-rlnc.md), [Attestation propagation (proposed)](specs/03-broadcast/07-attestation-propagation.md), [Committee attestation (proposed)](specs/03-broadcast/08-committee-attestation.md) |
| Peering, privacy, adoption, roadmap | [Peering](specs/02-peering/01-peering.md), [Privacy](specs/04-privacy/01-privacy.md), [Execution payloads](specs/06-adoption/01-execution-payloads.md), [Legacy peers](specs/09-roadmap/01-legacy-peers.md) |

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

	// Shared QUIC endpoint for ethp2p + stock go-libp2p (or transport.NewEndpoint for pure ethp2p).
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

For small `<= 64 KiB` `AfterValidation` topics (such as headers or compact gossip), swap `rs.NewScheme(...)` for `whole.NewScheme()` from `github.com/ethp2p/ethp2p/broadcast/whole`.

## Development and testing

Dev tools are pinned in [`mise.toml`](mise.toml): run `mise install` once, then `mise tasks` lists available commands.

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

# Run a single simulation
mise run shadow -- config.yaml

# Run deterministic in-process Simnet tests
mise run test-simnet
```

Two simulation drivers are supported:

- **Shadow:** discrete-event network simulator running each node as a separate process with simulated network I/O; scales to 1,000+ nodes (requires [Shadow](https://shadow.github.io/)).
- **Simnet:** in-process real QUIC over `marcopolo/simnet` inside Go's `testing/synctest` virtual time for deterministic, fast iteration with zero external dependencies (used to generate [`sim/BAKEOFF.md`](sim/BAKEOFF.md)).

## Stance on intellectual property

ethp2p is developed in alignment with CROPS principles: censorship and capture resistance, open source, privacy, and security.
Open source is non-negotiable.
We explored patent-encumbered coding schemes (such as RLNC) for analytical comparison only; ethp2p ships only unencumbered schemes (`broadcast/whole` and `broadcast/rs`).

## License

- **Code:** Dual-licensed under the [Apache License, Version 2.0](LICENSE-APACHE) or the [MIT License](LICENSE-MIT), at your option (see [`LICENSE`](LICENSE)).
- **Specifications (`specs/`):** Dedicated to the public domain under [CC0 1.0 Universal](specs/LICENSE).
