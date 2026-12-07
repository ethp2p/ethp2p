# Simulation package

Network simulation infrastructure for evaluating ethp2p v2 broadcast strategies (`RS` and `Whole`) against a stock `go-libp2p` `gossipsub` baseline. Supports configurable topologies derived from real Ethereum node distributions, two execution drivers (Shadow for scale, Simnet over `testing/synctest` for deterministic fast iteration), and a Python CLI (`simctl`) for orchestration.

See [`BAKEOFF.md`](BAKEOFF.md) for the Phase 1 wire bake-off and the production v2 verification addendum on `quic-go v0.64.1`.

## Prerequisites

- **Go 1.27+** (no `GOEXPERIMENT` flags needed; `testing/synctest` is standard)
- **Python 3.12+** with **uv** for the `simctl` CLI
- **Shadow 3.3+** for Shadow mode simulations (see [shadow.github.io](https://shadow.github.io/docs/guide/install/))

## Quick start

```bash
# Install CLI (from sim/cli directory)
cd sim/cli && uv sync

# Generate default config
uv run simctl init -o config.yaml

# Run simulation (driver is set in config: simulation.driver)
uv run simctl run ../configs/ci-shadow-smoke.yaml --output-dir=/tmp/shadow-smoke

# Analyze saved results
uv run simctl analyze /tmp/shadow-smoke
```

## Configuration

A single YAML schema drives both Go binaries and `simctl`. Each config has four sections: `simulation`, `strategies` (or singular `strategy`), `workload`, and `topology`.

### Run config

See [`configs/ci-shadow-smoke.yaml`](configs/ci-shadow-smoke.yaml) for a minimal 4-node Shadow smoke config, and [`configs/100n-256kb-rs-whole-gossipsub.yaml`](configs/100n-256kb-rs-whole-gossipsub.yaml) for a multi-strategy realistic comparison.

```yaml
simulation:
  driver: shadow               # shadow or simnet
  log_level: info              # debug, info, warn, error
  trace_file: trace.bctrace    # optional .bctrace event output

strategies:
  - name: RS                   # RS, Whole, or gossipsub
    data_shards: 16
    parity_shards: 16
    forward_multiplier: 4
    relay_mode: VerifiedCutThrough

  - name: Whole
    relay_mode: AfterValidation

  - name: gossipsub

workload:
  num_messages: 2
  message_size: 262144         # bytes
  publish_wait_seconds: 10.0
  stop_time_minutes: 10.0

topology:
  generate:                    # Python generates topology before running Go
    num_nodes: 100
    degree: 8
    type: realistic            # random, ring, or realistic
    seed: 42
    super_node_fraction: 0.05
```

The `topology` section has two mutually exclusive modes:

- **`topology.generate`**: `simctl` generates a topology JSON file from these parameters, saves it alongside the run config, and writes a resolved config with `topology.file` before invoking Go.
- **`topology.file`**: Points directly to a pre-existing topology JSON file. Go reads this directly and errors if only `topology.generate` is present.

### Strategy parameters

Each strategy reads only its own fields; unknown fields are ignored.

| Strategy | Fields | Defaults |
|---|---|---|
| `RS` | `data_shards`, `parity_shards`, `forward_multiplier`, `relay_mode` | `16`, `16`, `4`, `VerifiedCutThrough` |
| `Whole` | `relay_mode` | `AfterValidation` |
| `gossipsub` | (none) | stock `go-libp2p-pubsub` gossipsub |

`relay_mode` accepts `VerifiedCutThrough` or `AfterValidation`.

## Topology generation

Topology generation is handled by Python (`sim/cli/simctl/topology.py`) using Ethereum network crawl data in `sim/cli/data/`:

- **`data/country_weights.json`**: Relative frequency of Ethereum nodes per country for weighted country assignment.
- **`data/country_latencies.json`**: Country-to-country RTT matrix used to assign edge latencies.

Bandwidth is assigned by role:
- Node 0 (block builder): 50 Mbps up / 100 Mbps down
- Super nodes (`super_node_fraction`): 1024 / 1024 Mbps
- Regular nodes: 50 / 50 Mbps

The output `topology.json` contains `nodes` (`num`, `upload_bw_mbps`, `download_bw_mbps`, `country`) and `edges` (`source`, `target`, `latency_ms`).

## CLI reference

```text
simctl
├── init               # Generate default config YAML
├── topology           # Generate standalone topology JSON
├── run                # Run single- or multi-strategy simulation
├── analyze            # Parse and tabulate simulation results
└── remote
    └── run            # Sync codebase and run simulation on a remote host
```

```bash
simctl run config.yaml --output-dir=results/
simctl analyze results/
simctl remote run config.yaml --host=user@server --dry-run
```

## Execution modes

- **Shadow mode**: Runs each node as a separate `sim/cmd/shadow` process inside the Shadow discrete-event simulator (`100` to `1,000+` nodes).
- **Simnet mode**: Runs all nodes in-process over `marcopolo/simnet` inside Go's `testing/synctest` virtual clock for deterministic fast iteration (no Shadow binary required).

## Running tests

`sim` is its own Go module (isolated from the root `ethp2p` module so `go-libp2p` and `simnet` never leak into root `go.mod`):

```bash
cd sim

# Unit, trace, and Simnet integration tests
go test -race -count=1 ./...

# Production v2 verification benchmarks (Checks A & B in BAKEOFF.md §6)
go test -v -count=1 -run TestVerifyV2Priority . -v2.bench
go test -v -count=1 -run TestVerifyV2Matrix . -v2.bench

# Python CLI unit tests
cd cli && uv run python -m unittest discover -s tests
```

## Adding a new strategy

Implement `broadcast.Scheme` and wire it in `Strategy.BuildScheme()` and `Strategy.Validate()` in [`config.go`](config.go) (for non-`broadcast` baselines, implement `Node` directly as in [`strategy_gossipsub.go`](strategy_gossipsub.go)), then mirror the strategy name and parameters in [`cli/simctl/config.py`](cli/simctl/config.py).

## Package layout

```text
sim/
├── BAKEOFF.md             # Phase 1 wire bake-off & v2 verification addendum
├── config.go              # RunConfig, Strategy, BuildScheme
├── scenario.go            # Scenario orchestration & RunSimnetScenario
├── node.go                # Node interface & BroadcastNode (ethp2p v2)
├── host.go                # Deterministic sim identity, ENR, message<->ObjectID mapping
├── driver.go              # Driver interface
├── driver_simnet.go       # In-process Simnet driver
├── driver_shadow.go       # Shadow driver
├── readiness.go           # Bidirectional mesh readiness checks
├── warmup.go              # BDP-scaled congestion-window warmup
├── observer.go            # Per-object origin/relay bytes & verdict observer
├── collector.go           # Metrics aggregation
├── trace_writer.go        # .bctrace event writer
├── trace_observer.go      # Trace-level broadcast.Observer adapter
├── strategy_gossipsub.go  # Stock go-libp2p gossipsub baseline
├── verify_v2_test.go      # Reproducible v2 priority & Simnet matrix checks (-v2.bench)
├── configs/               # Curated Shadow YAML configs
├── cmd/
│   ├── shadow/            # Shadow node binary (--config, --node-num)
│   └── simnet/            # Simnet test runner (--config)
└── cli/
    ├── simctl/            # Python orchestration CLI
    └── data/              # Geographic weights & RTT latency matrix
```
