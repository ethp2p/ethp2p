---
status: shipped
---

# 500-node Shadow & Tier-1 Simnet benchmarks

`ethp2p` validates dissemination latency, bandwidth overhead, and duplicate elimination under full QUIC v1 encryption, mutual TLS 1.3 authentication, and EIP-7870 home-staker link caps using multi-process Shadow simulations and deterministic Simnet matrices.

## Motivation

Analytic bounds and packet-free simulators omit QUIC congestion dynamics, TLS handshake overhead, stream-scheduling stalls, and tail-shard duplication.

Measuring every broadcast mechanism over real QUIC connections (while keeping undelivered nodes inside reported latency percentiles) confirms that protocol choices hold under realistic Ethereum home-staker topologies.

## Technical details

### 500-node Shadow benchmark

The flagship `500`-node Shadow topology (`degree = 10`, `5%` supernodes, `seed = 1828923`) propagates `2` consecutive `2.0 MiB` messages.

Reed-Solomon arms run `k = 16`, `p = 16`, fanout `fm = 4`, immediate shard forwarding, full per-shard Merkle proof verification, and full object reconstruction; the `GossipSub` arm runs whole-message store-and-forward gossip with no erasure coding:

| Metric (`500n`, `2.0 MiB`, msg 0 / msg 1) | RS baseline | **RS steered** | GossipSub | Steered vs. GossipSub |
| --- | ---: | ---: | ---: | ---: |
| Delivery | `499/499` / `499/499` | **`499/499` / `499/499`** | `499/499` / `499/499` | `100%` parity |
| Latency `p50` | `1,863` / `1,896 ms` | **`1,649` / `1,660 ms`** | `8,533` / `8,535 ms` | **`5.1×–5.2×` faster** |
| Latency `p99` | `2,407` / `2,470 ms` | **`2,110` / `2,072 ms`** | `10,698` / `10,806 ms` | **`5.1×–5.2×` faster** |
| Network multiplier | `1,818×` / `1,782×` | **`1,447×` / `1,429×`** | `3,079×` / `1,533×` | `-20.4%` vs. base RS |
| Origin upload | `9.1` / `9.7 MiB` | **`9.0` / `8.8 MiB`** | `20.5` / `20.5 MiB` | **`2.3×` lower** |
| Relay upload `p99` | `9.2` / `9.1 MiB` | **`8.2` / `8.4 MiB`** | `18.6` / `18.5 MiB` | **`2.2×` lower** |
| Redundant verified (`p50` / `p99`) | `8–9` / `17–19` | **`0` / `0`** (`0` invalid) | n/a | **Eliminated** |

### 100-node smokes & Tier-1 Simnet matrix

On `100`-node Shadow smokes (`degree = 8`, `5%` supernodes, `seed = 42`), `256 KiB` delivers `99/99` at `274 / 355 / 451 ms` (`p50 / p95 / p99`, `1.9 MiB` origin upload), and `2.0 MiB` delivers `99/99` at `1,565 / 1,975 / 2,282 ms` (`8.3 MiB` origin upload).

Across the Tier-1 Simnet fault-free matrix (`3` reps/cell, `333/333` delivered), receiver-steered RS cuts `mesh-20-deg6` (`25 Mbps`) `p99` from `2,807 ms` to `2,124 ms` (`-24.3%`) and wire bytes from `92.89` to `73.49 MiB` (`-20.9%`).

On `diamond-12-10mbps` (`10 Mbps` origin), `p99` drops from `3,323` to `2,702 ms` (`-18.7%`) and wire volume drops from `57.89` to `42.79 MiB` (`-26.1%`).

## Limits & caveats

Multi-process Shadow simulations on `62 GiB` RAM hosts OOM above `500` nodes, so `1,000`-node results are not published.
The `0 / 0` duplicate figure at `p50 / p99` counts fully verified duplicate shard bodies, not aborted in-flight bytes or every possible maximum.

## Implementation notes

Executed against `quic-go v0.64.1`, `go-libp2p-pubsub` (GossipSub arm), Shadow `3.3.0`, and deterministic `testing/synctest` Simnet (`sim/verify_v2_test.go`, `sim/configs/500n-2mb-rs-gossipsub.yaml`, `sim/strategy_gossipsub.go`, `TestVerifyV2Matrix`).

Reproduce the 500-node Shadow run with `uv run --project sim/cli simctl run sim/configs/500n-2mb-rs-gossipsub.yaml`.
