---
status: shipped
---

# Faulty-mesh resilience & loss-churn ceiling

`ethp2p` gates broadcast releases against deterministic adversarial Simnet topologies combining Byzantine peers, UDP packet loss, and mid-slot relay disconnects, while documenting the current congestion-control ceiling under high uniform loss.

## Motivation

Fault-free mesh benchmarks omit Byzantine attack vectors: a peer trickling `1 B / 200 ms` can pin a shard reservation slot, corrupted shards waste verification cycles, forged datagrams attempt to poison routing, and packet loss paired with churn exposes transport congestion-control bottlenecks.

## Technical details

### Adversarial faulty-mesh gate

A `20`-node `6`-regular mesh (`25 Mbps` symmetric) runs receiver-steered Reed-Solomon (`k = 16`, `p = 16`, `fm = 4`, immediate shard forwarding) under `0.5%` deterministic UDP packet loss and `1` mid-run healthy relay disconnect.

Simultaneously, `15%` (`3/20`) of nodes act as faulty peers: slow-trickle (`1 B / 200 ms`) reservation squatters, corrupted Merkle shard injectors, and forged inventory/`ENOUGH` datagram flooders:

| Payload (cap) | Healthy delivered | Hit % | `p50` | `p99` | Corrupt | Faults (bad / healthy) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `256 KiB` (`2 s`, 3-rep) | `45/45` | **`100.0%`** | `440–462 ms` | `531–547 ms` | **`0`** | `7 / 0` (`100%`) |
| `2.0 MiB` (`4 s`, race) | `15/15` | **`100.0%`** | `2,593 ms` | `3,613 ms` | **`0`** | `2 / 0` (`100%`) |
| `2.0 MiB` (`4 s`, 3-rep) | `44/45` | **`97.8%`** | `2,472–2,807 ms` | `3,242 / MISS / 3,292 ms` | **`0`** | `12 / 0` (`100%`) |

### Loss-churn frontier

On `mesh-12-loss2-churn` (`12`-node `4`-regular mesh, `2%` random UDP packet loss, `2` mid-run origin-neighbor disconnects, `4 s` cap), `64 KiB` and `256 KiB` deliver `27/27` (`100%`), whereas `2.0 MiB` delivers `6/27` (`22.2%`, `MISS`).

## Limits & caveats

Classical Reno congestion control (`β = 0.7`) sharply throttles single-link throughput under `2%` uniform packet loss, creating the `2.0 MiB` cliff on `mesh-12-loss2-churn` (though full-mesh broadcast runs do not isolate Reno as the sole variable).

Across `45` healthy `2.0 MiB` deliveries under combined `15%` Byzantine faults, `0.5%` loss, and churn, one node missed the `4 s` cap (`97.8%` hit rate, `0` corrupt), making `2.0 MiB` under simultaneous loss and churn margin-sensitive.

## Upcoming work

Next work evaluates non-Reno QUIC congestion control (`CUBIC` / `BBRv3`) to raise the `2.0 MiB` delivery ceiling under `2%` packet loss and peer churn.

## Implementation notes

`sim/fault_resilience_test.go`, `sim/verify_v2_test.go`, and `broadcast/reservation.go` run on `quic-go v0.64.1` (hardcoded Reno, `β = 0.7`).

Reproduce the `256 KiB` race smoke with `(cd sim && go test -race -count=1 -v -run TestFaultyMeshResilience .)` and the full 3-rep matrix with `(cd sim && go test -count=1 -v -run TestFaultyMeshResilienceMatrix . -v2.bench)`.
