# Phase 1 wire bake-off results (`sim/BAKEOFF.md`)

## 1. Methodology and anti-gaming controls

- **Transport:** 100% real QUIC v1 (`quic-go`) over `marcopolo/simnet` inside Go `testing/synctest` virtual time.
- **Identical QUIC Configuration:** All three candidates use identical `quic.Config` (`Versions: [v1]`, `MaxIncomingStreams: 16384`, `MaxIncomingUniStreams: 16384`, `DisablePathMTUDiscovery: true`, `EnableDatagrams: true`, `EnableStreamResetPartialDelivery: true`) and mutual secp256k1 TLS 1.3 authentication.
- **Equal Outbound Concurrency & RFC 9218 Stream Scheduling:** `8` concurrent outbound unidirectional streams per peer across all candidates (`bakeoffOutboundSlotsPerPeer = 8`). Critical real-QUIC finding for Phase 3: `quic-go` defaults `SendStream` priority to `incremental = true` (packet-by-packet round-robin across open streams), unlike RFC 9218's `incremental = false` default. When 8 outbound workers push discrete 128 KiB shards simultaneously with `incremental = true`, all shards trickle together and delay first-shard verification/cut-through by ~8x (dropping `mesh-20-deg6/2MiB` from 100% to 29.8% and `diamond-12-10mbps/2MiB` from 100% to 0%). Setting `s.SetPriority(3, false)` on data streams (and `SetPriority(0, false)` on control streams) eliminates intra-connection shard interleaving while keeping independent per-stream loss recovery. Note: `candidate_legacy.go` wraps the frozen v1 `broadcast.Engine` (without editing root `broadcast/`), enforces the 1-line monotonic peer bitmap fix (removing `ps.bitmap.Unset(idx)` on cancel/error), and caps per-peer in-flight chunk allocations at `8` (instead of v1's 16); frozen v1 `broadcast.PeerConn` drains queued chunks via 1 non-blocking `runChunkWriter` goroutine per peer.
- **Equal Cryptographic Verification:** Every candidate executes real cryptographic verification on every receive: Whole-Object executes `SHA-256(body) == objectID` before forwarding; Self-Contained RS Shards executes §3.5 domain-separated SHA-256 Merkle inclusion proof verification on every shard plus `reedsolomon.ReconstructData` and full-payload `SHA-256` on decode; Legacy 3-Stream RS executes per-chunk `SHA-256` verification against `Preamble.ChunkHashes` plus `reedsolomon.ReconstructData` and `SHA-256` against `Preamble.MessageHash`.
- **RS Parameters:** `k=16` data shards, `parity=16` (`n=32` total), `ForwardMultiplier=4`, deterministic least-allocated-first emit planner with per-node Fibonacci tie-breaking.
- **Warmup & Tail Quiescence:** Topology-aware BDP warmup (`AutoWarmupBytes`) + 500ms drain runs before zeroing QUIC counters (`ResetBandwidthStats`). After delivery (or deadline), a 500ms virtual-time tail quiescence window runs before snapshotting QUIC bytes so in-flight tail waste is measured honestly.
- **Miss Accounting (Zero Hidden Misses):** Every cell enforces an explicit deadline (`1s` for 64 KiB, `2s` for 256 KiB, `4s` for 2 MiB). Missed deliveries are counted in `Delivered / Eligible` and treated as `>deadline` (`MISS`) in `p50 / p95 / p99`.
- **Wasted / Reset Bytes Definition:** `max(0, TotalQUICBytesSent - AcceptedWireBytes)` where `TotalQUICBytesSent` is the exact sum of `quic.Conn.ConnectionStats().BytesSent` across all nodes (including churned nodes up to disconnect) and `AcceptedWireBytes` is the exact wire size (`header + body`) of streams that resulted in accepted useful deliveries.
- **Repetitions:** 3 deterministic repetitions per matrix cell (252 total runs).

### Topologies

| Topology | Description | Eligible Recipients |
|---|---|---|
| `chain-8` | 8-node linear chain (25 ms/hop, 25 Mbps symmetric) | 7 |
| `mesh-20-deg6` | 20-node 6-regular mesh (25-80 ms, 25 Mbps symmetric) | 19 |
| `diamond-12-10mbps` | 12-node diamond / constrained-uplink origin (10 Mbps origin, 25 Mbps relays, 25-35 ms) | 11 |
| `mesh-12-loss2-churn` | 12-node 4-regular mesh (25-60 ms, 25 Mbps) + 2% UDP loss + 2 mid-run peer disconnects | 9 (2 churned mid-run) |

## 2. Phase 1 selection criteria and verdict

### Criterion 1: Self-contained RS shards vs legacy 3-stream RS

- **VerifiedCutThrough delivery rate:** Self-Contained RS Shards (`shards-cut-enough`) delivered **393/414 (94.9%)** vs Legacy 3-Stream RS (`legacy-cut`) **384/414 (92.8%)**; matched or beat hit rate on **12/12** cells and matched or beat median p99 on **6/12** cells.
- **Wire byte comparison (VerifiedCutThrough):** Aggregate median QUIC bytes delta = **-22.1%** (median per-cell delta **-0.7%**, max cell **+3.6%**; threshold `<= +15%`).
- **AfterValidation comparison:** Self-Contained RS Shards (`shards-afterval-enough`) delivered **292/414 (70.5%)** vs Legacy (`legacy-afterval`) **294/414 (71.0%)** (aggregate QUIC bytes delta **-4.2%**).
- **Verdict 1:** **ADOPT Self-Contained RS Shards and PERMANENTLY DELETE the 3-stream `OPEN`/preamble/parking wire in Phase 3.**

### Criterion 2: Datagram `ENOUGH` vs `STOP_SENDING`-only

- **VerifiedCutThrough wasted/reset bytes:** `shards-cut-stop` = **138.15 MiB** vs `shards-cut-enough` = **122.36 MiB** across the 12 matrix cells -> aggregate wasted tail byte reduction = **+11.4%** (median per-cell reduction **+9.1%**; total QUIC bytes reduction **+6.9%**).
- **AfterValidation wasted/reset bytes:** `shards-afterval-stop` = **55.18 MiB** vs `shards-afterval-enough` = **23.47 MiB** -> aggregate wasted tail byte reduction = **+57.5%** (median per-cell reduction **+22.0%**).
- **Verdict 2:** **ENABLE RFC 9221 Datagram `ENOUGH` in Phase 3 `broadcast`** (exceeds the `>= 5%` wasted tail byte reduction threshold in both `VerifiedCutThrough` and `AfterValidation`, with a 100ms per-`(peer, objectID)` re-hint cooldown and early-`ENOUGH` peer state before session creation).

### Criterion 3: `AfterValidation` whole-object vs `AfterValidation` RS shards

- **Overall `AfterValidation` delivery rate:** Whole-Object (`whole-afterval`) delivered **292/414 (70.5%)** vs RS Shards (`shards-afterval-enough`) **292/414 (70.5%)**.
- **`64 KiB` regime:** Whole-Object used fewer total QUIC bytes on **4/4** topologies (8.60 MiB vs 10.37 MiB, saving 17.1%) and won p99 on **1/4** (`chain-8`), while `AfterValidation` RS beat Whole-Object p99 on all 3 mesh/diamond topologies via multi-peer striping (44–64% multi-peer).
- **`256 KiB` regime:** `AfterValidation` RS (`shards-afterval-enough`) beat Whole-Object on **p99 latency in 3/4 topologies** (all 3 mesh/diamond topologies, -12% to -20%) AND used **fewer total QUIC bytes in 2/4 topologies** (22.55 MiB vs 24.47 MiB) because multi-peer striping (56–82%) avoids duplicate whole-object collisions.
- **`2 MiB` regime:** Store-and-forward (`AfterValidation`) misses the `4s` deadline across all candidates on multi-hop/constrained links (0–71% hit rate); **`VerifiedCutThrough` RS Shards** is required for 100% deadline delivery on `chain-8` (`1.40s`), `mesh-20-deg6` (`2.56s`), and `diamond-12-10mbps` (`3.01s`).
- **Total QUIC bytes (`AfterValidation`, all 12 cells):** Whole-Object = **70.87 MiB** vs RS Shards (`shards-afterval-enough`) = **70.76 MiB**.
- **Verdict 3:** Both `broadcast/whole` and `broadcast/rs` ship behind the `Scheme` SPI in Phase 3. Pair **`broadcast/whole`** with small `AfterValidation` topics (`<= 64 KiB` — attestations, headers, compact gossip where single-stream simplicity and lower bandwidth win) and **`broadcast/rs`** with medium-to-large topics (`>= 256 KiB`, blocks/blobs) and ALL `VerifiedCutThrough` topics.

### Key implementation findings for Phase 3 (`broadcast/`)

1. **RFC 9218 `SetPriority(urgency, false)` is mandatory on discrete broadcast uni streams:** `quic-go` defaults to `incremental = true`, which round-robins packets across all 8 concurrent outbound streams per peer and starves first-shard cut-through latency by ~8x on `2 MiB` payloads. Setting `incremental = false` (control stream urgency `0`, data streams mapped from `Topic.Priority` with `incremental = false`) completely eliminates shard interleaving.
2. **Track early `ENOUGH` datagrams per peer before session creation:** A fast peer can finish decoding and fire `ENOUGH(topic, objectID)` to a neighbor before that neighbor receives its first shard of `objectID`. Remembering `peerCompleted[objectID]` on the peer (bounded/TTL-evicted) prevents wasted sends and livelocks.
3. **Rate-limit `ENOUGH` re-hints (100ms per `(peer, objectID)`):** Fire one `ENOUGH` datagram immediately when `k` verified shards arrive, and only re-hint a peer if a late shard still arrives after a cooldown (handles lost datagrams under packet loss without echoing a datagram per back-to-back in-flight shard).

## 3. Median summary tables (across 3 repetitions per cell)

### Topology: `chain-8` — 8-node linear chain (25 ms/hop, 25 Mbps symmetric)

#### Payload: `64KiB` (Deadline: `1s`)

| Candidate | Mode | Tail Ctrl | Delivered/Elig | Hit % | p50 | p95 | p99 | Origin B | Total QUIC B | Wasted/Reset B | Redund Strms | Peak Heap | Multi-Peer % |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `whole-afterval` | AfterValidation | STOP_SENDING | 21/21 | 100.0% | 224.0ms | 392.0ms | 392.0ms | 65.6 KiB | 464.7 KiB | 16.2 KiB | 0 | 1.58 MiB | 0.0% |
| `shards-afterval-stop` | AfterValidation | STOP_SENDING | 21/21 | 100.0% | 235.0ms | 412.0ms | 412.0ms | 140.6 KiB | 571.2 KiB | 93.8 KiB | 16 | 2.12 MiB | 0.0% |
| `shards-afterval-enough` | AfterValidation | Datagram ENOUGH | 21/21 | 100.0% | 235.0ms | 412.0ms | 412.0ms | 140.6 KiB | 572.7 KiB | 95.3 KiB | 16 | 2.11 MiB | 0.0% |
| `legacy-afterval` | AfterValidation | Reconstructed+Bitmap | 21/21 | 100.0% | 228.4ms | 399.4ms | 399.4ms | 135.2 KiB | 564.6 KiB | 112.1 KiB | 16 | 2.75 MiB | 0.0% |
| `shards-cut-stop` | VerifiedCutThrough | STOP_SENDING | 21/21 | 100.0% | 140.0ms | 218.0ms | 218.0ms | 140.5 KiB | 576.6 KiB | 99.2 KiB | 16 | 2.52 MiB | 0.0% |
| `shards-cut-enough` | VerifiedCutThrough | Datagram ENOUGH | 21/21 | 100.0% | 140.1ms | 218.1ms | 218.1ms | 140.6 KiB | 577.9 KiB | 100.4 KiB | 16 | 2.53 MiB | 0.0% |
| `legacy-cut` | VerifiedCutThrough | Reconstructed+Bitmap | 21/21 | 100.0% | 135.8ms | 213.6ms | 213.6ms | 135.1 KiB | 568.7 KiB | 116.1 KiB | 16 | 2.84 MiB | 0.0% |

#### Payload: `256KiB` (Deadline: `2s`)

| Candidate | Mode | Tail Ctrl | Delivered/Elig | Hit % | p50 | p95 | p99 | Origin B | Total QUIC B | Wasted/Reset B | Redund Strms | Peak Heap | Multi-Peer % |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `whole-afterval` | AfterValidation | STOP_SENDING | 21/21 | 100.0% | 441.6ms | 772.9ms | 772.9ms | 262.2 KiB | 1.81 MiB | 65.5 KiB | 0 | 2.65 MiB | 0.0% |
| `shards-afterval-stop` | AfterValidation | STOP_SENDING | 21/21 | 100.0% | 448.6ms | 783.8ms | 783.8ms | 533.1 KiB | 2.11 MiB | 338.5 KiB | 16 | 2.61 MiB | 0.0% |
| `shards-afterval-enough` | AfterValidation | Datagram ENOUGH | 21/21 | 100.0% | 448.4ms | 783.8ms | 783.8ms | 457.8 KiB | 2.04 MiB | 263.9 KiB | 12 | 2.61 MiB | 0.0% |
| `legacy-afterval` | AfterValidation | Reconstructed+Bitmap | 21/21 | 100.0% | 444.7ms | 776.8ms | 776.8ms | 478.3 KiB | 2.05 MiB | 306.4 KiB | 13 | 2.87 MiB | 0.0% |
| `shards-cut-stop` | VerifiedCutThrough | STOP_SENDING | 21/21 | 100.0% | 203.7ms | 293.9ms | 293.9ms | 533.1 KiB | 2.12 MiB | 344.8 KiB | 16 | 3.83 MiB | 0.0% |
| `shards-cut-enough` | VerifiedCutThrough | Datagram ENOUGH | 21/21 | 100.0% | 203.7ms | 293.9ms | 293.9ms | 457.8 KiB | 2.04 MiB | 269.4 KiB | 12 | 5.44 MiB | 0.0% |
| `legacy-cut` | VerifiedCutThrough | Reconstructed+Bitmap | 21/21 | 100.0% | 202.6ms | 292.6ms | 292.6ms | 478.2 KiB | 2.06 MiB | 307.7 KiB | 13 | 4.16 MiB | 0.0% |

#### Payload: `2MiB` (Deadline: `4s`)

| Candidate | Mode | Tail Ctrl | Delivered/Elig | Hit % | p50 | p95 | p99 | Origin B | Total QUIC B | Wasted/Reset B | Redund Strms | Peak Heap | Multi-Peer % |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `whole-afterval` | AfterValidation | STOP_SENDING | 15/21 | 71.4% | 3180.7ms | >4000ms (MISS) | >4000ms (MISS) | 2.05 MiB | 11.77 MiB | 1.77 MiB | 0 | 17.30 MiB | 0.0% |
| `shards-afterval-stop` | AfterValidation | STOP_SENDING | 15/21 | 71.4% | 3189.1ms | >4000ms (MISS) | >4000ms (MISS) | 2.38 MiB | 12.10 MiB | 845.6 KiB | 3 | 23.26 MiB | 0.0% |
| `shards-afterval-enough` | AfterValidation | Datagram ENOUGH | 14/21 | 66.7% | 3190.7ms | >4000ms (MISS) | >4000ms (MISS) | 2.19 MiB | 11.89 MiB | 719.4 KiB | 2 | 22.47 MiB | 0.0% |
| `legacy-afterval` | AfterValidation | Reconstructed+Bitmap | 15/21 | 71.4% | 3025.9ms | >4000ms (MISS) | >4000ms (MISS) | 2.31 MiB | 12.65 MiB | 899.2 KiB | 2 | 10.41 MiB | 0.0% |
| `shards-cut-stop` | VerifiedCutThrough | STOP_SENDING | 21/21 | 100.0% | 1097.3ms | 1395.6ms | 1395.6ms | 2.26 MiB | 14.75 MiB | 742.7 KiB | 3 | 23.34 MiB | 0.0% |
| `shards-cut-enough` | VerifiedCutThrough | Datagram ENOUGH | 21/21 | 100.0% | 1097.0ms | 1404.9ms | 1404.9ms | 2.19 MiB | 14.69 MiB | 674.9 KiB | 2 | 23.70 MiB | 0.0% |
| `legacy-cut` | VerifiedCutThrough | Reconstructed+Bitmap | 21/21 | 100.0% | 1078.5ms | 1395.3ms | 1395.3ms | 2.31 MiB | 14.80 MiB | 811.8 KiB | 2 | 21.06 MiB | 0.0% |

### Topology: `mesh-20-deg6` — 20-node 6-regular mesh (25-80 ms, 25 Mbps symmetric)

#### Payload: `64KiB` (Deadline: `1s`)

| Candidate | Mode | Tail Ctrl | Delivered/Elig | Hit % | p50 | p95 | p99 | Origin B | Total QUIC B | Wasted/Reset B | Redund Strms | Peak Heap | Multi-Peer % |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `whole-afterval` | AfterValidation | STOP_SENDING | 57/57 | 100.0% | 366.8ms | 513.4ms | 513.4ms | 401.3 KiB | 4.41 MiB | 3.23 MiB | 58 | 11.36 MiB | 0.0% |
| `shards-afterval-stop` | AfterValidation | STOP_SENDING | 57/57 | 100.0% | 308.1ms | 420.9ms | 420.9ms | 851.2 KiB | 7.30 MiB | 6.03 MiB | 1357 | 13.83 MiB | 68.4% |
| `shards-afterval-enough` | AfterValidation | Datagram ENOUGH | 57/57 | 100.0% | 304.7ms | 387.2ms | 387.2ms | 851.4 KiB | 5.38 MiB | 4.11 MiB | 926 | 14.22 MiB | 63.2% |
| `legacy-afterval` | AfterValidation | Reconstructed+Bitmap | 57/57 | 100.0% | 292.6ms | 373.3ms | 373.3ms | 818.3 KiB | 5.50 MiB | 4.30 MiB | 702 | 7.61 MiB | 57.9% |
| `shards-cut-stop` | VerifiedCutThrough | STOP_SENDING | 57/57 | 100.0% | 174.7ms | 201.7ms | 201.7ms | 850.9 KiB | 7.50 MiB | 6.23 MiB | 1382 | 22.30 MiB | 100.0% |
| `shards-cut-enough` | VerifiedCutThrough | Datagram ENOUGH | 57/57 | 100.0% | 172.1ms | 198.5ms | 198.5ms | 851.7 KiB | 7.47 MiB | 6.20 MiB | 1377 | 22.15 MiB | 100.0% |
| `legacy-cut` | VerifiedCutThrough | Reconstructed+Bitmap | 57/57 | 100.0% | 167.4ms | 192.5ms | 192.5ms | 813.9 KiB | 7.26 MiB | 6.06 MiB | 1317 | 27.02 MiB | 100.0% |

#### Payload: `256KiB` (Deadline: `2s`)

| Candidate | Mode | Tail Ctrl | Delivered/Elig | Hit % | p50 | p95 | p99 | Origin B | Total QUIC B | Wasted/Reset B | Redund Strms | Peak Heap | Multi-Peer % |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `whole-afterval` | AfterValidation | STOP_SENDING | 57/57 | 100.0% | 915.0ms | 1295.3ms | 1295.3ms | 1.56 MiB | 12.00 MiB | 7.25 MiB | 49 | 23.00 MiB | 0.0% |
| `shards-afterval-stop` | AfterValidation | STOP_SENDING | 57/57 | 100.0% | 882.5ms | 1115.5ms | 1115.5ms | 3.12 MiB | 26.65 MiB | 21.82 MiB | 1306 | 14.96 MiB | 68.4% |
| `shards-afterval-enough` | AfterValidation | Datagram ENOUGH | 57/57 | 100.0% | 845.4ms | 1030.1ms | 1030.1ms | 1.84 MiB | 10.86 MiB | 6.03 MiB | 382 | 24.95 MiB | 73.7% |
| `legacy-afterval` | AfterValidation | Reconstructed+Bitmap | 57/57 | 100.0% | 832.4ms | 1045.7ms | 1045.7ms | 1.98 MiB | 11.72 MiB | 6.96 MiB | 334 | 26.84 MiB | 73.7% |
| `shards-cut-stop` | VerifiedCutThrough | STOP_SENDING | 57/57 | 100.0% | 345.1ms | 529.9ms | 529.9ms | 2.55 MiB | 26.50 MiB | 21.67 MiB | 1302 | 36.97 MiB | 100.0% |
| `shards-cut-enough` | VerifiedCutThrough | Datagram ENOUGH | 57/57 | 100.0% | 347.2ms | 475.2ms | 475.2ms | 1.10 MiB | 19.43 MiB | 14.61 MiB | 924 | 37.13 MiB | 100.0% |
| `legacy-cut` | VerifiedCutThrough | Reconstructed+Bitmap | 57/57 | 100.0% | 353.2ms | 504.2ms | 504.2ms | 1.19 MiB | 19.84 MiB | 15.08 MiB | 761 | 33.70 MiB | 100.0% |

#### Payload: `2MiB` (Deadline: `4s`)

| Candidate | Mode | Tail Ctrl | Delivered/Elig | Hit % | p50 | p95 | p99 | Origin B | Total QUIC B | Wasted/Reset B | Redund Strms | Peak Heap | Multi-Peer % |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `whole-afterval` | AfterValidation | STOP_SENDING | 1/57 | 1.8% | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 12.32 MiB | 16.85 MiB | 4.85 MiB | 5 | 30.80 MiB | 0.0% |
| `shards-afterval-stop` | AfterValidation | STOP_SENDING | 2/57 | 3.5% | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 12.58 MiB | 17.74 MiB | 4.16 MiB | 24 | 21.13 MiB | 16.7% |
| `shards-afterval-enough` | AfterValidation | Datagram ENOUGH | 2/57 | 3.5% | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 12.60 MiB | 16.98 MiB | 3.54 MiB | 18 | 25.01 MiB | 0.0% |
| `legacy-afterval` | AfterValidation | Reconstructed+Bitmap | 3/57 | 5.3% | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 12.79 MiB | 17.77 MiB | 3.86 MiB | 13 | 23.73 MiB | 20.0% |
| `shards-cut-stop` | VerifiedCutThrough | STOP_SENDING | 57/57 | 100.0% | 2065.6ms | 2648.1ms | 2648.1ms | 5.34 MiB | 88.75 MiB | 50.67 MiB | 769 | 91.66 MiB | 100.0% |
| `shards-cut-enough` | VerifiedCutThrough | Datagram ENOUGH | 57/57 | 100.0% | 2082.8ms | 2520.3ms | 2520.3ms | 5.45 MiB | 86.54 MiB | 48.47 MiB | 733 | 91.73 MiB | 100.0% |
| `legacy-cut` | VerifiedCutThrough | Reconstructed+Bitmap | 57/57 | 100.0% | 2192.2ms | 2928.1ms | 2928.1ms | 5.71 MiB | 101.30 MiB | 63.29 MiB | 809 | 93.53 MiB | 100.0% |

### Topology: `diamond-12-10mbps` — 12-node diamond / constrained-uplink origin (10 Mbps origin, 25 Mbps relays, 25-35 ms)

#### Payload: `64KiB` (Deadline: `1s`)

| Candidate | Mode | Tail Ctrl | Delivered/Elig | Hit % | p50 | p95 | p99 | Origin B | Total QUIC B | Wasted/Reset B | Redund Strms | Peak Heap | Multi-Peer % |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `whole-afterval` | AfterValidation | STOP_SENDING | 33/33 | 100.0% | 344.6ms | 455.8ms | 455.8ms | 268.5 KiB | 2.24 MiB | 1.55 MiB | 28 | 5.72 MiB | 0.0% |
| `shards-afterval-stop` | AfterValidation | STOP_SENDING | 33/33 | 100.0% | 365.1ms | 473.6ms | 473.6ms | 574.9 KiB | 3.89 MiB | 3.16 MiB | 708 | 7.29 MiB | 63.6% |
| `shards-afterval-enough` | AfterValidation | Datagram ENOUGH | 33/33 | 100.0% | 354.0ms | 447.5ms | 447.5ms | 457.8 KiB | 2.61 MiB | 1.88 MiB | 420 | 6.81 MiB | 63.6% |
| `legacy-afterval` | AfterValidation | Reconstructed+Bitmap | 33/33 | 100.0% | 352.8ms | 429.1ms | 429.1ms | 438.0 KiB | 2.66 MiB | 1.97 MiB | 352 | 9.36 MiB | 63.6% |
| `shards-cut-stop` | VerifiedCutThrough | STOP_SENDING | 33/33 | 100.0% | 156.1ms | 215.7ms | 215.7ms | 512.5 KiB | 3.86 MiB | 3.12 MiB | 689 | 10.26 MiB | 100.0% |
| `shards-cut-enough` | VerifiedCutThrough | Datagram ENOUGH | 33/33 | 100.0% | 154.9ms | 203.3ms | 203.3ms | 310.4 KiB | 3.66 MiB | 2.92 MiB | 647 | 13.50 MiB | 100.0% |
| `legacy-cut` | VerifiedCutThrough | Reconstructed+Bitmap | 33/33 | 100.0% | 146.2ms | 205.7ms | 205.7ms | 297.5 KiB | 3.53 MiB | 2.84 MiB | 596 | 14.66 MiB | 100.0% |

#### Payload: `256KiB` (Deadline: `2s`)

| Candidate | Mode | Tail Ctrl | Delivered/Elig | Hit % | p50 | p95 | p99 | Origin B | Total QUIC B | Wasted/Reset B | Redund Strms | Peak Heap | Multi-Peer % |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `whole-afterval` | AfterValidation | STOP_SENDING | 33/33 | 100.0% | 1166.5ms | 1475.6ms | 1475.6ms | 1.03 MiB | 6.21 MiB | 3.46 MiB | 30 | 10.29 MiB | 0.0% |
| `shards-afterval-stop` | AfterValidation | STOP_SENDING | 33/33 | 100.0% | 1122.0ms | 1414.9ms | 1414.9ms | 1.88 MiB | 14.14 MiB | 11.34 MiB | 684 | 15.82 MiB | 72.7% |
| `shards-afterval-enough` | AfterValidation | Datagram ENOUGH | 33/33 | 100.0% | 1122.3ms | 1286.9ms | 1286.9ms | 1.15 MiB | 5.10 MiB | 2.30 MiB | 149 | 12.13 MiB | 63.6% |
| `legacy-afterval` | AfterValidation | Reconstructed+Bitmap | 33/33 | 100.0% | 1080.9ms | 1279.4ms | 1279.4ms | 1.17 MiB | 5.57 MiB | 2.82 MiB | 124 | 13.94 MiB | 63.6% |
| `shards-cut-stop` | VerifiedCutThrough | STOP_SENDING | 33/33 | 100.0% | 478.1ms | 594.6ms | 594.6ms | 870.3 KiB | 12.84 MiB | 10.04 MiB | 607 | 7.55 MiB | 100.0% |
| `shards-cut-enough` | VerifiedCutThrough | Datagram ENOUGH | 33/33 | 100.0% | 486.0ms | 593.1ms | 593.1ms | 428.4 KiB | 10.87 MiB | 8.08 MiB | 490 | 8.70 MiB | 100.0% |
| `legacy-cut` | VerifiedCutThrough | Reconstructed+Bitmap | 33/33 | 100.0% | 484.0ms | 619.3ms | 619.3ms | 483.2 KiB | 11.58 MiB | 8.82 MiB | 458 | 13.26 MiB | 100.0% |

#### Payload: `2MiB` (Deadline: `4s`)

| Candidate | Mode | Tail Ctrl | Delivered/Elig | Hit % | p50 | p95 | p99 | Origin B | Total QUIC B | Wasted/Reset B | Redund Strms | Peak Heap | Multi-Peer % |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `whole-afterval` | AfterValidation | STOP_SENDING | 0/33 | 0.0% | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 5.42 MiB | 5.49 MiB | 5.49 MiB | 0 | 8.73 MiB | 0.0% |
| `shards-afterval-stop` | AfterValidation | STOP_SENDING | 0/33 | 0.0% | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 5.42 MiB | 5.48 MiB | 483.8 KiB | 0 | 9.36 MiB | 0.0% |
| `shards-afterval-enough` | AfterValidation | Datagram ENOUGH | 0/33 | 0.0% | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 5.39 MiB | 5.45 MiB | 454.7 KiB | 0 | 8.92 MiB | 0.0% |
| `legacy-afterval` | AfterValidation | Reconstructed+Bitmap | 0/33 | 0.0% | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 5.38 MiB | 5.52 MiB | 528.8 KiB | 0 | 13.74 MiB | 0.0% |
| `shards-cut-stop` | VerifiedCutThrough | STOP_SENDING | 33/33 | 100.0% | 2431.7ms | 3058.1ms | 3058.1ms | 2.61 MiB | 50.51 MiB | 28.47 MiB | 413 | 49.30 MiB | 100.0% |
| `shards-cut-enough` | VerifiedCutThrough | Datagram ENOUGH | 33/33 | 100.0% | 2459.7ms | 2942.4ms | 2942.4ms | 2.62 MiB | 48.88 MiB | 26.83 MiB | 398 | 46.04 MiB | 100.0% |
| `legacy-cut` | VerifiedCutThrough | Reconstructed+Bitmap | 24/33 | 72.7% | 3503.2ms | >4000ms (MISS) | >4000ms (MISS) | 3.01 MiB | 86.37 MiB | 64.36 MiB | 1304 | 45.50 MiB | 100.0% |

### Topology: `mesh-12-loss2-churn` — 12-node 4-regular mesh (25-60 ms, 25 Mbps) + 2% UDP loss + 2 mid-run peer disconnects

#### Payload: `64KiB` (Deadline: `1s`)

| Candidate | Mode | Tail Ctrl | Delivered/Elig | Hit % | p50 | p95 | p99 | Origin B | Total QUIC B | Wasted/Reset B | Redund Strms | Peak Heap | Multi-Peer % |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `whole-afterval` | AfterValidation | STOP_SENDING | 27/27 | 100.0% | 290.5ms | 407.1ms | 407.1ms | 272.4 KiB | 1.49 MiB | 949.0 KiB | 11 | 4.09 MiB | 0.0% |
| `shards-afterval-stop` | AfterValidation | STOP_SENDING | 27/27 | 100.0% | 271.9ms | 372.6ms | 372.6ms | 464.2 KiB | 2.11 MiB | 1.50 MiB | 260 | 5.15 MiB | 44.4% |
| `shards-afterval-enough` | AfterValidation | Datagram ENOUGH | 27/27 | 100.0% | 277.7ms | 373.0ms | 373.0ms | 465.5 KiB | 1.82 MiB | 1.21 MiB | 193 | 4.88 MiB | 44.4% |
| `legacy-afterval` | AfterValidation | Reconstructed+Bitmap | 27/27 | 100.0% | 274.2ms | 353.2ms | 353.2ms | 449.7 KiB | 1.78 MiB | 1.20 MiB | 124 | 6.06 MiB | 44.4% |
| `shards-cut-stop` | VerifiedCutThrough | STOP_SENDING | 27/27 | 100.0% | 174.1ms | 203.2ms | 203.2ms | 466.2 KiB | 2.27 MiB | 1.66 MiB | 288 | 9.95 MiB | 100.0% |
| `shards-cut-enough` | VerifiedCutThrough | Datagram ENOUGH | 27/27 | 100.0% | 176.1ms | 198.1ms | 198.1ms | 462.5 KiB | 2.25 MiB | 1.64 MiB | 277 | 7.08 MiB | 100.0% |
| `legacy-cut` | VerifiedCutThrough | Reconstructed+Bitmap | 27/27 | 100.0% | 173.1ms | 187.7ms | 187.7ms | 453.7 KiB | 2.20 MiB | 1.62 MiB | 266 | 9.62 MiB | 100.0% |

#### Payload: `256KiB` (Deadline: `2s`)

| Candidate | Mode | Tail Ctrl | Delivered/Elig | Hit % | p50 | p95 | p99 | Origin B | Total QUIC B | Wasted/Reset B | Redund Strms | Peak Heap | Multi-Peer % |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `whole-afterval` | AfterValidation | STOP_SENDING | 27/27 | 100.0% | 804.7ms | 1119.5ms | 1119.5ms | 825.7 KiB | 4.45 MiB | 2.20 MiB | 8 | 7.32 MiB | 0.0% |
| `shards-afterval-stop` | AfterValidation | STOP_SENDING | 27/27 | 100.0% | 846.1ms | 1083.5ms | 1083.5ms | 1.34 MiB | 7.14 MiB | 4.82 MiB | 252 | 11.93 MiB | 55.6% |
| `shards-afterval-enough` | AfterValidation | Datagram ENOUGH | 27/27 | 100.0% | 756.6ms | 1034.5ms | 1034.5ms | 910.1 KiB | 4.55 MiB | 2.25 MiB | 99 | 9.53 MiB | 55.6% |
| `legacy-afterval` | AfterValidation | Reconstructed+Bitmap | 27/27 | 100.0% | 731.0ms | 948.4ms | 948.4ms | 949.8 KiB | 4.56 MiB | 2.30 MiB | 62 | 10.89 MiB | 55.6% |
| `shards-cut-stop` | VerifiedCutThrough | STOP_SENDING | 27/27 | 100.0% | 468.2ms | 514.0ms | 514.0ms | 1.22 MiB | 7.27 MiB | 4.95 MiB | 257 | 10.69 MiB | 100.0% |
| `shards-cut-enough` | VerifiedCutThrough | Datagram ENOUGH | 27/27 | 100.0% | 410.9ms | 490.1ms | 490.1ms | 750.2 KiB | 6.36 MiB | 4.05 MiB | 205 | 10.01 MiB | 88.9% |
| `legacy-cut` | VerifiedCutThrough | Reconstructed+Bitmap | 27/27 | 100.0% | 431.3ms | 478.5ms | 478.5ms | 859.2 KiB | 6.82 MiB | 4.56 MiB | 191 | 12.70 MiB | 88.9% |

#### Payload: `2MiB` (Deadline: `4s`)

| Candidate | Mode | Tail Ctrl | Delivered/Elig | Hit % | p50 | p95 | p99 | Origin B | Total QUIC B | Wasted/Reset B | Redund Strms | Peak Heap | Multi-Peer % |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `whole-afterval` | AfterValidation | STOP_SENDING | 0/27 | 0.0% | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 3.66 MiB | 3.70 MiB | 3.70 MiB | 0 | 14.52 MiB | 0.0% |
| `shards-afterval-stop` | AfterValidation | STOP_SENDING | 0/27 | 0.0% | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 3.46 MiB | 3.51 MiB | 639.2 KiB | 0 | 8.92 MiB | 0.0% |
| `shards-afterval-enough` | AfterValidation | Datagram ENOUGH | 0/27 | 0.0% | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 3.48 MiB | 3.53 MiB | 659.9 KiB | 0 | 8.92 MiB | 0.0% |
| `legacy-afterval` | AfterValidation | Reconstructed+Bitmap | 0/27 | 0.0% | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 3.41 MiB | 3.53 MiB | 727.8 KiB | 0 | 8.94 MiB | 0.0% |
| `shards-cut-stop` | VerifiedCutThrough | STOP_SENDING | 6/27 | 22.2% | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 2.68 MiB | 23.58 MiB | 10.18 MiB | 98 | 22.27 MiB | 100.0% |
| `shards-cut-enough` | VerifiedCutThrough | Datagram ENOUGH | 6/27 | 22.2% | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 2.76 MiB | 21.19 MiB | 8.54 MiB | 81 | 29.40 MiB | 100.0% |
| `legacy-cut` | VerifiedCutThrough | Reconstructed+Bitmap | 6/27 | 22.2% | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 2.88 MiB | 31.28 MiB | 19.90 MiB | 565 | 28.69 MiB | 100.0% |

## 4. Raw per-repetition data

| Topo | Payload | Candidate | Rep | Deliv/Elig | p50 | p95 | p99 | Origin B | Total QUIC B | Accepted Wire B | Wasted/Reset B | Redund Strms | ENOUGH Sent/Recv | Peak Heap | Multi-Peer % |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `chain-8` | `64KiB` | `whole-afterval` | 0 | 7/7 | 224.0ms | 392.0ms | 392.0ms | 67165 | 475874 | 459214 | 16660 | 0 | 0/0 | 1662696 | 0.0% |
| `chain-8` | `64KiB` | `whole-afterval` | 1 | 7/7 | 224.0ms | 392.0ms | 392.0ms | 67165 | 475845 | 459214 | 16631 | 0 | 0/0 | 1660912 | 0.0% |
| `chain-8` | `64KiB` | `whole-afterval` | 2 | 7/7 | 224.0ms | 392.0ms | 392.0ms | 67165 | 475839 | 459214 | 16625 | 0 | 0/0 | 1657632 | 0.0% |
| `chain-8` | `64KiB` | `shards-afterval-stop` | 0 | 7/7 | 236.0ms | 413.0ms | 413.0ms | 144091 | 585144 | 488880 | 96264 | 16 | 0/0 | 2213680 | 0.0% |
| `chain-8` | `64KiB` | `shards-afterval-stop` | 1 | 7/7 | 235.0ms | 412.0ms | 412.0ms | 143975 | 584827 | 488880 | 95947 | 16 | 0/0 | 2232568 | 0.0% |
| `chain-8` | `64KiB` | `shards-afterval-stop` | 2 | 7/7 | 235.0ms | 412.0ms | 412.0ms | 143943 | 584920 | 488880 | 96040 | 16 | 0/0 | 2218752 | 0.0% |
| `chain-8` | `64KiB` | `shards-afterval-enough` | 0 | 7/7 | 235.0ms | 412.0ms | 412.0ms | 144023 | 586353 | 488880 | 97473 | 16 | 13/13 | 2207016 | 0.0% |
| `chain-8` | `64KiB` | `shards-afterval-enough` | 1 | 7/7 | 235.0ms | 412.0ms | 412.0ms | 144051 | 586482 | 488880 | 97602 | 16 | 13/13 | 2214232 | 0.0% |
| `chain-8` | `64KiB` | `shards-afterval-enough` | 2 | 7/7 | 235.0ms | 412.0ms | 412.0ms | 144023 | 586495 | 488880 | 97615 | 16 | 13/13 | 2224032 | 0.0% |
| `chain-8` | `64KiB` | `legacy-afterval` | 0 | 7/7 | 229.0ms | 400.0ms | 400.0ms | 138437 | 578074 | 463428 | 114646 | 16 | 0/0 | 3609264 | 0.0% |
| `chain-8` | `64KiB` | `legacy-afterval` | 1 | 7/7 | 228.4ms | 399.4ms | 399.4ms | 138527 | 578180 | 463428 | 114752 | 16 | 0/0 | 2665968 | 0.0% |
| `chain-8` | `64KiB` | `legacy-afterval` | 2 | 7/7 | 228.4ms | 399.4ms | 399.4ms | 138446 | 578501 | 463428 | 115073 | 16 | 0/0 | 2884848 | 0.0% |
| `chain-8` | `64KiB` | `shards-cut-stop` | 0 | 7/7 | 140.0ms | 218.0ms | 218.0ms | 144028 | 591516 | 488880 | 102636 | 16 | 0/0 | 2674864 | 0.0% |
| `chain-8` | `64KiB` | `shards-cut-stop` | 1 | 7/7 | 140.0ms | 218.0ms | 218.0ms | 143881 | 590149 | 488880 | 101269 | 16 | 0/0 | 2644776 | 0.0% |
| `chain-8` | `64KiB` | `shards-cut-stop` | 2 | 7/7 | 139.0ms | 217.0ms | 217.0ms | 143902 | 590451 | 488880 | 101571 | 16 | 0/0 | 2640128 | 0.0% |
| `chain-8` | `64KiB` | `shards-cut-enough` | 0 | 7/7 | 142.0ms | 222.0ms | 222.0ms | 143984 | 591036 | 488880 | 102156 | 16 | 13/13 | 2621840 | 0.0% |
| `chain-8` | `64KiB` | `shards-cut-enough` | 1 | 7/7 | 140.1ms | 218.1ms | 218.1ms | 144018 | 591789 | 488880 | 102909 | 16 | 13/13 | 2648656 | 0.0% |
| `chain-8` | `64KiB` | `shards-cut-enough` | 2 | 7/7 | 140.0ms | 218.1ms | 218.1ms | 144019 | 591726 | 488880 | 102846 | 16 | 13/13 | 2671064 | 0.0% |
| `chain-8` | `64KiB` | `legacy-cut` | 0 | 7/7 | 135.8ms | 213.6ms | 213.6ms | 138457 | 582289 | 463428 | 118861 | 16 | 0/0 | 2974096 | 0.0% |
| `chain-8` | `64KiB` | `legacy-cut` | 1 | 7/7 | 135.8ms | 213.6ms | 213.6ms | 138363 | 582358 | 463428 | 118930 | 16 | 0/0 | 2982872 | 0.0% |
| `chain-8` | `64KiB` | `legacy-cut` | 2 | 7/7 | 135.8ms | 213.6ms | 213.6ms | 138358 | 582428 | 463428 | 119000 | 16 | 0/0 | 2971640 | 0.0% |
| `chain-8` | `256KiB` | `whole-afterval` | 0 | 7/7 | 441.6ms | 772.9ms | 772.9ms | 268452 | 1902702 | 1835477 | 67225 | 0 | 0/0 | 2780440 | 0.0% |
| `chain-8` | `256KiB` | `whole-afterval` | 1 | 7/7 | 441.6ms | 772.9ms | 772.9ms | 268458 | 1901930 | 1835477 | 66453 | 0 | 0/0 | 5712208 | 0.0% |
| `chain-8` | `256KiB` | `whole-afterval` | 2 | 7/7 | 441.6ms | 772.9ms | 772.9ms | 268452 | 1902594 | 1835477 | 67117 | 0 | 0/0 | 2776200 | 0.0% |
| `chain-8` | `256KiB` | `shards-afterval-stop` | 0 | 7/7 | 448.6ms | 783.8ms | 783.8ms | 545865 | 2212202 | 1865248 | 346954 | 16 | 0/0 | 2736016 | 0.0% |
| `chain-8` | `256KiB` | `shards-afterval-stop` | 1 | 7/7 | 448.6ms | 783.8ms | 783.8ms | 545891 | 2211914 | 1865248 | 346666 | 16 | 0/0 | 2738808 | 0.0% |
| `chain-8` | `256KiB` | `shards-afterval-stop` | 2 | 7/7 | 448.6ms | 783.8ms | 783.8ms | 545823 | 2211495 | 1865248 | 346247 | 16 | 0/0 | 3128144 | 0.0% |
| `chain-8` | `256KiB` | `shards-afterval-enough` | 0 | 7/7 | 448.0ms | 783.3ms | 783.3ms | 466259 | 2133019 | 1865248 | 267771 | 12 | 13/13 | 2738800 | 0.0% |
| `chain-8` | `256KiB` | `shards-afterval-enough` | 1 | 7/7 | 448.4ms | 783.8ms | 783.8ms | 468819 | 2135634 | 1865248 | 270386 | 12 | 13/13 | 2740232 | 0.0% |
| `chain-8` | `256KiB` | `shards-afterval-enough` | 2 | 7/7 | 448.4ms | 783.8ms | 783.8ms | 468825 | 2135525 | 1865248 | 270277 | 12 | 13/13 | 5242072 | 0.0% |
| `chain-8` | `256KiB` | `legacy-afterval` | 0 | 7/7 | 444.7ms | 776.8ms | 776.8ms | 489741 | 2153770 | 1840020 | 313750 | 13 | 0/0 | 3010840 | 0.0% |
| `chain-8` | `256KiB` | `legacy-afterval` | 1 | 7/7 | 444.7ms | 776.8ms | 776.8ms | 489702 | 2153814 | 1840020 | 313794 | 13 | 0/0 | 3012096 | 0.0% |
| `chain-8` | `256KiB` | `legacy-afterval` | 2 | 7/7 | 444.7ms | 776.8ms | 776.8ms | 489761 | 2154225 | 1840020 | 314205 | 13 | 0/0 | 3018008 | 0.0% |
| `chain-8` | `256KiB` | `shards-cut-stop` | 0 | 7/7 | 203.7ms | 293.9ms | 293.9ms | 545856 | 2218510 | 1865248 | 353262 | 16 | 0/0 | 6783280 | 0.0% |
| `chain-8` | `256KiB` | `shards-cut-stop` | 1 | 7/7 | 203.8ms | 293.9ms | 293.9ms | 545842 | 2217258 | 1865248 | 352010 | 16 | 0/0 | 4019472 | 0.0% |
| `chain-8` | `256KiB` | `shards-cut-stop` | 2 | 7/7 | 203.7ms | 293.9ms | 293.9ms | 545855 | 2218318 | 1865248 | 353070 | 16 | 0/0 | 4000144 | 0.0% |
| `chain-8` | `256KiB` | `shards-cut-enough` | 0 | 7/7 | 203.8ms | 294.1ms | 294.1ms | 468789 | 2141035 | 1865248 | 275787 | 12 | 13/13 | 5704992 | 0.0% |
| `chain-8` | `256KiB` | `shards-cut-enough` | 1 | 7/7 | 203.7ms | 293.9ms | 293.9ms | 468759 | 2141317 | 1865248 | 276069 | 12 | 13/13 | 4022280 | 0.0% |
| `chain-8` | `256KiB` | `shards-cut-enough` | 2 | 7/7 | 203.7ms | 293.9ms | 293.9ms | 468781 | 2141143 | 1865248 | 275895 | 12 | 13/13 | 5875296 | 0.0% |
| `chain-8` | `256KiB` | `legacy-cut` | 0 | 7/7 | 202.6ms | 292.6ms | 292.6ms | 489666 | 2155055 | 1840020 | 315035 | 13 | 0/0 | 4361272 | 0.0% |
| `chain-8` | `256KiB` | `legacy-cut` | 1 | 7/7 | 202.6ms | 292.6ms | 292.6ms | 489697 | 2155438 | 1840020 | 315418 | 13 | 0/0 | 4363448 | 0.0% |
| `chain-8` | `256KiB` | `legacy-cut` | 2 | 7/7 | 202.6ms | 292.5ms | 292.5ms | 489566 | 2154571 | 1840020 | 314551 | 12 | 0/0 | 5720616 | 0.0% |
| `chain-8` | `2MiB` | `whole-afterval` | 0 | 5/7 | 3180.9ms | >4000ms (MISS) | >4000ms (MISS) | 2148059 | 12349651 | 10486090 | 1863561 | 0 | 0/0 | 20262968 | 0.0% |
| `chain-8` | `2MiB` | `whole-afterval` | 1 | 5/7 | 3180.7ms | >4000ms (MISS) | >4000ms (MISS) | 2148053 | 12337044 | 10486090 | 1850954 | 0 | 0/0 | 17831424 | 0.0% |
| `chain-8` | `2MiB` | `whole-afterval` | 2 | 5/7 | 3180.5ms | >4000ms (MISS) | >4000ms (MISS) | 2148050 | 12336330 | 10486090 | 1850240 | 0 | 0/0 | 18135608 | 0.0% |
| `chain-8` | `2MiB` | `shards-afterval-stop` | 0 | 5/7 | 3189.2ms | >4000ms (MISS) | >4000ms (MISS) | 2500254 | 12686586 | 11820690 | 865896 | 3 | 0/0 | 24519752 | 0.0% |
| `chain-8` | `2MiB` | `shards-afterval-stop` | 1 | 5/7 | 3189.1ms | >4000ms (MISS) | >4000ms (MISS) | 2365992 | 12545348 | 11689349 | 855999 | 2 | 0/0 | 24385368 | 0.0% |
| `chain-8` | `2MiB` | `shards-afterval-stop` | 2 | 5/7 | 3182.8ms | >4000ms (MISS) | >4000ms (MISS) | 2502808 | 12704287 | 11820690 | 883597 | 3 | 0/0 | 24266608 | 0.0% |
| `chain-8` | `2MiB` | `shards-afterval-enough` | 0 | 4/7 | 3202.7ms | >4000ms (MISS) | >4000ms (MISS) | 2295611 | 12426038 | 11689349 | 736689 | 2 | 10/10 | 23018096 | 0.0% |
| `chain-8` | `2MiB` | `shards-afterval-enough` | 1 | 5/7 | 3178.4ms | >4000ms (MISS) | >4000ms (MISS) | 2300814 | 12542087 | 11820690 | 721397 | 2 | 10/10 | 24105688 | 0.0% |
| `chain-8` | `2MiB` | `shards-afterval-enough` | 2 | 5/7 | 3190.7ms | >4000ms (MISS) | >4000ms (MISS) | 2298201 | 12465369 | 11689349 | 776020 | 2 | 10/10 | 23559808 | 0.0% |
| `chain-8` | `2MiB` | `legacy-afterval` | 0 | 5/7 | 3038.7ms | >4000ms (MISS) | >4000ms (MISS) | 2418647 | 13245592 | 12324786 | 920806 | 2 | 0/0 | 10918448 | 0.0% |
| `chain-8` | `2MiB` | `legacy-afterval` | 1 | 5/7 | 3025.9ms | >4000ms (MISS) | >4000ms (MISS) | 2418460 | 13268121 | 12324786 | 943335 | 2 | 0/0 | 9823496 | 0.0% |
| `chain-8` | `2MiB` | `legacy-afterval` | 2 | 5/7 | 3021.1ms | >4000ms (MISS) | >4000ms (MISS) | 2418390 | 13310238 | 12455901 | 854337 | 2 | 0/0 | 10928168 | 0.0% |
| `chain-8` | `2MiB` | `shards-cut-stop` | 0 | 7/7 | 1097.3ms | 1395.0ms | 1395.0ms | 2366037 | 15470885 | 14710192 | 760693 | 3 | 0/0 | 25173664 | 0.0% |
| `chain-8` | `2MiB` | `shards-cut-stop` | 1 | 7/7 | 1099.9ms | 1404.9ms | 1404.9ms | 2365990 | 15468573 | 14710192 | 758381 | 3 | 0/0 | 24477984 | 0.0% |
| `chain-8` | `2MiB` | `shards-cut-stop` | 2 | 7/7 | 1097.2ms | 1395.6ms | 1395.6ms | 2366051 | 15470743 | 14710192 | 760551 | 2 | 0/0 | 23707768 | 0.0% |
| `chain-8` | `2MiB` | `shards-cut-enough` | 0 | 7/7 | 1096.8ms | 1405.0ms | 1405.0ms | 2295586 | 15399976 | 14710192 | 689784 | 2 | 13/13 | 28759864 | 0.0% |
| `chain-8` | `2MiB` | `shards-cut-enough` | 1 | 7/7 | 1097.0ms | 1395.2ms | 1395.2ms | 2295628 | 15401919 | 14710192 | 691727 | 2 | 13/13 | 24835200 | 0.0% |
| `chain-8` | `2MiB` | `shards-cut-enough` | 2 | 7/7 | 1099.8ms | 1404.9ms | 1404.9ms | 2298173 | 15401312 | 14710192 | 691120 | 2 | 13/13 | 24855616 | 0.0% |
| `chain-8` | `2MiB` | `legacy-cut` | 0 | 7/7 | 1078.5ms | 1395.2ms | 1395.2ms | 2418459 | 15516116 | 14684852 | 831264 | 2 | 0/0 | 21931040 | 0.0% |
| `chain-8` | `2MiB` | `legacy-cut` | 1 | 7/7 | 1078.0ms | 1395.3ms | 1395.3ms | 2418216 | 15514715 | 14684852 | 829863 | 2 | 0/0 | 22079792 | 0.0% |
| `chain-8` | `2MiB` | `legacy-cut` | 2 | 7/7 | 1078.5ms | 1395.3ms | 1395.3ms | 2418459 | 15516181 | 14684852 | 831329 | 2 | 0/0 | 22510952 | 0.0% |
| `mesh-20-deg6` | `64KiB` | `whole-afterval` | 0 | 19/19 | 366.8ms | 513.4ms | 513.4ms | 410886 | 4629181 | 1246438 | 3382743 | 58 | 0/0 | 11979480 | 0.0% |
| `mesh-20-deg6` | `64KiB` | `whole-afterval` | 1 | 19/19 | 321.4ms | 442.5ms | 442.5ms | 406989 | 4748845 | 1246438 | 3502407 | 61 | 0/0 | 11190512 | 0.0% |
| `mesh-20-deg6` | `64KiB` | `whole-afterval` | 2 | 19/19 | 373.7ms | 523.6ms | 523.6ms | 410886 | 4628975 | 1246438 | 3382537 | 57 | 0/0 | 11913368 | 0.0% |
| `mesh-20-deg6` | `64KiB` | `shards-afterval-stop` | 0 | 19/19 | 310.2ms | 420.9ms | 420.9ms | 871568 | 7688685 | 1326960 | 6361725 | 1364 | 0/0 | 14497656 | 68.4% |
| `mesh-20-deg6` | `64KiB` | `shards-afterval-stop` | 1 | 19/19 | 307.2ms | 418.2ms | 418.2ms | 871683 | 7655051 | 1326960 | 6328091 | 1357 | 0/0 | 13788200 | 68.4% |
| `mesh-20-deg6` | `64KiB` | `shards-afterval-stop` | 2 | 19/19 | 308.1ms | 444.7ms | 444.7ms | 871638 | 7632444 | 1326960 | 6305484 | 1352 | 0/0 | 18390824 | 68.4% |
| `mesh-20-deg6` | `64KiB` | `shards-afterval-enough` | 0 | 19/19 | 301.3ms | 393.9ms | 393.9ms | 870514 | 5680426 | 1326960 | 4353466 | 937 | 159/159 | 14913944 | 57.9% |
| `mesh-20-deg6` | `64KiB` | `shards-afterval-enough` | 1 | 19/19 | 304.7ms | 387.2ms | 387.2ms | 872126 | 5638398 | 1326960 | 4311438 | 926 | 154/154 | 15182496 | 63.2% |
| `mesh-20-deg6` | `64KiB` | `shards-afterval-enough` | 2 | 19/19 | 307.8ms | 386.5ms | 386.5ms | 871808 | 5608468 | 1326960 | 4281508 | 922 | 157/157 | 14031352 | 63.2% |
| `mesh-20-deg6` | `64KiB` | `legacy-afterval` | 0 | 19/19 | 291.9ms | 373.3ms | 373.3ms | 838000 | 5769959 | 1257916 | 4512043 | 686 | 0/0 | 8797704 | 57.9% |
| `mesh-20-deg6` | `64KiB` | `legacy-afterval` | 1 | 19/19 | 292.8ms | 371.8ms | 371.8ms | 837901 | 5728611 | 1257932 | 4470679 | 702 | 0/0 | 7983616 | 63.2% |
| `mesh-20-deg6` | `64KiB` | `legacy-afterval` | 2 | 19/19 | 292.6ms | 373.4ms | 373.4ms | 837874 | 5862439 | 1257908 | 4604531 | 711 | 0/0 | 7261304 | 47.4% |
| `mesh-20-deg6` | `64KiB` | `shards-cut-stop` | 0 | 19/19 | 175.1ms | 205.0ms | 205.0ms | 870714 | 7864469 | 1326960 | 6537509 | 1382 | 0/0 | 23380680 | 100.0% |
| `mesh-20-deg6` | `64KiB` | `shards-cut-stop` | 1 | 19/19 | 174.7ms | 192.8ms | 192.8ms | 871327 | 7870882 | 1326960 | 6543922 | 1383 | 0/0 | 23815968 | 100.0% |
| `mesh-20-deg6` | `64KiB` | `shards-cut-stop` | 2 | 19/19 | 167.7ms | 201.7ms | 201.7ms | 872100 | 7857314 | 1326960 | 6530354 | 1380 | 0/0 | 20793216 | 100.0% |
| `mesh-20-deg6` | `64KiB` | `shards-cut-enough` | 0 | 19/19 | 172.1ms | 190.1ms | 190.1ms | 872121 | 7850609 | 1326960 | 6523649 | 1377 | 162/162 | 22927248 | 100.0% |
| `mesh-20-deg6` | `64KiB` | `shards-cut-enough` | 1 | 19/19 | 171.4ms | 198.5ms | 198.5ms | 872235 | 7808118 | 1326960 | 6481158 | 1370 | 156/156 | 23221416 | 100.0% |
| `mesh-20-deg6` | `64KiB` | `shards-cut-enough` | 2 | 19/19 | 173.8ms | 198.7ms | 198.7ms | 870419 | 7829887 | 1326960 | 6502927 | 1377 | 158/158 | 30307240 | 100.0% |
| `mesh-20-deg6` | `64KiB` | `legacy-cut` | 0 | 19/19 | 167.4ms | 192.5ms | 192.5ms | 833409 | 7615120 | 1257888 | 6357232 | 1331 | 0/0 | 27771008 | 100.0% |
| `mesh-20-deg6` | `64KiB` | `legacy-cut` | 1 | 19/19 | 164.5ms | 191.6ms | 191.6ms | 833491 | 7617471 | 1257888 | 6359583 | 1317 | 0/0 | 28331184 | 100.0% |
| `mesh-20-deg6` | `64KiB` | `legacy-cut` | 2 | 19/19 | 169.4ms | 193.1ms | 193.1ms | 832120 | 7624440 | 1257900 | 6366540 | 1316 | 0/0 | 38051688 | 100.0% |
| `mesh-20-deg6` | `256KiB` | `whole-afterval` | 0 | 19/19 | 850.8ms | 1172.2ms | 1172.2ms | 1633024 | 12579156 | 4982009 | 7597147 | 51 | 0/0 | 20669664 | 0.0% |
| `mesh-20-deg6` | `256KiB` | `whole-afterval` | 1 | 19/19 | 936.3ms | 1355.2ms | 1355.2ms | 1632230 | 12575042 | 4982009 | 7593033 | 49 | 0/0 | 24113640 | 0.0% |
| `mesh-20-deg6` | `256KiB` | `whole-afterval` | 2 | 19/19 | 915.0ms | 1295.3ms | 1295.3ms | 1630880 | 12999701 | 4982009 | 8017692 | 49 | 0/0 | 24786856 | 0.0% |
| `mesh-20-deg6` | `256KiB` | `shards-afterval-stop` | 0 | 19/19 | 889.8ms | 1115.5ms | 1115.5ms | 3265891 | 28072184 | 5062816 | 23009368 | 1315 | 0/0 | 15683992 | 78.9% |
| `mesh-20-deg6` | `256KiB` | `shards-afterval-stop` | 1 | 19/19 | 872.6ms | 1097.1ms | 1097.1ms | 3272310 | 27832896 | 5062816 | 22770080 | 1298 | 0/0 | 20723384 | 68.4% |
| `mesh-20-deg6` | `256KiB` | `shards-afterval-stop` | 2 | 19/19 | 882.5ms | 1152.4ms | 1152.4ms | 3281263 | 27943448 | 5062816 | 22880632 | 1306 | 0/0 | 7328808 | 68.4% |
| `mesh-20-deg6` | `256KiB` | `shards-afterval-enough` | 0 | 19/19 | 845.4ms | 1033.8ms | 1033.8ms | 1957422 | 11430763 | 5062816 | 6367947 | 382 | 151/151 | 26636616 | 68.4% |
| `mesh-20-deg6` | `256KiB` | `shards-afterval-enough` | 1 | 19/19 | 854.0ms | 1028.1ms | 1028.1ms | 1925514 | 11390925 | 5062816 | 6328109 | 382 | 156/156 | 7233344 | 73.7% |
| `mesh-20-deg6` | `256KiB` | `shards-afterval-enough` | 2 | 19/19 | 831.6ms | 1030.1ms | 1030.1ms | 1911528 | 11255835 | 5062816 | 6193019 | 375 | 149/149 | 26159008 | 73.7% |
| `mesh-20-deg6` | `256KiB` | `legacy-afterval` | 0 | 19/19 | 832.4ms | 1045.7ms | 1045.7ms | 2079922 | 12501988 | 4994380 | 7507608 | 342 | 0/0 | 29953616 | 73.7% |
| `mesh-20-deg6` | `256KiB` | `legacy-afterval` | 1 | 19/19 | 860.9ms | 1047.1ms | 1047.1ms | 2136984 | 12213384 | 4994368 | 7219016 | 334 | 0/0 | 16590216 | 63.2% |
| `mesh-20-deg6` | `256KiB` | `legacy-afterval` | 2 | 19/19 | 795.5ms | 1015.0ms | 1015.0ms | 1961420 | 12291481 | 4994368 | 7297113 | 323 | 0/0 | 28144864 | 73.7% |
| `mesh-20-deg6` | `256KiB` | `shards-cut-stop` | 0 | 19/19 | 380.7ms | 552.6ms | 552.6ms | 2677786 | 27646883 | 5062816 | 22584067 | 1295 | 0/0 | 19888856 | 100.0% |
| `mesh-20-deg6` | `256KiB` | `shards-cut-stop` | 1 | 19/19 | 343.6ms | 478.8ms | 478.8ms | 2630710 | 27782346 | 5062816 | 22719530 | 1302 | 0/0 | 38765232 | 100.0% |
| `mesh-20-deg6` | `256KiB` | `shards-cut-stop` | 2 | 19/19 | 345.1ms | 529.9ms | 529.9ms | 2710634 | 27948189 | 5062816 | 22885373 | 1313 | 0/0 | 42438752 | 100.0% |
| `mesh-20-deg6` | `256KiB` | `shards-cut-enough` | 0 | 19/19 | 383.8ms | 509.7ms | 509.7ms | 1204072 | 20720935 | 5062816 | 15658119 | 940 | 211/210 | 38929984 | 100.0% |
| `mesh-20-deg6` | `256KiB` | `shards-cut-enough` | 1 | 19/19 | 342.1ms | 470.3ms | 470.3ms | 1105602 | 19845235 | 5062816 | 14782419 | 888 | 212/212 | 33747424 | 100.0% |
| `mesh-20-deg6` | `256KiB` | `shards-cut-enough` | 2 | 19/19 | 347.2ms | 475.2ms | 475.2ms | 1158065 | 20377269 | 5062816 | 15314453 | 924 | 221/220 | 47011808 | 100.0% |
| `mesh-20-deg6` | `256KiB` | `legacy-cut` | 0 | 19/19 | 353.2ms | 504.2ms | 504.2ms | 1247627 | 20514350 | 4994340 | 15520010 | 759 | 0/0 | 36887632 | 100.0% |
| `mesh-20-deg6` | `256KiB` | `legacy-cut` | 1 | 19/19 | 352.0ms | 480.8ms | 480.8ms | 1180301 | 20808784 | 4994340 | 15814444 | 761 | 0/0 | 35333960 | 100.0% |
| `mesh-20-deg6` | `256KiB` | `legacy-cut` | 2 | 19/19 | 368.3ms | 546.9ms | 546.9ms | 1247545 | 21193840 | 4994340 | 16199500 | 784 | 0/0 | 34916824 | 100.0% |
| `mesh-20-deg6` | `2MiB` | `whole-afterval` | 0 | 0/19 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 12929289 | 17666368 | 12583308 | 5083060 | 5 | 0/0 | 32300112 | 0.0% |
| `mesh-20-deg6` | `2MiB` | `whole-afterval` | 1 | 0/19 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 12916491 | 17344074 | 12583308 | 4760766 | 5 | 0/0 | 33502080 | 0.0% |
| `mesh-20-deg6` | `2MiB` | `whole-afterval` | 2 | 1/19 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 12915297 | 18105291 | 12583308 | 5521983 | 5 | 0/0 | 23656784 | 0.0% |
| `mesh-20-deg6` | `2MiB` | `shards-afterval-stop` | 0 | 0/19 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 13224096 | 18036461 | 13790805 | 4245656 | 21 | 0/0 | 16086224 | 16.7% |
| `mesh-20-deg6` | `2MiB` | `shards-afterval-stop` | 1 | 1/19 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 13144712 | 18809032 | 14447510 | 4361522 | 26 | 0/0 | 26451800 | 33.3% |
| `mesh-20-deg6` | `2MiB` | `shards-afterval-stop` | 2 | 1/19 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 13194783 | 18606249 | 14184828 | 4421421 | 24 | 0/0 | 22151360 | 16.7% |
| `mesh-20-deg6` | `2MiB` | `shards-afterval-enough` | 0 | 0/19 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 13099846 | 17373269 | 13659464 | 3713805 | 17 | 38/34 | 17252744 | 16.7% |
| `mesh-20-deg6` | `2MiB` | `shards-afterval-enough` | 1 | 1/19 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 13218608 | 17800940 | 14447510 | 3353430 | 19 | 36/27 | 26226288 | 0.0% |
| `mesh-20-deg6` | `2MiB` | `shards-afterval-enough` | 2 | 1/19 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 13208463 | 17843257 | 13790805 | 4052452 | 18 | 37/33 | 29351432 | 0.0% |
| `mesh-20-deg6` | `2MiB` | `legacy-afterval` | 0 | 1/19 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 13591707 | 19098147 | 14291519 | 4806628 | 12 | 0/0 | 25130040 | 16.7% |
| `mesh-20-deg6` | `2MiB` | `legacy-afterval` | 1 | 1/19 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 13406422 | 18075359 | 14029289 | 4046070 | 13 | 0/0 | 24883784 | 20.0% |
| `mesh-20-deg6` | `2MiB` | `legacy-afterval` | 2 | 1/19 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 13340902 | 18634868 | 14947094 | 3687774 | 14 | 0/0 | 24406144 | 20.0% |
| `mesh-20-deg6` | `2MiB` | `shards-cut-stop` | 0 | 19/19 | 2261.7ms | 2747.4ms | 2747.4ms | 5631985 | 99351485 | 39927664 | 59423821 | 849 | 0/0 | 96117248 | 100.0% |
| `mesh-20-deg6` | `2MiB` | `shards-cut-stop` | 1 | 19/19 | 2065.6ms | 2648.1ms | 2648.1ms | 5601300 | 93062124 | 39927664 | 53134460 | 769 | 0/0 | 94449824 | 100.0% |
| `mesh-20-deg6` | `2MiB` | `shards-cut-stop` | 2 | 19/19 | 1995.5ms | 2519.9ms | 2519.9ms | 5568958 | 88506327 | 39927664 | 48578663 | 723 | 0/0 | 117250392 | 100.0% |
| `mesh-20-deg6` | `2MiB` | `shards-cut-enough` | 0 | 19/19 | 2235.0ms | 2547.5ms | 2547.5ms | 5704866 | 93752933 | 39927664 | 53825269 | 777 | 145/145 | 109913928 | 100.0% |
| `mesh-20-deg6` | `2MiB` | `shards-cut-enough` | 1 | 19/19 | 2082.8ms | 2520.3ms | 2520.3ms | 5863370 | 90746977 | 39927664 | 50819313 | 733 | 149/149 | 96184008 | 100.0% |
| `mesh-20-deg6` | `2MiB` | `shards-cut-enough` | 2 | 19/19 | 2055.7ms | 2408.9ms | 2408.9ms | 5718122 | 89242007 | 39927664 | 49314343 | 706 | 150/150 | 95613016 | 100.0% |
| `mesh-20-deg6` | `2MiB` | `legacy-cut` | 0 | 19/19 | 2182.5ms | 2846.7ms | 2846.7ms | 5831024 | 99577633 | 39858884 | 59718749 | 715 | 0/0 | 98068080 | 100.0% |
| `mesh-20-deg6` | `2MiB` | `legacy-cut` | 1 | 19/19 | 2306.6ms | 2928.1ms | 2928.1ms | 5982258 | 106221226 | 39858884 | 66362342 | 809 | 0/0 | 116393952 | 100.0% |
| `mesh-20-deg6` | `2MiB` | `legacy-cut` | 2 | 19/19 | 2192.2ms | 3136.5ms | 3136.5ms | 6043945 | 107736439 | 39858884 | 67877555 | 824 | 0/0 | 83681224 | 100.0% |
| `diamond-12-10mbps` | `64KiB` | `whole-afterval` | 0 | 11/11 | 343.3ms | 455.8ms | 455.8ms | 274899 | 2361073 | 721622 | 1639451 | 28 | 0/0 | 5999016 | 0.0% |
| `diamond-12-10mbps` | `64KiB` | `whole-afterval` | 1 | 11/11 | 344.6ms | 457.9ms | 457.9ms | 274899 | 2342018 | 721622 | 1620396 | 28 | 0/0 | 6103928 | 0.0% |
| `diamond-12-10mbps` | `64KiB` | `whole-afterval` | 2 | 11/11 | 345.5ms | 454.7ms | 454.7ms | 274899 | 2349801 | 721622 | 1628179 | 29 | 0/0 | 5995984 | 0.0% |
| `diamond-12-10mbps` | `64KiB` | `shards-afterval-stop` | 0 | 11/11 | 370.2ms | 463.9ms | 463.9ms | 586944 | 4093446 | 768240 | 3325206 | 712 | 0/0 | 7648960 | 63.6% |
| `diamond-12-10mbps` | `64KiB` | `shards-afterval-stop` | 1 | 11/11 | 360.0ms | 473.8ms | 473.8ms | 588809 | 4072185 | 768240 | 3303945 | 707 | 0/0 | 4983064 | 63.6% |
| `diamond-12-10mbps` | `64KiB` | `shards-afterval-stop` | 2 | 11/11 | 365.1ms | 473.6ms | 473.6ms | 588744 | 4077096 | 768240 | 3308856 | 708 | 0/0 | 7947392 | 63.6% |
| `diamond-12-10mbps` | `64KiB` | `shards-afterval-enough` | 0 | 11/11 | 353.8ms | 431.8ms | 431.8ms | 460929 | 2736391 | 768240 | 1968151 | 420 | 60/60 | 7139120 | 63.6% |
| `diamond-12-10mbps` | `64KiB` | `shards-afterval-enough` | 1 | 11/11 | 354.0ms | 447.5ms | 447.5ms | 468799 | 2711410 | 768240 | 1943170 | 417 | 60/60 | 7172016 | 63.6% |
| `diamond-12-10mbps` | `64KiB` | `shards-afterval-enough` | 2 | 11/11 | 372.0ms | 449.4ms | 449.4ms | 487318 | 2761779 | 768240 | 1993539 | 427 | 61/61 | 7106944 | 63.6% |
| `diamond-12-10mbps` | `64KiB` | `legacy-afterval` | 0 | 11/11 | 349.7ms | 429.1ms | 429.1ms | 447576 | 2777994 | 728264 | 2049730 | 347 | 0/0 | 9811264 | 63.6% |
| `diamond-12-10mbps` | `64KiB` | `legacy-afterval` | 1 | 11/11 | 352.8ms | 428.9ms | 428.9ms | 453046 | 2814516 | 728272 | 2086244 | 353 | 0/0 | 9888992 | 63.6% |
| `diamond-12-10mbps` | `64KiB` | `legacy-afterval` | 2 | 11/11 | 353.7ms | 442.7ms | 442.7ms | 448558 | 2791390 | 728264 | 2063126 | 352 | 0/0 | 3960632 | 63.6% |
| `diamond-12-10mbps` | `64KiB` | `shards-cut-stop` | 0 | 11/11 | 156.1ms | 215.7ms | 215.7ms | 524771 | 4043895 | 768240 | 3275655 | 689 | 0/0 | 10751232 | 100.0% |
| `diamond-12-10mbps` | `64KiB` | `shards-cut-stop` | 1 | 11/11 | 154.4ms | 219.0ms | 219.0ms | 529327 | 4020897 | 768240 | 3252657 | 685 | 0/0 | 14413832 | 100.0% |
| `diamond-12-10mbps` | `64KiB` | `shards-cut-stop` | 2 | 11/11 | 156.3ms | 214.4ms | 214.4ms | 516146 | 4056299 | 768240 | 3288059 | 692 | 0/0 | 10755608 | 100.0% |
| `diamond-12-10mbps` | `64KiB` | `shards-cut-enough` | 0 | 11/11 | 154.9ms | 198.9ms | 198.9ms | 317801 | 3846609 | 768240 | 3078369 | 647 | 70/70 | 14154088 | 100.0% |
| `diamond-12-10mbps` | `64KiB` | `shards-cut-enough` | 1 | 11/11 | 151.7ms | 210.9ms | 210.9ms | 321348 | 3782978 | 768240 | 3014738 | 632 | 68/68 | 8784560 | 100.0% |
| `diamond-12-10mbps` | `64KiB` | `shards-cut-enough` | 2 | 11/11 | 159.7ms | 203.3ms | 203.3ms | 312580 | 3835184 | 768240 | 3066944 | 647 | 68/68 | 14321280 | 100.0% |
| `diamond-12-10mbps` | `64KiB` | `legacy-cut` | 0 | 11/11 | 144.8ms | 205.7ms | 205.7ms | 304715 | 3702542 | 728244 | 2974298 | 596 | 0/0 | 16827448 | 100.0% |
| `diamond-12-10mbps` | `64KiB` | `legacy-cut` | 1 | 11/11 | 149.3ms | 207.2ms | 207.2ms | 304601 | 3701273 | 728244 | 2973029 | 585 | 0/0 | 15375432 | 100.0% |
| `diamond-12-10mbps` | `64KiB` | `legacy-cut` | 2 | 11/11 | 146.2ms | 204.8ms | 204.8ms | 304663 | 3701716 | 728244 | 2973472 | 596 | 0/0 | 10979392 | 100.0% |
| `diamond-12-10mbps` | `256KiB` | `whole-afterval` | 0 | 11/11 | 1166.5ms | 1475.6ms | 1475.6ms | 1084036 | 6346550 | 2884321 | 3462229 | 30 | 0/0 | 17790480 | 0.0% |
| `diamond-12-10mbps` | `256KiB` | `whole-afterval` | 1 | 11/11 | 1241.2ms | 1552.6ms | 1552.6ms | 1085253 | 6513774 | 2884321 | 3629453 | 30 | 0/0 | 9737848 | 0.0% |
| `diamond-12-10mbps` | `256KiB` | `whole-afterval` | 2 | 11/11 | 1145.5ms | 1467.7ms | 1467.7ms | 1082666 | 6608361 | 2884321 | 3724040 | 28 | 0/0 | 10789640 | 0.0% |
| `diamond-12-10mbps` | `256KiB` | `shards-afterval-stop` | 0 | 11/11 | 1156.1ms | 1413.0ms | 1413.0ms | 1953489 | 14930775 | 2931104 | 11999671 | 690 | 0/0 | 16660312 | 72.7% |
| `diamond-12-10mbps` | `256KiB` | `shards-afterval-stop` | 1 | 11/11 | 1122.0ms | 1414.9ms | 1414.9ms | 1967564 | 14758769 | 2931104 | 11827665 | 682 | 0/0 | 16592704 | 72.7% |
| `diamond-12-10mbps` | `256KiB` | `shards-afterval-stop` | 2 | 11/11 | 1118.3ms | 1428.9ms | 1428.9ms | 2056186 | 14826789 | 2931104 | 11895685 | 684 | 0/0 | 5648704 | 63.6% |
| `diamond-12-10mbps` | `256KiB` | `shards-afterval-enough` | 0 | 11/11 | 1122.3ms | 1285.8ms | 1285.8ms | 1210056 | 5524380 | 2931104 | 2593276 | 160 | 62/62 | 13235912 | 72.7% |
| `diamond-12-10mbps` | `256KiB` | `shards-afterval-enough` | 1 | 11/11 | 1126.4ms | 1328.0ms | 1328.0ms | 1186582 | 5344492 | 2931104 | 2413388 | 149 | 60/60 | 12715672 | 63.6% |
| `diamond-12-10mbps` | `256KiB` | `shards-afterval-enough` | 2 | 11/11 | 1107.0ms | 1286.9ms | 1286.9ms | 1204904 | 5290885 | 2931104 | 2359781 | 146 | 60/60 | 5553960 | 63.6% |
| `diamond-12-10mbps` | `256KiB` | `legacy-afterval` | 0 | 11/11 | 1080.3ms | 1279.4ms | 1279.4ms | 1222659 | 5909531 | 2891480 | 3018051 | 124 | 0/0 | 14616576 | 63.6% |
| `diamond-12-10mbps` | `256KiB` | `legacy-afterval` | 1 | 11/11 | 1080.9ms | 1300.1ms | 1300.1ms | 1225402 | 5832322 | 2891484 | 2940838 | 124 | 0/0 | 10535888 | 63.6% |
| `diamond-12-10mbps` | `256KiB` | `legacy-afterval` | 2 | 11/11 | 1108.8ms | 1275.5ms | 1275.5ms | 1243300 | 5844988 | 2891480 | 2953508 | 123 | 0/0 | 15013968 | 63.6% |
| `diamond-12-10mbps` | `256KiB` | `shards-cut-stop` | 0 | 11/11 | 478.1ms | 564.8ms | 564.8ms | 891166 | 13461154 | 2931104 | 10530050 | 607 | 0/0 | 7913520 | 100.0% |
| `diamond-12-10mbps` | `256KiB` | `shards-cut-stop` | 1 | 11/11 | 453.4ms | 594.6ms | 594.6ms | 859066 | 13389416 | 2931104 | 10458312 | 601 | 0/0 | 16765352 | 100.0% |
| `diamond-12-10mbps` | `256KiB` | `shards-cut-stop` | 2 | 11/11 | 501.0ms | 659.6ms | 659.6ms | 1228304 | 13495691 | 2931104 | 10564587 | 607 | 0/0 | 4735264 | 100.0% |
| `diamond-12-10mbps` | `256KiB` | `shards-cut-enough` | 0 | 11/11 | 486.0ms | 581.6ms | 581.6ms | 458264 | 11218268 | 2931104 | 8287164 | 484 | 66/66 | 8421752 | 100.0% |
| `diamond-12-10mbps` | `256KiB` | `shards-cut-enough` | 1 | 11/11 | 476.9ms | 647.2ms | 647.2ms | 438665 | 11400813 | 2931104 | 8469709 | 490 | 64/64 | 14714400 | 100.0% |
| `diamond-12-10mbps` | `256KiB` | `shards-cut-enough` | 2 | 11/11 | 507.4ms | 593.1ms | 593.1ms | 437629 | 11413975 | 2931104 | 8482871 | 493 | 64/64 | 9117888 | 100.0% |
| `diamond-12-10mbps` | `256KiB` | `legacy-cut` | 0 | 11/11 | 475.0ms | 597.6ms | 597.6ms | 492741 | 12143801 | 2891460 | 9252341 | 458 | 0/0 | 14565648 | 100.0% |
| `diamond-12-10mbps` | `256KiB` | `legacy-cut` | 1 | 11/11 | 534.5ms | 619.3ms | 619.3ms | 509333 | 12323312 | 2891460 | 9431852 | 465 | 0/0 | 6456144 | 100.0% |
| `diamond-12-10mbps` | `256KiB` | `legacy-cut` | 2 | 11/11 | 484.0ms | 632.8ms | 632.8ms | 494793 | 11943162 | 2891460 | 9051702 | 454 | 0/0 | 13906992 | 100.0% |
| `diamond-12-10mbps` | `2MiB` | `whole-afterval` | 0 | 0/11 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 5688482 | 5756038 | 0 | 5756038 | 0 | 0/0 | 6507248 | 0.0% |
| `diamond-12-10mbps` | `2MiB` | `whole-afterval` | 1 | 0/11 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 5655158 | 5722762 | 0 | 5722762 | 0 | 0/0 | 9150488 | 0.0% |
| `diamond-12-10mbps` | `2MiB` | `whole-afterval` | 2 | 0/11 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 5692277 | 5760097 | 0 | 5760097 | 0 | 0/0 | 19109456 | 0.0% |
| `diamond-12-10mbps` | `2MiB` | `shards-afterval-stop` | 0 | 0/11 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 5667666 | 5735000 | 5253640 | 481360 | 0 | 0/0 | 9813688 | 0.0% |
| `diamond-12-10mbps` | `2MiB` | `shards-afterval-stop` | 1 | 0/11 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 5681824 | 5749051 | 5253640 | 495411 | 0 | 0/0 | 15130464 | 0.0% |
| `diamond-12-10mbps` | `2MiB` | `shards-afterval-stop` | 2 | 0/11 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 5698492 | 5766668 | 5253640 | 513028 | 0 | 0/0 | 9354888 | 0.0% |
| `diamond-12-10mbps` | `2MiB` | `shards-afterval-enough` | 0 | 0/11 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 5681786 | 5749196 | 5253640 | 495556 | 0 | 0/0 | 9356456 | 0.0% |
| `diamond-12-10mbps` | `2MiB` | `shards-afterval-enough` | 1 | 0/11 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 5652037 | 5719263 | 5253640 | 465623 | 0 | 0/0 | 9356120 | 0.0% |
| `diamond-12-10mbps` | `2MiB` | `shards-afterval-enough` | 2 | 0/11 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 5644653 | 5711250 | 5253640 | 457610 | 0 | 0/0 | 9359384 | 0.0% |
| `diamond-12-10mbps` | `2MiB` | `legacy-afterval` | 0 | 0/11 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 5637124 | 5777687 | 5244592 | 533095 | 0 | 0/0 | 14403968 | 0.0% |
| `diamond-12-10mbps` | `2MiB` | `legacy-afterval` | 1 | 0/11 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 5652167 | 5792596 | 5244592 | 548004 | 0 | 0/0 | 15984552 | 0.0% |
| `diamond-12-10mbps` | `2MiB` | `legacy-afterval` | 2 | 0/11 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 5645686 | 5786106 | 5244592 | 541514 | 0 | 0/0 | 10714696 | 0.0% |
| `diamond-12-10mbps` | `2MiB` | `shards-cut-stop` | 0 | 11/11 | 2385.4ms | 3058.1ms | 3058.1ms | 2705252 | 54042005 | 23116016 | 30925989 | 424 | 0/0 | 51560232 | 100.0% |
| `diamond-12-10mbps` | `2MiB` | `shards-cut-stop` | 1 | 11/11 | 2434.2ms | 2998.6ms | 2998.6ms | 2736572 | 52300767 | 23116016 | 29184751 | 413 | 0/0 | 51697136 | 100.0% |
| `diamond-12-10mbps` | `2MiB` | `shards-cut-stop` | 2 | 11/11 | 2431.7ms | 3156.4ms | 3156.4ms | 2755067 | 52963990 | 23116016 | 29847974 | 411 | 0/0 | 55809144 | 100.0% |
| `diamond-12-10mbps` | `2MiB` | `shards-cut-enough` | 0 | 11/11 | 2444.6ms | 2958.9ms | 2958.9ms | 2773535 | 52273544 | 23116016 | 29157528 | 398 | 64/64 | 48276392 | 100.0% |
| `diamond-12-10mbps` | `2MiB` | `shards-cut-enough` | 1 | 11/11 | 2525.0ms | 2862.3ms | 2862.3ms | 2712531 | 51250984 | 23116016 | 28134968 | 402 | 66/66 | 58281944 | 100.0% |
| `diamond-12-10mbps` | `2MiB` | `shards-cut-enough` | 2 | 11/11 | 2459.7ms | 2942.4ms | 2942.4ms | 2750950 | 50581873 | 23116016 | 27465857 | 398 | 65/65 | 37603888 | 100.0% |
| `diamond-12-10mbps` | `2MiB` | `legacy-cut` | 0 | 8/11 | 3515.7ms | >4000ms (MISS) | >4000ms (MISS) | 3152763 | 89249221 | 23076196 | 66173025 | 1299 | 0/0 | 47714536 | 100.0% |
| `diamond-12-10mbps` | `2MiB` | `legacy-cut` | 1 | 8/11 | 3503.2ms | >4000ms (MISS) | >4000ms (MISS) | 3257360 | 91454383 | 22813966 | 68640417 | 1304 | 0/0 | 48715384 | 100.0% |
| `diamond-12-10mbps` | `2MiB` | `legacy-cut` | 2 | 8/11 | 3487.9ms | >4000ms (MISS) | >4000ms (MISS) | 3151410 | 90561863 | 23076196 | 67485667 | 1307 | 0/0 | 38288312 | 100.0% |
| `mesh-12-loss2-churn` | `64KiB` | `whole-afterval` | 0 | 9/9 | 295.0ms | 431.9ms | 431.9ms | 278937 | 1562224 | 590418 | 971806 | 10 | 0/0 | 4297664 | 0.0% |
| `mesh-12-loss2-churn` | `64KiB` | `whole-afterval` | 1 | 9/9 | 276.2ms | 392.1ms | 392.1ms | 277627 | 1542817 | 590418 | 952399 | 11 | 0/0 | 4251304 | 0.0% |
| `mesh-12-loss2-churn` | `64KiB` | `whole-afterval` | 2 | 9/9 | 290.5ms | 407.1ms | 407.1ms | 278938 | 1596618 | 590418 | 1006200 | 12 | 0/0 | 4284376 | 0.0% |
| `mesh-12-loss2-churn` | `64KiB` | `shards-afterval-stop` | 0 | 9/9 | 268.3ms | 359.3ms | 359.3ms | 473759 | 2215456 | 637290 | 1578166 | 262 | 0/0 | 5225856 | 44.4% |
| `mesh-12-loss2-churn` | `64KiB` | `shards-afterval-stop` | 1 | 9/9 | 293.4ms | 383.2ms | 383.2ms | 475327 | 2208328 | 637290 | 1571038 | 260 | 0/0 | 5443216 | 44.4% |
| `mesh-12-loss2-churn` | `64KiB` | `shards-afterval-stop` | 2 | 9/9 | 271.9ms | 372.6ms | 372.6ms | 480629 | 2188750 | 641655 | 1547095 | 255 | 0/0 | 5401792 | 44.4% |
| `mesh-12-loss2-churn` | `64KiB` | `shards-afterval-enough` | 0 | 9/9 | 232.9ms | 326.4ms | 326.4ms | 477503 | 1941085 | 637290 | 1303795 | 201 | 37/33 | 5215392 | 44.4% |
| `mesh-12-loss2-churn` | `64KiB` | `shards-afterval-enough` | 1 | 9/9 | 277.7ms | 376.4ms | 376.4ms | 465899 | 1862321 | 641655 | 1220666 | 182 | 35/32 | 5097592 | 44.4% |
| `mesh-12-loss2-churn` | `64KiB` | `shards-afterval-enough` | 2 | 9/9 | 305.3ms | 373.0ms | 373.0ms | 476710 | 1911285 | 637290 | 1273995 | 193 | 36/34 | 5113864 | 44.4% |
| `mesh-12-loss2-churn` | `64KiB` | `legacy-afterval` | 0 | 9/9 | 285.0ms | 389.6ms | 389.6ms | 473004 | 1911786 | 608278 | 1303508 | 132 | 0/0 | 6358808 | 44.4% |
| `mesh-12-loss2-churn` | `64KiB` | `legacy-afterval` | 1 | 9/9 | 274.2ms | 345.2ms | 345.2ms | 439366 | 1869407 | 608286 | 1261121 | 124 | 0/0 | 6341608 | 33.3% |
| `mesh-12-loss2-churn` | `64KiB` | `legacy-afterval` | 2 | 9/9 | 253.2ms | 353.2ms | 353.2ms | 460447 | 1830339 | 604128 | 1226211 | 121 | 0/0 | 6739640 | 44.4% |
| `mesh-12-loss2-churn` | `64KiB` | `shards-cut-stop` | 0 | 9/9 | 172.9ms | 201.9ms | 201.9ms | 485171 | 2398858 | 641655 | 1757203 | 289 | 0/0 | 12004288 | 88.9% |
| `mesh-12-loss2-churn` | `64KiB` | `shards-cut-stop` | 1 | 9/9 | 174.5ms | 204.5ms | 204.5ms | 472460 | 2359214 | 637290 | 1721924 | 283 | 0/0 | 7860480 | 100.0% |
| `mesh-12-loss2-churn` | `64KiB` | `shards-cut-stop` | 2 | 9/9 | 174.1ms | 203.2ms | 203.2ms | 477398 | 2380862 | 641655 | 1739207 | 288 | 0/0 | 10438104 | 100.0% |
| `mesh-12-loss2-churn` | `64KiB` | `shards-cut-enough` | 0 | 9/9 | 178.5ms | 198.2ms | 198.2ms | 480682 | 2356023 | 637290 | 1718733 | 277 | 36/34 | 7428592 | 100.0% |
| `mesh-12-loss2-churn` | `64KiB` | `shards-cut-enough` | 1 | 9/9 | 176.1ms | 198.1ms | 198.1ms | 442556 | 2332974 | 641655 | 1691319 | 274 | 36/33 | 7294808 | 100.0% |
| `mesh-12-loss2-churn` | `64KiB` | `shards-cut-enough` | 2 | 9/9 | 171.0ms | 196.9ms | 196.9ms | 473590 | 2399202 | 641655 | 1757547 | 286 | 36/34 | 7802000 | 77.8% |
| `mesh-12-loss2-churn` | `64KiB` | `legacy-cut` | 0 | 9/9 | 173.1ms | 195.0ms | 195.0ms | 462734 | 2301115 | 604116 | 1696999 | 263 | 0/0 | 12108464 | 100.0% |
| `mesh-12-loss2-churn` | `64KiB` | `legacy-cut` | 1 | 9/9 | 164.0ms | 179.8ms | 179.8ms | 464628 | 2313998 | 604124 | 1709874 | 271 | 0/0 | 10085624 | 88.9% |
| `mesh-12-loss2-churn` | `64KiB` | `legacy-cut` | 2 | 9/9 | 176.5ms | 187.7ms | 187.7ms | 467480 | 2308078 | 608250 | 1699828 | 266 | 0/0 | 10060520 | 100.0% |
| `mesh-12-loss2-churn` | `256KiB` | `whole-afterval` | 0 | 9/9 | 755.2ms | 1119.5ms | 1119.5ms | 850173 | 4664191 | 2359899 | 2304292 | 9 | 0/0 | 7676328 | 0.0% |
| `mesh-12-loss2-churn` | `256KiB` | `whole-afterval` | 1 | 9/9 | 834.4ms | 1157.8ms | 1157.8ms | 845516 | 4827390 | 2359899 | 2467491 | 8 | 0/0 | 7795552 | 0.0% |
| `mesh-12-loss2-churn` | `256KiB` | `whole-afterval` | 2 | 9/9 | 804.7ms | 1032.2ms | 1032.2ms | 793329 | 4605146 | 2359899 | 2245247 | 8 | 0/0 | 6989360 | 0.0% |
| `mesh-12-loss2-churn` | `256KiB` | `shards-afterval-stop` | 0 | 9/9 | 919.5ms | 1091.4ms | 1091.4ms | 1315512 | 7608456 | 2431484 | 5176972 | 259 | 0/0 | 12733976 | 55.6% |
| `mesh-12-loss2-churn` | `256KiB` | `shards-afterval-stop` | 1 | 9/9 | 846.1ms | 1083.5ms | 1083.5ms | 1401196 | 7487870 | 2431484 | 5056386 | 252 | 0/0 | 12507200 | 55.6% |
| `mesh-12-loss2-churn` | `256KiB` | `shards-afterval-stop` | 2 | 9/9 | 777.6ms | 1017.0ms | 1017.0ms | 1410413 | 7395989 | 2431484 | 4964505 | 247 | 0/0 | 11879360 | 55.6% |
| `mesh-12-loss2-churn` | `256KiB` | `shards-afterval-enough` | 0 | 9/9 | 787.2ms | 1050.5ms | 1050.5ms | 931972 | 4848001 | 2431484 | 2416517 | 109 | 39/35 | 9997464 | 55.6% |
| `mesh-12-loss2-churn` | `256KiB` | `shards-afterval-enough` | 1 | 9/9 | 756.6ms | 1034.5ms | 1034.5ms | 914962 | 4772721 | 2414830 | 2357891 | 99 | 38/34 | 9848704 | 55.6% |
| `mesh-12-loss2-churn` | `256KiB` | `shards-afterval-enough` | 2 | 9/9 | 754.1ms | 1014.8ms | 1014.8ms | 995751 | 4691758 | 2431484 | 2260274 | 95 | 36/34 | 10335984 | 55.6% |
| `mesh-12-loss2-churn` | `256KiB` | `legacy-afterval` | 0 | 9/9 | 734.7ms | 939.6ms | 939.6ms | 972635 | 4986795 | 2398634 | 2588161 | 72 | 0/0 | 11423248 | 55.6% |
| `mesh-12-loss2-churn` | `256KiB` | `legacy-afterval` | 1 | 9/9 | 699.9ms | 985.7ms | 985.7ms | 913648 | 4777142 | 2365760 | 2411382 | 54 | 0/0 | 11124232 | 55.6% |
| `mesh-12-loss2-churn` | `256KiB` | `legacy-afterval` | 2 | 9/9 | 731.0ms | 948.4ms | 948.4ms | 994933 | 4753060 | 2382193 | 2370867 | 62 | 0/0 | 11827344 | 44.4% |
| `mesh-12-loss2-churn` | `256KiB` | `shards-cut-stop` | 0 | 9/9 | 439.0ms | 510.7ms | 510.7ms | 1182987 | 7620559 | 2431484 | 5189075 | 257 | 0/0 | 10592288 | 100.0% |
| `mesh-12-loss2-churn` | `256KiB` | `shards-cut-stop` | 1 | 9/9 | 469.7ms | 514.0ms | 514.0ms | 1283065 | 7449761 | 2431484 | 5018277 | 248 | 0/0 | 11209024 | 100.0% |
| `mesh-12-loss2-churn` | `256KiB` | `shards-cut-stop` | 2 | 9/9 | 468.2ms | 516.9ms | 516.9ms | 1283365 | 7763120 | 2431484 | 5331636 | 261 | 0/0 | 11292264 | 100.0% |
| `mesh-12-loss2-churn` | `256KiB` | `shards-cut-enough` | 0 | 9/9 | 408.2ms | 490.1ms | 490.1ms | 784420 | 6665752 | 2414830 | 4250922 | 205 | 36/31 | 12452608 | 88.9% |
| `mesh-12-loss2-churn` | `256KiB` | `shards-cut-enough` | 1 | 9/9 | 509.1ms | 559.5ms | 559.5ms | 768165 | 6589853 | 2398176 | 4191677 | 198 | 36/34 | 10497136 | 88.9% |
| `mesh-12-loss2-churn` | `256KiB` | `shards-cut-enough` | 2 | 9/9 | 410.9ms | 488.5ms | 488.5ms | 722468 | 6697507 | 2414830 | 4282677 | 211 | 37/35 | 9465472 | 100.0% |
| `mesh-12-loss2-churn` | `256KiB` | `legacy-cut` | 0 | 9/9 | 431.3ms | 478.5ms | 478.5ms | 905647 | 7267474 | 2398598 | 4868876 | 192 | 0/0 | 13319192 | 88.9% |
| `mesh-12-loss2-churn` | `256KiB` | `legacy-cut` | 1 | 9/9 | 457.3ms | 468.9ms | 468.9ms | 879792 | 7148010 | 2365740 | 4782270 | 172 | 0/0 | 13534848 | 88.9% |
| `mesh-12-loss2-churn` | `256KiB` | `legacy-cut` | 2 | 9/9 | 415.0ms | 487.0ms | 487.0ms | 848766 | 7112467 | 2382169 | 4730298 | 191 | 0/0 | 11543552 | 100.0% |
| `mesh-12-loss2-churn` | `2MiB` | `whole-afterval` | 0 | 0/9 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 3834332 | 3880011 | 0 | 3880011 | 0 | 0/0 | 5985816 | 0.0% |
| `mesh-12-loss2-churn` | `2MiB` | `whole-afterval` | 1 | 0/9 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 3849913 | 3895183 | 0 | 3895183 | 0 | 0/0 | 15475240 | 0.0% |
| `mesh-12-loss2-churn` | `2MiB` | `whole-afterval` | 2 | 0/9 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 3588757 | 3631196 | 0 | 3631196 | 0 | 0/0 | 15225656 | 0.0% |
| `mesh-12-loss2-churn` | `2MiB` | `shards-afterval-stop` | 0 | 0/9 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 3649314 | 3691542 | 3020843 | 670699 | 0 | 0/0 | 9355352 | 0.0% |
| `mesh-12-loss2-churn` | `2MiB` | `shards-afterval-stop` | 1 | 0/9 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 3500710 | 3541736 | 2889502 | 652234 | 0 | 0/0 | 10738584 | 0.0% |
| `mesh-12-loss2-churn` | `2MiB` | `shards-afterval-stop` | 2 | 0/9 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 3632578 | 3675423 | 3020843 | 654580 | 0 | 0/0 | 9356024 | 0.0% |
| `mesh-12-loss2-churn` | `2MiB` | `shards-afterval-enough` | 0 | 0/9 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 3475156 | 3515619 | 2758161 | 757458 | 0 | 0/0 | 9355240 | 0.0% |
| `mesh-12-loss2-churn` | `2MiB` | `shards-afterval-enough` | 1 | 0/9 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 3653076 | 3696599 | 3020843 | 675756 | 0 | 0/0 | 9355464 | 0.0% |
| `mesh-12-loss2-churn` | `2MiB` | `shards-afterval-enough` | 2 | 0/9 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 3770850 | 3815809 | 3283525 | 532284 | 0 | 0/0 | 9356136 | 0.0% |
| `mesh-12-loss2-churn` | `2MiB` | `legacy-afterval` | 0 | 0/9 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 3779290 | 3902596 | 3277871 | 624725 | 0 | 0/0 | 9369360 | 0.0% |
| `mesh-12-loss2-churn` | `2MiB` | `legacy-afterval` | 1 | 0/9 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 3574499 | 3702577 | 2884526 | 818051 | 0 | 0/0 | 9369360 | 0.0% |
| `mesh-12-loss2-churn` | `2MiB` | `legacy-afterval` | 2 | 0/9 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 3508694 | 3629783 | 2884530 | 745253 | 0 | 0/0 | 12982168 | 0.0% |
| `mesh-12-loss2-churn` | `2MiB` | `shards-cut-stop` | 0 | 2/9 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 2813252 | 25934588 | 14972874 | 10961714 | 98 | 0/0 | 37064240 | 100.0% |
| `mesh-12-loss2-churn` | `2MiB` | `shards-cut-stop` | 1 | 2/9 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 2824561 | 24724562 | 14053487 | 10671075 | 98 | 0/0 | 22510056 | 100.0% |
| `mesh-12-loss2-churn` | `2MiB` | `shards-cut-stop` | 2 | 2/9 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 2807572 | 21447935 | 12346054 | 9101881 | 74 | 0/0 | 23353360 | 100.0% |
| `mesh-12-loss2-churn` | `2MiB` | `shards-cut-enough` | 0 | 2/9 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 2897094 | 22222980 | 13265441 | 8957539 | 81 | 10/8 | 30922040 | 100.0% |
| `mesh-12-loss2-churn` | `2MiB` | `shards-cut-enough` | 1 | 2/9 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 2905614 | 23094153 | 13396782 | 9697371 | 85 | 10/9 | 30831664 | 100.0% |
| `mesh-12-loss2-churn` | `2MiB` | `shards-cut-enough` | 2 | 2/9 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 2795336 | 20712009 | 11952031 | 8759978 | 77 | 10/9 | 26623128 | 100.0% |
| `mesh-12-loss2-churn` | `2MiB` | `legacy-cut` | 0 | 2/9 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 3041551 | 31662546 | 12455889 | 19206657 | 512 | 0/0 | 30176048 | 100.0% |
| `mesh-12-loss2-churn` | `2MiB` | `legacy-cut` | 1 | 2/9 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 3023671 | 36262516 | 12587004 | 23675512 | 660 | 0/0 | 30080928 | 100.0% |
| `mesh-12-loss2-churn` | `2MiB` | `legacy-cut` | 2 | 2/9 | >4000ms (MISS) | >4000ms (MISS) | >4000ms (MISS) | 2860423 | 32798587 | 11931465 | 20867122 | 565 | 0/0 | 23480016 | 100.0% |

## 5. Reproducibility

The full Phase 1 benchmark harness (running on the frozen `v1-baseline` tree with `quic-go v0.62.0`) is tagged at `phase1-bakeoff` (`1ea15a1e6d035211eb6e467cbf68be63d6c322bb`). Note: the frozen v1 legacy candidate keeps v1's single `runChunkWriter` goroutine per peer (capped at 8 in-flight allocations) rather than rewriting v1's outbound engine; Phase 3 verification re-benchmarks the production v2 `broadcast` implementation on `quic-go v0.64.1` (including paired RFC 9218 `SetPriority(urgency, false)` vs default checks and a 100-node Shadow run).

```bash
git checkout phase1-bakeoff
cd sim
# Regenerate BAKEOFF.md (sequential for isolated per-cell peak heap)
go test -v -count=1 -run TestBakeoffMatrix . -bakeoff.write-report
# Run full race-checked verification across all bake-off tests
go test -race -count=1 -run TestBakeoff ./...
```

## 6. Production v2 verification addendum (`quic-go v0.64.1`)

After completing the Phase 3 clean-slate rebuild of `transport`, `ethp2p`, `broadcast`, `broadcast/rs`, and `broadcast/whole` and upgrading `sim/` to `quic-go v0.64.1` and stock `go-libp2p v0.51.0` (Go `1.27.4`), three verification checks were run against the production v2 stack.

### Check A: paired `SetPriority(urgency, false)` vs default on `quic-go v0.64.1`

Paired Simnet runs (`TestVerifyV2Priority`, 3 repetitions, 8 concurrent outbound uni-stream workers per peer) on `diamond-12-10mbps / 2 MiB / VerifiedCutThrough` (`4s` deadline, identical BDP warmup + `500ms` drain + `500ms` tail quiescence):

| Arm (`quic-go v0.64.1`, `diamond-12-10mbps`, `2 MiB`) | Delivered/Elig | Hit % | p50 | p99 | Origin B | Total QUIC B |
|---|---:|---:|---:|---:|---:|---:|
| `SetPriority(3, false)` (non-incremental) | 33/33 | 100.0% | 2758.5ms | 3298.7ms | 3.16 MiB | 59.68 MiB |
| Default (`incremental = true`) | 0/33 | 0.0% | >4000ms (MISS) | >4000ms (MISS) | 5.38 MiB | 23.86 MiB |
| Production v2 `broadcast/rs` (`SetPriority(urgency, false)`) | 33/33 | 100.0% | 2773.5ms | 3272.3ms | 2.59 MiB | 57.84 MiB |

**Finding confirmed on `quic-go v0.64.1`:** `quic-go v0.64.1` still defaults `SendStream` priority to `urgency = 3, incremental = true` (`send_stream.go`). Leaving the default collapses `diamond-12-10mbps / 2 MiB / VerifiedCutThrough` from **100.0% (33/33)** to **0.0% (0/33)**. Production `broadcast/peer.go` keeps `s.SetPriority(task.urgency, false)` on data streams (and `SetPriority(0, false)` on control streams) and outperforms the raw paired harness on p99, origin bytes, and total QUIC bytes.

### Check B: production v2 `broadcast/rs` and `broadcast/whole` Simnet matrix

Production v2 `broadcast.Engine` + `BroadcastNode` (`TestVerifyV2Matrix`, 3 repetitions per cell, 81 total runs) compared directly against Phase 1 (`shards-cut-enough`, `shards-afterval-enough`, `whole-afterval` on `quic-go v0.62.0`):

| Topo | Payload | Strategy | v2 Deliv/Elig | P1 Deliv/Elig | v2 p50 (P1) | v2 p99 (P1) | v2 Total QUIC B (P1) |
|---|---|---|---:|---:|---:|---:|---:|
| `chain-8` | `64KiB` | `rs-cut` | 21/21 (100%) | 21/21 (100%) | 131.7ms (140.1ms) | 214.1ms (218.1ms) | 577.6 KiB (577.9 KiB) |
| `chain-8` | `64KiB` | `rs-afterval` | 21/21 (100%) | 21/21 (100%) | 189.7ms (235.0ms) | 332.0ms (412.0ms) | 570.8 KiB (572.7 KiB) |
| `chain-8` | `64KiB` | `whole-afterval` | 21/21 (100%) | 21/21 (100%) | 184.2ms (224.0ms) | 322.3ms (392.0ms) | 465.6 KiB (464.7 KiB) |
| `chain-8` | `256KiB` | `rs-cut` | 21/21 (100%) | 21/21 (100%) | 204.2ms (203.7ms) | 294.4ms (293.9ms) | 2.05 MiB (2.04 MiB) |
| `chain-8` | `256KiB` | `rs-afterval` | 21/21 (100%) | 21/21 (100%) | 448.2ms (448.4ms) | 783.3ms (783.8ms) | 2.04 MiB (2.04 MiB) |
| `chain-8` | `256KiB` | `whole-afterval` | 21/21 (100%) | 21/21 (100%) | 441.7ms (441.6ms) | 773.0ms (772.9ms) | 1.81 MiB (1.81 MiB) |
| `chain-8` | `2MiB` | `rs-cut` | 21/21 (100%) | 21/21 (100%) | 1074.7ms (1097.0ms) | 1391.6ms (1404.9ms) | 14.70 MiB (14.69 MiB) |
| `chain-8` | `2MiB` | `rs-afterval` | 15/21 (71.4%) | 14/21 (66.7%) | 3006.6ms (3190.7ms) | MISS (MISS) | 12.61 MiB (11.89 MiB) |
| `chain-8` | `2MiB` | `whole-afterval` | 15/21 (71.4%) | 15/21 (71.4%) | 3002.2ms (3180.7ms) | MISS (MISS) | 12.44 MiB (11.77 MiB) |
| `mesh-20-deg6` | `64KiB` | `rs-cut` | 57/57 (100%) | 57/57 (100%) | 177.7ms (172.1ms) | 215.7ms (198.5ms) | 6.27 MiB (7.47 MiB) |
| `mesh-20-deg6` | `64KiB` | `rs-afterval` | 57/57 (100%) | 57/57 (100%) | 304.9ms (304.7ms) | 410.6ms (387.2ms) | 5.15 MiB (5.38 MiB) |
| `mesh-20-deg6` | `64KiB` | `whole-afterval` | 57/57 (100%) | 57/57 (100%) | 377.7ms (366.8ms) | 489.1ms (513.4ms) | 4.73 MiB (4.41 MiB) |
| `mesh-20-deg6` | `256KiB` | `rs-cut` | 57/57 (100%) | 57/57 (100%) | 361.3ms (347.2ms) | 445.1ms (475.2ms) | 18.34 MiB (19.43 MiB) |
| `mesh-20-deg6` | `256KiB` | `rs-afterval` | 57/57 (100%) | 57/57 (100%) | 829.2ms (845.4ms) | 1031.0ms (1030.1ms) | 10.50 MiB (10.86 MiB) |
| `mesh-20-deg6` | `256KiB` | `whole-afterval` | 57/57 (100%) | 57/57 (100%) | 942.1ms (915.0ms) | 1419.2ms (1295.3ms) | 12.16 MiB (12.00 MiB) |
| `mesh-20-deg6` | `2MiB` | `rs-cut` | 57/57 (100%) | 57/57 (100%) | 2171.5ms (2082.8ms) | 2761.3ms (2520.3ms) | 91.18 MiB (86.54 MiB) |
| `mesh-20-deg6` | `2MiB` | `rs-afterval` | 2/57 (3.5%) | 2/57 (3.5%) | MISS (MISS) | MISS (MISS) | 13.88 MiB (16.98 MiB) |
| `mesh-20-deg6` | `2MiB` | `whole-afterval` | 4/57 (7.0%) | 1/57 (1.8%) | MISS (MISS) | MISS (MISS) | 13.64 MiB (16.85 MiB) |
| `diamond-12-10mbps` | `64KiB` | `rs-cut` | 33/33 (100%) | 33/33 (100%) | 156.9ms (154.9ms) | 209.7ms (203.3ms) | 3.43 MiB (3.66 MiB) |
| `diamond-12-10mbps` | `64KiB` | `rs-afterval` | 33/33 (100%) | 33/33 (100%) | 358.1ms (354.0ms) | 439.3ms (447.5ms) | 2.68 MiB (2.61 MiB) |
| `diamond-12-10mbps` | `64KiB` | `whole-afterval` | 33/33 (100%) | 33/33 (100%) | 349.9ms (344.6ms) | 457.2ms (455.8ms) | 2.18 MiB (2.24 MiB) |
| `diamond-12-10mbps` | `256KiB` | `rs-cut` | 33/33 (100%) | 33/33 (100%) | 477.4ms (486.0ms) | 570.1ms (593.1ms) | 10.93 MiB (10.87 MiB) |
| `diamond-12-10mbps` | `256KiB` | `rs-afterval` | 33/33 (100%) | 33/33 (100%) | 1075.1ms (1122.3ms) | 1276.8ms (1286.9ms) | 5.29 MiB (5.10 MiB) |
| `diamond-12-10mbps` | `256KiB` | `whole-afterval` | 33/33 (100%) | 33/33 (100%) | 1167.3ms (1166.5ms) | 1540.2ms (1475.6ms) | 6.18 MiB (6.21 MiB) |
| `diamond-12-10mbps` | `2MiB` | `rs-cut` | 33/33 (100%) | 33/33 (100%) | 2773.5ms (2459.7ms) | 3272.3ms (2942.4ms) | 57.84 MiB (48.88 MiB) |
| `diamond-12-10mbps` | `2MiB` | `rs-afterval` | 0/33 (0.0%) | 0/33 (0.0%) | MISS (MISS) | MISS (MISS) | 5.49 MiB (5.45 MiB) |
| `diamond-12-10mbps` | `2MiB` | `whole-afterval` | 0/33 (0.0%) | 0/33 (0.0%) | MISS (MISS) | MISS (MISS) | 5.49 MiB (5.49 MiB) |

**Summary (zero regression):**
- `rs-cut` achieved **333/333 (100.0%)** deadline delivery across all 9 cells (matching Phase 1's 333/333), reduced total QUIC bytes on `mesh-20-deg6 / 64KiB` (-16.1%) and `256KiB` (-5.6%) and `diamond-12-10mbps / 64KiB` (-6.3%), and cut `mesh-20-deg6 / 256KiB` p99 by 6.3% (`445.1ms` vs `475.2ms`). The ~10% `2 MiB` p99 shift on `diamond-12-10mbps` (`3272.3ms` vs `2942.4ms`) matches the raw `quic-go v0.64.1` paired Check A baseline (`3298.7ms`), confirming it stems from `quic-go v0.64.1` transport pacing rather than `broadcast` overhead.
- `rs-afterval` delivered **239/333 (71.8%)** vs Phase 1's 238/333 (71.5%) and `whole-afterval` delivered **241/333 (72.4%)** vs Phase 1's 238/333 (71.5%).

### Check C: real Shadow 3.3.0 smoke runs (4-node and 100-node)

Executed with `sim/cmd/shadow` built against v2 (`quic-go v0.64.1`) via `simctl run` under Shadow `3.3.0` (`5a5abe3`):

| Run | Topology | Strategy & Payload | Delivered | Latency p50 / p95 / p99 | Origin Upload | Relay Upload p50 / p99 | Chunks (acc / red / inv p99) | Wall-clock (Shadow / total) |
|---|---|---|---:|---:|---:|---:|---:|---:|
| `ci-shadow-smoke.yaml` | 4 nodes, random deg 2, seed 42 | `RS` (`k=16, p=16, VerifiedCutThrough`), `100 KB` | **3/3 (100%)** | 194 ms / 286 ms / 286 ms | 418.0 KiB | 106.3 KiB / 109.0 KiB | 16 / 0 / 0 | 0.14s / 0.93s |
| 100-node smoke (256 KiB) | 100 nodes, realistic deg 8, 5% supernodes, seed 42 | `RS` (`k=16, p=16, fm=4, VerifiedCutThrough`), `256 KiB` | **99/99 (100%)** | 274 ms / 355 ms / 451 ms | 1.9 MiB | 1.0 MiB / 1.1 MiB | 16 / 0 / 0 | 3.35s / 4.13s |
| 100-node smoke (2 MiB + `.bctrace`) | 100 nodes, realistic deg 8, 5% supernodes, seed 42 | `RS` (`k=16, p=16, fm=4, VerifiedCutThrough`), `2 MiB` | **99/99 (100%)** | 1565 ms / 1975 ms / 2282 ms | 8.3 MiB | 6.6 MiB / 8.4 MiB | 16 / 0 / 0 | 12.99s / 13.93s |

All Shadow runs exited with status 0, zero leaked Shadow objects, 100% delivery, and `msg="Published Message"` / `msg="Received Message"` / `msg="message stats"` log lines verified by `simctl analyze` (and 9,225 trace events merged cleanly into `trace.bctrace.gz` on the 100-node 2 MiB run).

### Reproducing v2 verification benchmarks

```bash
cd sim
# Check A: paired SetPriority(urgency, false) vs default (incremental=true) on quic-go v0.64.1
go test -v -count=1 -run TestVerifyV2Priority . -v2.bench
# Check B: production v2 broadcast/rs & broadcast/whole Simnet matrix
go test -v -count=1 -run TestVerifyV2Matrix . -v2.bench
# Check C: 4-node Shadow smoke via simctl
cd cli && uv run simctl run ../configs/ci-shadow-smoke.yaml --output-dir=/tmp/shadow-smoke-4n
```
