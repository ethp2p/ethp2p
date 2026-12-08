---
status: proposal
---

# PQAI (Post-Quantum & AI) roadmap

> **Proposal: not implemented.**
> Several building blocks are shipped today and linked below; the end-to-end PQAI wire transition remains a roadmap.

This roadmap maps `ethp2p`'s transition from Classical to Post-Quantum & AI (PQAI) networking, separating shipped cryptographic and resilience primitives from unbuilt protocol extensions.

## Motivation

**PQAI** stands for **Post-Quantum & AI**.
On the cryptographic side, Ethereum's peer-to-peer layer must withstand harvest-now-decrypt-later eavesdropping, `secp256k1` and BLS obsolescence, and `10×–3,000×` larger post-quantum credentials and STARK proofs (unmeasured).

On the adversarial side, it must counter AI-era threats (automated traffic analysis, validator deanonymization, AI-coordinated Sybil or eclipse steering, and adaptive slow-trickle or hint-flood DoS) within the `25 Mbps` upload [EIP-7870](https://eips.ethereum.org/EIPS/eip-7870) recommends for attesters.

## Technical details

### Regime switch & transition map

Client networking loops stay unchanged across Classical and PQAI regimes: one top-level cryptographic regime policy switches transport key exchange and Reed-Solomon commitment hashing while keeping connection lifecycle and consensus-span scheduling identical:

| Threat / shift | Shipped today | Unbuilt proposal |
| --- | --- | --- |
| Harvest-now-decrypt-later (`~36×` key share) | Hybrid `X25519MLKEM768` + strict native enforcement ([QUIC & TLS](../01-transport/01-quic-and-tls.md)) | QUIC Initial packet tuning |
| PQ node identity (`~59×` keys, `~52×` signatures) | `32 B` key-commitment primitives ([Identity & regimes](../00-foundations/02-identity-and-profiles.md)) | PQ wire signatures, commitment ENRs, `ethp2p_1pq` ALPN |
| Unified `Keccak-f[1600]` & `~300 KB` proofs | `Keccak-256` RS + immediate shard forwarding ([Reed-Solomon](../03-broadcast/02-reed-solomon.md)) | Mixed-regime RS interop & [2D RS](../03-broadcast/03-2d-reed-solomon.md) |
| PQ mempool & witness churn (`~20×–50×`) | `GF(2^64)` BCH PinSketch ([set reconciliation](../04-rpc-and-sync/02-reconcile.md)) | Authenticated convergence digests & mempool policy |
| AI traffic analysis & DAS privacy | 4-peer XOR-PIR ([oblivious pull](../05-privacy/01-oblivious-pull.md)) | [2-hop stripe entry](../05-privacy/02-anonymous-broadcast.md) |
| AI-scale eclipse, squatting & loss | [ASN/IP diversity](../02-peering/01-peer-book.md), `300 ms` leases, [fault gates](../07-benchmarks/02-fault-gates-and-churn.md) | Non-Reno QUIC congestion control (`CUBIC`/`BBRv3`) & [fuzz gates](../07-benchmarks/03-fuzz-and-alloc-budget.md) |

## Limits & caveats

Classical (`SHA-256`) and PQAI (`Keccak-256`) Reed-Solomon topics currently reject each other's manifests and cannot interoperate on one topic.

PQ identity ratios compare ML-DSA-65 (`1,952 B` keys, `3,309 B` signatures) with secp256k1 (`33 B`, `64 B`), and other multipliers are estimates.
Larger post-quantum certificate chains also risk exceeding QUIC Initial amplification limits and adding handshake round trips unless tuned carefully.

## Upcoming work

Open transition work chooses between versioned topic names and distinct scheme IDs for mixed-fleet Reed-Solomon migration, and fits post-quantum certificate chains into QUIC Initial amplification budgets without regressing handshake latency.

As a kill criterion, defer any PQAI wire extension whose overhead breaks `4 s` / `12 s` home-staker slot deadlines in 500-node network simulations.

## Implementation notes

Not yet implemented end-to-end in the reference Go stack; shipped regime policy lives in `profile.go` (`ethp2p.Profile`), `transport/` (`KEXRequireHybrid`), `identity/` (`Commitment()`), `broadcast/rs/`, `reconcile/`, `obliviouspull/`, and `peering/` (`SelectDiverse`), verified under `sim/` Shadow runs.
