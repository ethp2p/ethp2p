---
status: proposal
---

# Hostile-wire fuzzing & allocation budgets

> **Proposal: not implemented.** (ENR decoding already includes targeted fuzzers; broader continuous wire-parser fuzzing and automated CI allocation budgets are not yet built.)

Continuous hostile-wire fuzzing and deterministic per-operation heap allocation gates protect public-facing `ethp2p` decoders from malformed inputs and silent memory regressions.

## Motivation

Every protocol decoder exposed to the public internet can receive truncated, oversized, or adversarially crafted frames from unauthenticated peers.
Unnoticed heap allocations on hot paths also erode memory headroom and add tail-latency jitter on resource-constrained home-staker nodes.

## Technical details

### Continuous parser fuzzing

Fuzzing covers every network-facing wire parser: protocol prefix headers, TLP frame decoders, `HELLO` payloads, broadcast shard headers and datagrams, RPC request/response frames, BCH sketch decoders, XOR-PIR query parsers, and libp2p host-facade headers.

Each parser is backed by checked-in regression corpora that verify pre-allocation caps hold on hostile inputs.

### Per-operation allocation budgets

Deterministic heap-allocation ceilings guard hot paths (stream dispatch, Merkle proof verification, XOR-PIR column evaluation, and BCH sketch updates) so allocation regressions fail CI immediately.

## Limits & caveats

Timing-based benchmarks fluctuate across runners and compiler releases.
Strict CI gates therefore rely on deterministic allocation counts rather than wall-clock timings to avoid flaky builds.

## Upcoming work

Next steps establish baseline allocation budgets across all wire decoders and cryptographic inner loops and check in minimal seed corpora.
As a kill criterion, drop any CI gate whose environmental variance causes repeated false failures and retain strictly deterministic allocation assertions on stateless decoders.

## Implementation notes

Not yet implemented in the reference Go stack beyond existing ENR fuzz targets (`FuzzDecode` and `FuzzRLPDecoder` in `enr/enr_test.go`).

Targets expanding Go native fuzzing and `AllocsPerRun` / `B/op` assertions across `wire/`, `frame/`, `hello.go`, `broadcast/`, `reqresp/`, `reconcile/`, `obliviouspull/` (`EvalXOR`), and `compat/libp2p/stackhost/`.
