---
status: shipped
---

# 4-peer XOR-PIR oblivious pull

`ethp2p` provides information-theoretic private column retrieval over replicated Ethereum data matrices by splitting one-hot column queries across `k` operator-diverse peers using XOR Private Information Retrieval (XOR-PIR) with embedded Merkle proofs.

## Motivation

When a validator samples PeerDAS custody columns or fetches a missing mempool witness, querying plaintext column indices exposes custody assignments and links a node's IP address to specific transactions.

Because Ethereum block and blob matrices (`256 KiB` to a few `MiB`) are already replicated identically across peers, multi-server XOR-PIR delivers unconditional query privacy at wire speed without heavy lattice cryptography or trusted hardware.

## Technical details

```text
request  = root[32] || prefixed(bitmask)        # <= 512 B
response = status[1] [|| prefixed(col || proof)]
           # status: 0=OK, 1=NotFound, 2=BadQuery
```

### Self-authenticating replicated queries

Each matrix column is stored concatenated with its `Keccak-256` Merkle authentication branch (`column || merkle_branch`).

To retrieve a target column privately from `k >= 2` peers (typically `4`), the client generates `k - 1` uniform random bitmasks (LSB-first) and sets the final mask to the bitwise XOR of those masks with the one-hot target bitvector.

Each peer returns the bitwise XOR of its selected `(column || merkle_branch)` entries; XORing all `k` responses cancels every non-target column and proof branch identically, leaving the target column and its valid Merkle proof.

Under the replicated model, any strict subset of up to `k - 1` non-colluding peers (up to `3` of `4`) sees only uniform random bitmasks statistically independent of the requested column index.

### Odd-parity fault probe & span gating

If the reconstructed column fails `Keccak-256` Merkle verification against `root`, the client dispatches one fresh random odd-parity bitmask (independent of the target index) to all `k` peers in parallel; when a single responder disagrees with the majority reply, the probe identifies that peer as suspect.

Single-frame requests and responses consume and require EOF within the read deadline (rejecting trailing bytes) and finalize both QUIC stream halves on error; responders enforce per-column byte caps before evaluation and check request deadlines and cancellation between cell batches.

Every round (including the diagnostic probe) reserves request and reply bytes against the active [consensus-span budget](../00-foundations/03-spans-and-budgets.md) before opening bidirectional streams and tracks live non-incremental RFC 9218 priority.

## Limits & caveats

Bidirectional streams require `ethp2p_0p` and a deployment-agreed outer numeric protocol ID.

Query privacy assumes independent operators chosen via ASN/IP-diverse selection backed by verified metadata ([peer book & diversity](../02-peering/01-peer-book.md)); matrix root, participating peers, request timing, and matrix dimensions remain observable.

The odd-parity probe detects a single consistent uniform liar, not a cryptographic fraud proof: a `3`-of-`4` colluding majority can frame an honest peer as the outlier, and a peer that cheats only on the data round leaves the suspect empty.

## Implementation notes

`obliviouspull/` (`obliviouspull.go`) implements `BuildMatrix`, `EvalXOR` (using assembly-accelerated `crypto/subtle.XORBytes`), `Pull`, and `*FaultError{Suspect}` over a caller-assigned `Stack.RegisterBidi` / `Stack.Register` ID (`ErrBidiDisabled` on `ethp2p_0d`), paired with `peering.SelectDiverse`.

Single-frame requests and responses consume and require `io.EOF` within the read deadline and finalize both QUIC stream halves on error; server evaluation validates and enforces `Limits.MaxColumnBytes` on resolved matrices before evaluation and checks `ctx` and deadlines between cell batches.

In-memory `EvalXOR` microbenchmark (`1,024` columns × `1 KiB`, all bits set, including proof bytes; not network throughput or full `Pull` latency): `63.9 GB/s` (`21.5 µs/op`, `1 alloc/op`).
