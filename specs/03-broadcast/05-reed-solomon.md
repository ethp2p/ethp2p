---
status: implemented
requires:
  - 01-broadcast-framework.md
  - 02-broadcast-protocol.md
---

# Reed-Solomon scheme

The Reed-Solomon scheme (`broadcast/rs`, `SchemeID = 2`) splits an object into `k` systematic data shards and `n - k` parity shards so any `k` distinct verified shards reconstruct the object.
Every shard travels on its own self-contained `Shard` stream (`kind = 2`) carrying the 32-byte Merkle root (`commitment`) and an `O(log n)` domain-separated SHA-256 Merkle inclusion proof, allowing relays to authenticate any shard independently in `Session.Verify` without a separate preamble stream or per-shard hash list.
To counter the coupon collector effect without dead relay bitmap control streams, relays combine least-allocated-first dispatch, per-node deterministic permutation tie-breaking, strictly monotonic per-peer shard inventory, and soft-state `ENOUGH` datagrams ([Broadcast protocol](02-broadcast-protocol.md#enough-kind)).
Notation and the meaning of MUST and SHOULD are in [Conventions](../00-foundations/02-conventions.md); defined terms are in [Terminology](../00-foundations/03-terminology.md).

## Goals

- Authenticate every individual shard in `O(log n)` proof bytes against a compact 32-byte `commitment` suitable for signing in `evidence` (`VerifiedCutThrough`).
- Keep `Session.Verify` pure, stateless, and safe for parallel off-actor verification workers.
- Maintain strictly monotonic per-peer shard inventory so cancelled or redundant sends never trigger redundant re-offers.
- Spread distinct shards across parallel paths via least-allocated-first scheduling with deterministic per-node tie-breaking.

## Wire format

Reed-Solomon rides inside the `Shard` stream's `SHARD_HEAD` and `raw_shard` ([Broadcast protocol](02-broadcast-protocol.md#shard-kind)):

```text
scheme_id     = 0x02
commitment    = merkle_root[32]
scheme_params = uint16_be(k) || uint16_be(n)                    # 4 bytes: k = DataShards, n = DataShards + ParityShards
piece_header  = uint16_be(shard_idx) || merkle_proof[depth*32]  # 2 + 32*log2(nextPow2(n)) bytes
raw_shard     = shard_bytes[shard_len]                          # identical length for all n shards
```

| Field | Encoding | Constraint |
| ----- | -------- | ---------- |
| `scheme_id` | `uint8` | MUST equal `2` (`rs.SchemeID`). |
| `k` (`DataShards`) | `uint16_be` | MUST be `>= 1`. |
| `n` (`DataShards + ParityShards`) | `uint16_be` | MUST satisfy `k <= n <= MAX_RS_SHARDS` (1024). |
| `shard_idx` | `uint16_be` | MUST satisfy `0 <= shard_idx < n`. |
| `merkle_proof` | `depth * 32` bytes | `depth = log2(nextPow2(n))` sibling 32-byte digests ordered bottom-up (leaf sibling first, root child sibling last). |
| `shard_len` | derived from `obj_len`, `k`, `n` | `ceil(obj_len / k)`, rounded up to a multiple of 64 bytes when `n > 256` and `n > k` (GF(2^16) Leopard block alignment in `klauspost/reedsolomon`). |

There are NO relay bitmap routing updates on the wire.

### Domain-separated SHA-256 Merkle tree

The Merkle tree over all `n` shards is deterministic and domain-separated to prevent second-preimage and leaf/internal confusion attacks:

1. Let `P = nextPow2(n)` (the smallest power of two `>= n`; for `n = 1`, `P = 1` and `depth = 0`).
2. For each real shard `i` (`0 <= i < n`):

   ```text
   leaf(i) = SHA256(0x00 || uint16_be(i) || shard_bytes[i])
   ```

3. For each padding index `i` (`n <= i < P`):

   ```text
   leaf(i) = SHA256(0x02 || uint16_be(i))
   ```

4. For each internal node with children `(left, right)`:

   ```text
   node(left, right) = SHA256(0x01 || left[32] || right[32])
   ```

5. The top node is the 32-byte `commitment`.
   The inclusion proof for shard `i` consists of the `depth = log2(P)` sibling 32-byte digests along the path from `leaf(i)` to the root (for example, `5 * 32 = 160` bytes for `n = 32`).

### Constants and defaults

| Name | Value |
| ---- | ----: |
| `SchemeID` | `2` |
| `MAX_RS_SHARDS` (`k + parity`) | `1024` (`k >= 1`, `n >= k`) |
| `maxRSWorkspace` | `128 MiB` (worst-case shard/Leopard working memory) |
| `DefaultConfig().DataShards` (`k`) | `16` |
| `DefaultConfig().ParityShards` (`n - k`) | `16` (`n = 32`) |
| `DefaultConfig().ForwardMultiplier` | `4` |

### Example

For the 5-byte object `"hello"` (`68 65 6c 6c 6f`) with `k = 2`, `n = 3` (`P = 4`, `depth = 2`), `shard_len = 3`:

- Shard 0 (`"hel"`): `68 65 6c` -> `leaf(0) = c06811be7c3e87dffccdc8447d7316f9968a9095f7bae6121ea5adbbfede1a33`
- Shard 1 (`"lo\x00"`): `6c 6f 00` -> `leaf(1) = ec8b8e536e3f59bc17d317a03c098a72514c3ff6e7f09d2e9ca2a1b2baca9077`
- Shard 2 (RS parity from `klauspost/reedsolomon`): `60 71 b4` -> `leaf(2) = be10ecfd76b0c091ee9978b81c46cfbde6661530be483f6653cce39fa69087fe`
- Empty padding leaf 3 (`0x02 || 00 03`): `leaf(3) = 1d9b023eb0fffb1b54329ef89e0fd31348d5cd1c79ed747468f433f206c40e49`
- `node(0, 1) = a940d38dd3317d9aa719dcdb5d4d4575703e49f08bde3da792b058c96178e401`
- `node(2, 3) = be95dc6bfcc83e6d33d71b76808b9f229f487ede4c920b9d52f574ad73dd8515`
- `commitment = root = a1a1a64dd9ba98bc4d8d19ba7df1738a4568fbb760fcd81e6987ba7cdea322e0`

`piece_header` for shard `0` (66 bytes):

```text
00 00                    shard_idx = 0
ec 8b 8e 53 ... ca 90 77 sibling 0: leaf(1) (32 bytes)
be 95 dc 6b ... 3d d8 15 sibling 1: node(2, 3) (32 bytes)
```

## Behavior

**Configuration and `Open` validation.**
`rs.NewScheme(cfg)` validates `DataShards >= 1`, `ParityShards >= 0`, `DataShards + ParityShards <= MAX_RS_SHARDS` (1024), and `ForwardMultiplier >= 1`.
`Scheme.Open(m)` strictly validates `m.SchemeID == SchemeID`, `len(m.Params) == 4`, `m.ObjectLength >= 1`, exact fixed-geometry match `k == cfg.DataShards && n == cfg.DataShards + cfg.ParityShards`, and worst-case shard/Leopard workspace `<= maxRSWorkspace` (128 MiB, also enforced in `Encode`) BEFORE allocating any per-shard arrays.
`Scheme.PieceSize(m, header)` validates the manifest, `len(header) == 2 + depth*32`, and `shard_idx < n`, returning exact `shard_len` before body allocation or stream read.

**Encoding (`Scheme.Encode`).**
The origin splits `data` into `k` contiguous slices of `shard_len` bytes (zero-padding the tail of shard `k - 1`), computes `n - k` parity shards via `klauspost/reedsolomon`, builds the domain-separated SHA-256 Merkle tree, and sets `Manifest.Commitment` to the Merkle root.
After encoding, the origin holds all `n` shards and their inclusion proofs.

**Pure off-actor verification (`Session.Verify`).**
`Verify(header, body)` parses `shard_idx` and `merkle_proof`, rejects invalid header length, out-of-range `shard_idx >= n`, or `len(body) != shard_len`, computes `h = SHA256(0x00 || uint16_be(shard_idx) || body)`, folds `merkle_proof` bottom-up using `0x01` internal node hashing according to the bits of `shard_idx`, and requires `h == Manifest.Commitment`.
`Verify` touches only immutable `Manifest` state, requires zero locks, and runs concurrently on verify workers.

**Receiving pieces (`Wants` and `Add`).**
Piece admission and shard storage run exclusively on the topic actor:

- `Wants(header)` parses `shard_idx` without hashing; returns `false` if the session is already complete/decodable, `shard_idx >= n`, or shard `shard_idx` is already held.
- `Add(from, piece)` marks peer `from` as holding `shard_idx` (monotonic peer inventory), stores the verified shard if not yet held and below `k` shards, makes it eligible for outbound dispatch, and returns `(VerdictAccepted, held == k)`.
  Once `held == k`, the shard slice is frozen for off-actor `Decode` and all subsequent pieces return `(VerdictRedundant, false)`.

**Dispatch (`Next`) and monotonic peer inventory (`Sent`).**
A shard is eligible for peer `to` when:

1. This node holds the shard.
2. Peer `to`'s monotonic inventory does NOT mark `to` as holding the shard.
3. No send of that shard to `to` is currently in flight.
4. For a relay (not origin), `sentCount[idx] + inflightCount[idx] < ForwardMultiplier` (accounting for concurrent in-flight sends so fan-out never exceeds `ForwardMultiplier`).

Among eligible shards, `Next(to)` selects the shard with the lowest allocation count, breaking ties by a deterministic per-session hash of `(seed, to, idx)` so neighboring relays spread distinct shards without coordination.

`Sent(to, header, result)` enforces strict monotonic inventory accounting:

| `SendResult.Outcome` | Peer inventory for `idx` | Relay forward count | Allocation / in-flight |
| -------------------- | ------------------------ | ------------------- | ---------------------- |
| `SendWritten` | Mark `to` has `idx` | Increment by 1 | Release in-flight (`inflightCount--`); keep allocation count |
| `SendRemoteRedundant` | Mark `to` has `idx` | Do NOT consume forward count | Release in-flight (`inflightCount--`); undo allocation count |
| `SendCancelled` | Preserve existing bit (NEVER clear!) | Do NOT consume forward count | Release in-flight (`inflightCount--`); undo allocation count |
| `SendFailed` | Do NOT mark `to` has `idx` | Do NOT consume forward count | Release in-flight (`inflightCount--`); undo allocation count |

Clearing a peer's inventory bit on `SendCancelled` is forbidden: if the peer already sent or acknowledged `idx`, clearing it causes immediate redundant re-offers.

**Decoding (`Decode`).**
Once `k` verified shards are held, `Decode(ctx)` runs once on a decode worker over frozen shard slices, invokes `reedsolomon.ReconstructData` on a copy of the slice headers, concatenates shards `0..k-1`, trims to `Manifest.ObjectLength`, and returns the decoded payload.
Verification of the decoded object against application rules or `ObjectID` proceeds via the `Delivery` verdict pipeline.

## Failure modes

- **Tampered shard or wrong shard index:** Leaf domain separation (`0x00 || uint16_be(i) || shard_bytes`) binds both index and bytes into the leaf digest, so swapping shard indices or flipping any byte fails Merkle verification immediately in `Session.Verify` and triggers `FaultBadPieceProof`.
- **Second-preimage / odd-`n` padding ambiguity:** Distinct domain tags (`0x00` data leaf, `0x01` internal node, `0x02` empty leaf with index) ensure internal nodes cannot masquerade as leaves and non-power-of-two `n` values have unique canonical trees.
- **Unauthenticated commitment:** Merkle proofs authenticate shards against `Manifest.Commitment`.
  Under `VerifiedCutThrough`, the application's `Admit` callback MUST verify `Offer.Evidence` binds `Offer.Commitment` to an authorized publisher.
- **Bad or spoofed shard geometry / Leopard OOM:** `Scheme.Open` enforces exact match with configured `(DataShards, DataShards+ParityShards)` and bounds worst-case shard/Leopard workspace to `maxRSWorkspace` (128 MiB) before allocating any arrays, preventing `(k, n)` parameter spoofing and arbitrary-geometry Leopard workspace OOMs.

## Rationale

**Self-contained Merkle shards over legacy 3-stream preamble + bitmaps.**
In the Phase 1 real-QUIC bake-off (`sim/BAKEOFF.md`), self-contained RS shards with `ENOUGH` datagrams outperformed the legacy 3-stream `OPEN`/preamble/bitmap protocol across all selection criteria: higher delivery rate (`94.9%` vs `92.8%`, including `100%` vs `72.7%` on 10 Mbps constrained-origin 2 MiB), `-22.1%` aggregate median QUIC bytes, zero preamble-race stream parking, and constant 32-byte commitments ready for builder bid signing.

**Monotonic peer inventory.**
Fixing the v1 bug that cleared peer inventory bits on send cancel/error eliminates wasted re-transmissions during `ENOUGH` and `STOP_SENDING` races while keeping peer state minimal (one bit per shard per peer).

## Reference implementation

Package `broadcast/rs` (`rs.go`, `merkle.go`) ([rs docs]) using `github.com/klauspost/reedsolomon`.
Verified tests: `TestRSSentCancelledPreservesPeerInventory`, `TestRSMerkleVerificationAndReconstruction`, and `sim/BAKEOFF.md`.

[rs docs]: https://pkg.go.dev/github.com/ethp2p/ethp2p/broadcast/rs
