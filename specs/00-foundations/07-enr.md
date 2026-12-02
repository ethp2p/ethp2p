---
status: implemented
requires:
  - 05-identity.md
---

# ENR

An Ethereum Node Record ([EIP-778]) is a signed, self-certifying record of a node's identity, reachable QUIC endpoints, and ethp2p transport capabilities.
Records travel optionally in `HELLO` ([Control protocol](../05-control/01-control.md)) and across external peer discovery (`discv5`).
This document defines the canonical ENR subset ethp2p parses and signs, the `"ethp2p"` capability flags entry, defensive byte ownership, and the external `discv5` sibling seam.
Notation and the meaning of MUST and SHOULD are in [Conventions](02-conventions.md); defined terms are in [Terminology](03-terminology.md).

## Goals

- Every decoded record is authentic and immutable; an unverified or unsigned record cannot exist.
- Strict canonical RLP and entry validation prevent ambiguous encodings and invalid endpoints from ever entering or leaving a record.
- A compact capability entry lets discovery identify ethp2p peers and their supported ALPN profiles before dialing.
- Discovery (`discv5`) integrates cleanly as an external sibling without coupling to QUIC or the core stack.

## Wire format

An ethp2p node record is an [EIP-778] record using the `v4` identity scheme in its canonical RLP list encoding:

```text
record  = rlp_list(signature || content)
content = rlp_uint(seq) || *(rlp_bytes(key) || rlp_item(value))
```

| Field | Constraint |
| ----- | ---------- |
| Total encoded size | At most `MAX_RECORD_SIZE` (300) bytes, checked before RLP parsing. |
| `signature` | 64-byte low-S secp256k1 `r\|\|s` signature over `keccak256(rlp_list(content))` ([Identity](05-identity.md#signature-schemes)). |
| `seq` | Canonical RLP `uint64` sequence number (no leading zero bytes; `0` encodes as empty byte string `0x80`). |
| Entry pairs | Zero or more `(key, value)` pairs; each `key` MUST be an RLP byte string and keys MUST be strictly ascending in byte-wise order (no duplicates). |
| Trailing bytes | Forbidden; the single top-level RLP list MUST consume the entire input. |

### Recognized keys

Unknown keys are preserved in the canonical signed bytes so `Record.Encode` always reproduces the original signed RLP without breaking signatures.
ethp2p defines and validates these keys in both directions (marshal and unmarshal):

| Key | RLP encoding | Constraint |
| --- | ------------ | ---------- |
| `id` | Byte string | MUST equal `"v4"`. |
| `secp256k1` | Byte string | 33-byte compressed SEC1 public key of a valid curve point ([Identity](05-identity.md)). |
| `ip` | Byte string | 4-byte IPv4 address; MUST NOT be unspecified (`0.0.0.0`) or multicast. |
| `ip6` | Byte string | 16-byte IPv6 address; MUST NOT be unspecified (`::`), multicast, or IPv4-mapped (`::ffff:0:0/96`). |
| `quic` | Canonical `uint16` | UDP port for `ip`; MUST be in `1..65535` (port `0` is rejected). |
| `quic6` | Canonical `uint16` | UDP port for `ip6`; MUST be in `1..65535` (port `0` is rejected). |
| `ethp2p` | Canonical `uint8` | Non-zero transport capability bitmask; `0` is rejected on both marshal and unmarshal. |

### `ethp2p` capability flags

Under key `"ethp2p"`, a node advertises its supported ethp2p transport ALPN profiles ([libp2p compatibility](../01-transport/04-libp2p-compat.md)) as a canonical RLP unsigned 8-bit integer (`EntryEthp2p`):

| Bit | Mask | Constant | Meaning |
| --: | ---- | -------- | ------- |
| 0 | `0x01` | `Ethp2pCapPrefix` | Supports `ethp2p_0p` (prefix bidirectional routing). |
| 1 | `0x02` | `Ethp2pCapDirection` | Supports `ethp2p_0d` (direction-partitioned streams). |
| 2–7 | `0x04`–`0x80` | reserved | Reserved for future capability flags. |

A value of `0` MUST be rejected on both marshal and unmarshal.
Because canonical RLP encodes single bytes in `0x01..0x7f` as themselves, typical capability flags occupy one value byte on the wire:

```text
01                       Ethp2pCapPrefix (ethp2p_0p only)
02                       Ethp2pCapDirection (ethp2p_0d only)
03                       Ethp2pCapPrefix | Ethp2pCapDirection (both profiles)
```

### Example

A signed v4 record for private scalar 1 (`00..01`, 32 bytes), sequence `1`, IPv4 `192.0.2.1`, QUIC port `9000` (`0x2328`), and `ethp2p` flags `0x03` (`Ethp2pCapPrefix | Ethp2pCapDirection`) is 143 bytes:

```text
f8 8d                    RLP list, 141 bytes follow
b8 40 5d d4 7a 40 ...    64-byte low-S signature over keccak256(rlp_list(content))
01                       seq = 1
86 65 74 68 70 32 70     key "ethp2p"
03                       value: 0x03 (ethp2p_0p | ethp2p_0d)
82 69 64                 key "id"
82 76 34                 value "v4"
82 69 70                 key "ip"
84 c0 00 02 01           value 192.0.2.1
84 71 75 69 63           key "quic"
82 23 28                 value 9000
89 73 65 63 70 32 35 36  key "secp256k1"
6b 31
a1 02 79 be 66 7e ...    33-byte compressed public key
```

### Constants

| Name | Value |
| ---- | ----- |
| `MAX_RECORD_SIZE` | 300 bytes |

## Behavior

**Verification and immutability.**
`Decode` MUST check `len(raw) <= MAX_RECORD_SIZE` (300) before parsing, enforce canonical RLP (rejecting non-minimal lengths, leading zeroes on integers, and trailing bytes), require `id == "v4"`, parse `secp256k1`, and verify the 64-byte low-S signature.
A `Record` is immutable once constructed by `Decode` or `Sign`; mutating entries in place is not supported.

**Defensive byte ownership.**
Implementations MUST enforce defensive ownership across record boundaries so callers cannot corrupt verified state:

- `Decode` MUST copy the input byte slice before parsing and storing it.
- `Encode` MUST return a fresh copy of the canonical RLP bytes.
- Entry decoding (`Record.Get`) MUST pass a copy of the stored value slice so entry parsers cannot alias or mutate the record's backing buffer.

**QUIC endpoint extraction.**
`Record.QUIC()` returns valid QUIC endpoints with IPv4 (`ip` + `quic`) before IPv6 (`ip6` + `quic6`).
An address family whose address or port entry is missing or invalid is skipped without invalidating the rest of the record.
Dialing helpers (`ethp2p.DialRecord`) try each returned endpoint in order.

**Live record updates.**
A node updates the record advertised in `HELLO` via `Stack.SetLocalRecord(rec)`, which validates that `rec != nil` and `rec.PeerID() == stack.PeerID()` and stores the new record atomically for subsequent handshakes.

**`discv5` external sibling seam.**
Peer discovery (`discv5`) is NOT embedded in `transport` or the root `ethp2p` stack.
It attaches as an external sibling package following four boundary rules:

1. `discv5` imports ONLY `identity` and `enr` from this repository (never `transport`, `ethp2p`, or `broadcast`).
2. `discv5` binds its own dedicated UDP `net.PacketConn` and MUST NOT multiplex onto the QUIC endpoint's UDP socket.
3. Nodes advertise ethp2p support and ALPN profiles via `EntryEthp2p` (`"ethp2p"`); when `discv5` observes an external IP/port or subnet change, the host signs a new record with an incremented `seq` and calls `Stack.SetLocalRecord`.
4. Discovery feeds discovered `*enr.Record` values into `ethp2p.DialRecord(ctx, stack, rec)` (or caller-managed dialing).

## Failure modes

- **Oversized or non-canonical RLP.**
  Checking `MAX_RECORD_SIZE` (300) before parsing bounds memory and RLP recursion depth; strict canonical RLP prevents signature malleability or alternate decodings of the same content.
- **Aliased slice mutation.**
  Without defensive copies on `Decode`, `Encode`, and `Get`, a caller reusing a receive buffer could silently corrupt a verified record's stored bytes or entries.
- **IPv4-mapped IPv6 duplication.**
  Rejecting IPv4-mapped addresses under `ip6` prevents a single record from smuggling two IPv4 endpoints under `ip` and `ip6`.
- **Zero capability entry.**
  Rejecting `"ethp2p": 0` prevents ambiguous records that carry the key while advertising zero profiles; a node that does not speak ethp2p omits the `"ethp2p"` key entirely.
- **UDP socket contention.**
  Keeping `discv5` on a dedicated UDP `net.PacketConn` avoids packet demultiplexing complexity and prevents discovery floods from interfering with QUIC's receive buffers and path MTU handling.

## Rationale

**Compact `uint8` capability bitmask.**
EIP-778 limits the entire signed ENR to 300 bytes, and Ethereum nodes already pack fork IDs, attestation subnets, sync committees, and QUIC ports into that budget.
An `"ethp2p"` key with a 1-byte bitmask costs 8 bytes total (key + value) and lets discovery filter ethp2p-capable peers and choose compatible ALPN profiles before spending a QUIC handshake.

**Separate `discv5` UDP port.**
Multiplexing `discv5` and QUIC onto one UDP socket complicates OS socket tuning, GSO/GRO offload, and `quic-go` packet reading while offering no advantage because ENRs already carry separate `udp` and `quic` ports.

## Reference implementation

Package `enr` ([docs]): `enr/enr.go`, `enr/entry.go`, `enr/rlp.go`.
Tests that check this spec: `enr/enr_test.go` (`TestDefensiveByteOwnership`, `TestEntryEthp2p`, `TestSignRejectsInvalidEntries`).
The example bytes were produced with `enr.Sign` and `enr.EntryEthp2p.MarshalValue`.

[EIP-778]: https://eips.ethereum.org/EIPS/eip-778
[docs]: https://pkg.go.dev/github.com/ethp2p/ethp2p/enr
