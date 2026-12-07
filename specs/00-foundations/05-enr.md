---
status: shipped
---

# ENR & peer addressing

Ethereum Node Records (EIP-778) pack a node's verified identity, reachable QUIC endpoints, and `ethp2p` ALPN capability bits into a single signed record of at most `300` bytes.

## Motivation

Peer discovery replies and `HELLO` exchanges need compact, self-authenticating endpoint records that fit inside one unfragmented UDP packet.
Embedding an explicit capability bitmask lets dialers learn whether a neighbor supports `ethp2p` before initiating a connection.

## Technical details

```text
record  = rlp_list(sig[64] || content)   # <= 300 B total
content = rlp_uint(seq) || *(rlp_bytes(k) || rlp_item(v))
          # keys strictly ascending
```

### Canonical verification

Decoders reject any input exceeding `300 B` before parsing, enforce canonical RLP with zero trailing bytes, and require `id = "v4"` with a valid 33-byte compressed `secp256k1` public key.
They verify the 64-byte low-S ECDSA signature over `Keccak-256(rlp_list(content))` and preserve unknown keys verbatim so re-encoding keeps the signature valid.

### Addressing & capability bits

Recognized addressing keys are `id`, `secp256k1`, `ip`, `ip6` (rejecting unspecified, multicast, and IPv4-mapped addresses), `quic`, and `quic6` (ports `1..65535`); dialable QUIC endpoints yield valid IPv4 addresses before IPv6.

Key `"ethp2p"` encodes a non-zero 1-byte capability mask (`0x01` for `ethp2p_0p`, `0x02` for `ethp2p_0d`, `0x03` for both; `0` is invalid on encode and decode), adding `8 B` total inside the `300 B` budget.

Nodes can atomically replace their signed local record with a higher-sequence record matching the local peer ID so subsequent [HELLO](../01-transport/03-hello.md) handshakes advertise updated external addresses, ports, or capabilities.

## Limits & caveats

ENR signing and verification currently support only `secp256k1` v4 records because post-quantum public keys outgrow the `300 B` record cap.
Record encoding, decoding, and validation are completely decoupled from peer discovery transport or routing tables.

## Upcoming work

Future work covers commitment-based ENR identity schemes for post-quantum nodes (see the [PQAI roadmap](../08-pqai/01-roadmap.md)) and an external [Discovery v5](../02-peering/02-discovery-v5.md) seam.

## Implementation notes

`enr/` (`enr.go`, `entry.go`, `rlp.go`) implements strict canonical RLP decoding, defensive buffer copying in `Decode`, `Encode`, and `Get`, `EntryEthp2p`, and `Record.QUIC()`; fuzz targets `FuzzDecode` and `FuzzRLPDecoder` live in `enr/enr_test.go`.

When `ethp2p.NewStack` auto-signs a default local record from the listener address, it writes only IP and QUIC port keys and omits `"ethp2p"`; callers relying on ENR capability advertisement pass an explicit signed record containing `enr.EntryEthp2p` via `Stack.SetLocalRecord`.
