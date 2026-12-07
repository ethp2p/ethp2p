---
status: shipped
---

# Identity & cryptographic regimes

`ethp2p` binds every connection to a peer's cryptographic identity over TLS 1.3 and signs compact discovery records, while grouping transport key exchange and broadcast commitment hashes under one top-level cryptographic regime policy.

## Motivation

Ethereum fleets rely on `secp256k1` identities and `SHA-256` commitments for current interoperability, while Post-Quantum & AI (PQAI) threats require immediate protection against harvest-now-decrypt-later eavesdropping and a single policy switch to `Keccak-256` commitments and post-quantum credentials.
Coordinating those cryptographic parameters behind one regime profile lets clients transition without rewriting networking logic.

## Technical details

### Deployed wire identity

Native sessions authenticate a 33-byte compressed `secp256k1` public key inside the libp2p TLS 1.3 certificate extension (`libp2p-tls-handshake:`), deriving a 39-byte inline identity multihash peer ID.
The same private key signs low-S [ENR v4](05-enr.md) records and derives the 32-byte QUIC stateless reset key via HKDF-SHA256 (`"ethp2p stateless reset"`).

### Cryptographic regime profiles

One regime policy coordinates transport key exchange and Reed-Solomon commitment hashing across Classical and PQAI deployments:

| Setting | Classical regime | PQAI regime |
| --- | --- | --- |
| TLS 1.3 key exchange | Prefer `X25519MLKEM768`, permit `X25519` fallback | Require `X25519MLKEM768` on native ALPNs; allow classical fallback on plain `libp2p` |
| Reed-Solomon Merkle hash | `SHA-256` (`4 B` manifest parameters) | `Keccak-256` (`5 B` manifest parameters with trailing `0x01` tag) |

### Key commitments

Fixed-size 32-byte identity commitments (`Keccak-256(scheme_byte || raw_public_key)`) and their 35-byte multihash peer IDs are defined as standalone primitives.
They let larger post-quantum public keys be addressed later without exceeding compact discovery size limits.

## Limits & caveats

Classical and PQAI nodes cannot share a single Reed-Solomon topic: both regimes use broadcast scheme ID `2`, and receivers reject manifests whose parameter length (`4 B` vs. `5 B`) disagrees with local policy.
Wire authentication and ENR v4 signing currently support only `secp256k1`, so pinning a 35-byte commitment peer ID fails inline-key dial verification.

## Upcoming work

Future work adds post-quantum wire authentication, commitment-based ENR identities, mixed-regime Reed-Solomon migration, and a dedicated `ethp2p_1pq` ALPN (see the [PQAI roadmap](../08-pqai/01-roadmap.md)).

## Implementation notes

`identity/` implements `Signer`, `Verifier`, `SchemeSecp256k1`, `Commitment()`, `PeerIDFromCommitment`, and `UnmarshalVerifier`; root `profile.go` exposes `ethp2p.ProfileFor(RegimeClassical | RegimePQAI)`.
Hybrid `X25519MLKEM768` uses Go `1.27` native TLS 1.3 support (`KEXHybridX25519MLKEM` and `KEXRequireHybrid`).

Passing a `Profile` to `transport.Config` does not configure Reed-Solomon automatically; callers apply both `profile.TransportConfig(...)` (`transport/handshake.go`) and `rs.Config.WithProfile(profile)` (`broadcast/rs/`).
