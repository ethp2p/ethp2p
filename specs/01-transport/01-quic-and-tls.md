---
status: shipped
---

# QUIC v1, TLS 1.3 & hybrid key exchange

`ethp2p` carries all native streams and datagrams over mutually authenticated QUIC v1 and TLS 1.3 sessions, combining libp2p-compatible peer identity binding with hybrid post-quantum key exchange (`X25519MLKEM768`).

## Motivation

Ethereum peers need multiplexed, independently loss-recovered streams and unreliable datagrams over one UDP socket that coexists with stock libp2p without duplicate handshakes or extra NAT mappings.

Upgrading TLS 1.3 key agreement to hybrid post-quantum curves protects long-lived peer traffic against harvest-now-decrypt-later eavesdropping immediately.

## Technical details

```text
dialer                              listener
  |-- ClientHello (ALPN, KEX) ----->|  first common ALPN
  |<-- ServerHello, CertRequest ----|  mutual P-256 certs
  |<-- Certificate / Certificate -->|  binding + KEX check
  |<== QUIC v1 streams & dgrams ===>|
```

### Transport invariants & identity binding

Every session runs QUIC v1, TLS 1.3 only, mutual certificate authentication, RFC 9221 datagrams, and stream reset partial delivery; session tickets, resumption, and 0-RTT are disabled so every connection completes full identity verification.

Each node generates an ephemeral P-256 X.509 certificate carrying extension `1.3.6.1.4.1.53594.1.1` with a `secp256k1` signature over `"libp2p-tls-handshake:" || spki`, while plain `libp2p` fallback connections also accept Ed25519 certificate bindings.

### ALPN & hybrid key exchange

Native nodes offer `[ethp2p_0p, ethp2p_0d]` (appending `libp2p` in dual-stack mode, or offering `[libp2p]` alone when native peer capacity is full; see [shared-socket libp2p coexistence](../06-adoption/01-libp2p-coexistence.md)).

Nodes choose from four key-exchange policies: platform default, classical `X25519`, hybrid-preferred (`X25519MLKEM768` with `X25519` fallback), or strict hybrid (`X25519MLKEM768` required on native ALPNs while permitting classical fallback on plain `libp2p`).

Enforcing strict hybrid key exchange on the completed handshake prevents downgrade attacks on both native-only and dual-stack dials.

### Connection parameters

Production interop profiles allow `256` unidirectional and `256` bidirectional concurrent streams, `10 MiB` per-stream and `15 MiB` per-connection receive windows, `15 s` keepalives, `30 s` idle timeout, and Path MTU Discovery (PMTUD).

## Limits & caveats

Pending inbound native handshakes are bounded to `16` slots, and overflow closes with `Unspecified` to avoid leaking load state.
Ephemeral certificates backdate `NotBefore` by one hour, so peers whose wall clocks lag further reject the handshake.

Under `2%` uniform packet loss, classical Reno-style congestion control sharply limits multi-megabyte single-link throughput (see [faulty-mesh resilience & loss-churn ceiling](../07-benchmarks/02-fault-gates-and-churn.md)).

## Upcoming work

Future transport work evaluates non-Reno QUIC congestion control (`CUBIC` / `BBRv3`) and QUIC Initial packet tuning for larger post-quantum certificates (see the [PQAI roadmap](../08-pqai/01-roadmap.md)).

## Implementation notes

`transport/` (`config.go`, `handshake.go`, `cert.go`, `endpoint.go`, `conn.go`) builds directly on `quic-go v0.64.1` and Go `1.27` native `X25519MLKEM768`.

It exposes `KEXDefault`, `KEXClassicalX25519`, `KEXHybridX25519MLKEM`, and `KEXRequireHybrid`, enforced inside `VerifyConnection` and visible via `Conn.KeyExchange()` and `ConnectionStats.KeyExchange`.

`transport.Interop()` applies production defaults; `transport.Shadow()` raises streams to `16,384`, disables PMTUD and keepalive, sets a `365 d` idle timeout, and enables qlog tracing.

`quic-go v0.64.1` hardcodes Reno congestion control (`β = 0.7`); starting `transport.Endpoint` spawns an accept loop, and `Interop()` arms a `15 s` keepalive timer on established connections.
