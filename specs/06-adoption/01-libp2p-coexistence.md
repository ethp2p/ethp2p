---
status: shipped
---

# Shared-socket libp2p coexistence

`ethp2p` coexists with stock libp2p over a single UDP socket and a single physical QUIC connection per peer, letting Ethereum clients adopt native protocols incrementally without a network flag day.

## Motivation

Ethereum clients cannot switch peer-to-peer networks simultaneously.

Nodes need to keep speaking to legacy libp2p peers while upgrading dual-capable neighbors to `ethp2p` without opening a second UDP port, maintaining duplicate NAT mappings, paying duplicate handshakes, or allowing a legacy connection manager to tear down active block dissemination.

## Technical details

### Single socket & ALPN coexistence modes

Dual-stack peers share one UDP listening port, one physical QUIC connection, one congestion controller, and one NAT mapping regardless of which side initiated the dial.
ALPN selection at TLS 1.3 handshake time chooses how native `ethp2p` and libp2p share the connection:

| ALPN | Mode | Bidirectional streams | Unidirectional streams & datagrams |
| --- | --- | --- | --- |
| `ethp2p_0p` | Prefix-classified | First byte `0x13` routes to libp2p; all other prefixes route to native (`4` classify slots, `5 s` timeout) | Native `ethp2p` only |
| `ethp2p_0d` | Direction-split | libp2p only (zero prefix classification) | Native `ethp2p` only |
| `libp2p` | Legacy fallback | libp2p only (also accepts Ed25519 peer bindings) | None |

### Handoff, capacity fallback & fate sharing

Dual-stack connections stay invisible to the libp2p layer until native [HELLO](../01-transport/03-hello.md), application admission, and duplicate tie-breaking commit, preventing rejected peers from entering the libp2p peerstore or GossipSub mesh.

When native peer capacity is full, inbound handshakes and libp2p-initiated dials offer `[libp2p]` alone so legacy connectivity continues unaffected while explicit native dials still request native ALPNs.

Fate sharing is asymmetric: closing or pruning the libp2p view tears down only the libp2p logical handle, leaving active native streams and datagrams undisturbed (and draining subsequent libp2p bidirectional opens on `ethp2p_0d`).
Closing the native session tears down the physical QUIC connection directly via `CONNECTION_CLOSE`.

## Limits & caveats

Direction-split mode (`ethp2p_0d`) disables all native bidirectional streams, ruling out [RPC](../04-rpc-and-sync/01-reqresp.md), [set reconciliation](../04-rpc-and-sync/02-reconcile.md), [oblivious pull](../05-privacy/01-oblivious-pull.md), and [host-facade GossipSub](02-stackhost-gossipsub.md).

Reserve `ethp2p_0d` strictly for unidirectional native deployments (control and broadcast).

Attempting a native dial to a legacy-only libp2p peer yields a fallback connection for libp2p, so clients record that peer as legacy-only in their [peer book](../02-peering/01-peer-book.md) to avoid repeated native dial attempts.

## Implementation notes

`transport/` (`handshake.go`, `dual.go`, `prefix.go`, `endpoint.go`) implements `ProfilePrefix` (`ethp2p_0p`), `ProfileDirection` (`ethp2p_0d`), `ReleaseLibp2p`, `SetNativeAtCapacity(true)`, and asymmetric `libp2pCtx` cancellation.

A separate module `compat/libp2p/` wraps stock `go-libp2p v0.51.0` and `quic-go v0.64.1` with zero forks and zero `go-libp2p` dependencies in root `go.mod`.

Native dials to plain `libp2p` peers return `ErrDialLegacyPeer` (cached via `PeerMeta.LegacyOnly` in `peering.Book`), while native bidirectional calls on `ethp2p_0d` return `transport.ErrBidiDisabled`.
