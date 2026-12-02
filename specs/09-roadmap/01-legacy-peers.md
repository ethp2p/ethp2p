---
status: idea
requires:
  - ../01-transport/04-libp2p-compat.md
  - ../00-foundations/07-enr.md
---

# Remembering legacy peers

A native ethp2p dial (`Stack.Dial` or `DialRecord`) to a peer that negotiates plain `libp2p` fails with `transport.ErrDialLegacyPeer` (while handing the connection to `go-libp2p` on a dual endpoint).
The passive core stack keeps no negative cache of that result, so a caller that retries on a timer or repeatedly feeds the same record from discovery pays for another dial each time.

Note that ethp2p v2 also introduces the `"ethp2p"` ENR capability entry (`enr.EntryEthp2p`, [ENR](../00-foundations/07-enr.md)), which lets `discv5` callers pre-filter ethp2p-capable peers before dialing at all.
A negative cache still helps when an ENR lacks `"ethp2p"`, carries a stale record, or advertises incompatible ALPN profiles.

## Idea

Cache, per peer ID, that a dial found a legacy `libp2p`-only peer.
A peering layer or dialing helper consults the cache and returns `ErrDialLegacyPeer` immediately while the entry is fresh.
An entry expires after a bounded TTL, and a newer ENR (higher `seq`, especially one adding `"ethp2p"`) or an inbound `ethp2p_0p`/`ethp2p_0d` connection from that peer clears it.

Entries are advisory: a cache miss only costs one more dial, and cached entries never block inbound connections or active sessions.

## Why not now

- The core `ethp2p.Stack` is intentionally passive with zero background timers or peer-scoring state; caching negative dial results belongs in a future peering layer ([Peering](../02-peering/01-peering.md)) rather than in `Stack`.
- Today `DialRecord` already stops trying remaining addresses in a record as soon as `ErrDialLegacyPeer` is returned, and `EntryEthp2p` lets discovery filter legacy peers proactively.
- Build negative caching in the peering layer once live network telemetry shows wasted dials justify the state and eviction policy.

## Related

- [libp2p compatibility](../01-transport/04-libp2p-compat.md)
- [ENR](../00-foundations/07-enr.md)
- [QUIC and TLS](../01-transport/01-quic-and-tls.md)
