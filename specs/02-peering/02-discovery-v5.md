---
status: proposal
---

# Discovery v5

> **Proposal: not implemented.**

Discovery v5 sits outside the core QUIC data plane as an external peer-discovery seam that discovers signed Ethereum Node Records over its own UDP socket and feeds them into the client's peer book.

## Motivation

Embedding DHT lookups, NAT probing, and discovery packet demultiplexing inside the QUIC transport couples adversarial discovery churn into the block-propagation hot path.
Isolating Discovery v5 onto a dedicated UDP socket keeps the core stack passive and avoids OS socket-buffer contention with QUIC receive queues and Path MTU Discovery.

## Technical details

### Dedicated socket & record refresh

Discovery binds an independent UDP socket and never multiplexes discovery packets onto QUIC's UDP port, since ENRs already advertise separate `udp` and `quic` ports.

Nodes advertise native `ethp2p` support through the `"ethp2p"` capability bitmask in their signed [ENR](../00-foundations/05-enr.md), and when discovery observes a changed external IP, port, or subnet bitmask, the client signs a higher-sequence ENR for future [HELLO](../01-transport/03-hello.md) handshakes.

### Client-owned dialing

Verified node records flow strictly into the client's [peer book](01-peer-book.md) and coalesced dialing path.
Discovery never opens QUIC connections directly.

## Limits & caveats

Standard ENR v4 records are capped at `300 B`, which cannot hold raw post-quantum public keys and signatures directly.
Building a bespoke Discovery v5 stack would also duplicate mature DHT implementations already shipping inside consensus clients unless the external integration seam proves insufficient.

## Upcoming work

Open design work defines how Discovery v5 resolves `32 B` hash-commitment identities once keys outgrow `300 B` ENRs (see the [PQAI roadmap](../08-pqai/01-roadmap.md)).

As a kill criterion, defer a bespoke `ethp2p` Discovery v5 implementation indefinitely if existing consensus-client Discovery v5 stacks feed verified ENRs directly into the client peer book.

## Implementation notes

Not yet implemented in the reference Go stack.
A sibling `discv5/` package would import only `identity/` and `enr/` (never `transport/`, root `ethp2p`, or `broadcast/`), bind its own `net.PacketConn`, and feed `*enr.Record` values into `peering.Book`, `ethp2p.DialRecord`, and `Stack.SetLocalRecord`.
