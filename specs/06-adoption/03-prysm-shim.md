---
status: proposal
---

# Prysm zero-diff sync shim

> **Proposal: not implemented.**

A thin sync-layer adapter lets a production Ethereum consensus client run its existing regular-sync service directly over `ethp2p` with zero edits to the client's core sync engine.

## Motivation

Rewriting a consensus client's entire networking subsystem before proving `ethp2p` on a live testnet introduces heavy maintenance drift.
Validating real-client ergonomics through a minimal zero-diff adapter demonstrates end-to-end interoperability and slot-timing integration before committing to deeper native refactors.

## Technical details

### Facade mounting & slot-clock wiring

The adapter binds the consensus client's existing GossipSub topics and request/response handlers onto the [zero-RTT libp2p host facade](02-stackhost-gossipsub.md), while steering heavy block and blob topics onto native [Reed-Solomon broadcast](../03-broadcast/02-reed-solomon.md).

It maps the client's slot and phase boundaries onto [consensus-timed spans and uplink budgets](../00-foundations/03-spans-and-budgets.md) so sync traffic and block propagation share one priority-aware bandwidth envelope.

### Tight external boundary

The adapter remains strictly external (`<= 900 LoC` target) with zero edits to the client's core sync engine on the facade path.

## Limits & caveats

Production client integration depends on safe multi-consumer lifecycle event sharing with the client's own peer status table and end-to-end validation against real consensus sync traffic.
Peers running only stock libp2p cannot speak the zero-RTT facade framing directly and fall back to [shared-socket libp2p coexistence](01-libp2p-coexistence.md).

## Upcoming work

Next steps add multi-consumer lifecycle event fan-out on the host facade and validate the adapter against live testnet sync traffic.
As a kill criterion, abandon the zero-diff shim if integration exceeds `900 LoC` or requires invasive forks to the client's sync or peer-status internals.

## Implementation notes

Not yet implemented in the reference Go stack.
Targets mounting Prysm `regularsync.Service` onto `compat/libp2p/stackhost/`, `broadcast/rs/`, and `schedule.Span`, aligned with Prysm's pinned Go `1.27`, `go-libp2p v0.51.0`, and `quic-go v0.64.1` toolchain.
