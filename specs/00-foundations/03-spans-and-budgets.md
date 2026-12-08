---
status: shipped
---

# Spans & uplink budgets

Consensus-timed spans and shared uplink budgets let an Ethereum client own its slot clock while propagating deadlines, live stream urgency, and one exact bandwidth envelope into every outbound networking operation.

## Motivation

At the `25 Mbps` upload [EIP-7870](https://eips.ethereum.org/EIPS/eip-7870) recommends for attesters, background historical sync or mempool reconciliation can saturate the link and delay slot-critical blocks or attestations.

Without shared pre-stream bandwidth gating and live reprioritization tied to the consensus clock, lower-priority workloads hold QUIC stream credit and consume congestion-window space during the tightest part of a slot.

## Technical details

### Hierarchical consensus spans

The client opens a root span per slot and derives child phase spans whose deadlines clamp strictly to their parent.
Every outbound workload inherits the active span's deadline, urgency class, and bandwidth budget without duplicating scheduling logic.

### Exact-bit uplink budget & preemption

A token-bucket budget accounts for outbound bytes in exact integer bits using lazy accrual.
When callers contend for uplink, the highest-priority waiter wakes strictly ahead of lower classes, with FIFO ordering inside each class.

Outbound callers reserve payload bytes from the budget before opening a QUIC stream so throttled background traffic never pins stream credit.
Updating a span's urgency dynamically reprioritizes its in-flight QUIC streams using non-incremental RFC 9218 stream priority:

| Priority class | RFC 9218 urgency | Typical Ethereum workload |
| --- | ---: | --- |
| Block | `0` | Beacon blocks and execution payloads |
| Proof | `1` | Post-quantum aggregate proofs |
| Attestation | `2` | Attestations and sync committee votes |
| Mempool | `4` | Transaction and witness reconciliation |
| DAS | `5` | Data availability custody sampling and pulls |
| Sync | `6` | Historical and backfill sync |
| Background | `7` | Opportunistic repair |

## Limits & caveats

Urgency and uplink budgets govern only the local node's outbound scheduler; setting priority on a client send half does not reprioritize a remote responder's upload.
Reserved byte counts cover application payloads and omit outer protocol prefixes, QUIC framing overhead, and packet retransmissions.

Pending budget reservations snapshot urgency when queued, and cancelled or expired callers release any raced token grant without consuming uplink capacity.

## Implementation notes

`schedule/` (`schedule.go`) implements `schedule.Span`, `Phase`, `schedule.Budget`, `schedule.FromContext`, and priority constants `ClassBlock` (`0`) through `ClassBackground` (`7`), wired across `broadcast/`, `reqresp/`, `reconcile/`, `obliviouspull/`, and `compat/libp2p/stackhost/`.

`schedule.Budget` uses lazy accrual with zero background goroutines and zero idle timers (at most one active wakeup timer under contention), while deadline-bearing `Span` instances wrap `context.WithDeadline`.

`Budget.Reserve` checks `ctx.Err()` before committing tokens (refunding and waking the next waiter on a cancel/grant race), and `Span.ObserveUrgency` / `OnUrgencyChange` serialize per-observer delivery with live urgency re-reads before applying `SetPriority(u, false)`.
