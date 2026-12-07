---
status: proposal
---

# Anonymous broadcast exploration

> **Proposal: not implemented.**

Anonymous broadcast decouples a home-staker IP from the validator attestation or proposer block it originated, separating first-hop submission from the public dissemination mesh without introducing synchronous mixnet stalls.

## Motivation

Publishing validator attestations or proposer blocks directly from a home-staker IP lets passive spy nodes map validator public keys to residential IP addresses within days, enabling targeted DoS and block censorship.

Synchronous mixnets and `CodedDC` (dining-cryptographers) pods provide strong theoretical anonymity, but stall an entire round whenever a single residential participant disconnects or lags on EIP-7870 home-staker links.

## Technical details

### Parallel 2-hop stripe entry

Origins split or route initial object submissions through short-lived, ASN- and IP-diverse entry relays chosen via [diversity-aware peer selection](../02-peering/01-peer-book.md) over native `ethp2p` streams.
Decoupling the first hop breaks direct publisher-to-subnet IP correlation without introducing global barrier rounds.

### Spam resistance & bounded cover traffic

Entry relays gate anonymous forwarding with rate-limiting nullifiers (RLN) or validator-eligibility proofs so anonymous hops cannot amplify spam.
Any decoy or cover traffic stays capped strictly under the node's [uplink budget](../00-foundations/03-spans-and-budgets.md).

## Limits & caveats

Routing initial stripes through an entry relay adds hop delay against tight `4 s` and `12 s` slot attestation windows.
If an adversary dominates the entry-relay candidate pool or exploits anonymous hops for unattributable bandwidth exhaustion, both anonymity and liveness degrade.

## Upcoming work

Next steps quantify the `p99` latency overhead of 2-hop stripe entry on `256 KiB` proofs and `2.0 MiB` blocks inside Ethereum slot deadlines, and design sybil-resistant relay selection and anonymous rate limiting resilient to adaptive adversaries.

As a kill criterion, reject any anonymous-broadcast design that blocks on single-peer stragglers or pushes `p99` delivery past Ethereum slot deadlines in 500-node network simulations.

## Implementation notes

Not yet implemented in the reference Go stack.
Intended to compose `peering.SelectDiverse` (`peering/`), `schedule.Budget` (`schedule/`), and native `broadcast/` streams, validated under the `sim/` Shadow harness.
