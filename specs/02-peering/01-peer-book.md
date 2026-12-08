---
status: shipped
---

# Client-owned peer book & diversity

`ethp2p` keeps all peering policy (peer state, scoring, throttling, diversity, and connection planning) in deterministic, client-owned data structures rather than embedding separate peer-management policies inside the networking stack.

## Motivation

When both the client and the networking layer manage peers (evicting, scoring, throttling, or retrying dials), their policies can conflict over which peers stay connected.

Keeping all peering state and planning in one deterministic, client-owned table avoids policy conflict, defends against ASN and IP-subnet eclipse attacks, and provides operator-diverse peer cohorts for PeerDAS sampling and private queries.

## Technical details

### Bounded peer table & subnet masks

Each peer record carries a fixed-width 16-byte bitmask covering all 64 attestation subnets and 128 PeerDAS custody column subnets with zero dynamic allocation.

The bounded in-memory table, sized by the client, tracks signed endpoints, a dial-failure backoff deadline supplied by the caller, negative caching for legacy-only libp2p peers, disconnected-first capacity eviction, and generation-fenced disconnect transitions so delayed close notices never overwrite a reconnected session.

### Connection planning & diverse cohorts

A deterministic planning function evaluates the peer table against caller policy (target peer count, maximum inbound share, per-ASN and per-IP-prefix caps, protected pins, minimum score eviction order, per-subnet floors, and custody peer floors) and returns exact dial and generation-fenced disconnect actions.

At the target peer count, the planner emits paired evict-and-dial replacements to close feasible subnet or custody floor deficits without breaking protected pins, existing duty floors, or diversity caps, and fills spare slots in a single pass.

Diversity selection picks `k` connected peers with usable metadata (non-zero ASN or valid non-unspecified IP prefix), canonicalizes IPv4 prefixes to masked `/24` and IPv6 prefixes to masked `/48`, and enforces both ASN and prefix uniqueness across mixed entries, ordered by best score then lowest RTT.

Both PeerDAS eclipse defense and [4-peer XOR-PIR](../05-privacy/01-oblivious-pull.md) rely on this selector.

## Limits & caveats

When driven by a bounded, lossy lifecycle event ring, the client needs periodic reconciliation against the live connected-peer snapshot so missed close events do not leave disconnected peers marked active.

Diversity selection depends on accurate, caller-populated ASN or IP-prefix metadata and rejects peers that lack usable metadata rather than treating them as independent operators.
RTT is EWMA-smoothed while packet loss records only the latest sample.

## Implementation notes

`peering/` (`peering.go`) implements `Book`, `[16]byte` `SubnetSet`, `PeerMeta.LegacyOnly`, `MarkConnected`, `MarkDisconnected`, `ComputePlan(now, book, req)`, and `SelectDiverse` with zero goroutines, zero network I/O, and zero timers.

`SelectDiverse` requires a non-zero ASN or a valid non-unspecified IP prefix (canonicalized to masked `/24` IPv4 or `/48` IPv6, stripping host bits) and checks both ASN and prefix uniqueness on mixed entries.

`ComputePlan` plans paired evict-and-dial swaps at `TargetPeers` for unmet duty floors and fills spare slots in a single pass.

The book pairs with `Stack.NextEvent` and `Stack.Peers` in `stack.go`.
When `compat/libp2p/stackhost/` is active, `stackhost` owns `Stack.NextEvent` exclusively so client peering loops reconcile via snapshots or `stackhost` notifications.
