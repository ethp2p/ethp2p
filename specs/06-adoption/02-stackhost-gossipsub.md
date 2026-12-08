---
status: shipped
---

# Stock GossipSub & RPCs over ethp2p

A lightweight libp2p host facade lets unmodified libp2p GossipSub topics and stream-based RPC handlers run directly over native `ethp2p` connections without a `multistream-select` exchange per stream.

## Motivation

Migrating a consensus client to `ethp2p` is far lower risk when existing GossipSub topics and request/response handlers keep running unmodified over native connections.
Running them on a thin host facade avoids maintaining a parallel libp2p swarm, connection manager, Identify service, or AutoNAT daemon alongside `ethp2p`.

## Technical details

```text
bidi = varint(facade_id) || varint(len(proto))
       || proto_str || app_bytes
```

### Zero-RTT framing & protocol inventory

Each outbound stream opens on a deployment-assigned native bidirectional protocol ID and writes one length-prefixed libp2p protocol string (`<= 256 B` checked before allocation) followed immediately by application bytes.

The facade ID and the string length are minimal unsigned varints ([unsigned varint](https://github.com/multiformats/unsigned-varint)).

For Ethereum's consensus `Status` protocol, the inner protocol header is `43 B`, plus the native unsigned varint prefix, with no `multistream-select` exchange.

Once per connection generation, each peer sends a single unidirectional protocol-inventory announcement (up to `64` protocol strings under a `5 s` header deadline) so remote handlers know supported protocols without running libp2p Identify.

### Shared connections, events & span budgets

Unmodified GossipSub topics, libp2p RPC handlers, and native [Reed-Solomon broadcast](../03-broadcast/02-reed-solomon.md) multiplex over the same physical QUIC connections.

Connection lifecycle notifications drive the facade's network callbacks fenced by connection generation ID, and outbound streams enforce [consensus-span uplink budgets](../00-foundations/03-spans-and-budgets.md) and non-incremental RFC 9218 priority before opening.

## Limits & caveats

Both peers must run this framing on the same deployment-assigned protocol ID over `ethp2p_0p`: stock `multistream-select` peers cannot parse length-prefixed stream headers, and the facade excludes itself from `HELLO` on `ethp2p_0d` connections.

Closing a peer through the facade disconnects the underlying native QUIC connection, closing sibling native broadcast routes to that peer as well.

Before a peer's protocol inventory arrives for the current connection generation, outbound stream opens fall back to the first offered protocol string rather than intersecting against an advertised list.

## Upcoming work

Follow-up work adds multi-consumer lifecycle event fan-out for production client shims ([Prysm zero-diff sync shim](03-prysm-shim.md)).

## Implementation notes

`compat/libp2p/stackhost/` (`host.go`, `network.go`, `stream.go`, `peerstore.go`) implements a `libp2p/core/host.Host` facade over `ethp2p.Stack` mounting unmodified `go-libp2p-pubsub` (`GossipSub`) and `SetStreamHandler` / `NewStream` handlers.

`stackhost.New` registers via `Stack.RegisterBidi` (excluding the facade from `HELLO` on `ethp2p_0d`), and `Host.Close` calls `Registration.Close()` so future `HELLO` exchanges stop advertising the closed protocol while closing existing routes and shutting down event-bus subscriptions concurrently.

`NewStream` intersects offered protocols against the current generation's announced inventory (falling back to `ids[0]` before announcement), `DialPeer` and `NewStream` honor `network.GetNoDial`, and peerstore protocol records are cleared on generation retirement.

`stackhost` still requires sole ownership of `Stack.NextEvent` and installs no local signing key (pass `pubsub.WithNoAuthor()` plus a content-based message ID, or populate the peerstore key first, and call `Start` synchronously).

Live 4-node QUIC mesh (`sim/stackhost_gossipsub_test.go`, `-race`): stock `GossipSub` (`WithNoAuthor`) plus concurrent `256 KiB` `broadcast/rs` over native `ethp2p.Stack` recovered from a dropped UDP packet, enforced `RegisterTopicValidator` (`3/3` peers), and exited with zero leaked goroutines.
