---
status: implemented
requires:
  - 01-quic-and-tls.md
  - 02-streams.md
  - 03-connection-lifecycle.md
---

# libp2p compatibility

This document defines how ethp2p and stock `go-libp2p` (`v0.51.0`, zero forks) share one UDP socket and one physical QUIC connection per peer: ALPN profile negotiation (`ethp2p_0p`, `ethp2p_0d`, `libp2p`), ALPN-time capacity decline, post-admission libp2p handoff (`ReleaseLibp2p`), stream multiplexing, and asymmetric fate sharing.
It builds on [QUIC and TLS](01-quic-and-tls.md), [Streams](02-streams.md) and [Connection lifecycle](03-connection-lifecycle.md).
Notation and the meaning of MUST and SHOULD are in [Conventions](../00-foundations/02-conventions.md); defined terms are in [Terminology](../00-foundations/03-terminology.md).

## Goals

- A stock `go-libp2p` peer that has never heard of ethp2p connects unchanged (with secp256k1 or Ed25519 identity).
- Two dual-stack nodes multiplex ethp2p and stock `go-libp2p` over ONE physical `*quic.Conn` (one handshake, one congestion controller, one NAT mapping), regardless of which stack initiated the dial.
- Native admission denial and native peer capacity limits never leak unapproved peers into `go-libp2p` and never break plain `libp2p` connectivity.
- Trimming or closing the `go-libp2p` view never disconnects active ethp2p traffic.
- Root `github.com/ethp2p/ethp2p` carries zero `go-libp2p` dependencies; integration lives in the separate `compat/libp2p` Go module.

## Wire format

**Connection forms (ALPN profiles).**
The negotiated TLS 1.3 ALPN string fixes the multiplexing form for the life of the connection:

| Negotiated ALPN | Profile | Bidirectional streams | Unidirectional streams | Datagrams |
| --------------- | ------- | --------------------- | ---------------------- | --------- |
| `ethp2p_0p` | `ProfilePrefix` | Classified by first byte (`0x13` = libp2p, else ethp2p header) | ethp2p only | ethp2p only |
| `ethp2p_0d` | `ProfileDirection` | libp2p only (ethp2p `OpenStream`/`AcceptStream` return `ErrBidiDisabled`) | ethp2p only | ethp2p only |
| `libp2p` | legacy / fallback | libp2p only (no ethp2p view) | none | none |
| anything else | invalid | none; endpoint closes with application code 1 | none | none |

**multistream-select (`ethp2p_0p` classification).**
A libp2p stream is always bidirectional and opens with [multistream-select] negotiation.
Each message is `prefixed(name)`, where `name` ends in a newline.
The opener sends `/multistream/1.0.0\n`, whose length is 19 (`0x13`):

```text
13                       length: 19 bytes follow
2f 6d 75 6c 74 69 73 74  "/multist"
72 65 61 6d 2f 31 2e 30  "ream/1.0"
2e 30 0a                 ".0\n"
```

Because protocol 19 is reserved (`wire.ReservedProtocol`), no valid ethp2p stream header begins with `0x13`, so peeking the first byte of a bidirectional stream on `ethp2p_0p` unambiguously separates libp2p from ethp2p.

**Connection close codes.**
Application codes written in `CONNECTION_CLOSE` (`0x1d`) on a shared endpoint:

| Code | Reason phrase | Sent when |
| ---: | ------------- | --------- |
| Even stack `wire.Code` | Code name (e.g. `Closing`, `Refused`, `Duplicate`) | Native ethp2p closes the physical QUIC connection (`Conn.CloseWithCode`). |
| Libp2p chosen (typically `0`) | Libp2p reason | Plain `libp2p` connection closed by `go-libp2p`. |
| `0` | `"legacy peer"` / `"unclaimed"` | Pure endpoint dialed a legacy `libp2p` peer, or libp2p listener detached before accepting a plain `libp2p` connection. |
| `1` | `"delivery queue full"` / `"unsupported negotiated protocol"` / `"libp2p not enabled"` / `"secp256k1 identity required"` / `"invalid identity"` | Transport rejection before handoff. |
| `20` (`Closing`) | `"listener closed"` | Queued `Libp2pConn` drained when `Libp2pListener.Close()` runs. |

## Behavior

**ALPN-time capacity decline.**
When native ethp2p is at capacity (`MaxPeers`), the stack calls `Endpoint.SetNativeAtCapacity(true)`.
While at capacity on a dual endpoint:

- Inbound TLS handshakes advertise `[libp2p]` ONLY, so incoming dual or legacy peers negotiate plain `libp2p` and proceed directly to `Libp2pListener.Accept` without touching the native accept queue.
- Outbound `Libp2pTransport.Dial` calls advertise `[libp2p]` ONLY and return a raw `*quic.Conn` directly to `go-libp2p`.
- Explicit native `Endpoint.Dial` calls continue to offer configured ethp2p ALPNs (the application explicitly chose to dial natively).

When native peer count drops below `MaxPeers`, `SetNativeAtCapacity(false)` restores full dual ALPN advertisement.

**Post-admission libp2p handoff (`ReleaseLibp2p`).**
A negotiated dual connection (`ethp2p_0p` or `ethp2p_0d`) MUST NOT be exposed to `go-libp2p` until native `HELLO`, `Admission`, capacity checks, and duplicate tie-breaking commit:

1. **Inbound dual connection:** `Endpoint.acceptLoop` wraps the `*quic.Conn` in `*transport.Conn` with `outbound = false` and queues it ONLY to the native accept queue.
   When native commits, `Stack` calls `Conn.ReleaseLibp2p()`, which offers the `Libp2pConn` view to `Libp2pListener.Accept`.
   If native closes `Conn` before `ReleaseLibp2p()` (for example, `Admission` returns an error or `HELLO` fails), the physical QUIC connection closes and `go-libp2p` never sees the peer.
2. **Outbound `Libp2pTransport.Dial`:** When not at native capacity, `Libp2pTransport.Dial` offers `[configured ethp2p ALPNs..., libp2p]` while running libp2p's TLS verifier and recording the secp256k1 identity slot.
   If `libp2p` is negotiated, it returns the raw `*quic.Conn` immediately.
   If an ethp2p ALPN is negotiated, it wraps the `*quic.Conn` with `outbound = true`, enqueues it to the native accept queue, and blocks (bounded by `ctx`) until native calls `ReleaseLibp2p()` (returning the `Libp2pConn` view) or closes `Conn` (returning the close error so `host.Connect` fails cleanly without leaking a denied peer).
3. **Outbound native `Endpoint.Dial`:** Offers `[configured ethp2p ALPNs..., libp2p]` (when dual).
   If the remote negotiates `libp2p`, the raw `*quic.Conn` is offered to `Libp2pListener` and `Endpoint.Dial` returns `ErrDialLegacyPeer`.
   If an ethp2p ALPN is negotiated, `Conn` is returned to `Stack`, which calls `ReleaseLibp2p()` only after `HELLO` and commit succeed.

`Conn.ReleaseLibp2p()` is idempotent and a safe no-op on pure ethp2p endpoints or already-closed connections.

**Prefix mode (`ethp2p_0p`, `ProfilePrefix`).**
On a dual `ethp2p_0p` connection, `transport/prefix.go` drains `raw.AcceptStream` with at most `MAX_STREAMS_PENDING_CLASSIFY` (4) concurrent classifiers, each bounded by `CLASSIFY_TIMEOUT` (5 seconds, configurable via `Config.WithClassifyTimeout`):

1. Peek the stream's leading bytes (`stream.Peek`) without consuming them.
2. If the first byte is `0x13`, hand the stream intact to the libp2p stream queue (`Libp2pConn.AcceptStream`).
3. Otherwise validate a complete ethp2p stream header via `wire.ParseHeader` (leaving the header bytes unread for `ethp2p`'s dispatcher) and push the stream to `Conn.AcceptStream`.
4. Reset invalid headers with `BadHeader`, timeouts with `Timeout`, remote-reset streams with `Unspecified`, and streams arriving for a closed view with `Closing`.

All unidirectional streams and all datagrams on `ethp2p_0p` bypass classification and belong exclusively to ethp2p.

**Direction mode (`ethp2p_0d`, `ProfileDirection`).**
On an `ethp2p_0d` connection, stream ownership is strictly partitioned by direction:

- Every unidirectional stream and every datagram belongs to ethp2p.
- Every bidirectional stream belongs to libp2p (`Libp2pConn.AcceptStream` calls `raw.AcceptStream` directly).
- `transport/prefix.go` allocates ZERO goroutines and ZERO classification queues.
- Calling `Conn.OpenStream`, `Conn.AcceptStream`, `Peer.OpenStream`, or `Peer.AcceptStream` returns `transport.ErrBidiDisabled`.

**Asymmetric fate sharing (libp2p trim vs ethp2p close).**
The two views on a dual connection do NOT share fate symmetrically:

- **Closing the libp2p view (`Libp2pConn.CloseWithError`):** Cancels `libp2pCtx` ONLY and MUST NOT call `raw.CloseWithError` on the physical `*quic.Conn`.
  Active ethp2p unidirectional streams, bidirectional streams (`ethp2p_0p`), and datagrams continue uninterrupted.
  - On `ethp2p_0p`, queued libp2p streams are drained and reset with `Closing`, and subsequent `0x13` streams are reset with `Closing` by the prefix router.
  - On `ethp2p_0d`, closing the libp2p view starts a tracked post-trim `drainClosedBidi` goroutine that accepts and resets any subsequent peer-opened bidirectional streams with `Closing`, ensuring post-trim libp2p opens cannot exhaust QUIC bidirectional stream credit while ethp2p stays alive.
- **Closing the ethp2p view (`Conn.CloseWithCode`):** Cancels both `ethCtx` and `libp2pCtx`, closes the physical `*quic.Conn` via `CONNECTION_CLOSE(code, name)`, and drains/resets any queued streams.
  Both ethp2p and `go-libp2p` immediately observe connection closure.

**Stock `go-libp2p` adapter (`compat/libp2p` submodule).**
`compat/libp2p` is a separate Go module depending on upstream stock `github.com/libp2p/go-libp2p v0.51.0` and `github.com/quic-go/quic-go v0.64.1` (zero forks, and zero `go-libp2p` imports in root `go.mod`).
`compat/libp2p.NewEndpoint(key, pc, cfg)` constructs a `*transport.Endpoint`, calls `ep.EnableLibp2p()`, converts `key` and `pc.LocalAddr()` to libp2p identity and `/quic-v1` multiaddr, and returns `(*transport.Endpoint, libp2p.Option, error)` so a dual host initializes cleanly with `libp2p.New(hostOpt, ...)`.

**Changes.**
Any change to connection forms or stream partitioning ships with a new ALPN string ([QUIC and TLS](01-quic-and-tls.md)).

## Failure modes

**Misattribution.**
On `ethp2p_0p`, first-byte `0x13` classification plus `wire.ParseHeader` prevents either stack from receiving the other's streams; on `ethp2p_0d`, QUIC's stream-ID direction bit enforces separation structurally.

**Libp2p connection manager trimming.**
Ethereum CL clients routinely trim libp2p peers via `connmgr`.
Because `Libp2pConn.CloseWithError` closes only the libp2p view (and drains post-trim bidirectional streams on `ethp2p_0d`), a libp2p trim cannot disrupt an in-flight ethp2p block or shard broadcast.

**Unapproved peer leak.**
Holding the libp2p view until `ReleaseLibp2p()` prevents peers rejected by native `HELLO` or `Admission` from ever appearing in the `go-libp2p` peerstore or gossipsub mesh.

**Idle libp2p streams (`ethp2p_0p` only).**
A go-libp2p peer that opens a bidirectional stream lazily without writing its first byte holds one of `MAX_STREAMS_PENDING_CLASSIFY` (4) slots for up to `CLASSIFY_TIMEOUT` (5 seconds) before being reset with `Timeout`.
Deployments that do not need ethp2p bidirectional streams can negotiate `ethp2p_0d` (`ProfileDirection`) to eliminate classification overhead and idle-stream slot pressure altogether.

**Legacy peer retries.**
An ethp2p dial to a plain `libp2p` peer returns `ErrDialLegacyPeer` (while still handing the connection to `go-libp2p` in dual mode); caching negative results is deferred to caller policy ([Remembering legacy peers](../09-roadmap/01-legacy-peers.md)).

## Rationale

**Two ethp2p ALPN profiles (`ethp2p_0p` and `ethp2p_0d`).**
Prefix classification (`ethp2p_0p`) supports ethp2p protocols that want bidirectional streams alongside libp2p, while direction partitioning (`ethp2p_0d`) achieves zero-overhead, zero-goroutine multiplexing whenever ethp2p traffic is purely unidirectional (as control and broadcast are).
Advertising `[ethp2p_0p, ethp2p_0d]` by default lets deployments adopt `ethp2p_0d` incrementally without breaking mixed fleets.

**Asymmetric fate sharing instead of symmetric close + shutdown frame.**
Closing ethp2p is an explicit host decision (capacity, duplicate, violation, disconnect) that should tear down the connection immediately; closing libp2p is often routine connmgr pruning that must not kill native ethp2p flows.
Asymmetric fate sharing matches Ethereum client lifecycles while eliminating control-stream shutdown state completely.

**Separate `compat/libp2p` module.**
Isolating stock `go-libp2p v0.51.0` in `compat/libp2p/go.mod` keeps the core `ethp2p` module dependency tree minimal (5 direct dependencies, zero libp2p transitive graph) for pure-ethp2p nodes and tools.

## Reference implementation

Package `transport` (`transport/handshake.go`, `transport/endpoint.go`, `transport/conn.go`, `transport/dual.go`, `transport/prefix.go`) and module `compat/libp2p` (`endpoint.go`, `transport.go`, `listener.go`, `conn.go`, `stream.go`) ([transport docs], [compat docs]).
Tests that check this spec: `transport/transport_test.go` (`TestALPNProfileNegotiation`, `TestPostAdmissionLibp2pRelease`, `TestCapacityDeclineToPlainLibp2p`, `TestAsymmetricClose`, `TestPrefixStreamClassification`) and `compat/libp2p/interop_test.go` (`TestStockLibp2pDualSharedSingleConn`, `TestStockLibp2pConnTrimKeepsEthp2pAlive`, `TestNativeDenialHidesConnFromLibp2pHost`, `TestNativeCapacityFallsBackToPlainLibp2p`, `TestStockLegacyLibp2pPeerInterop`).

[multistream-select]: https://github.com/multiformats/multistream-select
[transport docs]: https://pkg.go.dev/github.com/ethp2p/ethp2p/transport
[compat docs]: https://pkg.go.dev/github.com/ethp2p/ethp2p/compat/libp2p
