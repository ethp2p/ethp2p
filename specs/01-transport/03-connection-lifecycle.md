---
status: implemented
requires:
  - 01-quic-and-tls.md
  - 02-streams.md
  - ../05-control/01-control.md
---

# Connection lifecycle

This document follows an ethp2p connection from handshake to close in the order a peer observes.
Each phase links to the spec that owns its messages; this document owns admission, capacity gating, duplicate tie-breaking, ordered replacement, and direct QUIC `CONNECTION_CLOSE` semantics.
How a connection coexists with stock `go-libp2p` is in [libp2p compatibility](04-libp2p-compat.md).
Notation and the meaning of MUST and SHOULD are in [Conventions](../00-foundations/02-conventions.md); defined terms are in [Terminology](../00-foundations/03-terminology.md).

## Goals

- Two peers keep at most one active ethp2p connection between them, and both deterministically agree which one survives simultaneous dials.
- Denied, duplicate, or invalid connections close before releasing any coexisting libp2p view and never displace an admitted incumbent.
- Connection termination is immediate and atomic via QUIC `CONNECTION_CLOSE` without a separate shutdown control frame.

## Wire format

```text
dialer                                        listener
  |== QUIC handshake (ethp2p_0p|ethp2p_0d) ==|   QUIC and TLS
  |-- 00, HELLO, FIN ----------------------->|   Control protocol
  |<----------------------- 00, HELLO, FIN --|   Control protocol
  |   ENR verified, protocols intersected    |   Control protocol, Streams
  |   Admission callback (off-lock)          |   this document
  |   MaxPeers & duplicate tie-break         |   this document
  |   ReleaseLibp2p (if dual)                |   libp2p compatibility
  |<==== protocol streams & datagrams ======>|   Streams, Datagrams
  |-- CONNECTION_CLOSE(code, name) --------->|   this document
```

**Connection close.**
When ethp2p closes a connection, the QUIC `CONNECTION_CLOSE` frame (type `0x1d`) carries the stack `wire.Code` as its application error code (`value << 1`) and the code's name as its reason phrase ([Outcome codes](../00-foundations/06-outcome-codes.md)).
There is no control-stream shutdown frame.

For example, closing a duplicate connection ends it with application error code `26` (`Duplicate`, value `13`) and reason phrase `"Duplicate"`.

## Behavior

**Phases.**
A native ethp2p connection passes through these phases in order:

1. **Handshake:** QUIC v1 and TLS 1.3 negotiate `ethp2p_0p` or `ethp2p_0d` and mutually authenticate both peers' secp256k1 identities ([QUIC and TLS](01-quic-and-tls.md)).
   On a dual endpoint, any coexisting libp2p view is held pending and NOT yet exposed to `go-libp2p`.
2. **Capacity pre-check:** When `ServeOptions.MaxPeers > 0` is active, an incoming connection for a new peer while already at capacity closes immediately with `Refused` before spending handshake work.
3. **`HELLO` + `FIN`:** Each side opens unidirectional stream 0, sends `HELLO` and immediately sends FIN within `DEFAULT_HELLO_TIMEOUT` (5 seconds), and verifies the peer's `HELLO` and immediate EOF ([Control protocol](../05-control/01-control.md)).
4. **Protocol & ENR checks:** If a non-empty ENR fails verification or does not match the TLS peer ID, close with `ControlViolation`; if no protocol is shared, close with `NoSharedProtocols` ([Streams](02-streams.md#shared-protocols)).
5. **Admission:** If an `Admission` callback is supplied, invoke `admit(admitCtx, candidate)` outside stack locks with `admitCtx` bound to both the caller context and `conn.Context()`.
   If `admit` returns a non-nil error, close the physical QUIC connection with `Refused` before `ReleaseLibp2p()` so libp2p never sees the denied peer.
6. **Commit (under stack lock):**
   - Recheck stack closure (`Closing`) and stack-wide `MaxPeers` capacity (`Refused` for non-incumbent peers).
   - Apply the duplicate tie-break rule if an incumbent connection to `remoteID` already exists.
   - Assign a strictly increasing local `ConnID`, install the connection in the peer map, and update `Endpoint.SetNativeAtCapacity(maxPeers > 0 && len(peers) >= maxPeers)`.
   - If an incumbent was replaced, close the incumbent's routes and physical QUIC connection with `Duplicate` BEFORE pushing new `*Peer` handles to protocol registrations or calling `ReleaseLibp2p()`.
   - Release any pending libp2p view (`conn.ReleaseLibp2p()`), start the per-connection stream and datagram dispatchers, and deliver `*Peer` handles to each shared `Registration`.
7. **Open:** Protocols exchange streams ([Streams](02-streams.md)) and datagrams ([Datagrams](05-datagrams.md)).
8. **Close:** Either side terminates the physical QUIC connection directly with `CONNECTION_CLOSE(code, name)`.
   On connection close or replacement, the stack purges any unconsumed `*Peer` handles for that connection from protocol registration queues so idle registrations cannot accumulate dead handles.

A node MUST run phases 3 through 5 before the duplicate rule, so a peer that fails `HELLO` or admission never displaces a working incumbent.

**Duplicate tie-break rule.**
A node keeps at most one active ethp2p connection per remote peer ID.
When an authenticated, admitted connection reaches commit while an incumbent connection to the same peer exists:

- **Opposite directions (`incumbent.Outbound != incoming.Outbound`):** the connection dialed by the peer with the lower `PeerID` (compared byte-wise) wins.
  If `localPeerID < remotePeerID`, **outbound wins**; if `localPeerID > remotePeerID`, **inbound wins**.
- **Same direction (`incumbent.Outbound == incoming.Outbound`):** **incoming (newer) wins**, replacing the incumbent.

The losing connection MUST be closed with `Duplicate`.
Both peers MUST apply the exact same rule; it is not negotiated.
Note that on dual endpoints, connections initiated via `Libp2pTransport.Dial` arrive through `Endpoint.Accept` with `Outbound() == true`, preserving the true dialer direction for duplicate tie-breaking.

**Explicit disconnect and single-flight dialing.**
`Stack.Disconnect(peerID, connID)` closes the active connection for `peerID` if and only if its current `ConnID` matches `connID`, ignoring stale handles from replaced connections.
`DialRecord(ctx, stack, rec)` coalesces concurrent dials to the same `rec.PeerID()` via a per-stack single-flight table, returns the current `PeerInfo` immediately if the peer is already admitted, and tries `rec.QUIC()` addresses in order—stopping immediately on `transport.ErrDialLegacyPeer` or a remote `Duplicate` close.
Canceling one waiter's context does not cancel a coalesced dial while other waiters remain.

**Closing and receiving a close.**
Closing an ethp2p connection calls `raw.CloseWithError(code.Wire(), code.String())` before resetting queued streams, denying the peer stream credit during teardown.
When receiving a QUIC application close (`0x1d`), an even wire code matching a defined stack `wire.Code` maps to `*transport.ConnClosedError{Code: code, Remote: true}`.
Any odd or unassigned application close code, transport error, stateless reset, or idle timeout passes through as plain connection loss.

**Passive core stack & opt-in `Serve`.**
`NewStack` spawns zero goroutines.
Callers drive acceptance directly via `Stack.Accept(ctx, admit)` or via the opt-in `Serve(ctx, stack, ServeOptions)` helper, which runs a bounded concurrent handshake pool (`MaxInFlight`, default `32`) and enforces `MaxPeers` across `Serve`, `Accept`, and `Dial`.

**Changes.**
The duplicate rule cannot change in place: peers running different tie-break rules would keep different connections.
A change ships with a new application protocol name ([QUIC and TLS](01-quic-and-tls.md)).

## Failure modes

**Simultaneous dials.**
Two peers that dial each other concurrently compute the same opposite-direction winner from their peer IDs and converge deterministically on one connection.

**Rapid reconnect after silent restart.**
When a restarted peer re-dials in the same direction, newer-wins replaces the stale incumbent cleanly; if the higher-ID peer restarts and re-dials against an opposite-direction incumbent, the HKDF-derived stateless reset key closes the stale connection within one round trip ([QUIC and TLS](01-quic-and-tls.md)).

**Bad `HELLO` or denied admission.**
Validation and `Admission` execute before commit and before `ReleaseLibp2p()`, so an unapproved or misbehaving connection can neither evict an incumbent nor leak into `go-libp2p`.

**Stale replacement overlap.**
Closing the replaced incumbent's routes and physical QUIC connection before publishing the new `*Peer` handles guarantees protocol consumers never observe a new connection while an old connection's streams or libp2p view are still active.

**Stale `Disconnect`.**
Because `Disconnect` requires `(peerID, connID)`, a delayed disconnect call for an old connection cannot accidentally tear down a newer replacement connection to the same peer.

**Forged or odd close codes.**
`transport.ConnError` maps only defined even stack codes to `*ConnClosedError`, so odd protocol codes or libp2p application codes (`0`, `1`) are never misread as stack close codes.

## Rationale

**Direct QUIC `CONNECTION_CLOSE` without control-stream shutdown frames.**
With asymmetric fate sharing ([libp2p compatibility](04-libp2p-compat.md)), closing ethp2p always closes the physical QUIC connection directly via `CONNECTION_CLOSE`, carrying the stack code atomically in one QUIC frame with zero extra control-stream lifetime or shutdown timeout races.

**Off-lock `HELLO` and `Admission`.**
Running network handshakes and application `Admission` callbacks outside `Stack.mu` prevents slow peers or slow admission checks from stalling unrelated connections, `Peers()`, or `Disconnect()`.

**Ordered replacement.**
Closing the incumbent before delivering the replacement ensures single-binding invariants in upper protocols such as broadcast without requiring ad-hoc overlap resolution.

## Reference implementation

Package `transport` (`transport/conn.go`, `transport/endpoint.go`, `transport/errors.go`) and root package `ethp2p` (`stack.go`, `conn.go`, `serve.go`, `dial.go`, `peer.go`) ([transport docs], [ethp2p docs]).
Tests that check this spec: `stack_test.go` (`TestScopedAdmissionAllowDenyAndCapacity`, `TestDuplicateCrossedDialDeterministicConvergence`, `TestPeerReplacementOldStopsBeforeNewDelivered`, `TestConnIDScopedDisconnectIgnoresStaleConn`, `TestDialRecordSingleFlightCoalescingAndIncumbent`, `TestServeBoundedInFlightAndCleanShutdown`).

[transport docs]: https://pkg.go.dev/github.com/ethp2p/ethp2p/transport
[ethp2p docs]: https://pkg.go.dev/github.com/ethp2p/ethp2p
