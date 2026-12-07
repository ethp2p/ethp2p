---
status: shipped
---

# Connection lifecycle & events

`ethp2p` maintains at most one active native connection per peer ID using off-lock admission, deterministic duplicate tie-breaking, ordered incumbent replacement, and generation-fenced lifecycle notifications.

## Motivation

Simultaneous bidirectional dials, peer restarts, connection-cap limits, and concurrent libp2p connection-manager pruning routinely race on the same peer.

Without pre-commit gating, deterministic tie-breaking, and monotonic connection identifiers, concurrent dials can leave duplicate sessions active, delayed disconnects can drop freshly reconnected peers, and refused peers can enter legacy gossip meshes.

## Technical details

```text
Handshake -> Capacity pre-check -> HELLO + FIN
  -> Admission (off-lock) -> Commit (cap + tie-break)
  -> libp2p handoff -> Open -> CONNECTION_CLOSE
```

### Pre-commit admission & tie-breaking

`HELLO`, ENR verification, protocol intersection, and caller admission policy run off-lock before acquiring commit state.
Invalid or refused peers close with `ControlViolation` or `Refused` before displacing any incumbent session and before dual-stack connections become visible to libp2p.

When a newly admitted connection collides with an active incumbent for the same peer ID, opposite dial directions resolve in favor of the connection dialed by the byte-wise lower peer ID, while same-direction collisions keep the newer connection so restarting peers reconnect without stalling.

The losing connection closes with `Duplicate` (`26`), and a replaced incumbent drains and closes its protocol routes before new route handles are exposed.

### Coalesced dialing & generation-fenced events

Concurrent outbound dials to the same peer ID coalesce onto one attempt, return an active incumbent immediately, try ENR QUIC endpoints in order (IPv4 before IPv6), and stop retrying on a legacy-only peer or remote `Duplicate` loss.
Inbound serving bounds concurrent in-flight handshakes (`32` default) alongside the active peer cap.

Each committed connection carries a monotonic generation ID so disconnect requests targeting stale generations are ignored.
An optional pull-based event stream reports peer admission and closure tagged with the generation ID and live QUIC statistics (bytes sent/received, RTT, packet loss, and negotiated key-exchange curve).

## Limits & caveats

Lifecycle events buffer in a bounded `256`-entry ring that drops the oldest entry on overflow, so client peer tables need periodic reconciliation against the live connected-peer snapshot to avoid stranding stale entries.

Close notifications preserve local, remote, and duplicate-replacement causes, and stack closure wakes all waiting event readers after buffered events drain.

## Implementation notes

`stack.go`, `conn.go`, `serve.go`, `dial.go`, and `peer.go` implement `DialRecord`, `Serve` (`MaxInFlight = 32`, `MaxPeers`), `ReleaseLibp2p`, `Stack.Disconnect(peerID, connID)`, `Stack.Peers()`, and opt-in `Config.EnableEvents` / `Stack.NextEvent(ctx)` (`ConnAdmitted`, `ConnClosed`, `ConnID`, `ConnectionStats`).

`Stack.NextEvent` broadcasts stack closure to all waiting readers via a closed channel (after draining buffered events) and propagates `peerConn` cancellation causes so `ConnClosed` preserves local, remote, and `Duplicate` vs. `Closing` causes.

`compat/libp2p/stackhost` still requires sole ownership of `Stack.NextEvent` because multiple concurrent readers split individual events between them.
