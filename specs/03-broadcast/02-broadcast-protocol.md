---
status: implemented
requires:
  - 01-broadcast-framework.md
  - ../01-transport/02-streams.md
  - ../01-transport/05-datagrams.md
---

# Broadcast protocol

Broadcast is protocol 1 (`broadcast.Protocol = 1`).
Every broadcast unidirectional stream and every broadcast RFC 9221 datagram begins with protocol header `01` (written by `ethp2p.Peer`), followed immediately by a minimal uvarint `kind` owned by broadcast: `0` (`Control`), `1` (`Object`), `2` (`Shard`), or `3` (`Enough`).
Self-contained object and shard streams eliminate per-object session streams, preambles, and parked-stream queues completely; soft-state `ENOUGH` datagrams suppress tail sends across active peers.
This document defines the exact wire layout of all four kinds, RFC 9218 non-incremental stream priority rules, pre-allocation admission bounds, and verified byte examples.
Roles, trust modes, delivery semantics, and the `Scheme`/`Session` SPI are in [Broadcast framework](01-broadcast-framework.md).
Notation and the meaning of MUST and SHOULD are in [Conventions](../00-foundations/02-conventions.md); defined terms are in [Terminology](../00-foundations/03-terminology.md).

## Wire overview

```text
broadcast_stream   = stream_header(1) || uvarint(kind) || kind_body
broadcast_datagram = protocol_header(1) || uvarint(kind) || kind_payload
```

| Kind | Number | Carrier | Leading bytes | RFC 9218 priority | Purpose |
| ---- | -----: | ------- | ------------- | ----------------- | ------- |
| Control | `0` | Unidirectional stream (1 per direction, long-lived) | `01 00` | `urgency = 0, incremental = false` | Reliable topic subscription stream: `SUB` (type 1) and `UNSUB` (type 2). |
| Object | `1` | Unidirectional stream (1 per whole object) | `01 01` | `urgency = 1..7, incremental = false` | Self-contained whole-object transfer (`HEADER` + raw body + FIN). |
| Shard | `2` | Unidirectional stream (1 per coded shard) | `01 02` | `urgency = 1..7, incremental = false` | Self-contained coded piece transfer (`SHARD_HEAD` + raw shard + FIN). |
| Enough | `3` | RFC 9221 QUIC datagram | `01 03` | n/a (datagram) | Soft-state completion hint `ENOUGH(topic_id, object_id)`. |

Bidirectional streams MUST NOT be used for broadcast; a receiver MUST reset any bidirectional stream of protocol 1 with `Refused`.
A receiver MUST reset a unidirectional stream with an unknown or malformed kind header (anything other than `0`, `1`, or `2`) with `BadHeader`, and MUST silently discard any datagram with a kind other than `3`.

## RFC 9218 stream priority

Every outbound broadcast unidirectional stream MUST set RFC 9218 priority with **`incremental = false`**:

- The peer control stream (`kind = 0`) MUST use `SetPriority(0, false)` (highest urgency, non-incremental).
- Data streams (`kind = 1` and `kind = 2`) MUST use `SetPriority(urgency, false)` with `urgency` mapped monotonically from `TopicConfig.Priority` into `1..7` (higher `Topic.Priority` maps to lower RFC 9218 urgency value, i.e., strictly preferred on congested connections).
- Each peer's bounded outbound workers (`DEFAULT_OUTBOUND_SLOTS_PER_PEER = 8`) MUST pull pending sends in strict `Topic.Priority` order (round-robin across topics of equal priority).

**Why `incremental = false` is mandatory.**
`quic-go` defaults `SendStream` priority to `incremental = true`, which round-robins packets across all 8 open outbound streams per peer.
In the Phase 1 real-QUIC bake-off (`sim/BAKEOFF.md`), leaving `incremental = true` interleaved 8 concurrent 128 KiB shards simultaneously, delaying first-shard verification and cut-through by ~8x and collapsing 2 MiB hit rates from 100% down to 29.8% (`mesh-20-deg6`) and 0% (`diamond-12-10mbps`).
Setting `incremental = false` transmits shards sequentially within an urgency tier while preserving independent per-stream QUIC loss recovery and multi-peer striping.

## Control kind

Kind `0` (`01 00`) is a single long-lived, reliable, ordered unidirectional stream opened per direction when a peer attaches to the broadcast engine.
It carries hard-state topic membership announcements and MUST NEVER be carried in datagrams.

### Control stream layout

```text
control_stream = stream_header(1) || uvarint(0) || *(SUB | UNSUB)
SUB            = frame(type=1, topic_id)   # raw UTF-8/byte topic_id, 1 <= len(topic_id) <= MAX_TOPIC_ID_LEN
UNSUB          = frame(type=2, topic_id)   # raw UTF-8/byte topic_id, 1 <= len(topic_id) <= MAX_TOPIC_ID_LEN
```

| Type | Name | Payload | Max payload |
| ---: | ---- | ------- | ----------: |
| `1` | `SUB` | Raw `topic_id` bytes | `MAX_TOPIC_ID_LEN` (128 bytes) |
| `2` | `UNSUB` | Raw `topic_id` bytes | `MAX_TOPIC_ID_LEN` (128 bytes) |

### Control behavior

- When a peer attaches, each side opens one outbound `kind = 0` stream (`SetPriority(0, false)`) and writes a `SUB` frame for every currently joined topic.
- Calling `Engine.Join` sends `SUB(topic_id)` to all attached peers; calling `Topic.Close` sends `UNSUB(topic_id)`.
- Duplicate `SUB` for an already-subscribed topic or `UNSUB` for a non-subscribed topic is an idempotent no-op.
- A second inbound `kind = 0` stream from the same peer MUST be reset with `ControlViolation`.
- A frame with an empty `topic_id`, `len(topic_id) > MAX_TOPIC_ID_LEN` (128), an unknown frame type, or malformed TLP encoding MUST cancel the control stream with `ControlViolation`.
- When a peer reconnects during an active object's serving window and sends `SUB(topic_id)`, the topic immediately attaches the peer so active serveable sessions offer pieces to it.

### Control example

Subscribing to and later unsubscribing from topic `"blocks"` (`62 6c 6f 63 6b 73`):

```text
01 00                    protocol 1 (broadcast), kind 0 (Control)
01                       frame type 1 (SUB)
06                       length: 6 bytes
62 6c 6f 63 6b 73        "blocks"
02                       frame type 2 (UNSUB)
06                       length: 6 bytes
62 6c 6f 63 6b 73        "blocks"
```

## Object kind

Kind `1` (`01 01`) is the compact wire form carrying one complete whole object on a short-lived unidirectional stream (`broadcast/whole`, `SchemeID = 1`) whenever `Manifest.Commitment == Manifest.ObjectID` (with empty `Params` and empty `piece_header`).
When a whole object carries an application-defined `ObjectID` that differs from its SHA-256 content commitment (`Manifest.ObjectID != Manifest.Commitment`), the sender MUST fall back to a `kind = 2` (`Shard`) stream with `scheme_id = 1`, empty `scheme_params`, and empty `piece_header` so the explicit 32-byte `commitment` is carried on the wire.

### Object stream layout

```text
object_stream = stream_header(1) || uvarint(1) || HEADER || raw_body[obj_len]   # followed immediately by FIN
HEADER        = frame(type=1,
                  prefixed(topic_id) ||
                  object_id[32] ||
                  uvarint(obj_len) ||
                  prefixed(evidence)
                )
```

| Field | Encoding | Constraint |
| ----- | -------- | ---------- |
| `topic_id` | `prefixed(bytes)` | `1 <= len <= MAX_TOPIC_ID_LEN` (128 bytes). |
| `object_id` | 32 raw bytes | Fixed 32-byte `ObjectID`. |
| `obj_len` | minimal `uvarint` | `1 <= obj_len <= Limits.MaxObjectSize` (default 16 MiB). |
| `evidence` | `prefixed(bytes)` | `0 <= len <= MAX_EVIDENCE_LEN` (16 KiB). |
| `raw_body` | `obj_len` raw bytes | Followed immediately by FIN; any trailing byte or early EOF is malformed. |

`HEADER` frame payload MUST NOT exceed `MAX_SHARD_HEAD_FRAME` (32 KiB).

### Object behavior

1. Receiver reads `HEADER` bounded by `MAX_SHARD_HEAD_FRAME` (32 KiB) and checks all field lengths before allocating a body buffer.
2. If the node is not joined to `topic_id`, reset read side with `NotInterested`.
   Inbound offers on a joined topic are capped per peer while unverified (zero verified pieces accepted: `1` for peers whose `SUB` has not yet been processed, up to `min(4, MaxPending)` for subscribed peers, and at most `MaxBytes/2` across multiple unverified offers from one peer when `MaxPending > 4`); excess offers are reset immediately with `Refused` before running `Admit` or reading body bytes.
   If a body read or verification fails with zero verified pieces and no remaining active readers, the receiving session and its reservation are dropped immediately rather than waiting for `serveUntil`.
3. If the object is already decoded, retired, or in-flight/duplicate, reset read side with `Redundant`.
4. If local `MaxPending` / `MaxBytes` delivery capacity is exhausted, increment `RefusedOverloaded` and reset read side with `Refused`.
5. Run `TopicConfig.Admit(ctx, Offer{From, ID: object_id, Size: obj_len, Commitment: object_id, SchemeID: 1, Evidence: evidence})` off-actor BEFORE reading `raw_body`.
   Refuse with `NotInterested` on `ErrNotWanted` or `Refused` (+ `FaultBadOffer`) on `Invalid(err)`.
6. Apply a bounded body read deadline (`defaultBodyReadTimeout = 10 s`, capped by session `serveUntil`) and peer/topic lifetime cancellation, read exact `obj_len` bytes plus immediate EOF, verify via `Session.Verify`, deliver via `Topic.Receive`, and fire an `ENOUGH` datagram to active peers.

### Object example

Whole object `"hello"` (5 bytes, `SHA-256 = 2cf24dba...38b9824`) on topic `"blocks"` with empty evidence:

```text
01 01                    protocol 1 (broadcast), kind 1 (Object)
01                       frame type 1 (HEADER)
29                       header payload length: 41 bytes
06 62 6c 6f 63 6b 73     topic_id: "blocks" (6 bytes)
2c f2 4d ba 5f b0 a3 0e  object_id (32 bytes)
26 e8 3b 2a c5 b9 e2 9e
1b 16 1e 5c 1f a7 42 5e
73 04 33 62 93 8b 98 24
05                       obj_len: 5
00                       evidence: 0 bytes
68 65 6c 6c 6f           raw_body: "hello" (5 bytes)
                         FIN
```

## Shard kind

Kind `2` (`01 02`) carries one self-contained coded piece on a short-lived unidirectional stream (for example, `broadcast/rs` with `SchemeID = 2`).
Every shard stream carries the complete `Manifest`, `evidence`, and `piece_header` (such as shard index and Merkle inclusion proof), so a receiver can admit, verify, and cut-through relay any shard on arrival with zero prior `OPEN` stream and zero stream parking.

### Shard stream layout

```text
shard_stream = stream_header(1) || uvarint(2) || SHARD_HEAD || raw_shard[shard_len]   # followed immediately by FIN
SHARD_HEAD   = frame(type=1,
                 prefixed(topic_id) ||
                 object_id[32] ||
                 commitment[32] ||
                 uint8(scheme_id) ||
                 uvarint(obj_len) ||
                 prefixed(scheme_params) ||
                 prefixed(evidence) ||
                 prefixed(piece_header)
               )
```

| Field | Encoding | Constraint |
| ----- | -------- | ---------- |
| `topic_id` | `prefixed(bytes)` | `1 <= len <= MAX_TOPIC_ID_LEN` (128 bytes). |
| `object_id` | 32 raw bytes | Fixed 32-byte `ObjectID`. |
| `commitment` | 32 raw bytes | Scheme commitment root (for RS: 32-byte domain-separated SHA-256 Merkle root). |
| `scheme_id` | `uint8` | Must match the local topic's `Scheme.ID()`. |
| `obj_len` | minimal `uvarint` | `1 <= obj_len <= Limits.MaxObjectSize` (default 16 MiB). |
| `scheme_params` | `prefixed(bytes)` | Scheme-specific immutable parameters (for RS: `uint16_be(k) \|\| uint16_be(n)`, 4 bytes). |
| `evidence` | `prefixed(bytes)` | Optional commitment authority proof; `0 <= len <= MAX_EVIDENCE_LEN` (16 KiB). |
| `piece_header` | `prefixed(bytes)` | Scheme-specific piece header (for RS: `uint16_be(shard_idx) \|\| merkle_proof[depth * 32]`). |
| `raw_shard` | `shard_len` raw bytes | Derived deterministically from `Manifest` (`obj_len` and `scheme_params`); followed immediately by FIN. |

`SHARD_HEAD` frame payload MUST NOT exceed `MAX_SHARD_HEAD_FRAME` (32 KiB).

### Shard behavior

1. **Pre-allocation validation:** Receiver reads `SHARD_HEAD` bounded by `MAX_SHARD_HEAD_FRAME` (32 KiB), rejects malformed encoding or oversized fields with `Refused` (+ `FaultMalformedWire`), checks topic subscription (`NotInterested`), checks `scheme_id == topic.Scheme.ID()` (`Refused`), and checks `obj_len <= Limits.MaxObjectSize` (`Refused`).
2. **Existing session fast-path:** If `object_id` is retired, complete, decoding, or `Session.Wants(piece_header)` returns `false`, cancel read side immediately with `Redundant` BEFORE reading `raw_shard`.
   If an existing session has a different `commitment`, reject with `Refused`.
3. **New session admission:** Check `MaxActivePerTopic` (default 256) and delivery queue capacity (`MaxPending`, `MaxBytes`); if overloaded, increment `RefusedOverloaded` and reset with `Refused`.
   Validate `Scheme.Open(manifest)` geometry and workspace bounds, validate `piece_header` and exact `shard_len` via `PieceSizer.PieceSize` when implemented (resetting with `Refused` + `FaultBadPieceProof` before reading `raw_shard`), and call `TopicConfig.Admit(ctx, offer)` off-actor BEFORE reading `raw_shard`.
4. **Read and verify:** Apply a bounded body read deadline (`defaultBodyReadTimeout = 10 s`, capped by session `serveUntil`) and peer/topic lifetime cancellation, allocate exact `shard_len` bytes, read `raw_shard` plus immediate EOF, and run `Session.Verify(piece_header, raw_shard)` on a bounded verify worker (`MaxVerifyWorkers`).
   If verification fails, reset with `Refused` and dispatch `FaultBadPieceProof` off-actor to `OnFault`.
5. **Actor commit and relay:** Post fenced `(sessionID, connID)` verified piece to `Topic.inbox`.
   - Under `VerifiedCutThrough`, the accepted piece becomes immediately eligible for outbound dispatch (`Session.Next`).
   - Under `AfterValidation`, outbound dispatch remains gated until `Decode` finishes and the application calls `Delivery.Accept()`.
   - When `Session.Add` reports `decodable == true`, immediately emit `ENOUGH` datagrams to active peers and schedule off-actor `Session.Decode(ctx)` on a decode worker (`MaxDecodeWorkers`).

### Shard example

Shard `0` (`"hel"`, 3 bytes) of 5-byte object `"hello"` encoded with Reed-Solomon (`scheme_id = 2`, `k = 2`, `n = 3`, `depth = 2` -> 66-byte `piece_header`) on topic `"blocks"` with empty evidence (`SHARD_HEAD` payload is 146 bytes):

```text
01 02                    protocol 1 (broadcast), kind 2 (Shard)
01                       frame type 1 (SHARD_HEAD)
92 01                    header payload length: 146 bytes
06 62 6c 6f 63 6b 73     topic_id: "blocks"
2c f2 4d ba ... 8b 98 24 object_id (32 bytes)
a1 a1 a6 4d ... ea 32 2e commitment: SHA-256 Merkle root (32 bytes)
02                       scheme_id: 2 (RS)
05                       obj_len: 5
04 00 02 00 03           scheme_params: k=2, n=3 (4 bytes)
00                       evidence: 0 bytes
42 00 00 ec 8b ... 85 15 piece_header: shard_idx=0 || sibling_0[32] || sibling_1[32] (66 bytes)
68 65 6c                 raw_shard: "hel" (3 bytes)
                         FIN
```

## Enough kind

Kind `3` (`01 03`) is a soft-state RFC 9221 QUIC datagram notifying active peers that the sender already has enough pieces for `(topic_id, object_id)` and needs no further shards.
Enabling datagram `ENOUGH` in Phase 1 (`sim/BAKEOFF.md`) cut wasted tail bytes by 11.4% in `VerifiedCutThrough` and 57.5% in `AfterValidation` (well above the 5% adoption bar).

### Enough datagram layout

```text
enough_datagram = protocol_header(1) || uvarint(3) || prefixed(topic_id) || object_id[32]
```

| Field | Encoding | Constraint |
| ----- | -------- | ---------- |
| `topic_id` | `prefixed(bytes)` | `1 <= len <= MAX_TOPIC_ID_LEN` (128 bytes). |
| `object_id` | 32 raw bytes | Fixed 32-byte `ObjectID`. |

Total wire size is `3 + len(topic_id) + 32` bytes (at most 163 bytes, well within the 1,100-byte datagram policy ceiling).

### Enough behavior

- **Initial hint:** As soon as `k` verified pieces arrive (or a whole object completes), the node sends one `ENOUGH` datagram to every subscribed peer on that topic (when `Peer.MaxDatagramSize() > 0`).
- **Packet-loss re-hint cooldown:** If a peer continues sending late shards after `ENOUGH` was sent (for example, because the initial datagram was lost), the receiver cancels the stream with `STOP_SENDING(Redundant)` and MAY re-send `ENOUGH` at most once per 100 ms per `(peer, object_id)` cooldown window, preventing datagram amplification storms.
- **Early-`ENOUGH` peer cache:** A fast peer may finish decoding and send `ENOUGH` before this node has received its first shard or created a session for `object_id`.
  Each peer binding MUST remember recently received `ENOUGH(topic_id, object_id)` entries in a bounded, TTL-evicted cache so when the session is subsequently created, that peer is already marked complete and receives zero wasted shards.
- **On receipt:** Mark the sending peer completed for `(topic_id, object_id)`, cancel any queued or in-flight outbound shard streams for `(peer, object_id)` (`SendCancelled`), and exclude that peer from future `Session.Next` calls for that object.
- **Declined offers (`STOP_SENDING(NotInterested)`):** Observing remote `STOP_SENDING(NotInterested)` on an outbound piece stream likewise suppresses `(topic_id, object_id)` for that peer and cancels sibling in-flight sends as `SendCancelled` so declined objects are not re-offered.
- **Fallback without datagrams:** When RFC 9221 datagrams are disabled (`MaxDatagramSize() == 0`), receivers rely solely on `STOP_SENDING(Redundant)`.

### Enough example

An `ENOUGH` datagram for topic `"blocks"` and `SHA-256("hello")` (41 bytes total):

```text
01 03                    protocol 1 (broadcast), kind 3 (Enough datagram)
06 62 6c 6f 63 6b 73     topic_id: "blocks"
2c f2 4d ba 5f b0 a3 0e  object_id (32 bytes)
26 e8 3b 2a c5 b9 e2 9e
1b 16 1e 5c 1f a7 42 5e
73 04 33 62 93 8b 98 24
```

## Resource bounds

Every implementation MUST enforce these hard bounds before allocating payload memory:

| Constant | Default value | Enforced where |
| -------- | ------------: | -------------- |
| `MAX_TOPIC_ID_LEN` | `128` bytes | `broadcast/wire.go` |
| `MAX_EVIDENCE_LEN` | `16 KiB` | `broadcast/wire.go` |
| `MAX_SHARD_HEAD_FRAME` | `32 KiB` | `broadcast/wire.go` |
| `MAX_OBJECT_SIZE` | `16 MiB` (overridable in `Limits`) | `broadcast/wire.go` |
| `DEFAULT_OUTBOUND_SLOTS_PER_PEER` | `8` concurrent uni streams | `broadcast.Limits` |
| `MIN_INBOUND_STREAMS_PER_PEER` | `max(16, 2 * MaxOutboundPerPeer)` | `broadcast/peer.go` |
| `MAX_UNVERIFIED_SESSIONS_PER_PEER` | `1` pre-`SUB`; `min(4, MaxPending)` subscribed | `broadcast/topic.go` |
| `DEFAULT_MAX_ACTIVE_OBJECTS_PER_TOPIC` | `256` | `broadcast.Limits` |
| `DEFAULT_MAX_VERIFY_WORKERS` | `runtime.GOMAXPROCS(0)` (scoped to `Verify` CPU only) | `broadcast.Limits` |
| `DEFAULT_MAX_DECODE_WORKERS` | `max(2, runtime.GOMAXPROCS(0)/2)` | `broadcast.Limits` |
| `ENOUGH` re-hint cooldown | `100 ms` per `(peer, object_id)` | `broadcast/peer.go` |
| Header read timeout | `5 s` | `broadcast/peer.go` |
| Body read timeout | `10 s` (bounded by session `serveUntil`) | `broadcast/peer.go` |

## Failure modes

- **Oversized or malformed headers:** Checked against `MAX_SHARD_HEAD_FRAME` (32 KiB), `MAX_TOPIC_ID_LEN` (128 B), `MAX_EVIDENCE_LEN` (16 KiB), and `MAX_OBJECT_SIZE` before allocating any payload buffer.
- **Unwanted or header-only flood (unsubscribed or subscribed):** Unjoined topics reset immediately with `NotInterested`; per-peer unverified reservation caps (`1` pre-`SUB`, `<= 4` subscribed) reject excess header-only offers with `Refused` before reading payload bytes; per-peer inbound stream bounds and verify-only worker semaphores prevent stalled body reads from starving other peers; failed/aborted zero-supplier sessions release their reservations immediately on reader exit. Invalid offers report `FaultBadOffer`.
- **Dead remote broadcast route:** Closing or violating the remote control stream (or receiving `UnsupportedProtocol` on data streams) detaches the broadcast peer immediately without closing the underlying QUIC connection; repeated `SendFailed` outcomes apply per-peer exponential backoff (`5 ms` to `500 ms`) to prevent busy-loop stream storms.
- **Tampered shard bodies:** Caught off-actor by `Session.Verify`, never enter `Topic` state, never forwarded, and report `FaultBadPieceProof`.
- **Spoofed `ENOUGH` datagram:** A peer that falsely sends `ENOUGH` only stops outbound shards to itself; it cannot affect other peers or corrupt local decoding.
- **Early `ENOUGH` race:** Remembered in the bounded per-peer early-`ENOUGH` cache so fast neighbors finishing early do not receive wasted follow-up shards.

## Reference implementation

Package `broadcast` (`wire.go`, `peer.go`, `topic.go`, `delivery.go`, `engine.go`, `observer.go`, `scheme.go`) ([broadcast docs]).
Bake-off evaluation: `sim/BAKEOFF.md`.

[broadcast docs]: https://pkg.go.dev/github.com/ethp2p/ethp2p/broadcast
