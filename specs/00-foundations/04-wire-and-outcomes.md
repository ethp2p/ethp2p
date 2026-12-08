---
status: shipped
---

# Wire framing & outcome codes

`ethp2p` defines a minimal unsigned varint protocol prefix ([unsigned varint](https://github.com/multiformats/unsigned-varint)), length-delimited type-length-payload (TLP) stream frames, and a partitioned one-byte outcome-code space shared across every native stream, datagram, and connection close.

## Motivation

Every native stream and datagram carries a protocol ID, and a string ID costs tens of bytes per header where the native varint costs at most five.
Sharing one physical QUIC connection across multiple protocols also requires bounded, pre-allocation frame parsing and unambiguous error reasons on every stream reset or connection close.

## Technical details

```text
stream / dgram = varint(proto_id) || protocol_bytes
tlp_frame      = varint(type) || varint(len) || payload
wire_code      = (value << 1) | ns   # 0=stack, 1=protocol
```

### Protocol prefixes & TLP frames

Every native stream and datagram begins with a minimal unsigned varint protocol ID of at most `5` bytes for a 32-bit value (`<= 2^32 - 1`; non-minimal encodings are rejected).

ID `0` is [HELLO](../01-transport/03-hello.md) control, `1` is [broadcast](../03-broadcast/01-framework-and-protocol.md), and `19` (`0x13`) is globally reserved so `ethp2p_0p` distinguishes libp2p's `/multistream/1.0.0\n` prefix in one byte; all other IDs are deployment-assigned.

Structured control and protocol messages use minimal unsigned varint type and length headers (`tlp_frame`).
Decoders check the declared payload length against the caller's byte cap before allocating memory.

### Partitioned outcome codes

Outcome values below `32` fit in a single [QUIC varint](https://www.rfc-editor.org/rfc/rfc9000.html#section-16) byte.
Connection closes (`CONNECTION_CLOSE`, frame type `0x1d`) carry even stack codes only, while stream resets (`RESET_STREAM` and `STOP_SENDING`) carry either stack or protocol codes:

| Namespace | Wire code | Name | Meaning |
| --- | ---: | --- | --- |
| Stack (`0`) | `0` / `2` / `4` | `Unspecified` / `Refused` / `Timeout` | Generic cancellation, refusal, or deadline expiry |
| Stack (`0`) | `16` / `18` / `20` | `BadHeader` / `UnsupportedProtocol` / `Closing` | Invalid header, unshared protocol, or route/connection closing |
| Stack (`0`) | `22` / `24` / `26` | `ControlViolation` / `NoSharedProtocols` / `Duplicate` | Invalid `HELLO`, empty intersection, or duplicate tie-break loss |
| Protocol (`1`) | `3` / `5` | `Redundant` / `NotInterested` | Broadcast: piece/object unnecessary, or unsubscribed/unwanted |

## Limits & caveats

Because `HELLO` intersects raw numeric IDs, two peers that bind different applications to the same non-reserved protocol ID admit the route and fail at the application parser.

Unknown even stream reset codes normalize to `Unspecified`, while odd or unrecognized `CONNECTION_CLOSE` codes (such as legacy libp2p close `0` or transport rejection `1`) surface as generic connection errors.

## Implementation notes

`wire/` implements minimal `uvarint` protocol headers and outcome-code encoding/decoding, `frame/` (`frame.Read`) enforces pre-allocation caps and returns `frame.ErrTooLarge` before allocating, and `transport/errors.go` maps QUIC close and reset errors.

`compat/libp2p/stackhost/` currently passes raw libp2p reset values (such as `0x1001` and `0x1004`) rather than translating them into native odd protocol outcome codes.
