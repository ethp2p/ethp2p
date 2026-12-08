---
status: shipped
---

# Zero-negotiation request/response RPC

`ethp2p` runs typed, streaming request/response RPCs directly over native bidirectional QUIC streams using numeric `(method, version)` identifiers, pre-allocation frame limits, and explicit per-chunk application status codes.

## Motivation

Ethereum consensus clients execute many typed request/response methods (such as status handshakes, block range queries, and blob sidecar fetches) across frequent fork upgrades.

A `multistream-select` protocol string on every RPC costs header bytes and string handling, while mixing application errors into transport resets obscures fault attribution.

## Technical details

```text
request  = varint(method) || varint(ver) || pre(body) || FIN
response = *(status[1] || pre(ctx) || pre(payload)) || FIN
           # pre(x) = varint(len(x)) || x
```

### Zero-negotiation framing & limits

Once [HELLO](../01-transport/03-hello.md) admits the deployment's RPC protocol ID, each call opens one bidirectional stream and immediately writes `(method, version, body)` followed by `FIN`.
The method, version, and length fields are minimal unsigned varints ([unsigned varint](https://github.com/multiformats/unsigned-varint)).

Handlers register and unregister dynamically across fork boundaries, keeping serialization codecs (such as SSZ/Snappy) and peer selection outside the RPC framing layer.

Default limits cap request bodies at `1 MiB`, response chunk payloads at `10 MiB`, per-chunk fork/context metadata at `256 B`, response streams at `16,384` chunks, and concurrent inbound handlers at `16` per peer, checking every length before allocating buffers.

Reaching the exact chunk limit succeeds; only an excess chunk triggers an overflow error.

Responders resolve `(method, version)` before reading request bodies, consume and require EOF within the read deadline on single-frame requests (rejecting trailing bytes), and reset both QUIC stream halves on error while preserving `FIN` on success.

### Status separation & span scheduling

Each response chunk starts with a 1-byte application status (`0` OK, `1` invalid request, `2` server error, `3` resource unavailable, or deployment-defined codes), separated from QUIC stream resets (`UnsupportedProtocol` for unknown methods; `Refused` for malformed frames).

If a handler fails or exceeds the response chunk cap after writing one or more chunks, the responder resets the stream rather than sending `FIN`, and callers treat truncated chunks as framing errors rather than normal end-of-stream.

Outbound calls reserve request bytes against the active [consensus-span budget](../00-foundations/03-spans-and-budgets.md) before opening a stream, apply live non-incremental RFC 9218 priority, and propagate caller cancellation onto the active stream.

Stream I/O is bounded by the minimum of the span deadline and the RPC time-to-first-byte (measured from request completion) and response timeouts.

## Limits & caveats

Because RPC uses native bidirectional streams, it requires `ethp2p_0p` and cannot run over `ethp2p_0d` direction-split connections; peers must also agree on the outer numeric protocol ID advertised in `HELLO`.

Once a responder has already emitted a valid chunk, a later handler failure terminates the stream via a QUIC reset rather than an in-band trailing error frame, and framing errors are terminal for that response stream.

## Implementation notes

`reqresp/` (`reqresp.go`) implements `Endpoint.Call`, `Handle`, `Unhandle`, `ServePeer`, `TTFBTimeout`, `ResponseTimeout`, `ErrUnknownMethod`, `ErrMalformedFrame`, and `ErrTooManyChunks` over a caller-assigned `Stack.RegisterBidi` / `Stack.Register` ID (`ErrBidiDisabled` on `ethp2p_0d`).

Single-frame requests consume and require `io.EOF` within the read deadline and finalize both QUIC stream halves on error.

Truncated chunks after the status byte map to `ErrMalformedFrame` wrapping `io.ErrUnexpectedEOF` (never matching `io.EOF`), and post-chunk handler errors or chunk-cap overflows reset the stream instead of sending `FIN`.

`context.AfterFunc` propagates call cancellation across `Call` and `Response`, while timeout errors stay distinct from `ErrMalformedFrame` and `wire.Refused`.
