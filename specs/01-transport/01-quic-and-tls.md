---
status: implemented
requires:
  - ../00-foundations/05-identity.md
---

# QUIC and TLS

This document fixes the QUIC v1 and TLS 1.3 parameters every ethp2p connection uses, the certificate that authenticates each peer, and the QUIC facts the other transport specs rely on: how streams are limited and returned, and how a connection ends.
Everything else about QUIC is as in [RFC 9000] and [RFC 9001].
Identity keys and peer IDs are defined in [Identity](../00-foundations/05-identity.md); what each application protocol name means for a connection is in [libp2p compatibility](04-libp2p-compat.md).
Notation and the meaning of MUST and SHOULD are in [Conventions](../00-foundations/02-conventions.md); defined terms are in [Terminology](../00-foundations/03-terminology.md).

## Goals

- ethp2p and stock `go-libp2p` share one UDP socket and one physical QUIC connection per peer.
- A stock libp2p peer authenticates an ethp2p endpoint, and the reverse, with no extra step.
- A peer cannot make an endpoint buffer more than the stream limits and windows allow.

## Wire format

**Handshake.**
Every connection is QUIC version 1 secured by TLS 1.3 with mutual certificate authentication.
A dual endpoint offers its configured ethp2p ALPN profile(s) followed by `libp2p`; the negotiated ALPN decides what the connection is ([libp2p compatibility](04-libp2p-compat.md)).

```text
dialer                                       listener
  | -- ClientHello -------------------------->|   ALPN ethp2p_0p, ethp2p_0d, libp2p
  |<-- ServerHello, CertificateRequest -------|   ALPN picks one
  |<-- Certificate (one) ---------------------|
  | -- Certificate (one) -------------------->|
  |<-- Finished -- Finished ----------------->|
```

**Certificate.**
Each endpoint presents one self-signed X.509 v3 certificate for a fresh P-256 key, the certificate key.
The identity key signs the certificate key once, and the signature travels in a certificate extension; this is the [libp2p TLS] format.

| Field | Value |
| ----- | ----- |
| Key | Fresh P-256 key pair |
| Serial numbers | Random (62-bit positive integer) |
| `NotBefore` | One hour before creation |
| `NotAfter` | `CERT_VALIDITY_PERIOD` (100 × 365 days) after creation |
| Chain | Exactly one certificate |
| Extensions | One with OID `EXTENSION_ID` (`1.3.6.1.4.1.53594.1.1`) |

The extension value is the DER encoding of `SignedKey` ([Identity](../00-foundations/05-identity.md#certificate-binding)):

```text
signed_input = CERTIFICATE_PREFIX || spki         # spki: DER SubjectPublicKeyInfo of the certificate key
SignedKey    = SEQUENCE { publicKey, signature }  # publicKey: the identity PublicKey message
                                                  # signature: DER ECDSA over sha256(signed_input)
```

**Transport parameters (invariant, non-overridable).**
Shared by every connection, dialed or accepted, ethp2p or libp2p:

| Parameter | Value |
| --------- | ----- |
| QUIC version | 1 only (`quic.Version1`) |
| TLS version | 1.3 only (`tls.VersionTLS13`) |
| Default ethp2p ALPN preference order | `ethp2p_0p`, then `ethp2p_0d` (configurable via `Config.WithProfiles`) |
| QUIC datagrams ([RFC 9221]) | Enabled (`EnableDatagrams: true`) |
| Reset with partial delivery ([RESET-PARTIAL]) | Enabled (`EnableStreamResetPartialDelivery: true`) |
| Session tickets, resumption, 0-RTT | Disabled (`SessionTicketsDisabled: true`) |

Parameters that vary by deployment preset (`transport.Interop()` vs `transport.Shadow()`):

| Parameter | `Interop` | `Shadow` |
| --------- | --------- | -------- |
| Incoming bidirectional streams | 256 | 16384 |
| Incoming unidirectional streams | 256 | 16384 |
| Stream receive window, maximum | 10 MiB | 6 MiB (`quic-go` default) |
| Connection receive window, maximum | 15 MiB | 15 MiB (`quic-go` default) |
| Keep-alive period | 15 seconds | none |
| Idle timeout | 30 seconds (`quic-go` default) | 365 days |
| Path MTU discovery | Enabled | Disabled |
| Connection tracer | None | `qlog.DefaultConnectionTracer` (`QLOGDIR`) |

Initial windows are 512 KiB and grow by auto-tuning up to the maximum.
`Interop` is the production preset for interoperating with ethp2p and stock `go-libp2p` peers; `Shadow` is for the Shadow network simulator.

**Error codes.**
Application error codes in `RESET_STREAM`, `STOP_SENDING` and `CONNECTION_CLOSE` (type `0x1d`) are outcome codes ([Outcome codes](../00-foundations/06-outcome-codes.md)).
A TLS alert that ends the handshake arrives as transport error `0x100 + alert`; a rejected certificate is `bad_certificate` (42), transport error `0x12a`.

A connection ends in one of four ways:

```text
application close   CONNECTION_CLOSE 0x1d with an application error code
transport error     CONNECTION_CLOSE 0x1c with a transport error code (TLS alert, protocol error)
idle timeout        nothing received within the timeout
stateless reset     a packet that ends in a reset token
```

### Constants

| Name | Value |
| ---- | ----- |
| `CERT_VALIDITY_PERIOD` | 100 × 365 days |
| `EXTENSION_ID` | `1.3.6.1.4.1.53594.1.1` |
| `CERTIFICATE_PREFIX` | `libp2p-tls-handshake:` |
| `HANDSHAKE_IDLE_TIMEOUT` | 5 seconds (`quic-go` default) |
| `MAX_PENDING_ACCEPTS` | 16 connections |

## Behavior

**Versions.**
An endpoint MUST negotiate QUIC version 1 only and MUST NOT offer or accept another version, so every connection is one stock `go-libp2p` can share.
An endpoint MUST require TLS 1.3 and MUST set `SessionTicketsDisabled: true` (no resumption or 0-RTT), so every connection runs the full mutual certificate verification.

**Application protocol offer rules.**
The ALPN list depends on deployment profile configuration, dual-mode state, and native capacity ([libp2p compatibility](04-libp2p-compat.md)):

1. **Default profile preference** is `[ethp2p_0p, ethp2p_0d]`; a deployment MAY restrict or reorder it (for example, direction-only offers `[ethp2p_0d]`).
2. **Pure ethp2p endpoint** (libp2p not enabled) offers ONLY its configured ethp2p ALPN(s), never `libp2p`.
3. **Dual endpoint, native not at capacity** offers `[configured ethp2p ALPNs..., libp2p]` on inbound handshakes, native dials, and libp2p-initiated dials.
4. **Dual endpoint, native at capacity (`SetNativeAtCapacity(true)`)** offers `[libp2p]` ONLY on inbound handshakes and libp2p-initiated dials, declining native ethp2p at ALPN time so libp2p continues unaffected.
   Explicit native `Endpoint.Dial` calls still offer `[configured ethp2p ALPNs..., libp2p]`.

A listener selects the first ALPN in its own preference list that also appears in the client's `ClientHello` offer.

**Certificate.**
An endpoint MUST create one ephemeral P-256 certificate when it starts and reuse it for every connection, dialed and accepted.
A listener MUST require a client certificate (`tls.RequireAnyClientCert`); otherwise the dialer is not authenticated.
The identity key MUST sign only the certificate binding, never a TLS handshake transcript.

**Verifying the peer.**
Standard X.509 CA verification is replaced by `VerifyPeerCertificate`, run once per connection on both sides.
The handshake MUST fail unless all of these pass:

1. The peer presented exactly one certificate, and it parses as X.509.
2. The certificate carries the extension `EXTENSION_ID` (`1.3.6.1.4.1.53594.1.1`).
3. The certificate is valid with itself as the only root at the current time; the identity extension does not count as an unhandled critical extension.
4. The extension decodes as `SignedKey`.
5. For any ethp2p ALPN (`ethp2p_0p` or `ethp2p_0d`), `publicKey` MUST decode as a secp256k1 `PublicKey` ([Identity](../00-foundations/05-identity.md)) and `signature` MUST verify over `signed_input`.
   For a plain `libp2p` fallback handshake on a dual endpoint, Ed25519 `PublicKey` bindings are also accepted so default stock `go-libp2p` hosts interoperate seamlessly.
6. If the dialer expects a peer ID, the peer ID derived from the authenticated key equals it.

On success, the connection's remote identity is fixed for the life of the connection.
A dialer compares an expected peer ID with the one derived from the authenticated key, never with a value the peer sent.

**Datagrams and partial reset.**
An endpoint MUST advertise both `EnableDatagrams` and `EnableStreamResetPartialDelivery` in its transport parameters on every connection.
RFC 9221 datagram framing, routing, and usage policy are defined in [Datagrams](05-datagrams.md).

**Streams.**
An endpoint MUST NOT open more streams than its peer has granted credit for; an open waits for credit.
A stream returns its credit only when it has finished at both ends: a unidirectional stream when its receive side is read to the end or reset, a bidirectional stream when both directions are.
A reset returns credit at once, so an endpoint that closes a connection MUST call `CloseWithError` on the QUIC connection before resetting queued streams; otherwise the resets give the peer credit to open more.

**Flow control.**
Stream and connection receive windows are QUIC's own and shared by every protocol on the connection.
The deployment preset's maximum windows cap what an endpoint buffers per stream and per connection.

**Idle timeout and keep-alive.**
The idle timeout is the smaller of the two endpoints' values and applies after the handshake.
An unanswered handshake is abandoned after `HANDSHAKE_IDLE_TIMEOUT` (5 seconds).
An endpoint with a keep-alive period sends a packet at the smaller of that period and half the negotiated idle timeout.

**Ending a connection.**
An endpoint MUST treat an idle timeout and a stateless reset as the end of the connection, not as a violation by the peer.
An endpoint MUST answer a packet for a connection it no longer has with a stateless reset.
Its stateless reset key SHOULD be derived via HKDF-SHA256 from the identity key ([Identity](../00-foundations/05-identity.md#stateless-reset-key)), so a restarted endpoint resets its old connections within one round trip.

**Changes.**
A change to the QUIC version, TLS version, certificate format, or ALPN multiplexing rules ships with a new application protocol name.
Deployment preset values are local and need no negotiation.

## Failure modes

**No common application protocol name.**
The TLS handshake fails on both sides (for example, a `ethp2p_0p`-only dialer connecting to a `ethp2p_0d`-only listener), so no connection forms and zero streams are misrouted.

**Unauthenticated peer.**
Certificate verification runs inside the TLS handshake, and streams and datagrams exist only after it completes, so an unauthenticated peer never reaches any protocol.

**Bad certificate.**
A dialer that rejects the listener's certificate fails the dial.
A listener that rejects the dialer's certificate sends `bad_certificate`, which the dialer sees as transport error `0x12a`, possibly just after its handshake completed.

**Pinning and disclosure.**
In TLS 1.3 the dialer verifies the listener's certificate before sending its own, so a dialer that expects a peer ID aborts on a mismatch before presenting its certificate.
A dialer that expects none presents its certificate to any listener whose certificate verifies.

**Clock skew.**
The certificate's `NotBefore` is one hour in the past, so a peer whose clock runs more than an hour behind the creator's rejects the certificate.

**Streams that never finish.**
A peer can open at most the preset's incoming stream limit per kind (256 under `Interop`), and the receive windows bound what each can make the endpoint buffer.
Streams waiting for classification or header reads are bounded further in [Streams](02-streams.md).

**Accept queue saturation.**
The native transport accept queue holds at most `MAX_PENDING_ACCEPTS` (16) connections; an incoming native connection when the queue is full is closed immediately with `Unspecified`.

**Off-path reset.**
A reset token depends on the connection ID and the stateless reset key, so an attacker without the key cannot forge a stateless reset.

## Rationale

**QUIC version 1 only.**
To share one physical connection with stock `go-libp2p`, the QUIC version must be one `go-libp2p` accepts (`quic-v1`).

**The libp2p certificate.**
Using the libp2p TLS certificate binding unchanged lets stock `go-libp2p` peers authenticate ethp2p endpoints with zero forks or extensions.
The certificate key is ephemeral and the identity key signs only the binding, so a compromised TLS session never yields an identity signature over a transcript.

**Symmetric stream limits.**
Stock libp2p allows 256 bidirectional and 5 unidirectional streams, because libp2p opens no unidirectional streams.
ethp2p uses unidirectional streams heavily for `HELLO` and parallel broadcast shards, so `Interop` grants 256 unidirectional and 256 bidirectional streams.

**Shadow preset.**
Shadow cannot set the don't-fragment bit, so path MTU discovery is disabled; the preset also raises stream limits to 16384 for large topologies and disables idle timeouts.

## Reference implementation

Package `transport` ([docs]) built on `quic-go v0.64.1`: `cert.go`, `config.go`, `handshake.go`, `endpoint.go`, `conn.go`, `errors.go`.
Tests that check this spec: `transport/transport_test.go` (`TestPureDialAcceptAndDatagrams`, `TestALPNProfileNegotiation`, `TestCapacityDeclineToPlainLibp2p`, `TestShutdownJoinsAllGoroutines`) and `compat/libp2p/interop_test.go`.

[RFC 9000]: https://www.rfc-editor.org/rfc/rfc9000
[RFC 9001]: https://www.rfc-editor.org/rfc/rfc9001
[RFC 9221]: https://www.rfc-editor.org/rfc/rfc9221
[RESET-PARTIAL]: https://datatracker.ietf.org/doc/draft-ietf-quic-reliable-stream-reset/
[libp2p TLS]: https://github.com/libp2p/specs/blob/master/tls/tls.md
[docs]: https://pkg.go.dev/github.com/ethp2p/ethp2p/transport
