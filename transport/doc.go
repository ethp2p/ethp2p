// Package transport provides an authenticated QUIC endpoint for ethp2p and
// optional libp2p coexistence over the same UDP socket and connections.
//
// [Conn] mirrors quic-go's *quic.Conn blocking Accept/Open/Context API
// ([Conn.AcceptStream], [Conn.AcceptUniStream], [Conn.OpenStream],
// [Conn.OpenUniStream], [Conn.Context]), handing out quic-go streams,
// authenticated identities, and byte counters. Package ethp2p exposes those
// streams alongside CancelRead, CancelWrite, and ResetCode helpers for
// protocol outcome codes; transport leaves quic-go stream errors intact. The API
// is QUIC-native, not an abstraction over multiple network transports. It does
// not expose 0-RTT, connection resumption, RTT measurements,
// congestion-control feedback, multipath, or congestion-control selection.
//
// # Specifications
//
// This package implements:
//
//   - QUIC and TLS: [NewEndpoint] with a [Config] ([Interop], [Shadow], or
//     customized via [Config.WithStreamClassification] /
//     [Config.WithClassifyTimeout]); the handshake that authenticates
//     [Conn.RemotePeerID]; and [ClientTLSConfig] for caller-supplied client TLS.
//   - Streams: either prefix-based classification ([ClassifyByPrefix], default)
//     peeking bidirectional stream headers to route libp2p (0x13) vs ethp2p, or
//     direction-partitioned routing ([ClassifyByDirection]) where all
//     bidirectional streams go to libp2p and ethp2p uses unidirectional streams
//     only. Package ethp2p writes and reads every stream header.
//   - Connection lifecycle: asymmetric fate-sharing where ethp2p owns the
//     physical QUIC connection ([Conn.CloseWithCode]) and the reading of a
//     peer's close ([ConnClosedError]). Package ethp2p runs the control
//     protocol.
//   - libp2p compatibility: opt-in [Endpoint.Libp2p] returning a
//     [*Libp2pTransport] exposing pure quic-go interfaces ([Libp2pConn],
//     [Libp2pListener]) with symmetric dual-dial support.
//
// # Pure-ethp2p vs. shared QUIC endpoint
//
// [NewEndpoint] wraps a packet connection. Wire [Endpoint.Ethp2p] before
// calling [Endpoint.Start] for pure-ethp2p operation (ALPN ethp2p_0 only, zero
// stream-classification dispatchers or extra queues per connection: both
// [Conn.AcceptStream] and [Conn.AcceptUniStream] read directly from QUIC).
//
// For dual-protocol coexistence, also call [Endpoint.Libp2p] before
// [Endpoint.Start] and adapt the returned [*Libp2pTransport] to libp2p. Every
// ethp2p_0 connection then exposes both libp2p and ethp2p views, while a
// legacy libp2p connection is libp2p-only (no ethp2p view).
//
// Listening begins only at [Endpoint.Start], which requires at least one view
// to have been wired by [Endpoint.Ethp2p] or [Endpoint.Libp2p], may be called
// once, and returns any listener error: it is not recoverable, and the
// application is expected to exit. Starting after [Endpoint.Close] fails with
// [ErrClosed]. [Libp2pTransport.Listen] succeeds once; later calls fail even
// after its listener is closed. [Endpoint.PeerID] and [Endpoint.Addr] report
// endpoint identity and address.
//
// Each side has a delivery queue of 16 views. Because ethp2p owns physical
// connection fate, a full ethp2p queue immediately closes an incoming or
// [Libp2pTransport.Dial]-upgraded ethp2p_0 physical connection with
// [wire.Unspecified] without delivering to libp2p; a full libp2p queue releases
// only the libp2p view. A failed handshake creates no view and takes no queue
// slot.
//
// [Ethp2pTransport.Accept] and [Ethp2pTransport.Dial] return a view once the
// QUIC handshake completes; the caller runs the control protocol on it.
// Blocked Accept calls end with [ErrClosed] once the endpoint shuts down.
// An in-flight [Ethp2pTransport.Dial] or [Libp2pTransport.Dial] holds the
// endpoint open: [Endpoint.Close] waits for it.
//
// The application owns endpoint shutdown: Stack.Close releases ethp2p views,
// closing [Libp2pListener] detaches libp2p and releases its queued views
// without stopping ethp2p, and [Endpoint.Close] closes the endpoint before the
// caller closes the packet connection. [Libp2pTransport.Close] is a no-op.
// Under asymmetric fate-sharing, closing a [Conn] immediately closes the
// underlying QUIC connection (sending CONNECTION_CLOSE with the stack code) and
// ends any coexisting [Libp2pConn]; closing a [Libp2pConn] stops only the libp2p
// view while ethp2p continues uninterrupted. Operations after endpoint
// shutdown and Accept on a detached libp2p listener return [ErrClosed].
//
// # Connection negotiation
//
// In dual-view mode, [Ethp2pTransport.Dial], [Libp2pTransport.Dial], and the
// shared listener prefer ethp2p_0 over libp2p. Connections negotiating ethp2p_0
// expose both views ([Libp2pTransport.Dial] queues the outbound [*Conn] in
// ethp2p's accept queue and returns the [Libp2pConn]); connections negotiating
// libp2p are libp2p-only ([Ethp2pTransport.Dial] returns [ErrDialLegacyPeer]
// and offers the connection to the libp2p listener, while [Libp2pTransport.Dial]
// returns the raw *quic.Conn). In pure-ethp2p mode, only ethp2p_0 is
// advertised, so legacy libp2p-only peers fail ALPN negotiation.
//
// # TLS authentication
//
// The listener, [Ethp2pTransport.Dial], and [ClientTLSConfig] authenticate
// secp256k1 identities using the libp2p TLS certificate format. Dial can
// require a specific [identity.PeerID]. The handshake verify callback is the
// security boundary; [Conn.RemotePeerID] reports the identity it
// authenticated. NewEndpoint derives a stable QUIC stateless reset key from the
// private identity key with HKDF-SHA256.
//
// # Stream allocation
//
// The transport reads no stream header and writes none: every ethp2p stream,
// the control stream included, reaches the caller unread, and
// [Conn.OpenStream] and [Conn.OpenUniStream] return raw streams for the
// caller to write a header on. Unidirectional streams are all ethp2p and are
// accepted in QUIC stream ID order, so the peer's first unidirectional stream,
// its control stream, is the first one [Conn.AcceptUniStream] returns.
//
// In dual-view mode with [ClassifyByPrefix], a bidirectional stream goes to
// libp2p when its first byte is 0x13 and is validated as an ethp2p stream
// header otherwise, with the header bytes left unread; a stream whose header
// does not complete within CLASSIFY_TIMEOUT, fails header validation, or ends
// first is reset with [wire.Timeout], [wire.BadHeader], or (on peer reset)
// [wire.Unspecified]. With [ClassifyByDirection], bidirectional streams pass
// straight to [Libp2pConn.AcceptStream] without peeking, and
// [Conn.AcceptStream]/[Conn.OpenStream] return [ErrBidiDisabled].
//
// [Conn.CloseWithCode] closes the physical connection with a QUIC
// CONNECTION_CLOSE carrying code. View methods then return a [ConnClosedError]
// with the stack code and closure origin; [ErrConnClosed] matches these view
// closures; and [Conn.Context] cancels with that cause. A remote application
// close with a recognized even stack code becomes ConnClosedError; odd and
// unknown codes, local closes, and other QUIC errors remain unchanged, and
// [ConnectionClosed] tells them from stream failures. QUIC datagrams are
// negotiated but not exposed until the Datagrams spec is implemented.
package transport
