// Package transport provides an authenticated QUIC endpoint for ethp2p and
// optional libp2p coexistence over the same UDP socket and connections.
//
// [Conn] mirrors quic-go's *quic.Conn blocking Accept/Open/Context API
// ([Conn.AcceptStream], [Conn.AcceptUniStream], [Conn.OpenStream],
// [Conn.OpenUniStream], [Conn.Context]), handing out quic-go streams,
// authenticated identities, and byte counters. Package ethp2p exposes those
// streams alongside CancelRead, CancelWrite, and ResetCode helpers for
// protocol outcome codes; transport leaves quic-go stream errors intact. The API is QUIC-native, not an abstraction over
// multiple network transports. It does not expose 0-RTT, connection resumption,
// RTT measurements, congestion-control feedback, multipath, or congestion-control
// selection.
//
// # Specifications
//
// This package implements:
//
//   - QUIC and TLS: [NewEndpoint] with an [Interop] or [Shadow] [Config];
//     the handshake that authenticates [Conn.RemotePeerID].
//   - Streams: the split of bidirectional streams by their first byte (when
//     libp2p coexistence is enabled), and the stream credit an unread stream
//     holds. Package ethp2p writes and reads every stream header.
//   - Connection lifecycle: the CONNECTION_CLOSE code of a released view
//     ([Conn.CloseWithCode]) and the reading of a peer's close
//     ([ConnClosedError]). Package ethp2p runs the control protocol.
//   - libp2p compatibility: opt-in [Endpoint.Libp2p] and the split of each
//     ethp2p_0 connection into two views.
//
// # Pure-ethp2p vs. shared QUIC endpoint
//
// [NewEndpoint] wraps a packet connection. Wire [Endpoint.Ethp2p] before
// calling [Endpoint.Start] for pure-ethp2p operation (ALPN ethp2p_0 only, zero
// stream-classification dispatchers or extra queues per connection: both
// [Conn.AcceptStream] and [Conn.AcceptUniStream] read directly from QUIC).
//
// For dual-protocol coexistence, also call [Endpoint.Libp2p] before
// [Endpoint.Start] and lend it to libp2p through quicreuse.ConnManager.LendTransport.
// Every ethp2p_0 connection then exposes both libp2p and ethp2p views, while a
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
// Each side has a delivery queue of 16 views; a full queue releases only that
// side's view, the ethp2p view with wire.Unspecified. A failed handshake
// creates no view and takes no queue slot. A view released before delivery
// sends nothing on its own: while the libp2p view keeps the connection open,
// the peer learns of the release only from its own HELLO_TIMEOUT.
//
// [Ethp2pTransport.Accept] and [Ethp2pTransport.Dial] return a view once the
// QUIC handshake completes; the caller runs the control protocol on it.
// Blocked Accept calls end with [ErrClosed] once the endpoint shuts down.
// An in-flight Dial holds the endpoint open: [Endpoint.Close] waits for it.
//
// The application owns endpoint shutdown, in a strict sequence:
// Stack.Close first (it releases its views per connection), then protocol
// workers and any libp2p host (closing its listener detaches libp2p and
// releases its queued views as that sequence's terminal libp2p step), then
// [Endpoint.Close], then the supplied packet connection.
// [Libp2pTransport.Close] is a no-op. Stack never closes the endpoint.
// On a shared connection, closing one view releases only
// that view. Its pending and later accept and open calls fail, and
// streams arriving for it are reset. Streams already handed out remain usable
// until both views are released and the underlying QUIC connection closes.
// Operations after endpoint shutdown and Accept on a detached libp2p listener
// return [ErrClosed].
//
// # Connection negotiation
//
// In dual-view mode, [Ethp2pTransport.Dial] and the shared listener prefer
// ethp2p_0 over libp2p. Connections negotiating ethp2p_0 expose both views;
// connections negotiating libp2p are libp2p-only ([Ethp2pTransport.Dial] returns
// [ErrDialLegacyPeer] and offers the connection to the libp2p listener). In
// pure-ethp2p mode, only ethp2p_0 is advertised, so legacy libp2p-only peers
// fail ALPN negotiation. [Libp2pTransport.Dial] uses the caller's TLS
// configuration and accepts only libp2p; it ignores the QUIC configuration
// libp2p passes and uses the endpoint config's.
//
// # TLS authentication
//
// The listener and [Ethp2pTransport.Dial] authenticate secp256k1 identities
// using the libp2p TLS certificate format. Dial can require a specific
// [identity.PeerID]. The handshake verify callback is the security boundary;
// [Conn.RemotePeerID] reports the identity it authenticated. NewEndpoint
// derives a stable QUIC stateless reset key from the private identity key with
// HKDF-SHA256.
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
// In dual-view mode, a bidirectional stream goes to libp2p when its first byte
// is 0x13 and to ethp2p otherwise, with that byte left unread; a stream whose
// first byte does not arrive within CLASSIFY_TIMEOUT, or that ends first, is
// reset as the libp2p compatibility spec defines. libp2p receives its streams
// with the multistream-select header intact, and ethp2p receives its streams
// from [Conn.AcceptStream] in classification completion order. Each waiting
// stream holds its QUIC stream credit, so a caller that stops accepting
// applies backpressure to the peer instead of growing memory.
//
// [Conn.CloseWithCode] releases the view without writing anything on its
// streams; the caller sends GOAWAY first. Queued streams are reset with
// Closing. View methods then return a [ConnClosedError] with the stack code
// and closure origin; [ErrConnClosed] matches these view closures; and
// [Conn.Context] cancels with that cause. If ethp2p releases the last physical
// connection view, CONNECTION_CLOSE carries the stack code. A remote
// application close with a recognized even stack code becomes ConnClosedError;
// odd and unknown codes, local closes, and other QUIC errors remain unchanged,
// and [ConnectionClosed] tells them from stream failures. QUIC datagrams are
// negotiated but not exposed until the Datagrams spec is implemented.
package transport
