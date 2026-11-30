// Package ethp2p runs ethp2p protocols over an authenticated QUIC transport:
// it registers protocols, exchanges control handshakes, routes incoming stream
// headers, and delivers peers and streams using Go's standard blocking Accept
// idiom at every boundary.
//
// # Three-level Go stdlib Accept model
//
// Like net.Listener / quic.Conn, each layer blocks until its next object is
// ready, context ends, or the parent closes:
//
//   - Level 1 — [Stack] (like net.Listener / net.Dialer for connections):
//     [Stack.Accept] completes TLS + control HELLO and phase-3 validation,
//     returning a [*PendingConn] so the application can enforce peer limits or
//     scoring via [PendingConn.Admit] / [PendingConn.Reject] before any
//     protocol sees the peer. [Stack.Dial] connects to a target [enr.Record]
//     without hidden coalescing or retries.
//   - Level 2 — [Registration] (like net.Listener for one protocol's peers):
//     [Stack.Register] ties HELLO advertisement to the consumer serving that
//     protocol. [Registration.AcceptPeer] delivers shared [*Peer] handles,
//     skipping peers that dropped before acceptance.
//   - Level 3 — [Peer] (like quic.Conn scoped to one protocol):
//     [Peer.AcceptUniStream] and [Peer.AcceptStream] deliver inbound streams
//     whose headers matched the protocol; [Peer.OpenUniStream] and
//     [Peer.OpenStream] open streams and write headers; [Peer.Close] stops
//     serving that protocol to the peer.
//
// The core [Stack] is passive: it spawns no accept loop and performs no
// autonomous dialing or retries. The application drives admission and dial
// policy directly (or uses opt-in utilities like Serve and Dialer).
//
// The underlying connection layer (QUIC, TLS, optional libp2p coexistence) lives
// in package transport.
//
// # Specifications
//
// This package implements:
//
//   - Streams: [Stack.Register] declares a protocol by its number; the stack
//     reads every incoming stream header and routes the stream to the matching
//     [*Peer] queue; [Peer.AcceptUniStream] and [Peer.AcceptStream] deliver
//     those streams; [Peer.OpenStream] and [Peer.OpenUniStream] open streams
//     and write their headers; and [Peer.Close] stops serving a protocol to
//     one peer.
//   - Control protocol: the stack opens each connection's control stream and
//     sends the registered protocol numbers and local ENR in HELLO, reads the
//     peer's HELLO and GOAWAY, and sends GOAWAY when closing a connection;
//     [Peer.Record] returns the peer's record.
//   - Connection lifecycle: [Stack.Accept] (with [PendingConn.Admit] /
//     [PendingConn.Reject]) and [Stack.Dial] admit connections under the
//     duplicate rule; [Stack.Disconnect] and [Stack.Close] close them.
//
// # Setup and shutdown
//
// Build the endpoint with transport.NewEndpoint, wire transport.Endpoint.Ethp2p
// (and optionally transport.Endpoint.Libp2p), pass the ethp2p transport to
// [NewStack], register every protocol with [Stack.Register], call
// Endpoint.Start, then [Stack.Start]. Registration freezes when Start begins.
// Start builds the HELLO every connection sends from the sorted numbers of all
// registered protocols plus the local ENR; it may be called once.
//
// [Stack.Close] aborts in-flight handshakes and pending connections, closes
// every admitted connection with wire.Closing, closes all [Registration] peer
// queues, and waits for every stack goroutine. It returns after every
// connection the stack admitted has been released, and never closes the
// endpoint or the socket. Shut down in this order: cancel application loops
// (Accept / Serve / protocol workers), Stack.Close, any libp2p host, the
// transport endpoint, and the packet connection.
//
// # Connecting and admission
//
// [Stack.Dial] dials the record's QUIC endpoints in order, requiring the
// record's identity, until one connection is admitted. If the peer already has
// an admitted connection, it only updates the peer's record and returns nil. It
// returns nil when the peer has an active connection at the end, including one
// that beat the attempt under the duplicate rule. A peer that speaks only
// libp2p yields transport.ErrDialLegacyPeer and stops trying remaining
// endpoints. Otherwise Dial returns the joined dial and rejection errors, or
// [ErrDisconnected] if [Stack.Disconnect] abandoned the attempt.
//
// Dialed and accepted connections pass the same phases in order: QUIC/TLS
// handshake, control HELLO exchange (within HELLO_TIMEOUT), record identity
// check, at least one shared protocol besides control, open stack, non-aborted
// attempt, and the duplicate rule. Inbound connections return [*PendingConn]
// right after protocol validation so the application can inspect PeerID,
// Record, and shared Protocols before admitting.
//
// [Stack.Disconnect] aborts any in-flight handshake or pending connection for
// the peer, closes its admitted connection with wire.Closing, and returns once
// the connection is released. It is not a ban: the peer can reconnect later.
//
// # Peer handles and streams
//
// A [Peer] belongs to one protocol and one connection; a replacement
// connection yields a new handle after the old handle's context ends.
// [Peer.OpenStream] and [Peer.OpenUniStream] wait for stream credit and stop
// at the caller's context or the handle's end. [Peer.Close] resets the
// handle's queued streams with wire.UnsupportedProtocol, ends its context, and
// closes the connection with wire.NoSharedProtocols once no protocol holds it.
// Streams already accepted stay the caller's.
//
// Streams never cancel themselves. Read, Write, and Close return their error
// and leave every side open, so a timed-out stream can have its deadline
// extended and be used again. The caller must close or cancel each side it
// abandons, including after decode and I/O errors. Read returns a peer's reset
// as a [ResetError]; Write returns the transport's error unchanged.
package ethp2p
