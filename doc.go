// Package ethp2p runs ethp2p protocols over a shared QUIC endpoint: it
// registers protocols, connects to peers, and delivers each protocol its
// peers and streams as ordered events.
//
// # Specifications
//
// This package implements:
//
//   - Streams: [Stack.Register] declares a protocol by its number, the
//     stack reads every incoming stream header and routes the stream,
//     [Registration.Next] delivers the streams routed to a protocol,
//     [Peer.OpenStream] and [Peer.OpenUniStream] open streams and write their
//     headers, and [Peer.Close] stops serving a protocol to one peer.
//   - Control protocol: the stack opens each connection's control stream and
//     sends the registered protocol numbers and [Config.Record] in HELLO, reads
//     the peer's HELLO and GOAWAY, and sends GOAWAY when it closes a connection;
//     [Peer.Record] returns the peer's record.
//   - Connection lifecycle: [Stack.Connect] and the accept loop admit connections
//     under the duplicate rule; [Stack.Disconnect] and [Stack.Close] close them.
//
// The connection itself (QUIC, TLS, the split between ethp2p and libp2p
// streams) is package transport's.
//
// # Setup and shutdown
//
// Build the endpoint with transport.NewEndpoint, lend its libp2p transport
// to the libp2p host, pass its ethp2p transport to [NewStack], register
// every protocol with [Stack.Register], call Endpoint.Start, then
// [Stack.Start]. Registration freezes when Start begins. Start builds the
// HELLO every connection sends from the sorted numbers of all registered protocols,
// plus [Config.Record] if set; it may be called once. Listener errors are
// reported by Endpoint.Start, not by Start.
//
// The stack decides nothing about whom to dial, when to retry or how many peers
// to keep. Discovery, retries, limits and scoring belong to the application,
// which layers them on Connect, Disconnect and PeerUp.
//
// [Stack.Close] cancels in-flight dials, stops accepting connections, closes every
// connection with wire.Closing, and waits for every
// stack goroutine. It returns after every connection the stack admitted has been
// released, and never closes the endpoint or the socket. Shut down in this
// order: Stack.Close, protocol workers, the libp2p host, the shared endpoint,
// the packet connection.
//
// # Connecting
//
// [Stack.Connect] dials the record's QUIC endpoints in order, requiring the
// record's identity, until one connection is admitted. If the peer already has a
// connection, it only updates the peer's record. It returns nil when the peer has a
// connection at the end, including one that beat the attempt's own connection under the
// duplicate rule. A peer that speaks only libp2p yields
// transport.ErrDialLegacyPeer and stops the remaining endpoints; the stack
// remembers nothing about the peer, so retry policy is the caller's.
// Otherwise Connect returns the joined dial and rejection errors, or
// [ErrDisconnected] if [Stack.Disconnect] abandoned the attempt. Concurrent
// Connect calls for one peer share one dial, run by the peer's supervisor and
// ended by the first caller's context; if that caller's context ends, a waiter
// with a live context starts a new one.
//
// Each connection writes our HELLO before reading the peer's. Both operations share
// HELLO_TIMEOUT, and caller cancellation ends either one. A HELLO write that
// times out resets the control stream and releases the connection with wire.Timeout.
//
// Dialed and accepted connections pass the same admission, in order: the HELLO
// exchange, the record check, at least one shared protocol, an open stack, a dial not
// abandoned by Disconnect, and the duplicate rule. A connection that passes gets a
// [ConnID], and each shared protocol gets a [Peer] handle and a [PeerUp].
//
// [Stack.Disconnect] cancels any dial to the peer, closes its connection with
// wire.Closing and returns once the connection is released. It is not a ban: the
// peer can dial again. [Stack.Connections] lists active connections, and
// [Stack.Traffic] reports QUIC bytes, including libp2p bytes on shared
// connections.
//
// # Protocols and events
//
// A protocol is registered with a wake channel of capacity at least one;
// protocols may share one. A protocol is shared with a peer when the peer's
// HELLO lists its number; a stream for a protocol that is not shared is reset
// with wire.UnsupportedProtocol. The stack reads only a stream's header and
// forwards the rest unread: what the stream is for is the protocol's to read.
// Streams wait per peer for [Registration.Next]; the stack sets no bound of its
// own, as the connection's QUIC stream limits bound them.
//
// The stack signals the wake channel without blocking after every enqueue, so
// a consumer must call [Registration.Next] until it reports none before waiting.
// Next serves peers in turn, one event per turn. For each handle it returns
// [PeerUp] first, then [StreamIn] events in the order their stream headers
// were read, then exactly one [PeerDown] carrying the connection's close code or the
// code passed to [Peer.Close]. A handle whose PeerUp was never returned yields
// no events. The handle's context ends before its PeerDown is visible. Streams
// still queued when a handle ends are reset and never returned: with
// wire.Closing when the connection closed, and with wire.UnsupportedProtocol when the
// handle was closed locally.
//
// [Event.Reject] refuses a StreamIn with wire.Refused, and [Event.Cancel]
// resets it with any code. A consumer that stops should dispose of unhandled
// events with Cancel(wire.Unspecified) and keep Reject for deliberate
// refusals. Admission runs no consumer code: a consumer decides whether it
// wants a peer after PeerUp, and stops serving it with [Peer.Close].
//
// # Peer handles and streams
//
// A [Peer] belongs to one protocol and one connection; a new connection yields new handles.
// [Peer.OpenStream] and [Peer.OpenUniStream] wait for stream credit and stop
// at the caller's context or the handle's end. They never return a stream on
// an ended handle, and they do not wait on incoming delivery. [Peer.Close]
// resets the handle's queued streams, ends its context, queues PeerDown, and
// closes the connection with wire.NoSharedProtocols once no protocol holds it. Streams already returned
// stay the caller's.
//
// Streams never cancel themselves. Read, Write and Close return their error
// and leave every side open, so a timed-out stream can have its deadline
// extended and be used again. The caller must close or cancel each side it
// abandons, including after decode and I/O errors. Read returns a peer's reset
// as a [ResetError]; Write returns the transport's error unchanged.
package ethp2p
