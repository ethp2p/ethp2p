// Package ethp2p implements the passive ethp2p connection stack: protocol
// registration, the HELLO control handshake, peer admission and deduplication,
// per-protocol stream demultiplexing, and RFC 9221 protocol-prefixed datagrams.
//
// [NewStack] binds a [Stack] to a [transport.Endpoint] without spawning any
// background goroutines. Callers register protocols with [Stack.Register]
// before the first [Stack.Accept], [Serve], or [Stack.Dial], which freezes the
// protocol set. Handshaking and [Admission] callbacks run without holding stack
// locks, and coexisting libp2p views are released via
// [transport.Conn.ReleaseLibp2p] only after commit succeeds.
//
// Calling [Peer.Stop] closes only that protocol's route and resets its queued
// streams; it never closes the physical QUIC connection. Use [Stack.Disconnect]
// to close a connection by [ConnID].
//
// Shut down consumer-first: stop protocol consumers, cancel [Serve], call
// [Stack.Close], call [transport.Endpoint.Close], and close the underlying
// [net.PacketConn]. Calling [Stack.Close] before consumers also unblocks
// [Registration.AcceptPeer] and peer operations and joins all stack goroutines.
package ethp2p
