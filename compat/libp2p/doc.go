// Package libp2p adapts [transport.Libp2pTransport] from ethp2p directly to
// upstream go-libp2p's [core/transport.Transport] interface without quicreuse or
// a forked go-libp2p dependency.
//
// Call [NewEndpoint] to construct a shared QUIC endpoint and matching go-libp2p
// [libp2p.Option], or pass [NewTransport] with an endpoint's
// [transport.Libp2pTransport] into libp2p.Transport(...) to run stock go-libp2p
// alongside ethp2p over a shared UDP socket and shared QUIC connections.
package libp2p
