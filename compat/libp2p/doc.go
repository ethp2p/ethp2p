// Package libp2p adapts [transport.Libp2pTransport] from ethp2p directly to
// upstream go-libp2p's [core/transport.Transport] interface without quicreuse or
// a forked go-libp2p dependency.
//
// Pass [NewTransport] with an endpoint's [transport.Libp2pTransport] into
// libp2p.Transport(...) to run go-libp2p alongside ethp2p over a shared UDP
// socket and shared ethp2p_0 QUIC connections.
package libp2p
