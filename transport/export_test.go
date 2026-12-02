package transport

// ConfigWithIncomingUniStreams returns the Interop config with its incoming
// unidirectional stream limit set to limit.
func ConfigWithIncomingUniStreams(limit int64) Config {
	p := Interop()
	p.maxIncomingUniStreams = limit
	return p
}

// PendingEthp2p reports queued ethp2p connection views for external tests.
func PendingEthp2p(t *Endpoint) int { return len(t.ethQ) }

// QueuedLibp2pStreams reports the classified streams a shared connection's
// libp2p view holds for AcceptStream.
func QueuedLibp2pStreams(conn Libp2pConn) int {
	q := (*Conn)(conn.(*libp2pConn)).dual.libp2pStreams
	if q == nil {
		return 0
	}
	return q.Len()
}
