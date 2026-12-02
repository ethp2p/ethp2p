// package sim is a network simulation harness for broadcast strategies. It
// drives the production ethp2p stack rather than a private transport, so
// measured behaviour reflects the real protocol.
package sim

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math/rand/v2"
	"net"
	"net/netip"
	"strings"

	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/enr"
	"github.com/ethp2p/ethp2p/identity"
)

// nodeRecord derives the simulation identity and advertises its bound endpoint.
// Shadow processes can reconstruct a peer's record from its node number.
func nodeRecord(nodeNum int, addr net.Addr) (*enr.Record, error) {
	key, _, err := nodeIdentity(nodeNum)
	if err != nil {
		return nil, err
	}
	endpoint, err := netip.ParseAddrPort(addr.String())
	if err != nil {
		return nil, err
	}
	endpoint = netip.AddrPortFrom(endpoint.Addr().Unmap(), endpoint.Port())
	return enr.Sign(key, 1, enr.EndpointEntries(endpoint)...)
}

// nodeIdentity returns the transport identity for a simulation node. Deriving it
// from the node number keeps experiments reproducible and lets a run predict
// every peer ID before any node starts, which the trace header needs.
//
// Outside simulation an identity is generated randomly and kept secret; this
// determinism is a property of the harness, not of ethp2p.
func nodeIdentity(nodeNum int) (*identity.PrivKey, identity.PeerID, error) {
	var seed [32]byte
	binary.BigEndian.PutUint64(seed[:], uint64(nodeNum))
	secret := make([]byte, 32)
	_, _ = rand.NewChaCha8(seed).Read(secret) // ChaCha8.Read never fails.
	key, err := identity.ParsePrivKey(secret)
	if err != nil {
		return nil, "", fmt.Errorf("derive identity for node %d: %w", nodeNum, err)
	}
	return key, key.Public().PeerID(), nil
}

// objectIDFromMessageID maps a simulation message ID (such as "msg-0") to a
// 32-byte broadcast.ObjectID. Printable ASCII IDs up to 32 bytes are stored
// verbatim (zero-padded) so independent Shadow processes recover the original
// message ID without shared state; longer IDs fall back to SHA-256.
func objectIDFromMessageID(messageID string) broadcast.ObjectID {
	var id broadcast.ObjectID
	if len(messageID) <= len(id) && !strings.ContainsRune(messageID, 0) {
		copy(id[:], messageID)
		return id
	}
	return sha256.Sum256([]byte(messageID))
}

// messageIDFromObjectID recovers the simulation message ID from a
// broadcast.ObjectID, falling back to hex encoding for binary IDs.
func messageIDFromObjectID(id broadcast.ObjectID) string {
	trimmed := bytes.TrimRight(id[:], "\x00")
	if len(trimmed) > 0 && isPrintableASCII(trimmed) {
		return string(trimmed)
	}
	return hex.EncodeToString(id[:])
}

func isPrintableASCII(b []byte) bool {
	for _, c := range b {
		if c < 0x20 || c > 0x7e {
			return false
		}
	}
	return true
}
