package transport

import (
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"fmt"
	"slices"

	"github.com/ethp2p/ethp2p/identity"
)

const (
	// AlpnEthp2pPrefix negotiates dual/native ethp2p with 0x13 bidi prefix routing.
	AlpnEthp2pPrefix = "ethp2p_0p"
	// AlpnEthp2pDir negotiates dual/native ethp2p with direction-partitioned streams.
	AlpnEthp2pDir = "ethp2p_0d"
	// AlpnLibp2p negotiates plain stock go-libp2p only.
	AlpnLibp2p = "libp2p"
)

type signedKey struct {
	PubKey    []byte
	Signature []byte
}

type handshaker struct {
	peerID identity.PeerID
	config tls.Config
}

type remoteIdentitySlot struct {
	pubKey *identity.PubKey
	err    error
}

type remoteIdentityContextKey struct{}

func newHandshaker(key *identity.PrivKey) (*handshaker, error) {
	cert, err := issueCertificate(key)
	if err != nil {
		return nil, err
	}
	return &handshaker{
		peerID: key.Public().PeerID(),
		config: tls.Config{
			MinVersion:             tls.VersionTLS13,
			InsecureSkipVerify:     true,
			ClientAuth:             tls.RequireAnyClientCert,
			Certificates:           []tls.Certificate{*cert},
			SessionTicketsDisabled: true,
		},
	}, nil
}

func (h *handshaker) serverConfig(alpnFunc func() []string) *tls.Config {
	return &tls.Config{
		NextProtos: alpnFunc(),
		GetConfigForClient: func(info *tls.ClientHelloInfo) (*tls.Config, error) {
			slot := info.Context().Value(remoteIdentityContextKey{}).(*remoteIdentitySlot)
			return h.connConfig(slot, "", alpnFunc()), nil
		},
	}
}

func (h *handshaker) connConfig(slot *remoteIdentitySlot, expect identity.PeerID, protos []string) *tls.Config {
	cfg := h.config.Clone()
	cfg.NextProtos = slices.Clone(protos)
	cfg.VerifyPeerCertificate = func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
		key, err := authenticateRaw(rawCerts)
		if err != nil {
			return err
		}
		if actual := key.PeerID(); expect != "" && expect != actual {
			return fmt.Errorf("peer ID mismatch: expected %x, actual %x", []byte(expect), []byte(actual))
		}
		slot.pubKey = key
		return nil
	}
	return cfg
}

// libp2pDialConfig clones tlsConf for an outbound libp2p dial, advertising protos
// while running tlsConf's existing verifier and populating slot for ethp2p upgrades.
// Slot errors are checked only when an ethp2p ALPN is negotiated so legacy peers
// using non-secp256k1 keys remain dialable over AlpnLibp2p.
func libp2pDialConfig(tlsConf *tls.Config, slot *remoteIdentitySlot, protos []string) *tls.Config {
	cfg := tlsConf.Clone()
	cfg.NextProtos = slices.Clone(protos)
	origVerify := cfg.VerifyPeerCertificate
	cfg.VerifyPeerCertificate = func(rawCerts [][]byte, verifiedChains [][]*x509.Certificate) error {
		if origVerify != nil {
			if err := origVerify(rawCerts, verifiedChains); err != nil {
				return err
			}
		}
		slot.pubKey, slot.err = authenticateRaw(rawCerts)
		return nil
	}
	return cfg
}

func authenticateRaw(rawCerts [][]byte) (*identity.PubKey, error) {
	if len(rawCerts) != 1 {
		return nil, errCertChain
	}
	cert, err := x509.ParseCertificate(rawCerts[0])
	if err != nil {
		return nil, err
	}
	idx := slices.IndexFunc(cert.Extensions, func(ext pkix.Extension) bool {
		return ext.Id.Equal(certLibp2pPubkeyExt)
	})
	if idx < 0 {
		return nil, errNoKeyExtension
	}
	keyExt := cert.Extensions[idx]

	verifying := *cert
	verifying.UnhandledCriticalExtensions = slices.DeleteFunc(
		slices.Clone(cert.UnhandledCriticalExtensions),
		func(oid asn1.ObjectIdentifier) bool { return oid.Equal(keyExt.Id) },
	)
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	if _, err := verifying.Verify(x509.VerifyOptions{Roots: pool}); err != nil {
		return nil, fmt.Errorf("certificate verification failed: %w", err)
	}
	var binding signedKey
	if _, err := asn1.Unmarshal(keyExt.Value, &binding); err != nil {
		return nil, fmt.Errorf("unmarshal signed key: %w", err)
	}
	key, err := identity.UnmarshalPubKey(binding.PubKey)
	if err != nil {
		return nil, fmt.Errorf("unmarshal identity key: %w", err)
	}
	certKey, err := x509.MarshalPKIXPublicKey(cert.PublicKey)
	if err != nil {
		return nil, err
	}
	if !key.Verify(append([]byte(certLibp2pPubkeyDst), certKey...), binding.Signature) {
		return nil, errInvalidSig
	}
	return key, nil
}
