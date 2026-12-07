package transport

import (
	"bytes"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"errors"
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
	peerID identity.PeerID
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

func selectALPN(serverProtos, clientProtos []string) string {
	for _, s := range serverProtos {
		if slices.Contains(clientProtos, s) {
			return s
		}
	}
	return ""
}

func (h *handshaker) serverConfig(alpnFunc func() []string, kex KeyExchange) *tls.Config {
	return &tls.Config{
		NextProtos: alpnFunc(),
		GetConfigForClient: func(info *tls.ClientHelloInfo) (*tls.Config, error) {
			slot := info.Context().Value(remoteIdentityContextKey{}).(*remoteIdentitySlot)
			protos := alpnFunc()
			alpn := selectALPN(protos, info.SupportedProtos)
			cfg := h.connConfig(slot, "", protos, alpn == AlpnLibp2p)
			if _, native := profileFromALPN(alpn); native {
				kex.configureTLS(cfg, false)
			}
			return cfg, nil
		},
	}
}

// configureTLS sets policy on a per-connection config that can negotiate native
// ethp2p. A mixed client has to send its key shares before it knows the ALPN.
func (k KeyExchange) configureTLS(cfg *tls.Config, mixed bool) {
	switch k {
	case KEXDefault:
		return
	case KEXClassicalX25519:
		cfg.CurvePreferences = []tls.CurveID{tls.X25519}
	case KEXHybridX25519MLKEM:
		cfg.CurvePreferences = []tls.CurveID{tls.X25519MLKEM768, tls.X25519}
	case KEXRequireHybrid:
		if !mixed {
			cfg.CurvePreferences = []tls.CurveID{tls.X25519MLKEM768}
		} else {
			cfg.CurvePreferences = mixedHybridCurves(cfg.CurvePreferences)
		}
		verify := cfg.VerifyConnection
		cfg.VerifyConnection = func(state tls.ConnectionState) error {
			if _, native := profileFromALPN(state.NegotiatedProtocol); native && state.CurveID != tls.X25519MLKEM768 {
				return fmt.Errorf("X25519MLKEM768 required for %s, negotiated %s", state.NegotiatedProtocol, state.CurveID)
			}
			if verify != nil {
				return verify(state)
			}
			return nil
		}
	default:
		panic("transport: unknown key exchange policy")
	}
}

func mixedHybridCurves(curves []tls.CurveID) []tls.CurveID {
	if len(curves) == 0 {
		// Keep Go 1.27's default groups available for plain libp2p, even
		// when GODEBUG disables TLS's default hybrid offer.
		return []tls.CurveID{
			tls.X25519MLKEM768, tls.SecP256r1MLKEM768, tls.SecP384r1MLKEM1024,
			tls.X25519, tls.CurveP256, tls.CurveP384, tls.CurveP521,
		}
	}
	if slices.Contains(curves, tls.X25519MLKEM768) {
		return curves
	}
	return append(slices.Clone(curves), tls.X25519MLKEM768)
}

func (h *handshaker) connConfig(slot *remoteIdentitySlot, expect identity.PeerID, protos []string, allowAnyLibp2p bool) *tls.Config {
	cfg := h.config.Clone()
	cfg.NextProtos = slices.Clone(protos)
	cfg.VerifyPeerCertificate = func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
		key, peerID, err := authenticateCert(rawCerts, allowAnyLibp2p)
		if err != nil {
			return err
		}
		if expect != "" && peerID != expect {
			return fmt.Errorf("peer ID mismatch: expected %x, actual %x", []byte(expect), []byte(peerID))
		}
		slot.pubKey = key
		slot.peerID = peerID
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
	cfg.SessionTicketsDisabled = true
	cfg.NextProtos = slices.Clone(protos)
	origVerify := cfg.VerifyPeerCertificate
	cfg.VerifyPeerCertificate = func(rawCerts [][]byte, verifiedChains [][]*x509.Certificate) error {
		if origVerify != nil {
			if err := origVerify(rawCerts, verifiedChains); err != nil {
				return err
			}
		}
		slot.pubKey, slot.peerID, slot.err = authenticateCert(rawCerts, false)
		return nil
	}
	return cfg
}

var ed25519ProtoPrefix = []byte{0x08, 0x01, 0x12, 0x20}

func authenticateCert(rawCerts [][]byte, allowAnyLibp2p bool) (*identity.PubKey, identity.PeerID, error) {
	if len(rawCerts) != 1 {
		return nil, "", errCertChain
	}
	cert, err := x509.ParseCertificate(rawCerts[0])
	if err != nil {
		return nil, "", err
	}
	idx := slices.IndexFunc(cert.Extensions, func(ext pkix.Extension) bool {
		return ext.Id.Equal(certLibp2pPubkeyExt)
	})
	if idx < 0 {
		return nil, "", errNoKeyExtension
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
		return nil, "", fmt.Errorf("certificate verification failed: %w", err)
	}
	var binding signedKey
	if _, err := asn1.Unmarshal(keyExt.Value, &binding); err != nil {
		return nil, "", fmt.Errorf("unmarshal signed key: %w", err)
	}
	certKey, err := x509.MarshalPKIXPublicKey(cert.PublicKey)
	if err != nil {
		return nil, "", err
	}
	msg := append([]byte(certLibp2pPubkeyDst), certKey...)
	key, err := identity.UnmarshalPubKey(binding.PubKey)
	if err == nil {
		if !key.Verify(msg, binding.Signature) {
			return nil, "", errInvalidSig
		}
		return key, key.PeerID(), nil
	}
	if !allowAnyLibp2p || !errors.Is(err, identity.ErrUnsupportedKey) {
		return nil, "", fmt.Errorf("unmarshal identity key: %w", err)
	}
	// Stock go-libp2p plain AlpnLibp2p peer with a non-secp256k1 identity.
	if rawKey, ok := bytes.CutPrefix(binding.PubKey, ed25519ProtoPrefix); ok && len(rawKey) == ed25519.PublicKeySize {
		edPub := ed25519.PublicKey(rawKey)
		if !ed25519.Verify(edPub, msg, binding.Signature) {
			return nil, "", errInvalidSig
		}
		pid := make([]byte, 0, 2+len(binding.PubKey))
		pid = append(pid, 0x00, byte(len(binding.PubKey)))
		pid = append(pid, binding.PubKey...)
		return nil, identity.PeerID(pid), nil
	}
	return nil, "", fmt.Errorf("unmarshal identity key: %w", err)
}
