package transport

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/asn1"
	"math/big"
	"time"

	"github.com/ethp2p/ethp2p/identity"
)

const (
	// certLibp2pPubkeyDst is the domain-separation prefix from the libp2p TLS spec.
	certLibp2pPubkeyDst = "libp2p-tls-handshake:"
	// certValidityPeriod matches go-libp2p's 100-year ephemeral cert lifetime.
	certValidityPeriod = 100 * 365 * 24 * time.Hour
)

// certLibp2pPubkeyExt binds the secp256k1 identity key to the ephemeral TLS cert key.
var certLibp2pPubkeyExt = asn1.ObjectIdentifier{1, 3, 6, 1, 4, 1, 53594, 1, 1}

// issueCertificate creates an ephemeral self-signed P-256 X.509 certificate
// carrying the secp256k1 identity public key and signature in certLibp2pPubkeyExt.
func issueCertificate(key *identity.PrivKey) (*tls.Certificate, error) {
	certKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	certKeyPub, err := x509.MarshalPKIXPublicKey(certKey.Public())
	if err != nil {
		return nil, err
	}
	sig := key.Sign(append([]byte(certLibp2pPubkeyDst), certKeyPub...))
	value, err := asn1.Marshal(signedKey{PubKey: key.Public().Marshal(), Signature: sig})
	if err != nil {
		return nil, err
	}
	limit := big.NewInt(1 << 62)
	serial, err := rand.Int(rand.Reader, limit)
	if err != nil {
		return nil, err
	}
	subjectSerial, err := rand.Int(rand.Reader, limit)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	tmpl := &x509.Certificate{
		SerialNumber:    serial,
		NotBefore:       now.Add(-time.Hour),
		NotAfter:        now.Add(certValidityPeriod),
		Subject:         pkix.Name{SerialNumber: subjectSerial.String()},
		ExtraExtensions: []pkix.Extension{{Id: certLibp2pPubkeyExt, Value: value}},
	}
	certDER, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, certKey.Public(), certKey)
	if err != nil {
		return nil, err
	}
	return &tls.Certificate{Certificate: [][]byte{certDER}, PrivateKey: certKey}, nil
}
