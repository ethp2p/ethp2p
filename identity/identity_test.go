package identity

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"testing"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	"google.golang.org/protobuf/encoding/protowire"
)

func testKey(t *testing.T) *PrivKey {
	t.Helper()
	key, err := GenPrivKey()
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func TestSignerVerifierCommitment(t *testing.T) {
	secret := make([]byte, 32)
	secret[31] = 1
	key, err := ParsePrivKey(secret)
	if err != nil {
		t.Fatal(err)
	}
	signer := key.Signer()
	pub := signer.Public()
	decoded, err := UnmarshalVerifier(pub.Marshal())
	if err != nil {
		t.Fatal(err)
	}
	for _, scheme := range []Scheme{key.Scheme(), signer.Scheme(), pub.Scheme(), decoded.Scheme()} {
		if scheme != SchemeSecp256k1 {
			t.Fatalf("scheme = %d, want secp256k1", scheme)
		}
	}
	// Keccak-256 of 0x01 followed by the compressed secp256k1 generator.
	const want = "629ff94cc81cefb42963e6c59088d741bf98d74febcee7584967c4fe841b6e0c"
	commitment := pub.Commitment()
	if hex.EncodeToString(commitment[:]) != want || decoded.Commitment() != commitment {
		t.Fatalf("commitment = %x, decoded = %x, want %s", commitment, decoded.Commitment(), want)
	}
	pinned := PeerIDFromCommitment(pub.Scheme(), commitment)
	wantID := PeerID(append([]byte{0, 33, 1}, commitment[:]...))
	if pinned != wantID || pinned == pub.PeerID() || pinned == PeerIDFromCommitment(2, commitment) {
		t.Fatalf("unexpected commitment peer ID %x", pinned)
	}
	if decoded.PeerID() != key.Public().PeerID() {
		t.Fatal("verifier changed the libp2p peer ID")
	}
	msg := []byte("identity verifier")
	sig := signer.Sign(msg)
	if !decoded.Verify(msg, sig) || decoded.Verify([]byte("tampered"), sig) {
		t.Fatal("verifier did not distinguish valid and tampered messages")
	}
	if _, err := UnmarshalVerifier([]byte{8, 1, 18, 1, 1}); !errors.Is(err, ErrUnsupportedKey) {
		t.Fatalf("unknown verifier scheme: %v", err)
	}
	if _, err := UnmarshalVerifier([]byte{0xff}); err == nil {
		t.Fatal("accepted malformed verifier")
	}
}

func TestParsePrivKeyRoundTripsAndRejectsNonCanonicalScalars(t *testing.T) {
	key := testKey(t)
	parsed, err := ParsePrivKey(key.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if !parsed.Public().Equal(key.Public()) {
		t.Fatal("parsed key differs from the original")
	}
	order := secp256k1.Params().N.FillBytes(make([]byte, 32))
	for name, secret := range map[string][]byte{
		"zero":        make([]byte, 32),
		"group order": order,
		"short":       key.Bytes()[:31],
		"long":        append(key.Bytes(), 0),
	} {
		if _, err := ParsePrivKey(secret); !errors.Is(err, ErrInvalidKey) {
			t.Errorf("ParsePrivKey(%s) = %v, want ErrInvalidKey", name, err)
		}
	}
}

func TestPubKeyEncodingsRoundTrip(t *testing.T) {
	pub := testKey(t).Public()
	fromBytes, err := ParsePubKey(pub.Bytes())
	if err != nil || !fromBytes.Equal(pub) {
		t.Fatalf("ParsePubKey round trip: equal=%t err=%v", err == nil && fromBytes.Equal(pub), err)
	}
	fromWire, err := UnmarshalPubKey(pub.Marshal())
	if err != nil || !fromWire.Equal(pub) {
		t.Fatalf("UnmarshalPubKey round trip: equal=%t err=%v", err == nil && fromWire.Equal(pub), err)
	}
	uncompressed := pub.key.SerializeUncompressed()
	if _, err := ParsePubKey(uncompressed); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("ParsePubKey(uncompressed) = %v, want ErrInvalidKey", err)
	}
}

func TestUnmarshalPubKeyRejectsOtherKeyTypes(t *testing.T) {
	const ed25519KeyType = 1
	wire := protowire.AppendTag(nil, 1, protowire.VarintType)
	wire = protowire.AppendVarint(wire, ed25519KeyType)
	wire = protowire.AppendTag(wire, 2, protowire.BytesType)
	wire = protowire.AppendBytes(wire, bytes.Repeat([]byte{1}, 32))
	if _, err := UnmarshalPubKey(wire); !errors.Is(err, ErrUnsupportedKey) {
		t.Fatalf("UnmarshalPubKey(ed25519) = %v, want ErrUnsupportedKey", err)
	}
	if _, err := UnmarshalPubKey([]byte{0xff}); err == nil {
		t.Fatal("UnmarshalPubKey accepted a truncated message")
	}
}

func TestUnmarshalPubKeyRejectsUncompressedData(t *testing.T) {
	pub := testKey(t).Public()
	wire := protowire.AppendTag(nil, 1, protowire.VarintType)
	wire = protowire.AppendVarint(wire, secp256k1KeyType)
	wire = protowire.AppendTag(wire, 2, protowire.BytesType)
	wire = protowire.AppendBytes(wire, pub.key.SerializeUncompressed())
	if _, err := UnmarshalPubKey(wire); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("UnmarshalPubKey(65-byte Data) = %v, want ErrInvalidKey", err)
	}
}

func TestSignaturesVerifyOnlyUnderTheirScheme(t *testing.T) {
	key := testKey(t)
	message := []byte("message")
	hash := sha256.Sum256(message)
	der, compact := key.Sign(message), key.SignHash(hash[:])
	if !key.Public().Verify(message, der) || !key.Public().VerifyHash(hash[:], compact) {
		t.Fatal("valid signatures rejected")
	}
	if key.Public().Verify(message, compact) || key.Public().VerifyHash(hash[:], der) {
		t.Fatal("a signature verified under the other scheme")
	}
	if testKey(t).Public().Verify(message, der) {
		t.Fatal("another key verified the signature")
	}
}

func TestVerifyHashRejectsHighS(t *testing.T) {
	key := testKey(t)
	hash := sha256.Sum256([]byte("message"))
	signature := key.SignHash(hash[:])
	var s secp256k1.ModNScalar
	s.SetByteSlice(signature[32:])
	s.Negate()
	highS := s.Bytes()
	malleated := append(bytes.Clone(signature[:32]), highS[:]...)
	if key.Public().VerifyHash(hash[:], malleated) {
		t.Fatal("VerifyHash accepted the high-S form of a valid signature")
	}
}
