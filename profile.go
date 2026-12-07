package ethp2p

import "github.com/ethp2p/ethp2p/transport"

// Regime selects the cryptographic policies for an Ethereum deployment.
type Regime uint8

const (
	// RegimeClassical allows classical TLS fallback and uses SHA-256 for RS.
	RegimeClassical Regime = iota
	// RegimePQAI requires hybrid TLS on native connections and uses Keccak-256 for RS.
	RegimePQAI
)

// Profile applies a regime's cryptographic policies to deployment configurations.
// Its zero value selects [RegimeClassical].
type Profile struct {
	regime Regime
}

// ProfileFor returns the profile for r. An unknown regime is a programming error.
func ProfileFor(r Regime) Profile {
	switch r {
	case RegimeClassical, RegimePQAI:
		return Profile{regime: r}
	default:
		panic("ethp2p: unknown regime")
	}
}

// Regime returns the regime selected by p.
func (p Profile) Regime() Regime { return p.regime }

// TransportConfig returns base with the regime's TLS key exchange policy.
func (p Profile) TransportConfig(base transport.Config) transport.Config {
	if p.regime == RegimePQAI {
		return base.WithKeyExchange(transport.KEXRequireHybrid)
	}
	return base.WithKeyExchange(transport.KEXHybridX25519MLKEM)
}

// PreferKeccak reports whether the regime selects Keccak-256 for RS Merkle hashing.
func (p Profile) PreferKeccak() bool { return p.regime == RegimePQAI }
