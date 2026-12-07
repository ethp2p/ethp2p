package transport

import (
	"slices"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/qlog"
)

// Profile selects the ethp2p ALPN and bidirectional stream multiplexing mode.
type Profile uint8

const (
	// ProfilePrefix negotiates AlpnEthp2pPrefix ("ethp2p_0p"), classifying
	// bidirectional streams in dual mode by their leading byte (0x13 = libp2p).
	ProfilePrefix Profile = iota
	// ProfileDirection negotiates AlpnEthp2pDir ("ethp2p_0d"), routing all
	// unidirectional streams to ethp2p and all bidirectional streams to libp2p.
	ProfileDirection
)

var profileALPNs = [...]string{
	ProfilePrefix:    AlpnEthp2pPrefix,
	ProfileDirection: AlpnEthp2pDir,
}

func (p Profile) alpn() string {
	if int(p) < len(profileALPNs) {
		return profileALPNs[p]
	}
	return ""
}

func profileFromALPN(alpn string) (Profile, bool) {
	if i := slices.Index(profileALPNs[:], alpn); i >= 0 {
		return Profile(i), true
	}
	return 0, false
}

// KeyExchange selects the TLS key exchange policy for native connections.
type KeyExchange uint8

const (
	// KEXDefault uses the TLS configuration's existing key exchange policy.
	KEXDefault KeyExchange = iota
	// KEXClassicalX25519 uses classical X25519.
	KEXClassicalX25519
	// KEXHybridX25519MLKEM offers X25519MLKEM768 with X25519 fallback.
	KEXHybridX25519MLKEM
	// KEXRequireHybrid requires X25519MLKEM768 on native ethp2p ALPNs.
	KEXRequireHybrid
)

// Config is the deployment-level QUIC and ALPN policy for an [Endpoint].
// Construct one with [Interop] or [Shadow] and refine with builder methods.
type Config struct {
	quic            quic.Config
	classifyTimeout time.Duration
	profiles        []Profile
	keyExchange     KeyExchange
}

// Interop returns the default production config for interoperating with ethp2p
// and stock go-libp2p peers.
func Interop() Config {
	return Config{
		quic: quic.Config{
			MaxIncomingStreams:         256,
			MaxIncomingUniStreams:      256,
			MaxStreamReceiveWindow:     10 << 20,
			MaxConnectionReceiveWindow: 15 << 20,
			KeepAlivePeriod:            15 * time.Second,
		},
		classifyTimeout: defaultClassifyTimeout,
	}
}

// Shadow returns the config for Shadow network simulation, disabling PMTUD,
// raising stream limits, and enabling qlog tracing via QLOGDIR.
func Shadow() Config {
	return Config{
		quic: quic.Config{
			MaxIncomingStreams:      16384,
			MaxIncomingUniStreams:   16384,
			MaxIdleTimeout:          365 * 24 * time.Hour,
			DisablePathMTUDiscovery: true,
			Tracer:                  qlog.DefaultConnectionTracer,
		},
		classifyTimeout: defaultClassifyTimeout,
	}
}

// WithProfiles returns a copy of c advertising profiles in preference order.
// Unknown values are ignored; an empty list restores the default preference.
func (c Config) WithProfiles(profiles ...Profile) Config {
	var clean []Profile
	for _, p := range profiles {
		if p.alpn() != "" && !slices.Contains(clean, p) {
			clean = append(clean, p)
		}
	}
	c.profiles = clean
	return c
}

// WithClassifyTimeout returns a copy of c with the bidirectional header
// classification deadline set to d (used only on [ProfilePrefix] connections).
func (c Config) WithClassifyTimeout(d time.Duration) Config {
	c.classifyTimeout = d
	return c
}

// WithKeyExchange returns a copy of c with the given native TLS policy.
func (c Config) WithKeyExchange(kex KeyExchange) Config {
	c.keyExchange = kex
	return c
}

// KeyExchange returns the configured TLS key exchange policy.
func (c Config) KeyExchange() KeyExchange { return c.keyExchange }

// Profiles returns a copy of the configured ALPN profile preference order.
func (c Config) Profiles() []Profile {
	if len(c.profiles) == 0 {
		return []Profile{ProfilePrefix, ProfileDirection}
	}
	return slices.Clone(c.profiles)
}

func (c Config) ethALPNs() []string {
	profiles := c.Profiles()
	out := make([]string, len(profiles))
	for i, p := range profiles {
		out[i] = p.alpn()
	}
	return out
}

func (c Config) quicConfig() *quic.Config {
	q := c.quic
	q.Versions = []quic.Version{quic.Version1}
	q.EnableDatagrams = true
	q.EnableStreamResetPartialDelivery = true
	return &q
}
