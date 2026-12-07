package transport

import (
	"crypto/tls"
	"errors"
	"strings"
	"testing"

	"github.com/quic-go/quic-go"
)

func TestKeyExchange(t *testing.T) {
	t.Setenv("GODEBUG", "tlsmlkem=0")
	for _, tt := range []struct {
		name        string
		dial, serve KeyExchange
		dual        bool
		want        tls.CurveID
	}{
		{"default control", KEXDefault, KEXDefault, true, tls.X25519},
		{"hybrid", KEXHybridX25519MLKEM, KEXHybridX25519MLKEM, false, tls.X25519MLKEM768},
		{"required", KEXRequireHybrid, KEXRequireHybrid, false, tls.X25519MLKEM768},
		{"required to hybrid", KEXRequireHybrid, KEXHybridX25519MLKEM, true, tls.X25519MLKEM768},
		{"hybrid to required", KEXHybridX25519MLKEM, KEXRequireHybrid, true, tls.X25519MLKEM768},
		{"opportunistic fallback", KEXHybridX25519MLKEM, KEXClassicalX25519, false, tls.X25519},
		{"required dial rejects classical", KEXRequireHybrid, KEXClassicalX25519, true, 0},
		{"required accept rejects classical", KEXClassicalX25519, KEXRequireHybrid, true, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := testCtx(t)
			client := newTestNode(t, Interop().WithKeyExchange(tt.dial), tt.dual)
			server := newTestNode(t, Interop().WithKeyExchange(tt.serve), tt.dual)
			out, err := client.ep.Dial(ctx, server.ep.Addr(), server.ep.PeerID())
			if tt.want == 0 {
				tlsErr, ok := errors.AsType[*quic.TransportError](err)
				if out != nil || !ok || tlsErr.ErrorCode < 0x100 || tlsErr.ErrorCode > 0x1ff {
					t.Fatalf("Dial returned a connection: %t, error: %v, want a TLS handshake failure", out != nil, err)
				}
				if tt.dial == KEXRequireHybrid && !strings.Contains(err.Error(), "X25519MLKEM768 required") {
					t.Fatalf("Dial = %v, want native hybrid policy rejection", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			in, err := server.ep.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if out.KeyExchange() != tt.want || in.KeyExchange() != tt.want {
				t.Fatalf("dial=%v accept=%v, want %v", out.KeyExchange(), in.KeyExchange(), tt.want)
			}
			exchangeUni(t, ctx, out, in, []byte("native key exchange"))
		})
	}
}

func TestRequiredHybridLibp2p(t *testing.T) {
	t.Setenv("GODEBUG", "tlsmlkem=0")
	ctx := testCtx(t)
	required := newTestNode(t, Interop().WithKeyExchange(KEXRequireHybrid), true)
	classical := newTestNode(t, Interop().WithKeyExchange(KEXClassicalX25519), true)

	config, _ := required.clientTLS(classical.ep.PeerID())
	config.CurvePreferences = []tls.CurveID{tls.X25519}
	if _, err := required.lib.Dial(ctx, classical.ep.Addr(), config); err == nil ||
		!strings.Contains(err.Error(), "X25519MLKEM768 required") {
		t.Fatalf("upgraded libp2p dial = %v, want native hybrid policy rejection", err)
	}

	classical.ep.SetNativeAtCapacity(true)
	config.CurvePreferences = []tls.CurveID{tls.CurveP256}
	out, err := required.lib.Dial(ctx, classical.ep.Addr(), config)
	if err != nil {
		t.Fatal(err)
	}
	in, err := classical.ln.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, conn := range []Libp2pConn{out, in} {
		state := conn.ConnectionState().TLS
		if state.NegotiatedProtocol != AlpnLibp2p || state.CurveID != tls.CurveP256 {
			t.Fatalf("fallback ALPN=%q KEX=%v, want libp2p over P-256", state.NegotiatedProtocol, state.CurveID)
		}
	}

	classical.ep.SetNativeAtCapacity(false)
	required.ep.SetNativeAtCapacity(true)
	if _, err := classical.ep.Dial(ctx, required.ep.Addr(), required.ep.PeerID()); !errors.Is(err, ErrDialLegacyPeer) {
		t.Fatalf("Dial = %v, want plain libp2p fallback", err)
	}
	in, err = required.ln.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if state := in.ConnectionState().TLS; state.NegotiatedProtocol != AlpnLibp2p || state.CurveID != tls.X25519 {
		t.Fatalf("fallback ALPN=%q KEX=%v, want libp2p over X25519", state.NegotiatedProtocol, state.CurveID)
	}
}
