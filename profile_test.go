package ethp2p_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/ethp2p/ethp2p"
	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/broadcast/rs"
	"github.com/ethp2p/ethp2p/identity"
	"github.com/ethp2p/ethp2p/transport"
)

func TestProfileBroadcast(t *testing.T) {
	for _, tt := range []struct {
		name   string
		regime ethp2p.Regime
		kex    transport.KeyExchange
		params []byte
	}{
		{"classical", ethp2p.RegimeClassical, transport.KEXHybridX25519MLKEM, []byte{0, 2, 0, 3}},
		{"pqai", ethp2p.RegimePQAI, transport.KEXRequireHybrid, []byte{0, 2, 0, 3, 1}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			profile := ethp2p.ProfileFor(tt.regime)
			if profile.Regime() != tt.regime || profile.TransportConfig(transport.Interop()).KeyExchange() != tt.kex {
				t.Fatal("profile mapped to the wrong regime or transport policy")
			}
			client, tx, _ := newProfileNode(t, profile)
			server, rx, addr := newProfileNode(t, profile)
			accepted := make(chan error, 1)
			go func() {
				_, err := server.Accept(ctx, nil)
				accepted <- err
			}()
			_, err := client.Dial(ctx, addr, server.PeerID())
			if err != nil {
				cancel()
			}
			if acceptErr := <-accepted; err != nil || acceptErr != nil {
				t.Fatalf("dial=%v accept=%v", err, acceptErr)
			}

			data := []byte("same client code across Ethereum regimes")
			id := sha256.Sum256(data)
			if err := tx.Publish(ctx, broadcast.Object{ID: id, Data: data}, broadcast.PublishOptions{
				Attest: func(_ context.Context, m broadcast.Manifest) ([]byte, error) {
					if !bytes.Equal(m.Params, tt.params) {
						t.Errorf("wire params = %x, want %x", m.Params, tt.params)
					}
					return nil, nil
				},
			}); err != nil {
				t.Fatal(err)
			}
			delivery, err := rx.Receive(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if delivery.ID != id || !bytes.Equal(delivery.Data, data) {
				t.Fatalf("received %x %q, want %x %q", delivery.ID, delivery.Data, id, data)
			}
			if err := delivery.Accept(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func newProfileNode(t *testing.T, profile ethp2p.Profile) (*ethp2p.Stack, *broadcast.Topic, netip.AddrPort) {
	t.Helper()
	key, err := identity.GenPrivKey()
	if err != nil {
		t.Fatal(err)
	}
	pc, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pc.Close() })
	ep, err := transport.NewEndpoint(key, pc, profile.TransportConfig(transport.Interop()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ep.Close() })
	if err := ep.Start(); err != nil {
		t.Fatal(err)
	}
	stack, err := ethp2p.NewStack(ep, ethp2p.Config{PrivKey: key})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stack.Close() })
	engine, err := broadcast.New(stack, broadcast.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = engine.Close() })
	cfg := rs.Config{DataShards: 2, ParityShards: 1, ForwardMultiplier: 1}
	scheme, err := rs.NewScheme(cfg.WithProfile(profile))
	if err != nil {
		t.Fatal(err)
	}
	topic, err := engine.Join("profile", broadcast.TopicConfig{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	return stack, topic, pc.LocalAddr().(*net.UDPAddr).AddrPort()
}
