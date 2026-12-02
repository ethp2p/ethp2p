package sim

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/stretchr/testify/require"
)

func TestScenarioConfigValidation(t *testing.T) {
	tests := []struct {
		name      string
		yaml      string
		wantRelay broadcast.RelayMode
		wantErr   bool
	}{
		{
			name: "RS default VerifiedCutThrough",
			yaml: `
simulation: { driver: simnet }
strategy: { name: RS, data_shards: 16, parity_shards: 16 }
workload: { num_messages: 1, message_size: 1024 }
`,
			wantRelay: broadcast.VerifiedCutThrough,
		},
		{
			name: "RS explicit AfterValidation",
			yaml: `
simulation: { driver: simnet }
strategy: { name: RS, relay_mode: AfterValidation, data_shards: 8, parity_shards: 4, forward_multiplier: 2 }
workload: { num_messages: 1, message_size: 1024 }
`,
			wantRelay: broadcast.AfterValidation,
		},
		{
			name: "Whole default AfterValidation",
			yaml: `
simulation: { driver: simnet }
strategy: { name: Whole }
workload: { num_messages: 1, message_size: 1024 }
`,
			wantRelay: broadcast.AfterValidation,
		},
		{
			name: "gossipsub",
			yaml: `
simulation: { driver: simnet }
strategy: { name: gossipsub }
workload: { num_messages: 1, message_size: 1024 }
`,
		},
		{
			name: "invalid relay_mode",
			yaml: `
simulation: { driver: simnet }
strategy: { name: RS, relay_mode: Bogus }
`,
			wantErr: true,
		},
		{
			name: "invalid strategy",
			yaml: `
simulation: { driver: simnet }
strategy: { name: RLNC }
`,
			wantErr: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "run.yaml")
			require.NoError(t, os.WriteFile(path, []byte(tc.yaml), 0o600))
			rc, err := LoadRunConfig(path)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			if rc.Strategy.Name == "RS" || rc.Strategy.Name == "Whole" {
				relay, err := rc.Strategy.ParseRelayMode()
				require.NoError(t, err)
				require.Equal(t, tc.wantRelay, relay)
			}
		})
	}
}

func TestNetwork(t *testing.T) {
	tests := []Topology{
		{
			Nodes: []NodeSpec{
				{Num: 0, UploadBWMbps: 50, DownloadBWMbps: 50},
				{Num: 1, UploadBWMbps: 50, DownloadBWMbps: 50},
			},
			Edges: []EdgeSpec{
				{Source: 0, Target: 1, LatencyMs: 50},
			},
		},
		{
			Nodes: []NodeSpec{
				{Num: 0, UploadBWMbps: 50, DownloadBWMbps: 50},
				{Num: 1, UploadBWMbps: 50, DownloadBWMbps: 50},
				{Num: 2, UploadBWMbps: 50, DownloadBWMbps: 50},
				{Num: 3, UploadBWMbps: 50, DownloadBWMbps: 50},
				{Num: 4, UploadBWMbps: 50, DownloadBWMbps: 50},
				{Num: 5, UploadBWMbps: 50, DownloadBWMbps: 50},
			},
			Edges: []EdgeSpec{
				{Source: 0, Target: 1, LatencyMs: 50},
				{Source: 0, Target: 4, LatencyMs: 50},
				{Source: 1, Target: 2, LatencyMs: 50},
				{Source: 1, Target: 4, LatencyMs: 50},
				{Source: 2, Target: 1, LatencyMs: 50},
				{Source: 2, Target: 3, LatencyMs: 50},
				{Source: 3, Target: 2, LatencyMs: 50},
				{Source: 3, Target: 4, LatencyMs: 50},
				{Source: 4, Target: 1, LatencyMs: 50},
				{Source: 4, Target: 0, LatencyMs: 50},
				{Source: 4, Target: 5, LatencyMs: 50},
				{Source: 5, Target: 4, LatencyMs: 50},
			},
		},
	}
	for i, tt := range tests {
		nets := []struct {
			Name     string
			Scenario *Scenario
		}{
			{
				Name: "RS",
				Scenario: &Scenario{
					NumMessages: 1,
					MessageSize: 10 * 1024,
					Driver: &SimnetDriver{
						Strategy: Strategy{
							Name:         "RS",
							RelayMode:    "VerifiedCutThrough",
							DataShards:   16,
							ParityShards: 16,
						},
						Topology: tt,
					},
				},
			},
			{
				Name: "RS_AfterValidation",
				Scenario: &Scenario{
					NumMessages: 5,
					MessageSize: 10 * 1024,
					Driver: &SimnetDriver{
						Strategy: Strategy{
							Name:         "RS",
							RelayMode:    "AfterValidation",
							DataShards:   16,
							ParityShards: 16,
						},
						Topology: tt,
					},
				},
			},
			{
				Name: "Whole",
				Scenario: &Scenario{
					NumMessages: 5,
					MessageSize: 10 * 1024,
					Driver: &SimnetDriver{
						Strategy: Strategy{
							Name:      "Whole",
							RelayMode: "AfterValidation",
						},
						Topology: tt,
					},
				},
			},
			{
				Name: "Gossipsub",
				Scenario: &Scenario{
					NumMessages: 30,
					MessageSize: 10 * 1024,
					Driver: &SimnetDriver{
						Strategy: Strategy{Name: "gossipsub"},
						Topology: tt,
					},
				},
			},
		}
		for _, ns := range nets {
			t.Run(fmt.Sprintf("%s-%d", ns.Name, i), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					defer ns.Scenario.Close()
					ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
					defer cancel()
					stats, err := RunSimnetScenario(ctx, ns.Scenario, 5*time.Second)
					require.NoError(t, err)
					require.Len(t, stats.ReceivedMessages, len(tt.Nodes)-1)
					for nn, received := range stats.ReceivedMessages {
						require.Len(t, received, ns.Scenario.NumMessages)
						for mid := range received {
							require.Contains(t, stats.PublishedMessages, mid,
								"node %d received unknown message %s", nn, mid)
						}
					}
				})
			})
		}
	}
}
