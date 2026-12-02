package sim

import (
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"time"

	"github.com/ethp2p/ethp2p/broadcast"
	"github.com/ethp2p/ethp2p/broadcast/rs"
	"github.com/ethp2p/ethp2p/broadcast/whole"
	"gopkg.in/yaml.v3"
)

const (
	broadcastTopicID         = broadcast.TopicID("broadcast")
	defaultBroadcastServeTTL = 2 * time.Minute
	autoWarmupDrain          = 10 * time.Second
)

// RunConfig is the unified YAML configuration for a simulation run.
type RunConfig struct {
	Simulation SimulationConfig `yaml:"simulation"`
	Strategy   Strategy         `yaml:"strategy"`
	Workload   WorkloadConfig   `yaml:"workload"`
	Topology   TopologyConfig   `yaml:"topology"`
}

// TopologyConfig supports two mutually exclusive modes.
// Go only uses File; Generate is for the Python CLI.
type TopologyConfig struct {
	File     string            `yaml:"file,omitempty"`
	Generate *TopologyGenerate `yaml:"generate,omitempty"`
}

// TopologyGenerate holds parameters for Python-side topology generation.
type TopologyGenerate struct {
	NumNodes          int     `yaml:"num_nodes"`
	Degree            int     `yaml:"degree"`
	Type              string  `yaml:"type"`
	Seed              int     `yaml:"seed"`
	SuperNodeFraction float64 `yaml:"super_node_fraction"`
}

// Strategy selects the broadcast strategy ("RS", "Whole", or "gossipsub") and
// its coding and relay parameters.
type Strategy struct {
	Name              string `yaml:"name" json:"name"`
	RelayMode         string `yaml:"relay_mode,omitempty" json:"relay_mode,omitempty"`
	DataShards        int    `yaml:"data_shards,omitempty" json:"data_shards,omitempty"`
	ParityShards      int    `yaml:"parity_shards,omitempty" json:"parity_shards,omitempty"`
	ForwardMultiplier int    `yaml:"forward_multiplier,omitempty" json:"forward_multiplier,omitempty"`
}

// RSConfig resolves RS coding parameters, applying defaults for omitted fields.
func (s Strategy) RSConfig() rs.Config {
	def := rs.DefaultConfig()
	cfg := rs.Config{
		DataShards:        s.DataShards,
		ParityShards:      s.ParityShards,
		ForwardMultiplier: cmp.Or(s.ForwardMultiplier, def.ForwardMultiplier),
	}
	if cfg.DataShards == 0 && cfg.ParityShards == 0 {
		cfg.DataShards = def.DataShards
		cfg.ParityShards = def.ParityShards
	}
	return cfg
}

// ParseRelayMode resolves the configured relay mode for ethp2p broadcast
// strategies. RS defaults to VerifiedCutThrough; Whole defaults to AfterValidation.
func (s Strategy) ParseRelayMode() (broadcast.RelayMode, error) {
	switch s.RelayMode {
	case "":
		if s.Name == "Whole" {
			return broadcast.AfterValidation, nil
		}
		return broadcast.VerifiedCutThrough, nil
	case "AfterValidation", "after_validation":
		return broadcast.AfterValidation, nil
	case "VerifiedCutThrough", "verified_cut_through":
		return broadcast.VerifiedCutThrough, nil
	default:
		return 0, fmt.Errorf("unknown relay_mode: %s", s.RelayMode)
	}
}

// BuildScheme constructs the v2 broadcast.Scheme for s.
func (s Strategy) BuildScheme() (broadcast.Scheme, error) {
	switch s.Name {
	case "RS":
		return rs.NewScheme(s.RSConfig())
	case "Whole":
		return whole.NewScheme(), nil
	default:
		return nil, fmt.Errorf("strategy %q does not use a broadcast scheme", s.Name)
	}
}

// Validate checks that s names a supported strategy with valid parameters.
func (s Strategy) Validate() error {
	switch s.Name {
	case "RS", "Whole":
		if _, err := s.ParseRelayMode(); err != nil {
			return err
		}
		if _, err := s.BuildScheme(); err != nil {
			return fmt.Errorf("invalid %s strategy config: %w", s.Name, err)
		}
		return nil
	case "gossipsub":
		return nil
	default:
		return fmt.Errorf("unknown strategy: %s", s.Name)
	}
}

// SimulationConfig holds runtime/infrastructure settings.
type SimulationConfig struct {
	Driver                  string `yaml:"driver"`
	LogLevel                string `yaml:"log_level"`
	LogFile                 string `yaml:"log_file,omitempty"`
	TraceFile               string `yaml:"trace_file,omitempty"`
	BandwidthLogFrequencyMs int    `yaml:"bandwidth_log_frequency_ms"`
}

func (c *SimulationConfig) BandwidthLogFrequency() time.Duration {
	return time.Duration(c.BandwidthLogFrequencyMs) * time.Millisecond
}

// WorkloadConfig describes what to publish.
type WorkloadConfig struct {
	NumMessages        int     `yaml:"num_messages"`
	MessageSize        int     `yaml:"message_size"`
	PublishWaitSeconds float64 `yaml:"publish_wait_seconds"`
	StopTimeMinutes    float64 `yaml:"stop_time_minutes"`
	Warmup             string  `yaml:"warmup,omitempty"`
}

func (c *WorkloadConfig) PublishWait() time.Duration {
	return time.Duration(c.PublishWaitSeconds * float64(time.Second))
}

func (c *WorkloadConfig) StopTime() time.Duration {
	return time.Duration(c.StopTimeMinutes * float64(time.Minute))
}

func (c *WorkloadConfig) WarmupEnabled() (bool, error) {
	switch c.Warmup {
	case "", "auto":
		return true, nil
	case "off":
		return false, nil
	default:
		return false, fmt.Errorf("unknown workload.warmup: %s", c.Warmup)
	}
}

// LoadRunConfig reads and parses a YAML run config from path.
func LoadRunConfig(path string) (*RunConfig, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	var rc RunConfig
	if err := yaml.Unmarshal(data, &rc); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	if err := rc.Strategy.Validate(); err != nil {
		return nil, err
	}
	return &rc, nil
}

// LoadTopology reads the topology JSON file referenced by Topology.File.
// Returns an error if File is empty (topology not yet generated).
func (rc *RunConfig) LoadTopology() (Topology, error) {
	if rc.Topology.File == "" {
		if rc.Topology.Generate != nil {
			return Topology{}, fmt.Errorf("topology.generate requires resolution by simctl; use topology.file for direct execution")
		}
		return Topology{}, fmt.Errorf("topology.file is required")
	}
	data, err := os.ReadFile(rc.Topology.File)
	if err != nil {
		return Topology{}, fmt.Errorf("read topology file: %w", err)
	}
	var topo Topology
	if err := json.Unmarshal(data, &topo); err != nil {
		return Topology{}, fmt.Errorf("parse topology JSON: %w", err)
	}
	return topo, nil
}

func (rc *RunConfig) BuildTraceHeaderOptions(topo Topology) (TraceHeaderOptions, error) {
	opts := TraceHeaderOptions{}
	switch rc.Strategy.Name {
	case "gossipsub":
		opts.DecoderName = "gossipsub"
		opts.PeerIDs = make([]string, len(topo.Nodes))
		for i, ns := range topo.Nodes {
			pid, err := gossipsubPeerID(ns.Num)
			if err != nil {
				return TraceHeaderOptions{}, fmt.Errorf("derive gossipsub peer id for node %d: %w", ns.Num, err)
			}
			opts.PeerIDs[i] = pid.String()
		}
	case "RS", "Whole":
		opts.DecoderName = "ethp2p"
		// ethp2p peer IDs are transport identities, not node numbers, so the
		// header must carry the mapping for consumers to resolve events to nodes.
		opts.PeerIDs = make([]string, len(topo.Nodes))
		for i, ns := range topo.Nodes {
			_, peerID, err := nodeIdentity(ns.Num)
			if err != nil {
				return TraceHeaderOptions{}, fmt.Errorf("derive ethp2p peer id for node %d: %w", ns.Num, err)
			}
			opts.PeerIDs[i] = string(peerID)
		}
	default:
		return TraceHeaderOptions{}, fmt.Errorf("unknown strategy: %s", rc.Strategy.Name)
	}
	return opts, nil
}

// NewScenario builds a Scenario from this config, selecting the
// environment based on the driver ("shadow" or "simnet").
func (rc *RunConfig) NewScenario(driver string, logger *slog.Logger) (*Scenario, error) {
	if driver == "" {
		driver = rc.Simulation.Driver
	}
	if driver == "" {
		return nil, fmt.Errorf("no driver specified: set simulation.driver in config or pass driver argument")
	}

	topo, err := rc.LoadTopology()
	if err != nil {
		return nil, err
	}
	warmupEnabled, err := rc.Workload.WarmupEnabled()
	if err != nil {
		return nil, err
	}

	var drv Driver
	switch driver {
	case "shadow":
		drv = &ShadowDriver{Strategy: rc.Strategy}
	case "simnet":
		sd := &SimnetDriver{Strategy: rc.Strategy, Topology: topo}
		if rc.Simulation.TraceFile != "" {
			f, err := os.Create(rc.Simulation.TraceFile)
			if err != nil {
				return nil, fmt.Errorf("create trace file: %w", err)
			}
			nodes := make([]string, len(topo.Nodes))
			for i, ns := range topo.Nodes {
				nodes[i] = fmt.Sprintf("n%d", ns.Num)
			}
			cfgJSON, _ := json.Marshal(rc.Strategy)
			traceOpts, err := rc.BuildTraceHeaderOptions(topo)
			if err != nil {
				f.Close()
				return nil, fmt.Errorf("build trace header options: %w", err)
			}
			tw, err := NewTraceWriterWithOptions(f, time.Now(), nodes, topo, cfgJSON, traceOpts)
			if err != nil {
				f.Close()
				return nil, fmt.Errorf("create trace writer: %w", err)
			}
			sd.TraceWriter = tw
		}
		drv = sd
	default:
		return nil, fmt.Errorf("unknown driver: %s", driver)
	}

	if logger == nil {
		var w io.Writer = os.Stderr
		if rc.Simulation.LogFile != "" {
			f, err := os.Create(rc.Simulation.LogFile)
			if err != nil {
				return nil, fmt.Errorf("create log file: %w", err)
			}
			w = f
		}
		level := new(slog.Level)
		_ = level.UnmarshalText([]byte(rc.Simulation.LogLevel))
		logger = slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: level}))
	}

	var warmupBytes map[int]map[int]int
	var warmupDrain time.Duration
	if warmupEnabled {
		warmupBytes = AutoWarmupBytes(topo, rc.Workload.MessageSize)
		warmupDrain = autoWarmupDrain
	}

	return &Scenario{
		NumMessages:           rc.Workload.NumMessages,
		MessageSize:           rc.Workload.MessageSize,
		Driver:                drv,
		BandwidthLogFrequency: rc.Simulation.BandwidthLogFrequency(),
		WarmupBytes:           warmupBytes,
		WarmupDrain:           warmupDrain,
		Logger:                logger,
		topology:              topo,
	}, nil
}
