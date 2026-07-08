package main

import (
	"fmt"
	"net"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

type Duration struct {
	time.Duration
}

func (d *Duration) UnmarshalYAML(value *yaml.Node) error {
	if value == nil || value.Value == "" {
		return nil
	}
	parsed, err := time.ParseDuration(value.Value)
	if err != nil {
		return fmt.Errorf("parse duration %q: %w", value.Value, err)
	}
	d.Duration = parsed
	return nil
}

func (d Duration) MarshalJSON() ([]byte, error) {
	return []byte(fmt.Sprintf("%q", d.String())), nil
}

type Config struct {
	Server  ServerConfig  `yaml:"server"`
	Socks   SocksConfig   `yaml:"socks"`
	Tunnel  TunnelConfig  `yaml:"tunnel"`
	Runner  RunnerConfig  `yaml:"runner"`
	GitHub  GitHubConfig  `yaml:"github"`
	Limits  LimitsConfig  `yaml:"limits"`
	Logging LoggingConfig `yaml:"logging"`
	Admin   AdminConfig   `yaml:"admin"`
}

type ServerConfig struct {
	ID            string   `yaml:"id"`
	PublicURL     string   `yaml:"public_url"`
	ShutdownGrace Duration `yaml:"shutdown_grace"`
}

type SocksConfig struct {
	Listen          string `yaml:"listen"`
	AllowPublicBind bool   `yaml:"allow_public_bind"`
	// Dangerous escape hatch: public SOCKS without auth is otherwise rejected.
	AllowUnauthenticatedPublicBind bool   `yaml:"allow_unauthenticated_public_bind"`
	Username                       string `yaml:"username"`
	Password                       string `yaml:"password"`
}

type TunnelConfig struct {
	Listen       string `yaml:"listen"`
	Token        string `yaml:"token"`
	Transport    string `yaml:"transport"`
	MaxFrameSize int    `yaml:"max_frame_size"`
	// Bounds per-tunnel queued writes so a broken WebSocket cannot grow memory.
	OutboundQueueFrames int `yaml:"outbound_queue_frames"`
	// Optional override for stream-bearing data channels. If unset, the normal
	// outbound queue size is used for both legacy and data-channel writes.
	DataOutboundQueueFrames int      `yaml:"data_outbound_queue_frames"`
	ReadTimeout             Duration `yaml:"read_timeout"`
	WriteTimeout            Duration `yaml:"write_timeout"`
}

type RunnerConfig struct {
	ExpectedLifetime Duration `yaml:"expected_lifetime"`
	PrewarmBefore    Duration `yaml:"prewarm_before"`
	DrainBefore      Duration `yaml:"drain_before"`
	HardStopBefore   Duration `yaml:"hard_stop_before"`
	// Applies only to the initial runner credential; reconnect uses session token.
	TokenTTL             Duration `yaml:"token_ttl"`
	HeartbeatInterval    Duration `yaml:"heartbeat_interval"`
	HeartbeatTimeout     Duration `yaml:"heartbeat_timeout"`
	ReconnectGrace       Duration `yaml:"reconnect_grace"`
	ConnectDeadline      Duration `yaml:"connect_deadline"`
	MaxReadyRunners      int      `yaml:"max_ready_runners"`
	MinReadyRunners      int      `yaml:"min_ready_runners"`
	MaxStreamsPerRunner  int      `yaml:"max_streams_per_runner"`
	EmergencyUseDraining bool     `yaml:"emergency_use_draining"`
	// DataChannels split stream traffic away from the heartbeat/control tunnel
	// when both sides advertise the multi-data-channel feature.
	DataChannels    int `yaml:"data_channels"`
	MinDataChannels int `yaml:"min_data_channels"`
}

type GitHubConfig struct {
	Enabled            bool     `yaml:"enabled"`
	Owner              string   `yaml:"owner"`
	Repo               string   `yaml:"repo"`
	WorkflowID         string   `yaml:"workflow_id"`
	WorkflowPath       string   `yaml:"workflow_path"`
	Ref                string   `yaml:"ref"`
	TokenEnv           string   `yaml:"token_env"`
	StrictRepoCheck    bool     `yaml:"strict_repo_check"`
	ExpectedHeadSHA    string   `yaml:"expected_head_sha"`
	AllowDegradedStart bool     `yaml:"allow_degraded_start"`
	DispatchCooldown   Duration `yaml:"dispatch_cooldown"`
	DispatchBackoffMax Duration `yaml:"dispatch_backoff_max"`
	MaxQueuedRuns      int      `yaml:"max_queued_runs"`
	MaxInProgressRuns  int      `yaml:"max_in_progress_runs"`
	// Cancels queued/in-progress runs for this server_id during daemon startup.
	// This is safe only when the workflow run-name includes the server marker
	// used by GitHubClient.ownedWorkflowRun.
	CancelStaleRunsOnStart bool     `yaml:"cancel_stale_runs_on_start"`
	RequiredSecrets        []string `yaml:"required_secrets"`
}

type LimitsConfig struct {
	DenyPrivateIPs   bool  `yaml:"deny_private_ips"`
	DenyLoopbackIPs  bool  `yaml:"deny_loopback_ips"`
	DenyLinkLocalIPs bool  `yaml:"deny_link_local_ips"`
	AllowPorts       []int `yaml:"allow_ports"`
	// UDP uses an explicit allowlist separate from TCP. An empty list denies
	// UDP by policy instead of silently inheriting broad TCP rules.
	UDPAllowPorts     []int    `yaml:"udp_allow_ports"`
	MaxConnPerClient  int      `yaml:"max_conn_per_client"`
	MaxTotalStreams   int      `yaml:"max_total_streams"`
	ConnectTimeout    Duration `yaml:"connect_timeout"`
	IdleStreamTimeout Duration `yaml:"idle_stream_timeout"`
	// UDPIdleTimeout closes the whole UDP association after datagram inactivity;
	// it is separate from TCP stream idle handling.
	UDPIdleTimeout Duration `yaml:"udp_idle_timeout"`
	// UDPFragmentTimeout applies only to server-side SOCKS FRAG reassembly.
	UDPFragmentTimeout Duration `yaml:"udp_fragment_timeout"`
	UDPMaxDatagramSize int      `yaml:"udp_max_datagram_size"`
	// Bounds queued runner-to-client datagrams per association.
	UDPPerAssociationBuffer int      `yaml:"udp_per_association_buffer"`
	TCPKeepAlive            Duration `yaml:"tcp_keepalive"`
	WaitRunnerTimeout       Duration `yaml:"wait_runner_timeout"`
	PerStreamBuffer         int      `yaml:"per_stream_buffer"`
	PerRunnerBuffer         int      `yaml:"per_runner_buffer"`
	BackpressureTimeout     Duration `yaml:"backpressure_timeout"`
}

type LoggingConfig struct {
	Level string `yaml:"level"`
	JSON  bool   `yaml:"json"`
}

type AdminConfig struct {
	Listen string `yaml:"listen"`
}

func DefaultConfig() Config {
	return Config{
		Server: ServerConfig{
			ID:            "srv-main",
			ShutdownGrace: Duration{10 * time.Second},
		},
		Socks: SocksConfig{
			Listen: "127.0.0.1:1080",
		},
		Tunnel: TunnelConfig{
			Listen:              "127.0.0.1:8081",
			Transport:           "websocket",
			MaxFrameSize:        1 << 20,
			OutboundQueueFrames: 1024,
			ReadTimeout:         Duration{60 * time.Second},
			WriteTimeout:        Duration{60 * time.Second},
		},
		Runner: RunnerConfig{
			ExpectedLifetime:    Duration{355 * time.Minute},
			PrewarmBefore:       Duration{25 * time.Minute},
			DrainBefore:         Duration{15 * time.Minute},
			HardStopBefore:      Duration{2 * time.Minute},
			TokenTTL:            Duration{10 * time.Minute},
			HeartbeatInterval:   Duration{5 * time.Second},
			HeartbeatTimeout:    Duration{30 * time.Second},
			ReconnectGrace:      Duration{90 * time.Second},
			ConnectDeadline:     Duration{5 * time.Minute},
			MaxReadyRunners:     3,
			MinReadyRunners:     1,
			MaxStreamsPerRunner: 256,
			DataChannels:        4,
			MinDataChannels:     2,
		},
		GitHub: GitHubConfig{
			TokenEnv:           "GITHUB_PAT",
			WorkflowPath:       ".github/workflows/egress-runner.yml",
			DispatchCooldown:   Duration{60 * time.Second},
			DispatchBackoffMax: Duration{10 * time.Minute},
			MaxQueuedRuns:      3,
			MaxInProgressRuns:  3,
		},
		Limits: LimitsConfig{
			DenyPrivateIPs:          true,
			DenyLoopbackIPs:         true,
			DenyLinkLocalIPs:        true,
			AllowPorts:              []int{80, 443, 5222, 5223, 853},
			UDPAllowPorts:           []int{53, 123, 443},
			MaxConnPerClient:        64,
			MaxTotalStreams:         1024,
			ConnectTimeout:          Duration{15 * time.Second},
			IdleStreamTimeout:       Duration{10 * time.Minute},
			UDPIdleTimeout:          Duration{2 * time.Minute},
			UDPFragmentTimeout:      Duration{5 * time.Second},
			UDPMaxDatagramSize:      65507,
			UDPPerAssociationBuffer: 1 << 20,
			TCPKeepAlive:            Duration{30 * time.Second},
			WaitRunnerTimeout:       Duration{0},
			PerStreamBuffer:         1 << 20,
			PerRunnerBuffer:         32 << 20,
			BackpressureTimeout:     Duration{5 * time.Second},
		},
		Logging: LoggingConfig{
			Level: "info",
		},
		Admin: AdminConfig{
			Listen: "127.0.0.1:8080",
		},
	}
}

func LoadConfig(path string) (Config, error) {
	cfg := DefaultConfig()
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read config %s: %w", path, err)
	}
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return Config{}, fmt.Errorf("parse config %s: %w", path, err)
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (c Config) Validate() error {
	if c.Server.ID == "" {
		return fmt.Errorf("server.id is required")
	}
	if c.Socks.Listen == "" {
		return fmt.Errorf("socks.listen is required")
	}
	publicSocks := isPublicBind(c.Socks.Listen)
	if !c.Socks.AllowPublicBind && publicSocks {
		return fmt.Errorf("socks.listen %q is public; set socks.allow_public_bind=true explicitly", c.Socks.Listen)
	}
	hasSocksAuth := c.Socks.Username != "" && c.Socks.Password != ""
	if publicSocks && !hasSocksAuth && !c.Socks.AllowUnauthenticatedPublicBind {
		return fmt.Errorf("public unauthenticated SOCKS is forbidden; set socks.username/password or socks.allow_unauthenticated_public_bind=true")
	}
	if c.Tunnel.Listen == "" {
		return fmt.Errorf("tunnel.listen is required")
	}
	if c.Tunnel.Transport != "" && c.Tunnel.Transport != "websocket" {
		return fmt.Errorf("unsupported tunnel.transport %q", c.Tunnel.Transport)
	}
	if c.Tunnel.MaxFrameSize <= 0 {
		return fmt.Errorf("tunnel.max_frame_size must be positive")
	}
	if c.Tunnel.OutboundQueueFrames <= 0 {
		return fmt.Errorf("tunnel.outbound_queue_frames must be positive")
	}
	if c.Tunnel.DataOutboundQueueFrames < 0 {
		return fmt.Errorf("tunnel.data_outbound_queue_frames cannot be negative")
	}
	if c.Runner.MaxStreamsPerRunner <= 0 {
		return fmt.Errorf("runner.max_streams_per_runner must be positive")
	}
	if c.Runner.DataChannels < 0 || c.Runner.MinDataChannels < 0 {
		return fmt.Errorf("runner data channel limits cannot be negative")
	}
	if c.Runner.DataChannels == 0 && c.Runner.MinDataChannels > 0 {
		return fmt.Errorf("runner.min_data_channels requires runner.data_channels")
	}
	if c.Runner.DataChannels > 0 && c.Runner.MinDataChannels > c.Runner.DataChannels {
		return fmt.Errorf("runner.min_data_channels cannot exceed runner.data_channels")
	}
	if c.Runner.MinReadyRunners < 0 || c.Runner.MaxReadyRunners < 0 {
		return fmt.Errorf("runner ready limits cannot be negative")
	}
	if c.Runner.MaxReadyRunners > 0 && c.Runner.MinReadyRunners > c.Runner.MaxReadyRunners {
		return fmt.Errorf("runner.min_ready_runners cannot exceed runner.max_ready_runners")
	}
	if c.Limits.MaxTotalStreams <= 0 {
		return fmt.Errorf("limits.max_total_streams must be positive")
	}
	if c.Limits.PerStreamBuffer <= 0 {
		return fmt.Errorf("limits.per_stream_buffer must be positive")
	}
	if c.Limits.BackpressureTimeout.Duration <= 0 {
		return fmt.Errorf("limits.backpressure_timeout must be positive")
	}
	if c.Limits.UDPMaxDatagramSize <= 0 {
		return fmt.Errorf("limits.udp_max_datagram_size must be positive")
	}
	if c.Limits.UDPPerAssociationBuffer <= 0 {
		return fmt.Errorf("limits.udp_per_association_buffer must be positive")
	}
	if c.GitHub.Enabled {
		missing := []string{}
		if c.GitHub.Owner == "" {
			missing = append(missing, "github.owner")
		}
		if c.GitHub.Repo == "" {
			missing = append(missing, "github.repo")
		}
		if c.GitHub.WorkflowID == "" {
			missing = append(missing, "github.workflow_id")
		}
		if c.GitHub.Ref == "" {
			missing = append(missing, "github.ref")
		}
		if c.GitHub.TokenEnv == "" {
			missing = append(missing, "github.token_env")
		}
		if len(missing) > 0 {
			return fmt.Errorf("missing required GitHub config: %s", strings.Join(missing, ", "))
		}
	}
	return nil
}

func isPublicBind(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		if strings.HasPrefix(addr, ":") {
			return true
		}
		return false
	}
	if host == "" {
		return true
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return false
	}
	return ip.IsUnspecified()
}
