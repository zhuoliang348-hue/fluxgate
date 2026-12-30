// Package config loads and validates the gateway configuration before any listener opens.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/fluxgate/fluxgate/internal/circuitbreaker"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/ratelimit"
	"github.com/fluxgate/fluxgate/internal/upstream"
	"go.yaml.in/yaml/v3"
)

type AdminConfig struct {
	Enabled    bool   `yaml:"enabled"`
	Token      string `yaml:"token"`
	ListenAddr string `yaml:"listen_addr"`
}

type UpstreamBillingConfig struct {
	PollInterval time.Duration `yaml:"poll_interval"`
	Timeout      time.Duration `yaml:"timeout"`
	CacheTTL     time.Duration `yaml:"cache_ttl"`
}

type Config struct {
	seedRefs        map[string]secretRefs
	Admin           AdminConfig           `yaml:"admin"`
	Tracing         TracingConfig         `yaml:"tracing"`
	Pprof           PprofConfig           `yaml:"pprof"`
	Server          ServerConfig          `yaml:"server"`
	Logging         LoggingConfig         `yaml:"logging"`
	Transport       TransportConfig       `yaml:"transport"`
	Upstreams       []UpstreamConfig      `yaml:"upstreams"`
	UpstreamBilling UpstreamBillingConfig `yaml:"upstream_billing"`
	Routing         RoutingConfig         `yaml:"routing"`
	CircuitBreaker  CircuitBreakerConfig  `yaml:"circuit_breaker"`
	Cache           CacheConfig           `yaml:"cache"`
	Proxy           ProxyConfig           `yaml:"proxy"`
	Auth            AuthConfig            `yaml:"auth"`
	Control         ControlConfig         `yaml:"control"`
	Redis           RedisConfig           `yaml:"redis"`
	RateLimit       RateLimitConfig       `yaml:"ratelimit"`
	Pricing         ledger.Pricing        `yaml:"pricing"`
	Ledger          ledger.FlushConfig    `yaml:"ledger"`
	Batch           BatchConfig           `yaml:"batch"`
	Worker          WorkerConfig          `yaml:"worker"`
}

type TracingConfig struct {
	Enabled     bool    `yaml:"enabled"`
	ServiceName string  `yaml:"service_name"`
	Exporter    string  `yaml:"exporter"`
	Endpoint    string  `yaml:"endpoint"`
	SampleRatio float64 `yaml:"sample_ratio"`
}

type PprofConfig struct {
	Enabled    bool   `yaml:"enabled"`
	ListenAddr string `yaml:"listen_addr"`
}

func (p PprofConfig) Validate() error {
	host, port, err := net.SplitHostPort(p.ListenAddr)
	if err != nil || !validPort(port) || (host != "127.0.0.1" && host != "::1" && host != "localhost") {
		return errors.New("pprof.listen_addr requires 127.0.0.1, [::1] or localhost and port 1..65535")
	}
	return nil
}

type BatchConfig struct {
	MaxActiveItemsPerTenant int    `yaml:"max_active_items_per_tenant"`
	WebhookSecret           string `yaml:"webhook_secret"`
	Enabled                 bool   `yaml:"enabled"`
	MaxItems                int    `yaml:"max_items"`
	DefaultMaxRetries       int    `yaml:"default_max_retries"`
	AllowLoopbackWebhook    bool   `yaml:"allow_loopback_webhook"`
}

type WorkerConfig struct {
	BatchRPMRatio   float64       `yaml:"batch_rpm_ratio"`
	BatchTPMRatio   float64       `yaml:"batch_tpm_ratio"`
	Concurrency     int           `yaml:"concurrency"`
	LeaseTTL        time.Duration `yaml:"lease_ttl"`
	PromoteInterval time.Duration `yaml:"promote_interval"`
	ReclaimInterval time.Duration `yaml:"reclaim_interval"`
	BackoffBase     time.Duration `yaml:"backoff_base"`
	BackoffMax      time.Duration `yaml:"backoff_max"`
	ShutdownTimeout time.Duration `yaml:"shutdown_timeout"`
}

func (w WorkerConfig) Validate() error {
	if err := w.validateRatios(); err != nil {
		return err
	}
	if w.Concurrency < 1 || w.LeaseTTL < 3*time.Millisecond || w.PromoteInterval <= 0 || w.ReclaimInterval <= 0 ||
		w.BackoffBase < time.Millisecond || w.BackoffMax < w.BackoffBase || w.ShutdownTimeout <= 0 {
		return errors.New("invalid worker concurrency, lease, intervals, backoff or shutdown timeout")
	}
	return nil
}

type AuthConfig struct {
	Enabled  bool          `yaml:"enabled"`
	CacheTTL time.Duration `yaml:"cache_ttl"`
}
type ControlConfig struct {
	SyncInterval  time.Duration `yaml:"sync_interval"`
	AuthToken     string        `yaml:"auth_token"`
	TLSEnabled    bool          `yaml:"tls_enabled"`
	TLSCertFile   string        `yaml:"tls_cert_file"`
	TLSKeyFile    string        `yaml:"tls_key_file"`
	TLSCAFile     string        `yaml:"tls_ca_file"`
	TLSServerName string        `yaml:"tls_server_name"`
	Addr          string        `yaml:"addr"`
	Timeout       time.Duration `yaml:"timeout"`
}
type RedisConfig struct {
	Password string        `yaml:"password"`
	Addr     string        `yaml:"addr"`
	Timeout  time.Duration `yaml:"timeout"`
}
type RateLimitConfig struct {
	DegradeMode string `yaml:"degrade_mode"`
}

type CircuitBreakerConfig = circuitbreaker.Config

type RoutingConfig struct {
	Strategy    string  `yaml:"strategy"`
	MaxAttempts int     `yaml:"max_attempts"`
	EWMAAlpha   float64 `yaml:"ewma_alpha"`
	EWMAFloorMS float64 `yaml:"ewma_floor_ms"`
}

type CacheConfig struct {
	Enabled         bool          `yaml:"enabled"`
	MaxEntries      int           `yaml:"max_entries"`
	MaxBytes        int64         `yaml:"max_bytes"`
	DefaultTTL      time.Duration `yaml:"default_ttl"`
	RequireZeroTemp bool          `yaml:"require_zero_temp"`
}

type ProxyConfig struct {
	AllowMockHeaders *bool `yaml:"allow_mock_headers"`
}

// Defaults seeds only the optional sections. Decoding into it preserves
// explicit false values and lets Validate reject explicit invalid zeros.
func Defaults() Config {
	return Config{
		Server:          ServerConfig{MaxHeaderBytes: 65536},
		UpstreamBilling: UpstreamBillingConfig{PollInterval: 5 * time.Minute, Timeout: 10 * time.Second, CacheTTL: time.Minute},
		Tracing:         TracingConfig{ServiceName: "fluxgate", Exporter: "none", SampleRatio: 1},
		Pprof:           PprofConfig{ListenAddr: "127.0.0.1:6060"},
		Routing:         RoutingConfig{Strategy: "ewma", MaxAttempts: 2, EWMAAlpha: 0.3, EWMAFloorMS: 1},
		CircuitBreaker:  circuitbreaker.DefaultConfig(),
		Cache:           CacheConfig{Enabled: true, MaxEntries: 1024, MaxBytes: 32 << 20, DefaultTTL: time.Minute, RequireZeroTemp: true},
		Proxy:           ProxyConfig{AllowMockHeaders: new(true)},
		Auth:            AuthConfig{CacheTTL: 10 * time.Second},
		Control:         ControlConfig{SyncInterval: 5 * time.Second, Addr: "127.0.0.1:9092", Timeout: 2 * time.Second},
		Redis:           RedisConfig{Timeout: 100 * time.Millisecond},
		RateLimit:       RateLimitConfig{DegradeMode: ratelimit.LocalFallback},
		Pricing:         ledger.Pricing{Default: ledger.Price{PromptMicrosPer1K: 1000, CompletionMicrosPer1K: 2000}, DefaultMaxTokens: 1024},
		Ledger:          ledger.DefaultFlushConfig(),
		Batch:           BatchConfig{MaxActiveItemsPerTenant: 5000, MaxItems: 1000, DefaultMaxRetries: 3},
		Worker: WorkerConfig{BatchRPMRatio: 0.5, BatchTPMRatio: 0.5, Concurrency: 4, LeaseTTL: 30 * time.Second, PromoteInterval: 200 * time.Millisecond,
			ReclaimInterval: time.Second, BackoffBase: 500 * time.Millisecond, BackoffMax: 30 * time.Second, ShutdownTimeout: 30 * time.Second},
	}
}

type ServerConfig struct {
	MaxHeaderBytes       int           `yaml:"max_header_bytes"`
	MetricsListenAddr    string        `yaml:"metrics_listen_addr"`
	MetricsToken         string        `yaml:"metrics_token"`
	ListenAddr           string        `yaml:"listen_addr"`
	ReadHeaderTimeout    time.Duration `yaml:"read_header_timeout"`
	IdleTimeout          time.Duration `yaml:"idle_timeout"`
	ShutdownDrainTimeout time.Duration `yaml:"shutdown_drain_timeout"`
}

type LoggingConfig struct {
	Level  string `yaml:"level"`
	Format string `yaml:"format"`
}

type TransportConfig struct {
	MaxIdleConns          int           `yaml:"max_idle_conns"`
	MaxIdleConnsPerHost   int           `yaml:"max_idle_conns_per_host"`
	IdleConnTimeout       time.Duration `yaml:"idle_conn_timeout"`
	ResponseHeaderTimeout time.Duration `yaml:"response_header_timeout"`
	DialTimeout           time.Duration `yaml:"dial_timeout"`
}

type UpstreamConfig = upstream.UpstreamConfig

func Load(path string) (*Config, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	dec := yaml.NewDecoder(f)
	var root yaml.Node
	if err := dec.Decode(&root); err != nil {
		return nil, fmt.Errorf("decode %s: %w", path, err)
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return nil, errors.New("expected exactly one YAML document")
	}
	// Save provider credential references before expanding the runtime values.
	var source struct {
		Upstreams []secretRefs `yaml:"upstreams"`
	}
	if err := root.Decode(&source); err != nil {
		return nil, errors.New("invalid upstream credentials")
	}
	if err := expand(&root); err != nil {
		return nil, err
	}
	// Re-encode the typed tree to keep KnownFields enforcement. Never include
	// expanded values in decode errors (including unknown keys and type errors).
	data, err := yaml.Marshal(&root)
	if err != nil {
		return nil, errors.New("cannot encode configuration")
	}
	dec = yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	c := Defaults()
	if err := dec.Decode(&c); err != nil {
		return nil, errors.New("invalid YAML configuration field or value")
	}
	if addr, ok := os.LookupEnv("FLUXGATE_LISTEN_ADDR"); ok {
		c.Server.ListenAddr = addr
	}
	if level, ok := os.LookupEnv("FLUXGATE_LOG_LEVEL"); ok {
		c.Logging.Level = level
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	c.rememberRefs(source.Upstreams)
	return &c, nil
}

func validPort(s string) bool {
	n, err := strconv.ParseUint(s, 10, 16)
	return err == nil && n != 0
}

func (c Config) Validate() error {
	if v := c.UpstreamBilling; v.Timeout <= 0 || v.PollInterval < 0 || v.CacheTTL < 0 {
		return errors.New("upstream_billing requires timeout > 0, poll_interval >= 0 and cache_ttl >= 0")
	}
	if err := c.validateProduction(); err != nil {
		return err
	}
	if err := c.Pprof.Validate(); err != nil {
		return err
	}
	tr := c.Tracing
	if strings.TrimSpace(tr.ServiceName) == "" || !(tr.SampleRatio >= 0 && tr.SampleRatio <= 1) {
		return errors.New("tracing requires service_name and sample_ratio in [0,1]")
	}
	switch tr.Exporter {
	case "none", "stdout":
	case "otlp_http":
		if tr.Endpoint != "" {
			u, err := url.Parse(tr.Endpoint)
			if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.Fragment != "" || (u.Port() != "" && !validPort(u.Port())) {
				return errors.New("tracing.endpoint must be an HTTP(S) URL")
			}
		}
	default:
		return errors.New("tracing.exporter must be none, stdout or otlp_http")
	}
	host, port, err := net.SplitHostPort(c.Server.ListenAddr)
	if err != nil || !validPort(port) || strings.ContainsAny(host, " \t\n/") {
		return errors.New("server.listen_addr must be host:port with port 1..65535")
	}
	switch strings.ToLower(c.Logging.Level) {
	case "debug", "info", "warn", "error":
	default:
		return errors.New("logging.level must be debug, info, warn or error")
	}
	switch c.Logging.Format {
	case "json", "text":
	default:
		return errors.New("logging.format must be json or text")
	}
	t := c.Transport
	if c.Batch.Enabled {
		if c.Batch.MaxItems < 1 || c.Batch.DefaultMaxRetries < 1 || c.Batch.DefaultMaxRetries > math.MaxInt32 {
			return errors.New("batch.max_items and batch.default_max_retries must be positive integers")
		}
		if err := c.Worker.Validate(); err != nil {
			return err
		}
	}
	if c.Auth.Enabled {
		if c.Auth.CacheTTL <= 0 || c.Control.Addr == "" || c.Control.Timeout <= 0 {
			return errors.New("auth requires a positive cache_ttl and control address and timeout")
		}
		if c.Ledger.QueueSize <= 0 || c.Ledger.BatchSize <= 0 || c.Ledger.FlushInterval <= 0 {
			return errors.New("ledger queue_size, batch_size and flush_interval must be positive")
		}
		if c.Pricing.Validate() != nil {
			return errors.New("invalid pricing or default_max_tokens")
		}
		switch c.RateLimit.DegradeMode {
		case ratelimit.LocalFallback, ratelimit.FailOpen, ratelimit.FailClosed:
		default:
			return errors.New("invalid ratelimit.degrade_mode")
		}
	}
	if c.Redis.Addr != "" && c.Redis.Timeout <= 0 {
		return errors.New("redis.timeout must be positive")
	}
	r, b, l := c.Routing, c.CircuitBreaker, c.Cache
	if r.Strategy != "weighted_rr" && r.Strategy != "ewma" {
		return errors.New("routing.strategy must be ewma or weighted_rr")
	}
	if !(r.EWMAAlpha > 0 && r.EWMAAlpha <= 1) {
		return errors.New("routing.ewma_alpha must be in (0, 1]")
	}
	if !(r.EWMAFloorMS > 0) || math.IsInf(r.EWMAFloorMS, 0) {
		return errors.New("routing.ewma_floor_ms must be positive and finite")
	}
	if !(b.FailureRateThreshold > 0 && b.FailureRateThreshold <= 1) {
		return errors.New("circuit_breaker.failure_rate_threshold must be in (0, 1]")
	}
	if b.SlowCallThreshold < 0 {
		return errors.New("circuit_breaker.slow_call_threshold must be non-negative")
	}
	for _, v := range []struct {
		field string
		n     int64
	}{
		{"routing.max_attempts", int64(r.MaxAttempts)},
		{"circuit_breaker.buckets", int64(b.Buckets)},
		{"circuit_breaker.min_requests", int64(b.MinRequests)},
		{"circuit_breaker.consecutive_failures", int64(b.ConsecutiveFailures)},
		{"circuit_breaker.half_open_max_probes", int64(b.HalfOpenMaxProbes)},
		{"circuit_breaker.half_open_success_threshold", int64(b.HalfOpenSuccessThreshold)},
		{"cache.max_entries", int64(l.MaxEntries)},
		{"cache.max_bytes", l.MaxBytes},
	} {
		if v.n <= 0 {
			return fmt.Errorf("%s must be positive", v.field)
		}
	}
	if b.Window/time.Duration(b.Buckets) < 1 {
		return errors.New("circuit_breaker.window must allow at least 1ns per bucket")
	}
	if t.MaxIdleConns <= 0 || t.MaxIdleConnsPerHost <= 0 {
		return errors.New("transport.max_idle_conns and max_idle_conns_per_host must be positive")
	}
	for _, v := range []struct {
		field    string
		duration time.Duration
	}{
		{"server.read_header_timeout", c.Server.ReadHeaderTimeout},
		{"server.idle_timeout", c.Server.IdleTimeout},
		{"server.shutdown_drain_timeout", c.Server.ShutdownDrainTimeout},
		{"transport.idle_conn_timeout", t.IdleConnTimeout},
		{"transport.response_header_timeout", t.ResponseHeaderTimeout},
		{"transport.dial_timeout", t.DialTimeout},
		{"circuit_breaker.open_timeout", b.OpenTimeout},
		{"cache.default_ttl", l.DefaultTTL},
	} {
		if v.duration <= 0 {
			return fmt.Errorf("%s must be positive", v.field)
		}
	}
	return upstream.Validate(c.Upstreams)
}
