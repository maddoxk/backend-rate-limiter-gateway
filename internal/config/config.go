// Package config loads the gateway's per-route rate-limiting configuration.
package config

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/maddoxk/backend-rate-limiter-gateway/internal/limiter"
)

// Duration is a YAML-friendly wrapper around time.Duration that accepts
// strings like "1s", "500ms", "1m".
type Duration time.Duration

func (d *Duration) UnmarshalYAML(value *yaml.Node) error {
	parsed, err := time.ParseDuration(value.Value)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", value.Value, err)
	}
	*d = Duration(parsed)
	return nil
}

func (d Duration) StdDuration() time.Duration { return time.Duration(d) }

// RouteConfig configures rate limiting for one path prefix.
type RouteConfig struct {
	// PathPrefix is matched against the request URL path (longest match wins).
	PathPrefix string `yaml:"path_prefix"`
	// Algorithm is "token_bucket" or "sliding_window".
	Algorithm limiter.Algorithm `yaml:"algorithm"`

	// Token-bucket parameters.
	Capacity   int64   `yaml:"capacity"`     // burst size
	RatePerSec float64 `yaml:"rate_per_sec"` // sustained refill rate

	// Sliding-window parameters.
	Limit  int64    `yaml:"limit"`  // max requests per window
	Window Duration `yaml:"window"` // window size
}

// Backend selects the rate-limit store implementation.
type Backend string

const (
	// BackendMemory is the default in-process store; no external services.
	BackendMemory Backend = "memory"
	// BackendRedis is the distributed store shared across gateway replicas.
	BackendRedis Backend = "redis"
)

// Config is the full gateway configuration.
type Config struct {
	// Listen is the gateway's bind address, e.g. ":8080".
	Listen string `yaml:"listen"`
	// Upstream is the backend base URL the proxy forwards to.
	Upstream string `yaml:"upstream"`
	// Store selects the limiter backend: "memory" (default) or "redis".
	Store Backend `yaml:"store"`
	// RedisAddr is the Redis host:port (only used when store is "redis").
	RedisAddr string `yaml:"redis_addr"`
	// KeyPrefix namespaces all limiter keys for this gateway.
	KeyPrefix string `yaml:"key_prefix"`
	// Routes is the ordered list of per-route limiter configs.
	Routes []RouteConfig `yaml:"routes"`
}

// Load reads and validates a YAML config file, applying environment overrides
// for UPSTREAM, REDIS_ADDR and LISTEN when present.
func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	var cfg Config
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	cfg.applyEnv()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func (c *Config) applyEnv() {
	if v := os.Getenv("LISTEN"); v != "" {
		c.Listen = v
	}
	if v := os.Getenv("UPSTREAM"); v != "" {
		c.Upstream = v
	}
	if v := os.Getenv("REDIS_ADDR"); v != "" {
		c.RedisAddr = v
	}
	if v := os.Getenv("STORE"); v != "" {
		c.Store = Backend(v)
	}
	if c.Store == "" {
		c.Store = BackendMemory
	}
	if c.KeyPrefix == "" {
		c.KeyPrefix = "rlgw"
	}
}

func (c *Config) validate() error {
	if c.Listen == "" {
		return fmt.Errorf("listen address is required")
	}
	if c.Upstream == "" {
		return fmt.Errorf("upstream is required")
	}
	switch c.Store {
	case BackendMemory:
		// no external dependencies
	case BackendRedis:
		if c.RedisAddr == "" {
			return fmt.Errorf("redis_addr is required when store is %q", BackendRedis)
		}
	default:
		return fmt.Errorf("unknown store %q (want %q or %q)", c.Store, BackendMemory, BackendRedis)
	}
	if len(c.Routes) == 0 {
		return fmt.Errorf("at least one route is required")
	}
	for i, r := range c.Routes {
		switch r.Algorithm {
		case limiter.TokenBucket:
			if r.Capacity <= 0 || r.RatePerSec <= 0 {
				return fmt.Errorf("route %d (%s): token_bucket needs capacity>0 and rate_per_sec>0", i, r.PathPrefix)
			}
		case limiter.SlidingWindow:
			if r.Limit <= 0 || r.Window.StdDuration() <= 0 {
				return fmt.Errorf("route %d (%s): sliding_window needs limit>0 and window>0", i, r.PathPrefix)
			}
		default:
			return fmt.Errorf("route %d (%s): unknown algorithm %q", i, r.PathPrefix, r.Algorithm)
		}
	}
	return nil
}
