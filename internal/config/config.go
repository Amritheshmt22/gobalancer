// Package config loads and validates the balancer's JSON configuration.
//
// Everything has a sane default so a config file can be tiny: two backends
// and a listen address are enough to start. Durations are written as strings
// ("2s", "30s") because they are easier to read in a JSON file than
// nanosecond counts.
package config

import (
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"time"
)

// BackendConfig is one upstream server.
type BackendConfig struct {
	URL    string `json:"url"`
	Weight int    `json:"weight"`
}

// HealthCheckConfig controls the active health checker.
type HealthCheckConfig struct {
	Path     string `json:"path"`
	Interval string `json:"interval"`
	Timeout  string `json:"timeout"`
}

// RateLimitConfig is a per-client token bucket.
type RateLimitConfig struct {
	RPS   float64 `json:"rps"`
	Burst int     `json:"burst"`
}

// Config is the whole file.
type Config struct {
	Listen           string            `json:"listen"`
	Strategy         string            `json:"strategy"`
	MaxRetries       int               `json:"max_retries"`
	FailureThreshold int               `json:"failure_threshold"`
	Cooldown         string            `json:"cooldown"`
	HealthCheck      HealthCheckConfig `json:"health_check"`
	RateLimit        RateLimitConfig   `json:"rate_limit"`
	Backends         []BackendConfig   `json:"backends"`

	// Parsed durations, filled in by Validate.
	HealthInterval time.Duration `json:"-"`
	HealthTimeout  time.Duration `json:"-"`
	CooldownDur    time.Duration `json:"-"`
}

// Load reads a config file, applies defaults and validates it.
func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}
	var cfg Config
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// ApplyDefaults fills in anything the file left out.
func (c *Config) ApplyDefaults() {
	if c.Listen == "" {
		c.Listen = ":8080"
	}
	if c.Strategy == "" {
		c.Strategy = "round_robin"
	}
	if c.FailureThreshold <= 0 {
		c.FailureThreshold = 3
	}
	if c.Cooldown == "" {
		c.Cooldown = "30s"
	}
	if c.HealthCheck.Path == "" {
		c.HealthCheck.Path = "/healthz"
	}
	if c.HealthCheck.Interval == "" {
		c.HealthCheck.Interval = "5s"
	}
	if c.HealthCheck.Timeout == "" {
		c.HealthCheck.Timeout = "2s"
	}
	if c.RateLimit.RPS <= 0 {
		c.RateLimit.RPS = 0 // zero means "no rate limiting"
	}
	if c.RateLimit.Burst <= 0 {
		c.RateLimit.Burst = 1
	}
	for i := range c.Backends {
		if c.Backends[i].Weight <= 0 {
			c.Backends[i].Weight = 1
		}
	}
}

// Validate checks the values a bad config would break at runtime.
func (c *Config) Validate() error {
	switch c.Strategy {
	case "round_robin", "least_conn":
	default:
		return fmt.Errorf("strategy must be round_robin or least_conn, got %q", c.Strategy)
	}
	if c.MaxRetries < 0 {
		return fmt.Errorf("max_retries must not be negative")
	}
	if len(c.Backends) == 0 {
		return fmt.Errorf("at least one backend is required")
	}
	seen := map[string]bool{}
	for i, b := range c.Backends {
		if b.URL == "" {
			return fmt.Errorf("backends[%d]: url is required", i)
		}
		parsed, err := url.Parse(b.URL)
		if err != nil || parsed.Scheme == "" || parsed.Host == "" {
			return fmt.Errorf("backends[%d]: %q is not a full URL (want http://host:port)", i, b.URL)
		}
		if seen[parsed.String()] {
			return fmt.Errorf("backends[%d]: %q is listed twice", i, b.URL)
		}
		seen[parsed.String()] = true
	}

	var err error
	if c.HealthInterval, err = parseDuration("health_check.interval", c.HealthCheck.Interval); err != nil {
		return err
	}
	if c.HealthTimeout, err = parseDuration("health_check.timeout", c.HealthCheck.Timeout); err != nil {
		return err
	}
	if c.CooldownDur, err = parseDuration("cooldown", c.Cooldown); err != nil {
		return err
	}
	if c.HealthInterval < time.Second {
		return fmt.Errorf("health_check.interval must be at least 1s")
	}
	return nil
}

func parseDuration(field, value string) (time.Duration, error) {
	d, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("%s: %q is not a duration (try \"5s\" or \"2m\")", field, value)
	}
	if d <= 0 {
		return 0, fmt.Errorf("%s must be positive", field)
	}
	return d, nil
}
