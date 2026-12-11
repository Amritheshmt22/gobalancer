package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func write(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

func TestLoadMinimalAppliesDefaults(t *testing.T) {
	path := write(t, `{"backends":[{"url":"http://127.0.0.1:9001"}]}`)
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Listen != ":8080" {
		t.Errorf("listen = %q, want :8080", cfg.Listen)
	}
	if cfg.Strategy != "round_robin" {
		t.Errorf("strategy = %q, want round_robin", cfg.Strategy)
	}
	if cfg.HealthCheck.Path != "/healthz" {
		t.Errorf("health path = %q", cfg.HealthCheck.Path)
	}
	if cfg.HealthInterval != 5*time.Second {
		t.Errorf("health interval = %v, want 5s", cfg.HealthInterval)
	}
	if cfg.CooldownDur != 30*time.Second {
		t.Errorf("cooldown = %v, want 30s", cfg.CooldownDur)
	}
	if cfg.Backends[0].Weight != 1 {
		t.Errorf("weight = %d, want default 1", cfg.Backends[0].Weight)
	}
}

func TestLoadFullConfig(t *testing.T) {
	path := write(t, `{
	  "listen": ":9000",
	  "strategy": "least_conn",
	  "max_retries": 3,
	  "cooldown": "10s",
	  "health_check": {"interval": "2s", "timeout": "500ms"},
	  "rate_limit": {"rps": 5, "burst": 10},
	  "backends": [{"url": "http://a:1", "weight": 2}, {"url": "http://b:2"}]
	}`)
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Strategy != "least_conn" || cfg.MaxRetries != 3 {
		t.Errorf("unexpected config: %+v", cfg)
	}
	if cfg.HealthTimeout != 500*time.Millisecond {
		t.Errorf("timeout = %v", cfg.HealthTimeout)
	}
	if cfg.RateLimit.RPS != 5 {
		t.Errorf("rps = %v", cfg.RateLimit.RPS)
	}
}

func TestValidationErrors(t *testing.T) {
	cases := map[string]string{
		"no backends":     `{"backends":[]}`,
		"bad strategy":    `{"strategy":"random","backends":[{"url":"http://a:1"}]}`,
		"bad url":         `{"backends":[{"url":"a:1"}]}`,
		"duplicate url":   `{"backends":[{"url":"http://a:1"},{"url":"http://a:1"}]}`,
		"bad duration":    `{"cooldown":"soon","backends":[{"url":"http://a:1"}]}`,
		"negative int":    `{"max_retries":-2,"backends":[{"url":"http://a:1"}]}`,
		"zero interval":   `{"health_check":{"interval":"0s"},"backends":[{"url":"http://a:1"}]}`,
		"missing backend": `{"backends":[{"url":""}]}`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := Load(write(t, body)); err == nil {
				t.Fatalf("expected an error for %s", name)
			}
		})
	}
}

func TestMissingFile(t *testing.T) {
	if _, err := Load(filepath.Join(t.TempDir(), "nope.json")); err == nil {
		t.Fatal("expected an error for a missing file")
	}
}
