package config

import (
	"os"
	"path/filepath"
	"testing"
)

func writeTemp(t *testing.T, content string) string {
	t.Helper()
	dir := t.TempDir()
	p := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLoad_Valid(t *testing.T) {
	p := writeTemp(t, `
listen: ":8080"
upstream: "http://localhost:9000"
redis_addr: "localhost:6379"
routes:
  - path_prefix: "/api/a"
    algorithm: token_bucket
    capacity: 10
    rate_per_sec: 5
  - path_prefix: "/api/b"
    algorithm: sliding_window
    limit: 100
    window: 1s
`)
	cfg, err := Load(p)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(cfg.Routes) != 2 {
		t.Fatalf("expected 2 routes, got %d", len(cfg.Routes))
	}
	if cfg.KeyPrefix != "rlgw" {
		t.Fatalf("default key prefix not applied: %q", cfg.KeyPrefix)
	}
	if cfg.Routes[1].Window.StdDuration().String() != "1s" {
		t.Fatalf("window parse failed: %v", cfg.Routes[1].Window.StdDuration())
	}
}

func TestLoad_DefaultsToMemoryStore(t *testing.T) {
	p := writeTemp(t, `
listen: ":8080"
upstream: "http://localhost:9000"
routes:
  - path_prefix: "/x"
    algorithm: token_bucket
    capacity: 1
    rate_per_sec: 1
`)
	cfg, err := Load(p)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.Store != BackendMemory {
		t.Fatalf("expected default store %q, got %q", BackendMemory, cfg.Store)
	}
}

func TestLoad_RedisStoreRequiresAddr(t *testing.T) {
	p := writeTemp(t, `
listen: ":8080"
upstream: "http://localhost:9000"
store: "redis"
routes:
  - path_prefix: "/x"
    algorithm: token_bucket
    capacity: 1
    rate_per_sec: 1
`)
	if _, err := Load(p); err == nil {
		t.Fatal("expected error: redis store without redis_addr")
	}
}

func TestLoad_RejectsUnknownStore(t *testing.T) {
	p := writeTemp(t, `
listen: ":8080"
upstream: "http://localhost:9000"
store: "cassandra"
routes:
  - path_prefix: "/x"
    algorithm: token_bucket
    capacity: 1
    rate_per_sec: 1
`)
	if _, err := Load(p); err == nil {
		t.Fatal("expected error for unknown store backend")
	}
}

func TestLoad_RejectsBadAlgorithm(t *testing.T) {
	p := writeTemp(t, `
listen: ":8080"
upstream: "http://x"
redis_addr: "localhost:6379"
routes:
  - path_prefix: "/x"
    algorithm: nope
`)
	if _, err := Load(p); err == nil {
		t.Fatal("expected error for unknown algorithm")
	}
}

func TestLoad_EnvOverride(t *testing.T) {
	t.Setenv("UPSTREAM", "http://override:1234")
	p := writeTemp(t, `
listen: ":8080"
upstream: "http://localhost:9000"
redis_addr: "localhost:6379"
routes:
  - path_prefix: "/x"
    algorithm: token_bucket
    capacity: 1
    rate_per_sec: 1
`)
	cfg, err := Load(p)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Upstream != "http://override:1234" {
		t.Fatalf("env override not applied: %q", cfg.Upstream)
	}
}
