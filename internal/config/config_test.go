package config

import (
	"os"
	"testing"
)

// Workflow: env is the center of truth — explicitly empty DATA_FILE means
// in-memory, RATE_LIMIT_RPM=0 disables limiting, private webhooks are
// opt-in only.
func TestLoadFromEnv(t *testing.T) {
	t.Setenv("DATA_FILE", "")
	t.Setenv("RATE_LIMIT_RPM", "0")
	t.Setenv("WEBHOOK_ALLOW_PRIVATE", "true")
	t.Setenv("API_KEYS", "app-a:key-a, app-b:key-b")
	cfg := Load()
	if cfg.DataFile != "" {
		t.Fatalf("explicit empty DATA_FILE must mean in-memory, got %q", cfg.DataFile)
	}
	if cfg.RateLimitRPM != 0 {
		t.Fatalf("RATE_LIMIT_RPM=0 must disable, got %d", cfg.RateLimitRPM)
	}
	if !cfg.WebhookAllowPrivate {
		t.Fatal("WEBHOOK_ALLOW_PRIVATE=true not parsed")
	}
	if cfg.APIKeys["app-a"] != "key-a" || cfg.APIKeys["app-b"] != "key-b" {
		t.Fatalf("API_KEYS parsed wrong: %v", cfg.APIKeys)
	}
}

func TestLoadDefaults(t *testing.T) {
	old, had := os.LookupEnv("DATA_FILE")
	os.Unsetenv("DATA_FILE")
	t.Cleanup(func() {
		if had {
			os.Setenv("DATA_FILE", old)
		}
	})
	t.Setenv("RATE_LIMIT_RPM", "not-a-number")
	t.Setenv("WEBHOOK_ALLOW_PRIVATE", "")
	cfg := Load()
	if cfg.DataFile != "data/notifyhub.json" {
		t.Fatalf("unset DATA_FILE must keep file default, got %q", cfg.DataFile)
	}
	if cfg.RateLimitRPM != 600 {
		t.Fatalf("invalid RATE_LIMIT_RPM must fall back to 600, got %d", cfg.RateLimitRPM)
	}
	if cfg.WebhookAllowPrivate {
		t.Fatal("private webhooks must be off by default")
	}
}
