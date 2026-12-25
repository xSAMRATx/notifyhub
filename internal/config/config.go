// Package config is the single source of truth for runtime settings.
// Everything comes from the environment; code never hardcodes a value
// that an operator should be able to change.
package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Addr           string
	DataFile       string            // file-backed store path; empty = in-memory only
	DatabaseURL    string            // optional Postgres
	RedisURL       string            // optional Redis queue
	APIKeys        map[string]string // name -> key (hashed by auth package)
	JWTSecret      string
	JWTTTL         time.Duration
	RateLimitRPM   int // requests per minute per API key / IP
	WorkerCount    int
	WebhookTimeout time.Duration
	SMTPHost       string
	SMTPPort       int
	SMTPUsername   string
	SMTPPassword   string
	SMTPFrom       string
}

func Load() Config {
	port := env("PORT", "8080")
	return Config{
		Addr:           env("ADDR", ":"+port),
		DataFile:       env("DATA_FILE", "data/notifyhub.json"),
		DatabaseURL:    os.Getenv("DATABASE_URL"),
		RedisURL:       os.Getenv("REDIS_URL"),
		APIKeys:        parseAPIKeys(os.Getenv("API_KEYS")),
		JWTSecret:      os.Getenv("JWT_SECRET"),
		JWTTTL:         time.Duration(envInt("JWT_TTL_MINUTES", 60)) * time.Minute,
		RateLimitRPM:   envInt("RATE_LIMIT_RPM", 600),
		WorkerCount:    envInt("WORKER_COUNT", 4),
		WebhookTimeout: time.Duration(envInt("WEBHOOK_TIMEOUT_SECONDS", 10)) * time.Second,
		SMTPHost:       os.Getenv("SMTP_HOST"),
		SMTPPort:       envInt("SMTP_PORT", 587),
		SMTPUsername:   os.Getenv("SMTP_USERNAME"),
		SMTPPassword:   os.Getenv("SMTP_PASSWORD"),
		SMTPFrom:       env("SMTP_FROM", "notifyhub@localhost"),
	}
}

// API_KEYS format: "name1:key1,name2:key2" — names show up in logs/metrics.
func parseAPIKeys(raw string) map[string]string {
	keys := map[string]string{}
	for _, pair := range strings.Split(raw, ",") {
		name, key, ok := strings.Cut(strings.TrimSpace(pair), ":")
		if ok && name != "" && key != "" {
			keys[name] = key
		}
	}
	return keys
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	if v, err := strconv.Atoi(os.Getenv(key)); err == nil && v > 0 {
		return v
	}
	return fallback
}
