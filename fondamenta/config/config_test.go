package config

import (
	"strings"
	"testing"
)

func TestDefaultConfigAndEnvOverrides(t *testing.T) {
	t.Setenv("GONDOLIER_HOST", "0.0.0.0")
	t.Setenv("GONDOLIER_DOGE_PORT", "7202")
	t.Setenv("GONDOLIER_AUTH_ENABLED", "true")
	t.Setenv("GONDOLIER_CONSIGLIO_ENABLED", "false")
	t.Setenv("GONDOLIER_TLS_CERT_FILE", "/tmp/cert.pem")
	t.Setenv("GONDOLIER_TLS_KEY_FILE", "/tmp/key.pem")
	t.Setenv("GONDOLIER_SHUTDOWN_TIMEOUT_SEC", "15")

	cfg := Default()
	if cfg.ShutdownTimeoutSec != 15 {
		t.Fatalf("expected ShutdownTimeoutSec=15, got %d", cfg.ShutdownTimeoutSec)
	}
	if cfg.Host != "0.0.0.0" {
		t.Fatalf("expected host 0.0.0.0, got %q", cfg.Host)
	}
	if cfg.Ports.Doge != 7202 {
		t.Fatalf("expected Doge port 7202, got %d", cfg.Ports.Doge)
	}
	if !cfg.AuthEnabled || cfg.ConsiglioEnabled {
		t.Fatalf("unexpected auth/consiglio flags: auth=%v consiglio=%v", cfg.AuthEnabled, cfg.ConsiglioEnabled)
	}
	if !strings.HasPrefix(cfg.DogeURL, "https://") {
		t.Fatalf("expected https:// scheme when TLS cert/key configured, got %q", cfg.DogeURL)
	}

	cfg.ApplyHost("10.0.0.5")
	if cfg.Host != "10.0.0.5" || !strings.Contains(cfg.ArchivioURL, "10.0.0.5") {
		t.Fatalf("ApplyHost did not update host/URLs: host=%q archivio=%q", cfg.Host, cfg.ArchivioURL)
	}
}
