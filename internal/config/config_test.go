package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDefaultConfig(t *testing.T) {
	cfg := DefaultConfig()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("default config validation failed: %v", err)
	}
	if cfg.Port != 5432 {
		t.Fatalf("expected default port 5432, got %d", cfg.Port)
	}
}

func TestLoadConfigFile(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "gosql_cfg_*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	cfgPath := filepath.Join(tmpDir, "config.txt")
	content := []byte(`
# GoSQL Configuration
host = 127.0.0.1
port = 5433
data_dir = /tmp/gosql_test
cache_size_mb = 256
sync_wal = false
auth_method = password
superuser = admin
superuser_password = secret
metrics_enabled = true
metrics_port = 9091
`)
	if err := os.WriteFile(cfgPath, content, 0644); err != nil {
		t.Fatalf("failed to write config file: %v", err)
	}

	cfg, err := LoadConfig(cfgPath)
	if err != nil {
		t.Fatalf("LoadConfig failed: %v", err)
	}

	if cfg.Host != "127.0.0.1" || cfg.Port != 5433 {
		t.Fatalf("unexpected host or port: %s:%d", cfg.Host, cfg.Port)
	}
	if cfg.DataDir != "/tmp/gosql_test" {
		t.Fatalf("unexpected data_dir: %s", cfg.DataDir)
	}
	if cfg.SyncWAL != false {
		t.Fatalf("expected sync_wal false")
	}
	if cfg.AuthMethod != AuthPassword {
		t.Fatalf("expected auth_method password, got %s", cfg.AuthMethod)
	}
	if cfg.Superuser != "admin" || cfg.SuperuserPassword != "secret" {
		t.Fatalf("unexpected superuser creds")
	}
	if cfg.LoadedFromFile != cfgPath {
		t.Fatalf("expected LoadedFromFile to be %s, got %s", cfgPath, cfg.LoadedFromFile)
	}
}

func TestLoadConfigAutoDetect(t *testing.T) {
	// Empty explicit path should auto-detect or return default without error
	cfg, err := LoadConfig("")
	if err != nil {
		t.Fatalf("LoadConfig(\"\") failed: %v", err)
	}
	if cfg == nil {
		t.Fatalf("expected non-nil config")
	}

	// Non-existent explicit path should fail
	_, err = LoadConfig("non_existent_file_12345.txt")
	if err == nil {
		t.Fatalf("expected error for non-existent explicit config path")
	}
}

func TestConfigValidation(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Port = 999999
	if err := cfg.Validate(); err == nil {
		t.Fatalf("expected error for invalid port")
	}

	cfg = DefaultConfig()
	cfg.DataDir = ""
	if err := cfg.Validate(); err == nil {
		t.Fatalf("expected error for empty data_dir")
	}
}
