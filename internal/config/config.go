package config

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// AuthType represents supported authentication mechanisms.
type AuthType string

const (
	AuthTrust    AuthType = "trust"
	AuthPassword AuthType = "password"
	AuthMD5      AuthType = "md5"
	AuthSCRAM    AuthType = "scram-sha-256"
)

// Config holds all database runtime configurations.
type Config struct {
	// Server settings
	Host              string        `json:"host"`
	Port              int           `json:"port"`
	MaxConnections    int           `json:"max_connections"`
	ConnectionTimeout time.Duration `json:"connection_timeout"`
	TLSEnabled        bool          `json:"tls_enabled"`
	TLSCertFile       string        `json:"tls_cert_file"`
	TLSKeyFile        string        `json:"tls_key_file"`

	// Supervisor Watchdog Auto-Restart
	Supervised bool `json:"supervised"`

	// Logging (debug, info, warn, error)
	LogLevel    string `json:"log_level"`
	SlowQueryMs int    `json:"slow_query_ms"`

	// Storage engine settings
	DataDir          string `json:"data_dir"`
	CacheSizeMB      int    `json:"cache_size_mb"`
	MaxOpenFiles     int    `json:"max_open_files"`
	SyncWAL          bool   `json:"sync_wal"`
	WALGroupCommitUs int    `json:"wal_group_commit_us"`

	// Auth and Security
	AuthMethod        AuthType `json:"auth_method"`
	Superuser         string   `json:"superuser"`
	SuperuserPassword string   `json:"superuser_password"`

	// Telemetry & Metrics
	MetricsEnabled bool `json:"metrics_enabled"`
	MetricsPort    int  `json:"metrics_port"`

	// LoadedFromFile tracks the path of the config file used, if any.
	LoadedFromFile string `json:"-"`
}

// DefaultConfig returns safe production-ready defaults suitable for dev as well.
func DefaultConfig() *Config {
	return &Config{
		Host:              "0.0.0.0",
		Port:              5432,
		MaxConnections:    1000,
		ConnectionTimeout: 30 * time.Second,
		TLSEnabled:        false,
		Supervised:        false,
		LogLevel:          "info",
		SlowQueryMs:       100,
		DataDir:           "./data",
		CacheSizeMB:       512,
		MaxOpenFiles:      500,
		SyncWAL:           true,
		WALGroupCommitUs:  250,
		AuthMethod:        AuthTrust,
		Superuser:         "postgres",
		SuperuserPassword: "postgres",
		MetricsEnabled:    true,
		MetricsPort:       9090,
	}
}

// Candidate config file names to auto-detect.
var defaultSearchPaths = []string{
	"config.txt",
	"gosql.conf",
	"gosql.txt",
}

// LoadConfig loads configuration with automatic detection fallback.
func LoadConfig(explicitPath string) (*Config, error) {
	cfg := DefaultConfig()

	var fileToLoad string
	if explicitPath != "" {
		if _, err := os.Stat(explicitPath); err != nil {
			return nil, fmt.Errorf("specified config file not found: %s", explicitPath)
		}
		fileToLoad = explicitPath
	} else {
		for _, candidate := range defaultSearchPaths {
			if _, err := os.Stat(candidate); err == nil {
				fileToLoad = candidate
				break
			}
		}
	}

	if fileToLoad != "" {
		if err := parseConfigFile(fileToLoad, cfg); err != nil {
			return nil, fmt.Errorf("failed to parse config file %s: %w", fileToLoad, err)
		}
		cfg.LoadedFromFile = fileToLoad
	}

	applyEnvOverrides(cfg)

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}

	return cfg, nil
}

func parseConfigFile(filePath string, cfg *Config) error {
	file, err := os.Open(filePath)
	if err != nil {
		return err
	}
	defer file.Close()

	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") || strings.HasPrefix(line, ";") {
			continue
		}

		parts := strings.SplitN(line, "=", 2)
		if len(parts) != 2 {
			continue
		}

		key := strings.TrimSpace(parts[0])
		val := strings.TrimSpace(parts[1])
		applySetting(cfg, key, val)
	}
	return scanner.Err()
}

func applySetting(cfg *Config, key, val string) {
	switch strings.ToLower(key) {
	case "host":
		cfg.Host = val
	case "port":
		if p, err := strconv.Atoi(val); err == nil {
			cfg.Port = p
		}
	case "max_connections":
		if mc, err := strconv.Atoi(val); err == nil {
			cfg.MaxConnections = mc
		}
	case "connection_timeout":
		if d, err := time.ParseDuration(val); err == nil {
			cfg.ConnectionTimeout = d
		} else if sec, err := strconv.Atoi(val); err == nil {
			cfg.ConnectionTimeout = time.Duration(sec) * time.Second
		}
	case "supervised", "supervisor", "auto_restart":
		cfg.Supervised = strings.ToLower(val) == "true" || val == "1" || strings.ToLower(val) == "yes"
	case "log_level":
		cfg.LogLevel = strings.ToLower(val)
	case "slow_query_ms":
		if sq, err := strconv.Atoi(val); err == nil {
			cfg.SlowQueryMs = sq
		}
	case "data_dir":
		cfg.DataDir = val
	case "cache_size_mb":
		if cs, err := strconv.Atoi(val); err == nil {
			cfg.CacheSizeMB = cs
		}
	case "max_open_files":
		if mof, err := strconv.Atoi(val); err == nil && mof > 0 {
			cfg.MaxOpenFiles = mof
		}
	case "sync_wal":
		cfg.SyncWAL = strings.ToLower(val) == "true" || val == "1"
	case "wal_group_commit_us":
		if us, err := strconv.Atoi(val); err == nil && us >= 0 {
			cfg.WALGroupCommitUs = us
		}
	case "auth_method":
		cfg.AuthMethod = AuthType(strings.ToLower(val))
	case "superuser":
		cfg.Superuser = val
	case "superuser_password":
		cfg.SuperuserPassword = val
	case "metrics_enabled":
		cfg.MetricsEnabled = strings.ToLower(val) == "true" || val == "1"
	case "metrics_port":
		if mp, err := strconv.Atoi(val); err == nil {
			cfg.MetricsPort = mp
		}
	case "tls_enabled":
		cfg.TLSEnabled = strings.ToLower(val) == "true" || val == "1"
	case "tls_cert_file":
		cfg.TLSCertFile = val
	case "tls_key_file":
		cfg.TLSKeyFile = val
	}
}

func applyEnvOverrides(cfg *Config) {
	if host := os.Getenv("GOSQL_HOST"); host != "" {
		cfg.Host = host
	}
	if port := os.Getenv("GOSQL_PORT"); port != "" {
		if p, err := strconv.Atoi(port); err == nil {
			cfg.Port = p
		}
	}
	if supervised := os.Getenv("GOSQL_SUPERVISED"); supervised != "" {
		cfg.Supervised = strings.ToLower(supervised) == "true" || supervised == "1"
	}
	if logLevel := os.Getenv("GOSQL_LOG_LEVEL"); logLevel != "" {
		cfg.LogLevel = strings.ToLower(logLevel)
	}
	if dataDir := os.Getenv("GOSQL_DATA_DIR"); dataDir != "" {
		cfg.DataDir = dataDir
	}
	if authMethod := os.Getenv("GOSQL_AUTH_METHOD"); authMethod != "" {
		cfg.AuthMethod = AuthType(strings.ToLower(authMethod))
	}
	if superuser := os.Getenv("GOSQL_SUPERUSER"); superuser != "" {
		cfg.Superuser = superuser
	}
	if pass := os.Getenv("GOSQL_SUPERUSER_PASSWORD"); pass != "" {
		cfg.SuperuserPassword = pass
	}
}

// Validate ensures configuration invariants are met.
func (c *Config) Validate() error {
	if c.Port <= 0 || c.Port > 65535 {
		return fmt.Errorf("invalid port: %d", c.Port)
	}
	if c.DataDir == "" {
		return fmt.Errorf("data_dir cannot be empty")
	}
	if c.MaxConnections <= 0 {
		return fmt.Errorf("max_connections must be positive")
	}
	if c.CacheSizeMB <= 0 {
		return fmt.Errorf("cache_size_mb must be positive")
	}
	if c.TLSEnabled {
		if c.TLSCertFile == "" || c.TLSKeyFile == "" {
			return fmt.Errorf("tls_cert_file and tls_key_file required when tls is enabled")
		}
	}
	return nil
}
