package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"gosql/internal/catalog"
	"gosql/internal/config"
	"gosql/internal/pgwire"
	"gosql/internal/storage"
	"gosql/internal/telemetry"
)

func main() {
	configPath := flag.String("config", "", "Path to GoSQL configuration file (auto-detected if omitted)")
	port := flag.Int("port", 0, "Server port (overrides config)")
	host := flag.String("host", "", "Server host (overrides config)")
	dataDir := flag.String("data-dir", "", "Storage data directory (overrides config)")
	showVersion := flag.Bool("version", false, "Print version information and exit")
	flag.Parse()

	if *showVersion {
		fmt.Printf("%s v%s\n", telemetry.EngineName, telemetry.EngineVersion)
		return
	}

	// 1. Load Configuration (Auto-detect if omitted, or use defaults)
	cfg, err := config.LoadConfig(*configPath)
	if err != nil {
		log.Fatalf("[FATAL] Failed to load configuration: %v", err)
	}

	if cfg.LoadedFromFile != "" {
		log.Printf("[INFO] Loaded configuration from %s", cfg.LoadedFromFile)
	} else {
		log.Println("[INFO] No configuration file specified or found. Running with built-in defaults.")
	}

	if *port > 0 {
		cfg.Port = *port
	}
	if *host != "" {
		cfg.Host = *host
	}
	if *dataDir != "" {
		cfg.DataDir = *dataDir
	}

	telemetry.PrintBanner(cfg.Host, cfg.Port, cfg.DataDir)

	// 2. Initialize LSM Storage Engine
	log.Printf("[INFO] Initializing Pebble storage engine at %s...", cfg.DataDir)
	engine, err := storage.OpenEngine(cfg.DataDir, cfg.CacheSizeMB, cfg.MaxOpenFiles, cfg.SyncWAL)
	if err != nil {
		log.Fatalf("[FATAL] Failed to open storage engine: %v", err)
	}
	defer engine.Close()

	clock := storage.NewClock()
	cat := catalog.NewCatalog()

	// 3. Start Telemetry Metrics Server
	var metricsServer *telemetry.Server
	if cfg.MetricsEnabled {
		metricsServer = telemetry.NewServer(cfg.MetricsPort)
		if err := metricsServer.Start(); err != nil {
			log.Printf("[WARN] Failed to start metrics server on :%d: %v", cfg.MetricsPort, err)
		} else {
			log.Printf("[INFO] Telemetry & metrics active at http://localhost:%d/metrics", cfg.MetricsPort)
		}
	}

	// 4. Start PostgreSQL Wire Protocol Server
	pgServer := pgwire.NewServer(cfg, cat, engine, clock)
	if err := pgServer.Start(); err != nil {
		log.Fatalf("[FATAL] Failed to start PostgreSQL wire listener: %v", err)
	}
	log.Printf("[INFO] GoSQL PostgreSQL Wire Server listening on %s:%d (auth: %s)", cfg.Host, cfg.Port, cfg.AuthMethod)

	// 5. Wait for Termination Signal (Graceful Shutdown)
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)

	sig := <-sigCh
	log.Printf("[INFO] Received shutdown signal (%s). Commencing graceful teardown...", sig)

	_ = pgServer.Stop()
	if metricsServer != nil {
		_ = metricsServer.Stop()
	}
	_ = engine.Close()

	log.Println("[INFO] GoSQL database engine stopped cleanly.")
}
