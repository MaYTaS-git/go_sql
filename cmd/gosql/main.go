package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"gosql/internal/backup"
	"gosql/internal/catalog"
	"gosql/internal/cli"
	"gosql/internal/cluster"
	"gosql/internal/config"
	"gosql/internal/console"
	"gosql/internal/pgwire"
	"gosql/internal/sql/executor"
	"gosql/internal/storage"
	"gosql/internal/supervisor"
	"gosql/internal/telemetry"
	"gosql/pkg/logger"
)

func main() {
	// Subcommand Check: ./gosql.exe cli
	if len(os.Args) > 1 && (os.Args[1] == "cli" || os.Args[1] == "shell" || os.Args[1] == "psql") {
		host := "127.0.0.1"
		port := 5432
		if cfg, err := config.LoadConfig(""); err == nil {
			if cfg.Host != "0.0.0.0" && cfg.Host != "" {
				host = cfg.Host
			}
			if cfg.Port > 0 {
				port = cfg.Port
			}
		}
		cli.StartREPL(host, port, "postgres", "postgres", "postgres")
		return
	}

	// Subcommand Check: ./gosql.exe dump [dbname]
	if len(os.Args) > 1 && os.Args[1] == "dump" {
		dbName := "postgres"
		if len(os.Args) > 2 {
			dbName = os.Args[2]
		}
		cfg, _ := config.LoadConfig("")
		engine, err := storage.OpenEngine(cfg.DataDir, cfg.CacheSizeMB, cfg.MaxOpenFiles, false)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error opening storage: %v\n", err)
			os.Exit(1)
		}
		defer engine.Close()

		cat := catalog.NewCatalog()
		_ = cat.LoadFromStorage(engine)

		if err := backup.DumpDatabase(cat, engine, dbName, os.Stdout); err != nil {
			fmt.Fprintf(os.Stderr, "Error dumping database: %v\n", err)
			os.Exit(1)
		}
		return
	}

	configPath := flag.String("config", "", "Path to GoSQL configuration file (auto-detected if omitted)")
	port := flag.Int("port", 0, "Server port (overrides config)")
	host := flag.String("host", "", "Server host (overrides config)")
	dataDir := flag.String("data-dir", "", "Storage data directory (overrides config)")
	logLevel := flag.String("log-level", "", "Logging level: debug, info, warn, error")
	showVersion := flag.Bool("version", false, "Print version information and exit")
	supervised := flag.Bool("supervised", false, "Enable supervisor watchdog with automatic crash recovery")
	replListen := flag.String("repl-listen", "", "Optional TCP address to stream WAL CDC entries to replicas (e.g. :5433)")
	leaderAddr := flag.String("leader", "", "Optional primary WAL stream address to replicate from (replica mode)")
	rwListen := flag.String("rw-listen", "", "Optional PGWire Read/Write split proxy address (e.g. :5430)")
	rwStickyMs := flag.Int64("rw-sticky-ms", 50, "Milliseconds session reads stay sticky to primary after a write in -rw-listen mode")
	replicasFlag := flag.String("replicas", "", "Comma-separated read replica PG addresses for -rw-listen")
	shardListen := flag.String("shard-listen", "", "Optional shard RPC address to expose this node as a cluster shard (e.g. :5440)")
	shardsFlag := flag.String("shards", "", "Comma-separated shard RPC addresses to run PGWire as a distributed coordinator")
	isChild := flag.Bool("child", false, "Internal child process marker for supervisor")
	flag.Parse()

	if *showVersion {
		fmt.Printf("%s v%s\n", telemetry.EngineName, telemetry.EngineVersion)
		return
	}

	// 1. Load Configuration (Auto-detect if omitted, or use defaults)
	cfg, err := config.LoadConfig(*configPath)
	if err != nil {
		logger.Error("Failed to load configuration: %v", err)
		os.Exit(1)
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
	if *logLevel != "" {
		cfg.LogLevel = *logLevel
	}
	if *supervised {
		cfg.Supervised = true
	}

	logger.SetLevel(logger.ParseLevel(cfg.LogLevel))

	// 2. Supervisor Watchdog Mode
	if cfg.Supervised && !*isChild {
		logger.Info("Starting GoSQL under Supervisor Watchdog (Auto-Crash-Recovery Enabled)...")
		watchdog := supervisor.NewWatchdog(10, 30*time.Second)
		watchdog.Supervise()
		return
	}

	if cfg.LoadedFromFile != "" {
		logger.Info("Loaded configuration from %s", cfg.LoadedFromFile)
	} else {
		logger.Info("No configuration file specified or found. Running with built-in defaults.")
	}

	telemetry.PrintBanner(cfg.Host, cfg.Port, cfg.DataDir)

	// 3. Initialize LSM Storage Engine
	logger.Info("Initializing Pebble storage engine at %s...", cfg.DataDir)
	engine, err := storage.OpenEngine(cfg.DataDir, cfg.CacheSizeMB, cfg.MaxOpenFiles, cfg.SyncWAL)
	if err != nil {
		logger.Error("Failed to open storage engine: %v", err)
		os.Exit(1)
	}
	defer engine.Close()
	engine.SetGroupCommitUs(cfg.WALGroupCommitUs)

	clock := storage.NewClockFromEngine(engine)
	cat := catalog.NewCatalog()

	// 4. Auto-Recover Table Metadata from Storage
	if err := cat.LoadFromStorage(engine); err != nil {
		logger.Warn("Failed to restore catalog metadata: %v", err)
	} else {
		pgwire.SyncCatalogSequences(cat, engine)
		tables, _ := cat.ListTables("postgres")
		if len(tables) > 0 {
			logger.Info("Restored %d tables from storage: %v", len(tables), tables)
		}
	}

	var replSrv *cluster.ReplicationServer
	if *replListen != "" {
		replSrv = cluster.NewReplicationServer(*replListen, engine)
		if err := replSrv.Start(); err != nil {
			logger.Error("Failed to start replication stream on %s: %v", *replListen, err)
			os.Exit(1)
		}
		logger.Info("Primary WAL CDC replication stream listening on %s", replSrv.Addr())
	}
	var replicaFollower *cluster.ReplicaFollower
	if *leaderAddr != "" {
		pgwire.RegisterReplicaHooks(engine, cat)
		replicaFollower = cluster.StartReplicaFollower(*leaderAddr, engine, clock)
		logger.Info("Replica follower replicating WAL stream from primary %s", *leaderAddr)
	}

	// 5. Start Telemetry & Web Dashboard Server
	var metricsServer *telemetry.Server
	if cfg.MetricsEnabled {
		metricsServer = telemetry.NewServer(cfg.MetricsPort, cat)
		if err := metricsServer.Start(); err != nil {
			logger.Warn("Failed to start metrics server on :%d: %v", cfg.MetricsPort, err)
		} else {
			logger.Info("Telemetry & Web Dashboard active at http://localhost:%d/dashboard", cfg.MetricsPort)
		}
	}

	// 6. Start PostgreSQL Wire Protocol Server
	var shardSrv *cluster.ShardServer
	if *shardListen != "" {
		shardSrv = cluster.NewShardServer(*shardListen, pgwire.NewFullShardBackend(engine, cat, clock), clock)
		if err := shardSrv.Start(); err != nil {
			logger.Error("Failed to start shard RPC server on %s: %v", *shardListen, err)
			os.Exit(1)
		}
		logger.Info("Cluster shard RPC server listening on %s", shardSrv.Addr())
	}

	pgServer := pgwire.NewServer(cfg, cat, engine, clock)
	var coord *cluster.Coordinator
	if *shardsFlag != "" {
		var shardAddrs []string
		for _, a := range strings.Split(*shardsFlag, ",") {
			if t := strings.TrimSpace(a); t != "" {
				shardAddrs = append(shardAddrs, t)
			}
		}
		if len(shardAddrs) > 0 {
			coord = cluster.NewCoordinator(shardAddrs, cat, clock)
			pgServer.SetCoordinator(coord)
			logger.Info("PGWire Coordinator mode active across %d shards", len(shardAddrs))
		}
	}
	if err := pgServer.Start(); err != nil {
		logger.Error("Failed to start PostgreSQL wire listener: %v", err)
		os.Exit(1)
	}
	logger.Info("GoSQL PostgreSQL Wire Server listening on %s:%d (auth: %s)", cfg.Host, cfg.Port, cfg.AuthMethod)

	var rwProxy *cluster.RWProxy
	if *rwListen != "" {
		var repAddrs []string
		for _, a := range strings.Split(*replicasFlag, ",") {
			if t := strings.TrimSpace(a); t != "" {
				repAddrs = append(repAddrs, t)
			}
		}
		rwProxy = cluster.NewRWProxy(*rwListen, pgServer.Addr().String(), repAddrs)
		rwProxy.SetStickyWriteWindow(*rwStickyMs)
		if err := rwProxy.Start(); err != nil {
			logger.Error("Failed to start Read/Write split proxy on %s: %v", *rwListen, err)
			os.Exit(1)
		}
		logger.Info("PGWire Read/Write split proxy listening on %s (%d replicas)", rwProxy.Addr(), len(repAddrs))
	}

	// 7. Start Interactive Terminal Console Shortcut Listener
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	console.StartInteractiveConsole(cfg, cat, engine, sigCh)

	// 8. Wait for Termination Signal (Graceful Shutdown)
	sig := <-sigCh
	logger.Info("Received shutdown signal (%s). Commencing graceful teardown...", sig)

	if rwProxy != nil {
		_ = rwProxy.Stop()
	}
	if coord != nil {
		coord.Close()
	}
	if shardSrv != nil {
		_ = shardSrv.Stop()
	}
	if replicaFollower != nil {
		replicaFollower.Stop()
	}
	if replSrv != nil {
		_ = replSrv.Stop()
	}
	_ = pgServer.Stop()
	if metricsServer != nil {
		_ = metricsServer.Stop()
	}
	_ = cat.SaveToStorage(engine)
	executor.GlobalColumnCache.PersistEngineSnapshots(engine)
	executor.GlobalHNSW.PersistEngineIndexes(engine)
	_ = engine.Close()

	logger.Info("GoSQL database engine stopped cleanly.")
}
