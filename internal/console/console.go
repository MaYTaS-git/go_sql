package console

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"time"

	"gosql/internal/catalog"
	"gosql/internal/config"
	"gosql/internal/storage"
	"gosql/internal/telemetry"
	"gosql/pkg/logger"
)

// StartInteractiveConsole starts a background reader for terminal keyboard shortcuts.
func StartInteractiveConsole(cfg *config.Config, cat *catalog.Catalog, engine *storage.Engine, stopCh chan<- os.Signal) {
	go func() {
		scanner := bufio.NewScanner(os.Stdin)
		printShortcutPrompt()

		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if line == "" {
				continue
			}

			parts := strings.Fields(line)
			cmd := strings.ToLower(parts[0])

			switch cmd {
			case "h", "help", "?":
				printHelp()

			case "cli", "shell", "repl", "psql":
				logger.Info("Spawning new interactive GoSQL CLI terminal window...")
				exePath, err := os.Executable()
				if err != nil {
					exePath = "gosql.exe"
				}
				if runtime.GOOS == "windows" {
					c := exec.Command("cmd.exe", "/c", "start", "GoSQL Interactive SQL Shell", exePath, "cli")
					if err := c.Start(); err != nil {
						logger.Warn("Could not auto-spawn window: %v. Run '%s cli' in another terminal.", err, exePath)
					} else {
						logger.Info("GoSQL Interactive CLI window opened.")
					}
				} else {
					c := exec.Command("x-terminal-emulator", "-e", exePath, "cli")
					if err := c.Start(); err != nil {
						logger.Info("Run '%s cli' in a new terminal window to connect.", exePath)
					}
				}

			case "s", "stats", "status":
				printStats(cfg)

			case "t", "tables", "schema":
				printTables(cat)

			case "c", "clients", "connections":
				printClients()

			case "l", "log", "loglevel":
				if len(parts) > 1 {
					newLvl := logger.ParseLevel(parts[1])
					logger.SetLevel(newLvl)
					cfg.LogLevel = strings.ToLower(parts[1])
					logger.Info("Logging level dynamically changed to %s", newLvl)
				} else {
					fmt.Printf("Current log level: %s (use 'l <debug|info|warn|error>' to change)\n", logger.GetLevel())
				}

			case "sync", "sync_wal", "wal":
				if len(parts) > 1 {
					val := strings.ToLower(parts[1])
					if val == "on" || val == "true" || val == "1" {
						cfg.SyncWAL = true
						engine.SetSyncWAL(true)
						logger.Info("WAL sync dynamically enabled (strict ACID persistence mode).")
					} else {
						cfg.SyncWAL = false
						engine.SetSyncWAL(false)
						logger.Warn("WAL sync dynamically disabled (maximum write throughput mode).")
					}
				} else {
					status := "OFF"
					if cfg.SyncWAL {
						status = "ON"
					}
					fmt.Printf("WAL Sync durability status: %s (use 'sync on' or 'sync off' to toggle)\n", status)
				}

			case "slow", "slowquery", "slow_query":
				if len(parts) > 1 {
					if ms, err := strconv.Atoi(parts[1]); err == nil && ms >= 0 {
						cfg.SlowQueryMs = ms
						logger.Info("Slow query warning threshold dynamically set to %d ms.", ms)
					} else {
						fmt.Println("Usage: slow <ms> (e.g. 'slow 50')")
					}
				} else {
					fmt.Printf("Current slow query threshold: %d ms (use 'slow <ms>' to change)\n", cfg.SlowQueryMs)
				}

			case "auth":
				if len(parts) > 1 {
					mode := strings.ToLower(parts[1])
					if mode == "trust" || mode == "password" || mode == "md5" {
						cfg.AuthMethod = config.AuthType(mode)
						logger.Info("Authentication method dynamically updated to %q.", mode)
					} else {
						fmt.Println("Supported auth modes: trust, password, md5")
					}
				} else {
					fmt.Printf("Current auth method: %s (use 'auth <trust|password>' to change)\n", cfg.AuthMethod)
				}

			case "compact", "vacuum":
				logger.Info("Triggering manual Pebble LSM compaction and dead tuple cleanup...")
				if err := engine.CompactAll(); err != nil {
					logger.Error("Compaction failed: %v", err)
				} else {
					logger.Info("Compaction complete.")
				}

			case "flush":
				logger.Info("Flushing memtables and syncing storage WAL to disk...")
				if err := engine.Flush(); err != nil {
					logger.Error("Flush failed: %v", err)
				} else {
					logger.Info("Storage sync complete.")
				}

			case "clear", "cls":
				fmt.Print("\033[H\033[2J")

			case "q", "quit", "exit":
				logger.Info("Graceful shutdown requested via interactive console. Teardown commencing...")
				stopCh <- os.Interrupt
				return

			default:
				fmt.Printf("Unknown shortcut %q. Press 'h' + Enter for interactive commands.\n", line)
			}
		}
	}()
}

func printShortcutPrompt() {
	fmt.Println(" [Tip: Type 'cli' + Enter to open interactive SQL shell, 'h' for shortcuts, 's' for stats]")
}

func printHelp() {
	fmt.Println(`
=====================================================================
                 GoSQL Interactive Console Shortcuts
=====================================================================
  cli, shell           : Open a new interactive SQL terminal window
  h, help              : Show this help cheat sheet
  s, stats             : Live engine stats, memory, QPS & uptime
  t, tables            : List database tables, schema & column types
  c, clients           : Show active client sessions & connections
  l, log <debug|info>  : Change log level at runtime (on-the-fly)
  sync <on|off>        : Toggle synchronous WAL disk writes on-the-fly
  slow <ms>            : Set slow query latency warning threshold
  auth <trust|pass>    : Toggle auth method dynamically
  compact              : Force Pebble SSTable compaction
  flush                : Manually flush LSM memtables & sync WAL
  clear                : Clear terminal screen
  q, exit              : Graceful server shutdown
=====================================================================`)
}

func printStats(cfg *config.Config) {
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	uptime := time.Since(telemetry.StartTime).Round(time.Second)

	walStatus := "DISABLED"
	if cfg.SyncWAL {
		walStatus = "ENABLED (Full ACID)"
	}

	fmt.Println(`
---------------------------------------------------------------------
                     GoSQL Live Engine Metrics
---------------------------------------------------------------------`)
	fmt.Printf("  Uptime               : %v\n", uptime)
	fmt.Printf("  Total Queries Run    : %d\n", telemetry.TotalQueries.Load())
	fmt.Printf("  Active Client Conns  : %d\n", telemetry.ActiveSessions.Load())
	fmt.Printf("  Allocated RAM        : %.2f MB\n", float64(mem.Alloc)/(1024*1024))
	fmt.Printf("  System Total RAM     : %.2f MB\n", float64(mem.Sys)/(1024*1024))
	fmt.Printf("  GC Cycles Completed  : %d\n", mem.NumGC)
	fmt.Printf("  Active Goroutines    : %d\n", runtime.NumGoroutine())
	fmt.Printf("  Active Log Level     : %s\n", logger.GetLevel())
	fmt.Printf("  WAL Sync Mode        : %s\n", walStatus)
	fmt.Printf("  Auth Method          : %s\n", cfg.AuthMethod)
	fmt.Println("---------------------------------------------------------------------")
}

func printTables(cat *catalog.Catalog) {
	tables, err := cat.ListTables("postgres")
	if err != nil {
		fmt.Printf("Error listing tables: %v\n", err)
		return
	}

	fmt.Println(`
---------------------------------------------------------------------
                     GoSQL Database Tables
---------------------------------------------------------------------`)
	if len(tables) == 0 {
		fmt.Println("  (No user tables found in database 'postgres')")
	}

	for _, name := range tables {
		tbl, err := cat.GetTable("postgres", name)
		if err != nil {
			continue
		}
		fmt.Printf("  • Table: %s (ID: %d)\n", tbl.Name, tbl.ID)
		for _, col := range tbl.Columns {
			pkMarker := ""
			if col.IsPrimaryKey {
				pkMarker = " [PRIMARY KEY]"
			}
			fmt.Printf("      - %-16s %-12s%s\n", col.Name, col.Type, pkMarker)
		}
	}
	fmt.Println("---------------------------------------------------------------------")
}

func printClients() {
	active := telemetry.ActiveSessions.Load()
	fmt.Println(`
---------------------------------------------------------------------
                     GoSQL Client Sessions
---------------------------------------------------------------------`)
	fmt.Printf("  Active Client Connections: %d\n", active)
	fmt.Println("---------------------------------------------------------------------")
}
