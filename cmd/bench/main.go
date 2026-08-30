package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"gosql/internal/catalog"
	"gosql/internal/sql/parser"
	"gosql/internal/sql/planner"
	"gosql/internal/storage"
)

func main() {
	totalRows := flag.Int("rows", 1000000, "Number of write/read operations (default 1,000,000)")
	concurrency := flag.Int("concurrency", 8, "Number of concurrent workers for multi-threaded tests")
	cacheMB := flag.Int("cache", 1024, "Pebble storage cache size in MB")
	dataDir := flag.String("data-dir", "", "Storage directory for benchmark (defaults to auto-managed temp folder)")
	useMem := flag.Bool("mem", false, "Use 100% pure in-memory VFS storage")
	outFile := flag.String("output", "performance.txt", "Path to log benchmark performance results")
	flag.Parse()

	file, err := createOutputFile(*outFile)
	if err != nil {
		fmt.Printf("Warning: failed to create output file: %v\n", err)
	}
	defer func() {
		if file != nil {
			_ = file.Close()
		}
	}()

	logMessage(file, "==================================================================================================\n")
	logMessage(file, "                          GoSQL Database Engine Pressure Benchmark\n")
	logMessage(file, " [Target Operations: %d | Concurrency: %d workers | Cache: %d MB | OS: %s/%s]\n",
		*totalRows, *concurrency, *cacheMB, runtime.GOOS, runtime.GOARCH)
	logMessage(file, " [Benchmark Date: %s | CPU Cores: %d]\n", time.Now().Format(time.RFC1123), runtime.NumCPU())
	logMessage(file, "==================================================================================================\n")

	var engine *storage.Engine
	var cleanupDir string

	if *useMem {
		engine, err = storage.OpenMemEngine(*cacheMB)
		if err != nil {
			logMessage(file, "Error opening in-memory storage engine: %v\n", err)
			return
		}
	} else {
		targetDir := *dataDir
		if targetDir == "" {
			targetDir = filepath.Join(os.TempDir(), fmt.Sprintf("gosql_bench_%d", time.Now().UnixNano()))
			cleanupDir = targetDir
		}

		engine, err = storage.OpenEngine(targetDir, *cacheMB, 500, false)
		if err != nil {
			// Seamless fallback to pure in-memory storage if disk folder is restricted by OS
			logMessage(file, "Note: Disk directory restricted by OS (%v). Switching to high-speed in-memory VFS.\n", err)
			engine, err = storage.OpenMemEngine(*cacheMB)
			if err != nil {
				logMessage(file, "Error opening storage engine: %v\n", err)
				return
			}
			cleanupDir = ""
		}
	}

	defer func() {
		_ = engine.Close()
		if cleanupDir != "" {
			_ = os.RemoveAll(cleanupDir)
		}
	}()

	clock := storage.NewClock()
	cat := catalog.NewCatalog()

	tbl := &catalog.Table{
		Name: "accounts",
		Columns: []catalog.Column{
			{ID: 1, Name: "id", Type: catalog.TypeInt64, IsPrimaryKey: true},
			{ID: 2, Name: "holder", Type: catalog.TypeString},
			{ID: 3, Name: "balance", Type: catalog.TypeFloat64},
			{ID: 4, Name: "active", Type: catalog.TypeBool},
		},
		PrimaryKey: []uint32{1},
	}
	_ = cat.CreateTable("postgres", tbl)

	printHeader(file)

	// 1. Benchmark: 1,000,000 Bulk Writes (Batched Transactions)
	benchBulkInserts(file, engine, clock, tbl, *totalRows)

	// 2. Benchmark: 1,000,000 Concurrent Point Lookups (PK Reads)
	benchPointLookups(file, engine, clock, tbl, *totalRows, *concurrency)

	// 3. Benchmark: Vectorized Full Table Scan over 1,000,000 Rows
	benchVectorizedScan(file, engine, clock, cat, *totalRows)

	// 4. Benchmark: Vectorized Filter (WHERE clause over 1,000,000 Rows)
	benchVectorizedFilter(file, engine, clock, cat, *totalRows)

	// 5. Benchmark: Vectorized Aggregation (COUNT, SUM, AVG over 1,000,000 Rows)
	benchVectorizedAggregates(file, engine, clock, cat, *totalRows)

	// 6. Benchmark: 1,000,000 Concurrent Mixed Read/Write Transactions
	benchConcurrentMixed(file, engine, clock, tbl, *totalRows, *concurrency)

	logMessage(file, "==================================================================================================\n")
	logMessage(file, " Pressure benchmark complete. Performance metrics saved to %s\n", *outFile)
}

func benchBulkInserts(out io.Writer, engine *storage.Engine, clock *storage.Clock, tbl *catalog.Table, total int) {
	collector := NewCollector(50000)
	start := time.Now()

	batchSize := 1000
	for i := 0; i < total; i += batchSize {
		opStart := time.Now()
		tx := storage.NewTxn(engine, clock, false)
		for j := 0; j < batchSize && (i+j) < total; j++ {
			id := int64(i + j + 1)
			pk := storage.EncodeInt64(nil, id)
			_ = tx.PutRow(tbl.ID, pk, []any{id, fmt.Sprintf("AccountHolder_%d", id), float64(id) * 10.5, true})
		}
		_ = tx.Commit()
		collector.Record(time.Since(opStart))
	}

	res := collector.Summarize("1. 1,000,000 Bulk Writes", time.Since(start))
	res.TotalOps = int64(total)
	res.OpsPerSec = float64(total) / res.Duration.Seconds()
	printResult(out, res)
}

func benchPointLookups(out io.Writer, engine *storage.Engine, clock *storage.Clock, tbl *catalog.Table, total, workers int) {
	collector := NewCollector(50000)
	start := time.Now()
	var wg sync.WaitGroup

	opsPerWorker := total / workers
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for q := 0; q < opsPerWorker; q++ {
				id := int64((workerID*opsPerWorker+q)%total + 1)
				pk := storage.EncodeInt64(nil, id)
				opStart := time.Now()

				tx := storage.NewTxn(engine, clock, true)
				row, _ := tx.GetRow(tbl.ID, pk)
				_ = tx.Rollback()
				_ = row

				if q%10 == 0 {
					collector.Record(time.Since(opStart))
				}
			}
		}(w)
	}
	wg.Wait()

	res := collector.Summarize("2. 1,000,000 Concurrent Point Reads", time.Since(start))
	res.TotalOps = int64(total)
	res.OpsPerSec = float64(total) / res.Duration.Seconds()
	printResult(out, res)
}

func benchVectorizedScan(out io.Writer, engine *storage.Engine, clock *storage.Clock, cat *catalog.Catalog, total int) {
	collector := NewCollector(10)
	p := planner.NewPlanner(cat, engine)
	stmt, _ := parser.ParseSQL("SELECT id, holder, balance, active FROM accounts;")
	start := time.Now()

	for iter := 0; iter < 5; iter++ {
		opStart := time.Now()
		tx := storage.NewTxn(engine, clock, true)
		plan, _ := p.BuildPhysicalPlan(stmt, "postgres", tx)
		_ = plan.Init()

		for {
			chunk, err := plan.Next()
			if err != nil || chunk == nil {
				break
			}
		}
		_ = plan.Close()
		_ = tx.Rollback()
		collector.Record(time.Since(opStart))
	}

	res := collector.Summarize("3. Vectorized Scan (1M Rows)", time.Since(start))
	res.TotalOps = int64(total * 5)
	res.OpsPerSec = float64(res.TotalOps) / res.Duration.Seconds()
	printResult(out, res)
}

func benchVectorizedFilter(out io.Writer, engine *storage.Engine, clock *storage.Clock, cat *catalog.Catalog, total int) {
	collector := NewCollector(10)
	p := planner.NewPlanner(cat, engine)
	stmt, _ := parser.ParseSQL("SELECT holder, balance FROM accounts WHERE balance > 5000000.0 AND active = true;")
	start := time.Now()

	for iter := 0; iter < 5; iter++ {
		opStart := time.Now()
		tx := storage.NewTxn(engine, clock, true)
		plan, _ := p.BuildPhysicalPlan(stmt, "postgres", tx)
		_ = plan.Init()

		for {
			chunk, err := plan.Next()
			if err != nil || chunk == nil {
				break
			}
		}
		_ = plan.Close()
		_ = tx.Rollback()
		collector.Record(time.Since(opStart))
	}

	res := collector.Summarize("4. Vectorized Filter (1M Rows)", time.Since(start))
	res.TotalOps = int64(total * 5)
	res.OpsPerSec = float64(res.TotalOps) / res.Duration.Seconds()
	printResult(out, res)
}

func benchVectorizedAggregates(out io.Writer, engine *storage.Engine, clock *storage.Clock, cat *catalog.Catalog, total int) {
	collector := NewCollector(10)
	p := planner.NewPlanner(cat, engine)
	stmt, _ := parser.ParseSQL("SELECT COUNT(*), SUM(balance), AVG(balance) FROM accounts;")
	start := time.Now()

	for iter := 0; iter < 5; iter++ {
		opStart := time.Now()
		tx := storage.NewTxn(engine, clock, true)
		plan, _ := p.BuildPhysicalPlan(stmt, "postgres", tx)
		_ = plan.Init()

		for {
			chunk, err := plan.Next()
			if err != nil || chunk == nil {
				break
			}
		}
		_ = plan.Close()
		_ = tx.Rollback()
		collector.Record(time.Since(opStart))
	}

	res := collector.Summarize("5. Vectorized Aggregation (1M Rows)", time.Since(start))
	res.TotalOps = int64(total * 5)
	res.OpsPerSec = float64(res.TotalOps) / res.Duration.Seconds()
	printResult(out, res)
}

func benchConcurrentMixed(out io.Writer, engine *storage.Engine, clock *storage.Clock, tbl *catalog.Table, total, workers int) {
	collector := NewCollector(50000)
	start := time.Now()
	var wg sync.WaitGroup
	var ops atomic.Int64

	opsPerWorker := total / workers
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for q := 0; q < opsPerWorker; q++ {
				opStart := time.Now()
				if q%2 == 0 {
					// Read
					pk := storage.EncodeInt64(nil, int64((q%50000)+1))
					tx := storage.NewTxn(engine, clock, true)
					_, _ = tx.GetRow(tbl.ID, pk)
					_ = tx.Rollback()
				} else {
					// Write
					id := int64(2000000 + workerID*opsPerWorker + q)
					pk := storage.EncodeInt64(nil, id)
					tx := storage.NewTxn(engine, clock, false)
					_ = tx.PutRow(tbl.ID, pk, []any{id, "MixedUser", float64(id), true})
					_ = tx.Commit()
				}
				if q%10 == 0 {
					collector.Record(time.Since(opStart))
				}
				ops.Add(1)
			}
		}(w)
	}
	wg.Wait()

	res := collector.Summarize("6. 1M Mixed Read/Write Concurrency", time.Since(start))
	res.TotalOps = int64(total)
	res.OpsPerSec = float64(total) / res.Duration.Seconds()
	printResult(out, res)
}
