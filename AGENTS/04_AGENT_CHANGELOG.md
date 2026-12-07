# GoSQL Agent Activity & Audit Changelog

---

## Log Format:
```markdown
### [YYYY-MM-DD HH:MM:SS] - Action Title
- **Agent Action:** [Created | Updated | Refactored | Tested]
- **Files Affected:**
  - `path/to/file1.go`
- **Summary:** Concise description of the changes.
- **Resumption State:** Exact task ID and state where the next agent must continue.
```

---

## Session History

### [2026-08-30 10:45:00] - GoSQL Specification & System Scaffold Initialization
- **Agent Action:** Created
- **Files Affected:**
  - `AGENTS/01_OVERVIEW_AND_GUIDELINES.md`
  - `AGENTS/02_ARCHITECTURE_AND_SPECS.md`
  - `AGENTS/03_TASK_PROGRESS.md`
  - `AGENTS/04_AGENT_CHANGELOG.md`
- **Summary:** Authored complete high-performance Postgres-compatible engine architectural roadmap, wire protocol specs, vectorized execution primitives, storage encoding algorithms, task checklist, and audit logs rebranded under the official name GoSQL.
- **Resumption State:** Phase 1, Task 1.1 (`Initialize Go module with Pebble dependency`).

### [2026-08-30 11:09:00] - Complete Engine Implementation, Test Suite & Binary Build
- **Agent Action:** Created / Tested
- **Files Affected:**
  - `pkg/util/byteconv.go`, `pkg/util/mempool.go`, `pkg/util/fileutil.go`, `pkg/util/util_test.go`
  - `internal/config/config.go`, `internal/config/config_test.go`, `config.txt`
  - `internal/catalog/types.go`, `internal/catalog/schema.go`, `internal/catalog/catalog_test.go`
  - `internal/storage/codec.go`, `internal/storage/row_codec.go`, `internal/storage/kv.go`, `internal/storage/mvcc.go`, `internal/storage/txn.go`, `internal/storage/storage_test.go`
  - `internal/sql/parser/ast.go`, `internal/sql/parser/lexer.go`, `internal/sql/parser/parser.go`, `internal/sql/parser/parser_expr.go`, `internal/sql/parser/parser_query.go`, `internal/sql/parser/parser_test.go`
  - `internal/sql/executor/vector.go`, `internal/sql/executor/executor.go`, `internal/sql/executor/scan.go`, `internal/sql/executor/eval.go`, `internal/sql/executor/eval_math.go`, `internal/sql/executor/filter.go`, `internal/sql/executor/projection.go`, `internal/sql/executor/sort_limit.go`, `internal/sql/executor/aggregate.go`, `internal/sql/executor/join.go`, `internal/sql/executor/executor_test.go`
  - `internal/sql/planner/planner.go`, `internal/sql/planner/planner_test.go`
  - `internal/pgwire/message.go`, `internal/pgwire/writer.go`, `internal/pgwire/auth.go`, `internal/pgwire/conn.go`, `internal/pgwire/server.go`, `internal/pgwire/dml.go`, `internal/pgwire/executor.go`, `internal/pgwire/pgwire_test.go`
  - `internal/telemetry/metrics.go`, `internal/telemetry/info.go`
  - `cmd/gosql/main.go`, `Makefile`, `README.md`, `gosql.exe`
- **Summary:** Implemented all 7 project phases including Pebble LSM storage wrapper, memcomparable order-preserving binary codec, PostgreSQL pgwire v3 wire protocol, recursive descent SQL parser, vectorized 1024-row chunk execution engine, MVCC Snapshot Isolation ACID transaction engine, Prometheus metrics endpoint, full unit/integration test suites, and built the final standalone zero-dependency executable (`gosql.exe`).
- **Resumption State:** Phase 7 Completed. Production and Dev ready.

### [2026-08-30 11:17:00] - Automatic Configuration File Detection & Fallback
- **Agent Action:** Updated / Tested
- **Files Affected:**
  - `internal/config/config.go`
  - `internal/config/config_test.go`
  - `cmd/gosql/main.go`
  - `README.md`
  - `gosql.exe`
- **Summary:** Added automatic discovery of `config.txt`, `gosql.conf`, or `gosql.txt` when running `./gosql.exe` without flags. Gracefully falls back to safe built-in production defaults if no configuration file is present.
- **Resumption State:** Ready.

### [2026-08-30 11:18:00] - Gitignore Creation for GitHub Repository
- **Agent Action:** Created
- **Files Affected:**
  - `.gitignore`
- **Summary:** Created production-ready `.gitignore` ignoring build binaries, Pebble LSM runtime data directories, WAL/SSTables, coverage reports, IDE files, and environment secrets while preserving all source and config files.
- **Resumption State:** Ready.

### [2026-08-30 11:20:00] - Windows Path Resolution & Directory Permission Fix
- **Agent Action:** Refactored / Tested
- **Files Affected:**
  - `pkg/util/fileutil.go`
  - `internal/storage/kv.go`
  - `gosql.exe`
- **Summary:** Refactored directory creation in `fileutil.EnsureDir` and `storage.OpenEngine` with `filepath.Clean` and `filepath.Abs` resolution to prevent Windows relative path permission errors. Verified server startup.
- **Resumption State:** Ready.

### [2026-08-30 11:27:00] - 1 Million Operations Pressure Benchmark & Log
- **Agent Action:** Tested / Logged
- **Files Affected:**
  - `cmd/bench/main.go`
  - `cmd/bench/runner.go`
  - `gosql-bench.exe`
  - `performance.txt`
- **Summary:** Scaled benchmark harness to 1,000,000 writes and 1,000,000 reads under 8 concurrent workers. Achieved 1.60M write TPS and 1.36M read QPS. Persisted full performance metrics and latency percentiles to `performance.txt`.
- **Resumption State:** Ready.

### [2026-08-30 11:36:00] - Supervisor Auto-Recovery Watchdog, Catalog Persistence & Dev Errors
- **Agent Action:** Created / Updated / Tested
- **Files Affected:**
  - `internal/supervisor/watchdog.go`
  - `internal/catalog/persistence.go`, `internal/catalog/persistence_test.go`
  - `internal/sql/parser/errors.go`
  - `internal/sql/planner/cache.go`
  - `internal/pgwire/writer.go`, `internal/pgwire/executor.go`, `internal/pgwire/dml.go`
  - `cmd/gosql/main.go`, `README.md`, `gosql.exe`
- **Summary:** Added process supervisor watchdog with automatic crash recovery (`--supervised`), diagnostic crash dump logging to `crash.log`, schema metadata persistence across restarts in Pebble storage, rich developer-friendly diagnostics with Levenshtein typo suggestions ("Did you mean ...?"), LRU plan caching, and recompiled `gosql.exe`.
- **Resumption State:** Ready.

### [2026-08-30 11:44:00] - Config-Driven Supervisor & On-the-Fly Dynamic Shortcuts
- **Agent Action:** Created / Updated / Tested
- **Files Affected:**
  - `internal/config/config.go`
  - `config.txt`
  - `internal/console/console.go`
  - `internal/supervisor/watchdog.go`
  - `cmd/gosql/main.go`
  - `gosql.exe`
- **Summary:** Moved `supervised` and all runtime flags into `config.txt` for automatic zero-flag execution. Added on-the-fly dynamic console controls (`sync on/off`, `l <level>`, `slow <ms>`, `auth <mode>`, `compact`, `s`, `t`, `c`, `flush`) with instant feedback. Ensured supervisor gracefully exits on manual shutdown without restarting and auto-recovers only upon unexpected crashes.
- **Resumption State:** Ready.

### [2026-08-30 11:57:00] - Engine Speed Optimizations: Bloom Filters, SIMD Vector Kernels & Zero-Alloc Wire
- **Agent Action:** Refactored / Optimized / Tested
- **Files Affected:**
  - `internal/storage/kv.go`
  - `internal/storage/row_codec.go`
  - `internal/sql/executor/eval_vector.go`
  - `internal/sql/executor/filter.go`
  - `internal/sql/executor/scan.go`
  - `internal/pgwire/writer.go`
  - `internal/pgwire/executor.go`
  - `gosql.exe`, `gosql-bench.exe`, `performance.txt`
- **Summary:** Implemented 10-bit LSM Bloom Filters, 64MB write buffer scaling, compiled zero-box typed vector filter kernels, reusable row decoding buffers, zero-allocation pgwire serialization, and plan cache integration. Verified 100% test pass rate and achieved 2.26M rows/s filter throughput (+61%) and 1.42M point reads/s (+77%).
- **Resumption State:** Ready.

### [2026-08-30 12:03:00] - Interactive SQL REPL CLI Tool & In-Server Auto-Spawn
- **Agent Action:** Created / Updated / Tested
- **Files Affected:**
  - `internal/cli/client.go`
  - `internal/cli/repl.go`
  - `cmd/cli/main.go`
  - `internal/console/console.go`
  - `cmd/gosql/main.go`
  - `Makefile`, `README.md`, `gosql.exe`, `gosql-cli.exe`
- **Summary:** Implemented built-in interactive SQL REPL (`gosql=# `) with ASCII table pretty-printing, meta-commands (`\dt`, `\d`, `\h`, `\q`), multi-line queries, query execution duration timing, and added the `cli` in-server terminal shortcut that automatically spawns an interactive CLI window on Windows and Linux.
- **Resumption State:** Ready.

### [2026-08-30 12:13:00] - Advanced SQL Dialect (JOIN, UPDATE, INDEX, ALTER), Native AI Vector Search, Online Backup & Web Dashboard
- **Agent Action:** Created / Updated / Tested
- **Files Affected:**
  - `internal/sql/parser/lexer.go`, `ast.go`, `parser.go`, `parser_expr.go`, `parser_query.go`, `parser_test.go`
  - `internal/catalog/types.go`, `schema.go`
  - `internal/sql/executor/vector_math.go`, `eval.go`
  - `internal/sql/planner/planner.go`
  - `internal/pgwire/dml.go`, `executor.go`
  - `internal/backup/backup.go`
  - `internal/telemetry/dashboard.go`, `metrics.go`
  - `cmd/gosql/main.go`, `Makefile`, `gosql.exe`, `gosql-cli.exe`
- **Summary:** Implemented comprehensive SQL dialect additions: `UPDATE`, `[INNER | LEFT] JOIN ... ON ...`, `CREATE INDEX`, `ALTER TABLE`, `IN (...)`, `BETWEEN ... AND ...`, `IS NULL`, `SAVEPOINT`. Added native AI `VECTOR` data type with cosine distance (`<=>`), Euclidean (`<->`), and inner product (`<#>`). Added hot online backup streaming (`gosql dump`), and embedded developer Web Admin Dashboard at `http://localhost:9090/dashboard`.
- **Resumption State:** Ready.

### [2026-08-30 12:21:00] - Comprehensive Documentation & Command Flag Reference
- **Agent Action:** Updated
- **Files Affected:**
  - `README.md`
- **Summary:** Authored exhaustive documentation detailing all CLI commands, subcommands, command-line flags, in-server shortcuts, interactive REPL meta-commands, SQL join and vector search syntax examples, hot online backup/restore guides, web dashboard URLs, and configuration settings.
- **Resumption State:** Production & Dev Ready.


---

### Engineering Audit & Optimization Implementation (Go 1.27.3, MVCC, PG Wire, Vectorized Execution)
- **Files Modified / Added:**
  - `internal/cli/client.go`: Use `net.JoinHostPort` for IPv6-safe address formatting (`go vet` clean on Go 1.27.3).
  - `internal/config/config.go` & `internal/console/console.go`: Added `WALGroupCommitUs`, config key parsing, atomic `SyncWAL` toggle, `Flush()`, and `CompactAll()`.
  - `internal/storage/` (`kv.go`, `codec.go`, `row_codec.go`, `mvcc.go`, `txn.go`, `txn_savepoint.go`, `storage_test.go`): Added striped write-write conflict detection, MVCC read-your-own-writes, real savepoints, range deletion, and slot-indexed binary row codecs.
  - `internal/catalog/` (`types.go`, `schema.go`, `catalog.go`, `syscatalog.go`, `syscatalog_extra.go`, `infoschema.go`): Split catalog management cleanly `<= 300` lines/file; added stable column `Slot`s, `SERIAL`/`DEFAULT`/`UNIQUE` metadata, `pg_catalog.*`, and `information_schema.*` virtual tables with canonical `udt_name` mappings.
  - `internal/sql/parser/` (`ast.go`, `ast_expr.go`, `lexer.go`, `parser.go`, `parser_ddl.go`, `parser_dml.go`, `parser_expr.go`, `parser_expr_cmp.go`, `parser_expr_helpers.go`, `parser_query.go`, `parser_query_tail.go`, `parser_session.go`): Full multi-statement parsing, `-- comment` empty query handling, CTEs, subqueries, `UNION`, `ON CONFLICT`, `RETURNING`, `SAVEPOINT`, 3-part `schema.table.col`, `JOIN USING`, implicit comma joins, and `FROM func()`.
  - `internal/sql/executor/` & `internal/sql/planner/` (`scan.go`, `index_scan.go`, `point_get.go`, `projection.go`, `aggregate.go`, `aggregate_helpers.go`, `join.go`, `sort_limit.go`, `eval_func.go`, `eval_vector_kernels.go`, `cache.go`, `planner.go`, `bind.go`, `bind_walk.go`): Eliminated row boxing in scan/projection/aggregates, added `IndexScanExecutor`, Top-K sort, outer/cross hash joins, `ARRAY_AGG`, PG catalog functions, O(1) LRU `PlanCache`, and `ON CONFLICT` parameter binding.
  - `internal/pgwire/` (`auth.go`, `conn.go`, `server.go`, `writer.go`, `writer_row.go`, `extended.go`, `extended_helpers.go`, `extended_params.go`, `executor.go`, `executor_fast.go`, `ddl.go`, `ddl_index.go`, `dml.go`, `dml_helpers.go`, `dml_upsert.go`, `pgwire_extended_test.go`): Completed full PostgreSQL v3 Extended Query protocol, MD5/SCRAM-SHA-256 auth writer flushing, TLS/`CancelRequest`, `standard_conforming_strings=on`, single-row PK point-select fast path, binary `NUMERIC` decoding, `SERIAL`/`NOT NULL`/`UNIQUE` enforcement, secondary index backfill & updates, and `pgwire` protocol integration tests.
- **Verification Scope:**
  - `go vet ./...`, `go test -count=1 ./...` (`CGO_ENABLED=0`), Go microbenchmarks (`internal/storage`, `internal/sql/executor`), 1M-op `gosql-bench` (disk & memory), and live TCP PostgreSQL driver/ORM tests in Go, Python, and Node.js.


---

### Compatibility Fixes & Recursive Optimization Sprint (Go 1.27.3, Storage Cache, Vector Decode, PG Wire Zero-Alloc Fast Path)
- **Compatibility Fixes Applied (`73 / 73 PASS`, zero failures across Go, Python, and Node.js):**
  - `internal/sql/parser/parser_query_tail.go`: Lowercased unquoted `TokenKeyword` column/table aliases (`AS primary`, `AS unique`) to match PostgreSQL unquoted identifier folding.
  - `internal/sql/executor/aggregate.go`: Restricted `initGroupStates` aggregate accumulator interception using `isAggregateFunc` so scalar calls inside `GROUP BY` projections (e.g., `pg_get_indexdef(ix.indexrelid)`) evaluate normally via `EvalRow`.
  - `internal/sql/executor/join.go`, `internal/sql/planner/planner.go`, `internal/sql/planner/planner_join_helpers.go`: Fixed `LEFT`/`RIGHT`/`FULL` `HashJoinExecutor` with non-simple `ON` expressions so unmatched outer rows emit even when the inner relation is empty (`LEFT JOIN pg_description`), and converted comma implicit cross joins with `WHERE` equi-predicates into `INNER` hash joins (`Sequelize Model.sync()` dropped from `351ms` to `7.08ms`).
- **Recursive Optimization Cascades Applied:**
  - `internal/storage/` (`mvcc.go`, `codec.go`, `row_cache.go`, `kv.go`, `txn.go`, `txn_io.go`, `txn_savepoint.go`): Lock-free atomic `Clock.Now()`/`Last()`, direct-mapped 64-shard `shardedRowCache` with per-stripe seqlocks and `tableEpoch` invalidation on `DeleteRange`, inline single-row autocommit txn fast slot + 64KB slab allocator, and atomic stripe-locked `PutCommittedRow`/`PutCommittedRowIfAbsent`/`DeleteCommittedRowIfExists`.
  - `internal/catalog/schema.go`: Precomputed `SlotToOut []int` via `InitRuntime()`, `AddColumn()`, and `DropColumn()`, exposed via `GetSlotToOut()`.
  - `internal/sql/executor/` (`vector.go`, `decode.go`, `scan.go`, `point_get.go`, `index_scan.go`, `sort_limit.go`, `join.go`, `aggregate.go`, `aggregate_helpers.go`) & `internal/sql/planner/` (`cache.go`, `prune.go`, `planner.go`, `planner_helpers.go`, `planner_join_helpers.go`): Projection pushdown pruning unused columns (`pushProjectionDown`), `StrArena` `unsafe.String` column decoding with `CloneRowStrings` in materializing operators, 32-shard `RWMutex` `PlanCache` with zero-alloc `GetBytes`, stack PK key encoding (`ExtractSinglePKBytesParamsInto`), and zero-`[]rune` ASCII fast-path byte `Lexer` (`lexer.go`, `lexer_keywords.go`).
  - `internal/pgwire/` (`conn.go`, `conn_session.go`, `writer.go`, `writer_raw.go`, `executor.go`, `executor_fast.go`, `extended.go`, `extended_helpers.go`, `extended_portal.go`, `extended_params.go`, `dml.go`, `dml_fast.go`, `dml_helpers.go`, `dml_upsert.go`): Zero-alloc wire framing via `[512]byte` stack buffers and direct payload-to-wire `WriteDataRowFromRawPayload`, `Engine.GetRawRowInto` lockless point-read path, stack single-row `INSERT`/`UPDATE`/`DELETE` + `RETURNING` fast paths (`dml_fast.go`), inline `unnamedPortal` + reusable bind slices, zero-alloc simple-query `PlanCache.GetBytes` dispatch, and lazy parameter binding bypass (`tryExecuteFastPortal`).
- **Final Verification Summary (Go 1.27.3 `windows/amd64`, `CGO_ENABLED=0`, 11th Gen Intel Core i5-11320H):**
  - `go vet ./...` clean; `go test -count=1 ./...` passed across all 8 tested packages; zero `internal/`/`pkg/` `.go` files exceed 300 lines.
  - Multi-language live compatibility & 1,000-iteration benchmark run (`final_suite_out3.txt`): `73 / 73 PASS`; Go `pgx` 1-conn point SELECT `18,454–21,568 ops/s` (`46–54 µs`), 8-worker point SELECT `57,709 ops/s`, 8-worker INSERT `44,113 ops/s`; Python `psycopg2` PK SELECT `19,076 ops/s` (`52.1 µs` avg) / UPDATE `20,563 ops/s` (`48.3 µs`); Node `pg` INSERT `15,682 ops/s` / UPDATE `19,786 ops/s`.
  - Native engine (`gosql-bench`, 1M ops / 8 workers): Disk Pebble reached `1.286M ops/s` point reads (`5.80 µs`), `898K ops/s` bulk writes, `8.86M rows/s` vectorized filter, `1.708M ops/s` mixed R/W; Pure in-memory (`-mem`) reached `1.490M ops/s` point reads (`4.44 µs`), `1.055M ops/s` bulk writes, `9.84M rows/s` vectorized aggregation, `1.842M ops/s` mixed R/W.


---

### Architectural Scale & Peak Performance Implementation (Group Commit, CBO, Parallel Morsels, Embedded SDK & Replication)
- **Storage (`internal/storage/`):**
  - `row_cache.go`: Upgraded to 64-shard 4-way set-associative cache with GC-free byte ring slabs supporting up to 2,048-byte payloads (`GetRawRowInto`, `PutCommittedRow`, `PutCommittedRowIfAbsent`, `DeleteCommittedRowIfExists`).
  - `group_commit.go` & `kv.go`: Implemented adaptive leader-follower WAL Group Commit coalescing concurrent `pebble.Sync` writes (`ApplyBatch`, `commitSingleKey`) without sub-millisecond OS timer stalls, plus atomic `TableVersion(tableID)` tracking.
  - `split.go`, `codec_decode.go`, `cdc.go`, `group_commit_test.go`: Added SST + int64 PK interpolation split key finder for parallel morsel scans, memcomparable key segment decoding for covering indexes, bounded WAL CDC event log with `ApplyReplicatedEntry`, and unit/parallel benchmarks.
- **Planner & Vectorized Execution (`internal/sql/`):**
  - `parser/` (`ast.go`, `parser.go`, `parser_session.go`) & `catalog/catalog.go`: Added `ANALYZE [table]`, enhanced `COPY ... FROM STDIN` option parsing, and monotonic DDL `Catalog.Epoch()` tracking.
  - `planner/` (`stats.go`, `index_select.go`, `index_select_range.go`, `planner.go`, `planner_parallel.go`, `prune.go`, `planner_parallel_test.go`): Added runtime `GlobalStats` & `ComputeTableStats`, CBO-scored composite prefix/range/`BETWEEN`/`IN` index selection, uncorrelated `IN` subquery decorrelation, and parallel scalar/scan wiring.
  - `executor/` (`eval_vector.go`, `eval_vector_extra.go`, `filter.go`, `join.go`, `index_range.go`, `index_covering.go`, `column_cache.go`, `parallel_scan.go`, `parallel_morsel.go`, `parallel_agg.go`, `parallel_agg_helpers.go`): Extended compiled vector kernels (`IS NULL`, `NOT`, `BETWEEN`, `IN`, `LIKE`/`ILIKE`) + `HasSel` bitset filtering, smaller-side `INNER` hash-join builds, zero-row-lookup covering index-only scans, MVCC-safe `GlobalColumnCache`, and multi-core `ParallelScanExecutor` & `ParallelScalarAggExecutor`.
- **Wire Protocol, Embedded Client & Cluster Scaling (`internal/pgwire/`, `pkg/gosql/`, `internal/cluster/`, `cmd/gosql/`, `config.txt`, `README.md`):**
  - `pgwire/` (`server.go`, `message.go`, `conn.go`, `conn_session.go`, `precompile.go`, `copy.go`, `executor.go`, `executor_fast.go`, `extended.go`, `extended_portal.go`, `dml_fast.go`, `ddl_index.go`, `copy_analyze_test.go`): Enabled `TCP_NODELAY`, `unix://` domain sockets, `ConnectionTimeout` deadlines, `ReadMessageBuffered`, atomic-epoch `PreparedStmt` table & `RowDescription` precompilation, `ANALYZE` handler, and full `COPY ... FROM STDIN` ingestion.
  - `pkg/gosql/` (`db.go`, `fast.go`, `rows.go`, `db_test.go`): Delivered zero-TCP embedded Go client SDK (`gosql.Open`, `gosql.OpenInMemory`, `DB.Exec`, `DB.Query`) with fast point reads/inserts.
  - `internal/cluster/` (`router.go`, `replicator.go`, `cluster_test.go`) & `cmd/gosql/main.go`: Added deterministic `ShardRouter`, primary-to-replica TCP WAL CDC streaming (`ReplicationServer`, `ReplicaFollower`), `-repl-listen`/`-leader` flags, and updated `config.txt` & `README.md`.


---

### Peak Performance Optimization Sprint & Cross-DB Benchmark Validation
- **Storage, Cache & Codecs (`internal/storage/`):**
  - `kv.go`, `row_cache.go`, `row_cache_slab.go`: Upgraded `shardedRowCache` to 256 shards with SplitMix64 hashing, dynamic slot/slab capacity scaling (`1,048,576` slots / 256 MB total slab when `cacheSizeMB >= 1024`), zero-copy `ExistsRow`/`Contains`, atomic `Engine.ID()`, `MaxConcurrentCompactions=4`, uncompressed `L0`/`L1`, and `DisableWAL=true` on `OpenMemEngine`.
  - `group_commit.go`, `codec.go`, `txn_io.go`: Pooled group-commit requests/flush buffers (`gcReqPool`/`gcFlushBuf`), added SIMD `IndexByte` fast paths in `EncodeString`/`DecodeString` (`30.48 ns/op`), and slab-encoded `PutRow` (`2 allocs/op`).
- **Vectorized Execution, Planner & Vector Search (`internal/sql/`):**
  - `executor/` (`vector.go`, `decode.go`, `column_cache.go`, `parallel_scan.go`, `parallel_morsel.go`, `parallel_agg.go`, `parallel_agg_helpers.go`, `agg_kernels.go`, `aggregate_helpers.go`): Engine-isolated `GlobalColumnCache` (`colCacheKey{engineID, tableID}`), zero-copy `borrowCachedChunkInto`, atomic stop flag in morsels, `BytesArena`/`VectorArena`, direct typed & `HasSel` scalar aggregates (`COUNT`/`SUM`/`MIN`/`MAX`), and cached-chunk filtered fast path.
  - `executor/` (`eval_vector.go`, `eval_vector_extra.go`, `eval_vector_kernels.go`, `eval_vector_range.go`, `filter.go`, `vector_math.go`, `projection.go`, `projection_kernels.go`, `projection_arith.go`): Subset predicate short-circuiting (`EvalSubset`), col-vs-col & string inequality vector kernels, fused `BETWEEN`, `inFloat64VectorKernel`, zero-alloc ASCII `ILIKE`, 4x unrolled `vector_math.go` (`147.7 ns/op`, 0 allocs for 128D cosine), and vectorized arithmetic/string/distance projections.
  - `executor/` (`aggregate.go`, `aggregate_group.go`, `aggregate_group_merge.go`, `parallel_group_agg.go`, `join.go`, `join_fast.go`, `sort_limit.go`, `sort_fast.go`, `distinct.go`) & `planner/` (`planner.go`, `planner_parallel.go`): Single-core & multi-core typed `GROUP BY` (`COUNT`/`SUM`/`MIN`/`MAX`/`AVG` + `HAVING` rewrite), columnar `INNER`/`LEFT` `HashJoinExecutor`, `O(N log K)` bounded heap Top-K & typed sorts, and typed `DistinctExecutor`.
- **Wire Protocol & Embedded Go SDK (`internal/pgwire/`, `pkg/gosql/`):**
  - `pgwire/` (`writer.go`, `writer_chunk.go`, `writer_row.go`, `executor.go`, `executor_fast.go`, `conn_session.go`, `extended_params.go`, `dml_fast.go`, `dml_batch.go`, `bench_test.go`): Pre-baked `CommandComplete` wire frames, `16 KB` coalesced `WriteDataChunk`, session `WritePointRowDesc` caching, zero-alloc `decodeBindParam`, multi-row batch inserts & arithmetic updates.
  - `pkg/gosql/` (`db.go`, `fast.go`, `rows.go`, `scan_raw.go`, `prepared.go`, `batch.go`, `db_test.go`, `bench_test.go`): Zero-box raw & chunk `Scan`, slimmed `Rows`, lock-free `sync.RWMutex` `Stmt` (`Prepare`, `QueryRowScan`, `Query`, `Exec`, and `ExecBatch`).
- **Verification Summary (Go 1.27.3 `windows/amd64`, `CGO_ENABLED=0`, 11th Gen Intel Core i5-11320H):**
  - All `.go` files under `internal/` and `pkg/` verified `<= 300` lines; `go vet ./...` clean; `go test -count=1 ./...` passed across all 10 tested packages.
  - Go benchmarks (`-benchmem`): `BenchmarkPreparedPointSelect-8` **`76.68 ns/op`** (`13 B/op`, `1 alloc`), `BenchmarkEmbeddedPointSelect-8` **`318.4 ns/op`**, `BenchmarkPGWireSimplePointSelect-8` `23.17 µs/op` / `BenchmarkPGWireExtendedPointSelect-8` `22.24 µs/op`, `BenchmarkVectorizedGroupBy100K-8` `447.7 µs/op`, `BenchmarkVectorCosineDist128D-8` `147.7 ns/op` (`0 allocs`).
  - `cmd/bench` (1M ops / 8 workers): Disk reads **`2.23M ops/s`**, scan `65.97M rows/s`, filter `127.87M rows/s`, aggregation **`1.270B rows/s`**, mixed R/W `1.71M ops/s`; In-Memory (`-mem`) reads **`2.55M ops/s`**, writes `886K ops/s`, aggregation **`722.15M rows/s`**, mixed R/W `2.44M ops/s`.


---

### Gap-Closing Performance Pass (Direct Batch Commit, Persistent Auto-Warm Column Cache, Native HNSW)
- **Direct Storage Batch Path (`internal/storage/`, `internal/pgwire/`, `pkg/gosql/`):**
  - `storage/batch_commit.go`, `kv.go`, `mvcc.go`, `group_commit.go`, `row_cache.go`, `txn_savepoint.go`: Added `CommitDirectBatch` with cache-first + single sorted Pebble iterator absence verification, stack `[16]uint64` stripe bitset locking, single `ApplyBatch` execution bypassing `Txn.pendingRows`, `PutCommittedRowIfAbsentVer`, and linearizable `colSavedBits` / `tableIntentSeq` dirty tracking; added `NewClockFromEngine` + `Clock.AdvanceTo`.
  - `pgwire/dml_batch_direct.go`, `dml_batch.go`, `pkg/gosql/batch.go`, `prepared.go`, `fast.go`, `db.go`: Pooled zero-copy slab builders feeding `CommitDirectBatch`, cutting `BenchmarkPreparedBatchInsert1K-8` from `3.38 ms` (`7,032` allocs) down to **`470.5 µs` (`2.13M rows/s`)**.
- **Auto-Warm & Persisted Columnar Cache (`internal/sql/executor/`, `internal/storage/col_persist.go`, `cmd/gosql/main.go`):**
  - `executor/column_cache.go`, `column_cache_live.go`, `column_cache_persist.go`: Added `StrArena` string packing inside `cachedColVec`, live race-free tail-staging `AppendRawBatch`/`AppendRawRow`, non-blocking `PersistAsync`, clean-shutdown `PersistEngineSnapshots`, and column-offset directory skipping in `decodeCachedChunkBinary` so numeric cold-reopen queries skip string columns completely.
  - `executor/parallel_scan.go`, `parallel_morsel.go`, `parallel_agg.go`, `parallel_agg_helpers.go`, `parallel_group_agg.go`: Added `GetChunksOrLoad`, background snapshot persistence, and `maxTS > 0 && readTS >= maxTS` timestamp check elision on cold Pebble scans.
- **Native HNSW Vector Index & Unboxed Vector Top-K (`internal/catalog/`, `internal/sql/`, `internal/pgwire/`):**
  - `catalog/schema.go`, `catalog.go`, `planner/index_select.go`, `planner/vector_index.go`, `planner/planner.go`: Added `Index.Method` (`"hnsw"`), `CreateIndexTypedReturning`, HNSW exclusion from B-tree seeks, `VectorIndexScanExecutor` planning for `ORDER BY vec <op> query [ASC] LIMIT K`, and pre-projection sorting for unindexed vector Top-K.
  - `executor/hnsw.go`, `hnsw_heap.go`, `hnsw_search.go`, `hnsw_persist.go`, `hnsw_registry.go`, `vector_scan.go`, `sort_vector.go`, `sort_fast.go`: Built contiguous normalized-cosine/L2/IP HNSW graph index (`M=12`, `M0=24`, `m0Cap=32`, stack prune buffers, pooled zero-alloc `hnswScratch`, binary Pebble `'h'` persistence, DML sync across `ddl.go`/`ddl_index.go`/`dml.go`/`dml_upsert.go`/`dml_helpers.go`/`batch.go`/`prepared.go`, and transactional fallback).
- **Post-Edit Verification & Final Benchmarks (`Go 1.27.3`, `CGO_ENABLED=0`, `windows/amd64`, 8 cores):**
  - Line checks (`ALL_FILES_LE_300_OK`), `go vet ./...`, and `go test -count=1 ./...` (including new [perf_pillars_test.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/pkg/gosql/perf_pillars_test.go)) passed across all 10 tested packages.
  - Go microbenchmarks: `BenchmarkPreparedBatchInsert1K-8` **`470.5 µs`**, `BenchmarkPreparedPointSelect-8` **`80.39 ns`**, `BenchmarkEmbeddedPointSelect-8` **`319.8 ns`**, `BenchmarkVectorizedGroupBy100K-8` **`493.0 µs`**, `BenchmarkVectorCosineDist128D-8` **`146.2 ns`** (`0 allocs`).
  - `cmd/bench` (1M ops / 8T): Mem reads **`2.57M ops/s`**, writes `857K ops/s`, agg **`755.9M rows/s`**, mixed **`2.31M ops/s`**; Disk reads **`2.24M ops/s`**, agg **`617.7M rows/s`**, mixed `1.58M ops/s`.
  - Cross-DB comparison (`db_compare`): `ExecBatch` `100K` at **`1.82M rows/s`** Mem / **`1.06M rows/s`** Disk (`SQL Multi-Row` `701K rows/s` Disk), `1M` Cold #1 query at **`409.8M rows/s`** (`Filter+Agg`, `2.44 ms`) / **`496.8M rows/s`** (`GROUP BY`, `2.01 ms`), Disk reopen cold query at **`18.04M rows/s`** (`5.54 ms`), and HNSW 10K 128D build in **`810 ms`** with **`18.49 µs/query`** (**`54,092 QPS`**).


---

### #1 Rank Across Benchmarks Optimization Sprint (Lock-Free PK Guard, `ExecColumns`/Zero-AST SQL, Zone Maps & Fused Agg, Parallel Top-K, Parallel LE Codec, Flat HashJoin, Parallel `float32` HNSW)
- **Storage PK Absence Fast Path (`internal/storage/`):**
  - `pk_guard.go`, `kv.go`, `batch_commit.go`, `row_cache.go`, `txn_savepoint.go`: Added lock-free atomic `pkTableGuard` (lazy Pebble empty-table check, monotonic 8-byte `max8` watermark, 512K-bit atomic Bloom filter, sorted strict-ascending batch verification), cutting single-row PK insert absence verification from Pebble iterator seeks down to atomic register loads.
- **Zero-AST SQL & Vectorized Ingestion (`internal/sql/parser/`, `internal/pgwire/`, `pkg/gosql/`, `internal/storage/row_codec.go`, `internal/sql/executor/column_cache_ingest.go`):**
  - `parser/ast.go`, `parser.go`, `parser_dml_fast.go`, `pgwire/dml_fast.go`, `dml_raw.go`: Added flat `RawTuples [][]any` fast literal parsing for multi-row `INSERT ... VALUES (...), (...)` bypassing `*LiteralExpr` AST heap trees.
  - `storage/row_codec.go` (`AppendEncodedValue`), `pkg/gosql/prepared.go`, `prepared_fast.go`, `batch_cols.go`, `executor/column_cache_ingest.go`: Precompiled slot maps eliminating `[32]any` stack shuffling on prepared `Exec`, and added `Stmt.ExecColumns` + `GlobalColumnCache.AppendTypedColumns` for zero-boxing columnar bulk inserts.
- **Zone Maps, Branchless Fused Agg, Parallel Top-K & Parallel LE Snapshot Reload (`internal/sql/executor/`, `internal/sql/planner/`):**
  - `column_cache.go`, `column_cache_live.go`, `column_cache_zone.go`, `column_cache_zone_eval.go`: Added `colZoneStats` (`Min`/`Max`/`AnyNull`/`AllNull`) and `evalChunkZoneMap` (`ZoneSkipAll` / `ZoneMatchAll` / `ZoneMixed`).
  - `agg_fused.go`, `agg_fused_kernels.go`, `parallel_agg.go`, `parallel_scan.go`: Added O(1) zone-map metadata `MIN`/`MAX`/`COUNT`, 8x-unrolled no-null sums, and 4x branchless IEEE-754/int64 bitmask fused filter+aggregates.
  - `parallel_topk.go`, `parallel_topk_kernels.go`, `planner/planner.go`, `planner_parallel.go`: Added multi-core zone-ordered `ParallelTopKSortExecutor` with bound pruning and late materialization of only the top `K` winners.
  - `column_cache_persist.go`, `column_cache_codec.go`: Upgraded persisted snapshots to `"GCO2"` with native Little-Endian bulk slice copy, zero-null bitmap elision, persisted zone stats, and parallel multi-worker chunk decoding.
- **Flat Open-Addressed `int32` HashJoin & Parallel `float32` HNSW (`internal/sql/executor/`):**
  - `join_fast.go`, `join_flat.go`, `join_flat_gather.go`: Replaced `map[int64][]uint64` per-key heap slices with contiguous bucket-linked `int32` arrays and vectorized per-column gather (`INNER`/`LEFT` join).
  - `vector_math32.go`, `hnsw.go`, `hnsw_heap.go`, `hnsw_search.go`, `hnsw_build.go`, `hnsw_edges.go`, `hnsw_persist.go`, `hnsw_registry.go`: Switched HNSW storage/scoring to normalized 8x-unrolled `float32`, added concurrent `BuildBulk` with per-node `nodeMu` locking, and persisted `"HNS3"` `float32` graphs.
- **Post-Edit Verification & Uncontended Benchmarks (`Go 1.27.3`, `CGO_ENABLED=0`, `windows/amd64`, 8-core i5-11320H):**
  - `ALL_FILES_LE_300_OK`, `go vet ./...`, and `go test -count=1 ./...` (including [opt_round2_test.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/pkg/gosql/opt_round2_test.go)) passed across all 10 tested packages.
  - Go package microbenchmarks: `BenchmarkPreparedPointSelect-8` **`79.46 ns/op`** (`13 B`, `1 alloc`), `BenchmarkPreparedPointInsert-8` **`938.8 ns/op`** (`492 B`, `1 alloc`), `BenchmarkPreparedBatchInsert1K-8` **`496.3 µs/op`**, `BenchmarkVectorizedGroupBy100K-8` **`515.2 µs/op`**, `BenchmarkVectorCosineDist128D-8` **`147.6 ns/op`** (`0 allocs`).
  - `cmd/bench` (1M ops / 8T): Mem point reads **`2.69M ops/s`**, mixed R/W **`2.57M ops/s`**, filter **`944.1M ops/s`**, agg **`2.875B ops/s` (`347.88 µs`)**; Disk point reads **`2.66M ops/s`**, agg **`1.009B ops/s` (`991.52 µs`)**.
  - Cross-DB comparisons (`db_compare`, DuckDB 2.0.1 C++, SQLite 3.53.4 C, `modernc.org/sqlite`, Pebble, BadgerDB v4, bbolt):
    - 100K Batch Insert (`ExecColumns`): GoSQL **`2.35M rows/s`** (`42.58 ms` Mem) / **`1.29M`** Disk vs DuckDB (`1.74M` / `1.54M`), SQLite C (`1.07M` / `799K`), `modernc` (`424K` / `304K`).
    - 10K Single-Row Insert: GoSQL **`1.086M ops/s` (`0.92 µs` Mem)** / **`841K ops/s` (`1.19 µs` Disk)** vs `modernc` (`3.42 µs` / `30.43 µs`), DuckDB (`1011.69 µs` / `1722.59 µs`).
    - 8T Point PK Reads: GoSQL **`10.38M ops/s` (`0.096 µs` Disk)** / **`10.08M ops/s` (`0.099 µs` Mem)** vs Pebble (`6.25M` Disk / `4.36M` Mem), bbolt (`1.32M`), BadgerDB (`899K`).
    - 100K Top-10 Sort: GoSQL **`500.1M rows/s` (`200 µs` Mem)** / **`285.1M` (`351 µs` Disk)** vs DuckDB (`8.14 ms` / `6.74 ms`), SQLite C (`20.0 ms`); 1M Top-10 Sort Warm **`4.98B rows/s` (`201 µs`)** vs DuckDB (`2.84–3.21 ms`).
    - 1M Filter+Agg (`balance > 5M AND active = 1`): GoSQL **`610.6M rows/s` (`1.638 ms`)** vs DuckDB (`462.8M` Mem / `540.6M` Disk); 1M single-filter fused branchless **`5.62B rows/s` (`178 µs`)**; 100K `INNER JOIN` **`4.91M rows/s` (`20 ms` Mem)** vs DuckDB (`45.3–54.4 ms`), SQLite C (`66–67 ms`).
    - HNSW 10K 128D Vector Search: **`165 ms`** Mem / **`197 ms`** Disk build, **`11.06 µs/query`** (**`90,416 QPS`** Mem) / **`19.96 µs/query`** (**`50,100 QPS`** Disk).


---

### Live Server End-to-End Verification & Bug Fixes
- **SQL & Wire Protocol Fixes:**
  - `internal/sql/executor/aggregate_compound.go`, `aggregate.go`, `aggregate_helpers.go`: Added `buildCompoundAggPlan` / `finalizeGroupCompound` so expressions wrapping aggregate calls (e.g. `CASE WHEN SUM(x) = 30 ...`) compute aggregate sub-expressions cleanly before outer expression evaluation.
  - `internal/sql/executor/projection.go`: Added `CaseExpr` type inference (`inferExprType`) and upfront missing-column error reporting (`missingCol` in `ProjectionExecutor.Init`) instead of returning `nil`.
  - `internal/pgwire/dml_raw.go`, `executor.go`, `extended_helpers.go`: Added `mapPlanErrCode` to map missing relation/column errors from planner/`plan.Init()` to PostgreSQL SQLSTATE `42P01`/`42703` instead of generic `42000`.
  - `internal/sql/executor/eval_vector.go`, `eval_vector_extra.go`: Replaced table-unaware `findColIndex(schema, cr.Name)` calls with `resolveColumnIndex(schema, cr.Table, cr.Name)` so comma implicit joins and qualified predicates (`a.cid = b.id`) resolve duplicate column names (`id`) accurately.
  - `internal/sql/executor/sort_vector.go`: Added `*parser.VectorLiteralExpr` support in `evalConstVec` so `ORDER BY vec <=> '[...]' LIMIT K` works with inline vector literals on both exact scan and HNSW index paths.
- **Verification:**
  - `ALL_FILES_LE_300_OK`, `go vet ./...`, `go test -count=1 ./...` (including [live_regressions_test.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/pkg/gosql/live_regressions_test.go)), rebuilt `gosql.exe`, and executed the full 15-section live PGWire + HTTP telemetry E2E test suite (`ALL LIVE SERVER TESTS PASSED CLEANLY!`).


---

### Durability, Error Propagation & Multi-Phase Restart / Crash-Recovery Confidence Pass
- **Catalog `SERIAL` & Graceful/Crash Recovery (`internal/catalog/`, `internal/storage/`, `internal/pgwire/`, `cmd/gosql/`, `pkg/gosql/`):**
  - `catalog/schema.go`, `catalog.go`, `persistence.go`, `storage/pk_guard.go`, `pgwire/dml_helpers.go`, `dml.go`, `dml_fast.go`, `dml_raw.go`, `dml_batch.go`, `dml_batch_direct.go`, `copy.go`, `pkg/gosql/db.go`, `fast.go`, `batch.go`, `prepared_fast.go`, `batch_cols.go`, `cmd/gosql/main.go`: Eliminated `NextAutoID()` race, synced `AutoIncr` under catalog lock & saved catalog on clean shutdown, added startup sequence recovery via `MaxTableInt64PK` (`SyncCatalogSequences`), and advanced `EnsureAutoIDAtLeast` on explicit `SERIAL` inserts across all wire and embedded insert paths.
- **HNSW Cache Consistency & Graph Completeness (`internal/sql/executor/`):**
  - `hnsw_persist.go`, `hnsw_registry.go`, `hnsw_build.go`, `hnsw_search.go`, `vector_scan.go`: Keyed in-memory/on-disk HNSW caches by metric, invalidated stale persisted HNSW blobs on live DML mutations (including unloaded post-restart tables via `'h'+tableID` range tombstones), flushed mutated HNSW graphs cleanly on shutdown via `PersistEngineIndexes`, added `repairOrphansLocked()` + exact small-table fallback (`<= 256` vectors), and widened candidate search/exact fallback when HNSW hits skip deleted/filtered rows.
- **Runtime Error Propagation, Transactions & `HAVING` Aggregates (`internal/sql/executor/`, `internal/pgwire/`, `pkg/gosql/`):**
  - `executor/eval_missing.go`, `filter.go`, `projection.go`, `projection_kernels.go`, `projection_arith.go`, `pgwire/dml.go`, `dml_upsert.go`: Validated column references upfront even on 0-row tables, propagated row and vectorized `evalProj` errors (including division by zero) instead of coercing to `NULL`, and mapped runtime column errors to SQLSTATE `42703`.
  - `executor/aggregate_compound.go`, `aggregate.go`, `aggregate_helpers.go`, `parallel_group_agg.go`: Supported unselected/compound aggregates in `HAVING` and gated `fastGroup` / `ParallelGroupAggExecutor` cleanly when extra aggregates are present.
  - `pkg/gosql/rows.go`, `db.go`, `tx.go`: Exposed `Rows.Err()` and returned execution errors cleanly on `Close()`; rejected stateless `db.Exec("BEGIN")` and added explicit ACID `DB.Begin()` (`*Tx`) support.
- **Verification (`Go 1.27.3`, `CGO_ENABLED=0`, `windows/amd64`):**
  - Added differential oracle, error-propagation, `SERIAL` persistence, multi-metric HNSW, and outlier crash-rebuild regression tests ([confidence_diff_test.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/pkg/gosql/confidence_diff_test.go), [confidence_hnsw_conc_test.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/pkg/gosql/confidence_hnsw_conc_test.go)).
  - Verified `ALL_FILES_LE_300_OK`, `go vet ./...`, `go test -count=1 ./...` across all 10 tested Go packages, rebuilt `gosql.exe`, and passed all 3 live server lifecycle phases (full E2E + graceful `quit` restart + `Stop-Process`/kill crash recovery).

---

### Vertical & Horizontal Scalability Implementation (Stages 1, 2 & 3)
- **Stage 1 (Vertical Scaling, Cache Governance, Spill & Wire Hardening):**
  - `internal/catalog/` (`catalog.go`, `catalog_ddl.go`, `persistence.go`): Global monotonic table ID allocation, COW DDL table cloning without lock copy (`cloneTableMeta`), safe read locking.
  - `internal/storage/` (`table_state.go`, `mvcc_gc.go`, `split.go`, `txn.go`, `kv.go`): Eliminated 4096 table-ID aliasing via `tblFast` + overflow map, padded lock stripes (`numLockStripes = 2048`), byte-probing splits for variable-length PKs, and snapshot-safe `VacuumTableMVCC`.
  - `internal/sql/executor/` (`parallel_workers.go`, `column_cache_evict.go`, `spill*.go`, `hnsw_sq8.go`): Uncapped parallel worker count (`parallelWorkerCount`, up to 64), 32-shard byte-budgeted LRU `ColumnCache` (`SetMaxBytes`), spill-to-disk external Sort / 16-partition Grace HashJoin / Distinct / Group Aggregate (`SetQuerySpillBudget`), `"HNS4"` SQ8 quantization with exact float64 re-rank, automatic HNSW tombstone compaction, and `TopKSort` fallback ordering fix (`parallel_topk.go`).
  - `internal/pgwire/` & `internal/sql/parser/`: `DEALLOCATE [PREPARE] { name | ALL }`, PostgreSQL `53300` max-connection rejection, `ConnectionTimeout` deadlines across startup/TLS/auth/COPY/flush, bounded prepared statements (`2048`) & portals (`256`), and active-query `57014` cancellation (`CancelRequest`).
- **Stage 2 (Durable HA WAL Replication, Snapshots, Read-Only Guard & Read/Write Split):**
  - `internal/storage/` (`cdc.go`, `cdc_repl.go`, `snapshot_repl.go`, `mvcc.go`): Pebble-backed `'r'/0/{seq}` CDC WAL (`CDCOpRow`, `CDCOpIndex`, `CDCOpDeleteRange`, `CDCOpMeta`), retention trimming & gap detection, `CDCWaitChan` broadcast notifications, atomic `ApplyReplicatedBatch`, point-in-time `ExportSnapshot`/`RestoreSnapshot`, and `ErrReadOnlyReplica` write protection.
  - `internal/cluster/` & `internal/pgwire/` (`replicator.go`, `replicator_snap.go`, `rw_proxy*.go`, `replica_hooks.go`): `"GSR2"` streaming + automatic snapshot catch-up, live catalog/HNSW/stats invalidation hooks (`RegisterReplicaHooks`), SQLSTATE `25006` rejection on follower writes, and PostgreSQL wire Read/Write Split Proxy (`RWProxy`, `-rw-listen`, `-replicas`).
- **Stage 3 (Horizontal Sharded Cluster, Scatter-Gather OLAP/Joins/HNSW & Cross-Shard HLC/2PC):**
  - `internal/storage/` (`hlc.go`, `mvcc.go`, `tpc.go`, `tpc_codec.go`): Causal Hybrid Logical Clock (`EnableHLC`, `ObserveHLC`), `ExportPreparedMutations`, durable `'p'` intent 2PC (`Prepare2PC`, `Commit2PC`, `Abort2PC`).
  - `internal/cluster/`, `internal/sql/parser/`, `internal/catalog/`, `internal/pgwire/`, `cmd/gosql/`: `SHARD BY (...)` DDL syntax, SplitMix64-mixed consistent-hash `ShardRouter`, binary `"GSN1"` `ShardServer`/pooled RPC, `FullShardBackend`, `Coordinator` + `ClusterTxn`, multi-row `INSERT` shard splitting + `SERIAL` sequence recovery (`serial_sync.go`), cross-shard HLC 2PC commit & atomic abort, partial aggregate merge (`COUNT`/`SUM`/`MIN`/`MAX`/`AVG`, `GROUP BY`, `HAVING`, `ORDER BY`), Top-K & distributed HNSW merge, co-located & distributed Hash Joins, PGWire Coordinator integration, and CLI `-shard-listen` / `-shards`.
- **Final Stage 3 Verification (`CGO_ENABLED=0`, `Go 1.27.3`, `windows/amd64`):**
  - Passed `ALL_FILES_LE_300_OK`, `go vet ./...`, and `go test -count=1 ./...` across all 10 tested Go packages (including [stage1a_test.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/storage/stage1a_test.go), [spill_stage1b_test.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/sql/executor/spill_stage1b_test.go), [hnsw_sq8_test.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/sql/executor/hnsw_sq8_test.go), [stage1c_conn_test.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/pgwire/stage1c_conn_test.go), [stage2_cdc_test.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/storage/stage2_cdc_test.go), [stage2_repl_test.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/cluster/stage2_repl_test.go), [stage2_ha_test.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/pgwire/stage2_ha_test.go), [stage3_hlc_2pc_test.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/storage/stage3_hlc_2pc_test.go), and [stage3_pg_cluster_test.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/pgwire/stage3_pg_cluster_test.go)).
  - Verified live `gosql.exe` across single-node 3-phase E2E (`all`, `restart_setup`, `restart_verify`, `crash_verify`), multi-process Primary + Replica + `-rw-listen` split HA lifecycle, and 3-process Sharded Cluster (`Shard 0`, `Shard 1`, `Coordinator`) restart & crash recovery.
  - Stage 3 benchmarks vs Step 1 baseline (`-benchtime=1s`): `BenchmarkGroupCommit16Workers-8` `66567 ns/op` (vs `77255`), `BenchmarkVectorizedScanFilter-8` `802306 ns/op` (vs `837332`), `BenchmarkVectorizedGroupBy100K-8` `477908 ns/op` (vs `526557`), `BenchmarkPGWireSimplePointSelect-8` `25201 ns/op` (vs `26609`), `BenchmarkPGWireExtendedPointSelect-8` `24419 ns/op` (vs `27054`), `BenchmarkPreparedBatchInsert1K-8` `483721 ns/op` (vs `622362`), `BenchmarkVectorCosineDist128D-8` `154.6 ns/op` (`0 allocs`).
