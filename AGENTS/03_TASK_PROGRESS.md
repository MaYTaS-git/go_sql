# GoSQL Autonomous Task Progress Checklist

Status Indicators:
- `[ ] PENDING`: Not yet started.
- `[>] IN_PROGRESS`: Currently being implemented.
- `[X] COMPLETED`: Fully implemented, tested, and validated.
- `[!] BLOCKED`: Blocked on dependent task.
- `[-] ON_HOLD`: Paused.

---

## Phase 1: Project Scaffolding, Utils & Config
- [X] **Task 1.1:** Initialize Go module (`go.mod`) with `cockroachdb/pebble` dependency.
- [X] **Task 1.2:** Implement `pkg/util/byteconv.go`, `pkg/util/mempool.go`, and `pkg/util/fileutil.go`.
- [X] **Task 1.3:** Implement `internal/config/config.go` (parser for `config.txt` and defaults).
- [X] **Task 1.4:** Unit tests for config and memory utilities.

## Phase 2: PostgreSQL Wire Protocol (pgwire v3)
- [X] **Task 2.1:** Implement frame header parser and connection handshake (`internal/pgwire/server.go`, `conn.go`).
- [X] **Task 2.2:** Implement authentication handlers (cleartext, password, & trust modes) (`internal/pgwire/auth.go`).
- [X] **Task 2.3:** Implement response frame writers (`RowDescription`, `DataRow`, `CommandComplete`, `ReadyForQuery`).
- [X] **Task 2.4:** Build Simple Query message dispatcher (`'Q'`) and extended query support.
- [X] **Task 2.5:** Validate connectivity and query execution end-to-end.

## Phase 3: Storage Engine & Order-Preserving Codec
- [X] **Task 3.1:** Implement Pebble engine wrapper and options tuning (`internal/storage/kv.go`).
- [X] **Task 3.2:** Implement memcomparable binary encoder/decoder (`internal/storage/codec.go`, `row_codec.go`).
- [X] **Task 3.3:** Implement system catalog and table metadata store (`internal/catalog/schema.go`, `types.go`).
- [X] **Task 3.4:** Storage and codec unit tests.

## Phase 4: SQL Parsing & AST
- [X] **Task 4.1:** Implement SQL lexer and token stream generator (`internal/sql/parser/lexer.go`).
- [X] **Task 4.2:** Implement recursive descent SQL parser for `CREATE TABLE`, `DROP TABLE`, `INSERT`, `SELECT`, `WHERE`, `ORDER BY`, `GROUP BY`, `LIMIT`, `OFFSET`, `UPDATE`, `DELETE`, `TXN`.
- [X] **Task 4.3:** AST nodes definition and parser unit tests (`internal/sql/parser/parser_test.go`).

## Phase 5: Vectorized Query Execution Engine
- [X] **Task 5.1:** Implement `ColumnVector` and `BatchChunk` memory pools (`internal/sql/executor/vector.go`).
- [X] **Task 5.2:** Implement physical `ScanExecutor` with Pebble range iterators.
- [X] **Task 5.3:** Implement vectorized `FilterExecutor` and `ProjectionExecutor`.
- [X] **Task 5.4:** Implement vectorized `HashJoinExecutor`, `AggregateExecutor`, `LimitExecutor`, and `SortExecutor`.
- [X] **Task 5.5:** Execution pipeline and planner unit tests (`internal/sql/executor/executor_test.go`, `internal/sql/planner/planner_test.go`).

## Phase 6: Transactions & MVCC
- [X] **Task 6.1:** Implement monotonic timestamp generator and transaction state machine (`internal/storage/mvcc.go`, `txn.go`).
- [X] **Task 6.2:** Implement Snapshot Isolation read filters over Pebble iterators.
- [X] **Task 6.3:** Implement `BEGIN`, `COMMIT`, and `ROLLBACK` commands.
- [X] **Task 6.4:** Concurrency and snapshot isolation test suite.

## Phase 7: Main Binary, Production Packaging & Benchmarks
- [X] **Task 7.1:** Assemble `cmd/gosql/main.go` with signal handling and graceful flush.
- [X] **Task 7.2:** Add Prometheus telemetry (`internal/telemetry/metrics.go`, `info.go`).
- [X] **Task 7.3:** Write multi-platform `Makefile`, sample `config.txt`, and comprehensive `README.md`.
- [X] **Task 7.4:** Run complete test suite and build single standalone `gosql.exe` binary.

## Phase 8: Advanced SQL Dialect, Joins, Secondary Indexes & CRUD Completeness
- [X] **Task 8.1:** Implement `UPDATE <table> SET ... WHERE ...` in parser, planner, and executor.
- [X] **Task 8.2:** Implement `[INNER | LEFT] JOIN ... ON ...` equi-joins via vectorized `HashJoinExecutor`.
- [X] **Task 8.3:** Implement `CREATE INDEX` and `DROP INDEX` secondary indexing.
- [X] **Task 8.4:** Implement `ALTER TABLE <table> [ADD COLUMN | DROP COLUMN]`.
- [X] **Task 8.5:** Implement `IN (...)`, `BETWEEN ... AND ...`, `IS NULL`, `IS NOT NULL`, and `SAVEPOINT`.

## Phase 9: Native AI Vector Search, Online Backup & Web Dashboard
- [X] **Task 9.1:** Implement `VECTOR` data type, Cosine Distance (`<=>`), L2 Euclidean (`<->`), and Inner Product (`<#>`).
- [X] **Task 9.2:** Hot Online Backup DDL & DML streaming utility (`gosql dump [db]` / `internal/backup/`).
- [X] **Task 9.3:** Embedded Developer Web Admin Dashboard UI (`http://localhost:9090/dashboard` and `/api/`).
- [X] **Task 9.4:** Interactive SQL REPL client (`gosql-cli.exe` / `gosql cli`) with auto-spawning shortcut.


## Audit & Optimization Sprint Completion (Go 1.27.3 / Sprints 1-3)
- [x] **Go 1.27.3 Upgrade & Static Checks**: Fixed `net.JoinHostPort` `go vet` hostport violation in `internal/cli/client.go`; verified `go vet ./...` and `go test -count=1 ./...` pass across all packages (`CGO_ENABLED=0`).
- [x] **Config & Console Hardening**: Parsed `max_open_files`, `connection_timeout`, and `wal_group_commit_us`; wired console `sync on/off`, `flush`, and `compact` directly to storage engine APIs.
- [x] **MVCC Correctness, Savepoints & Storage**: Fixed `ReadTS`/`CommitTS` visibility logic, implemented Read-Your-Own-Writes (`pendingRows`/`pendingIdx`), striped PK conflict detection (`ErrSerializationConflict`, SQLSTATE `40001`), real `SAVEPOINT`/`ROLLBACK TO`/`RELEASE` undo logs, and `DROP`/`TRUNCATE` range deletes (`DeleteRange`).
- [x] **PostgreSQL Wire Protocol & Catalog Parity**: Completed Extended Query (`Parse`/`Bind`/`Describe`/`Execute`/`Close`/`Sync`/`Flush`), cursor `PortalSuspended`, `CancelRequest`, TLS support, MD5 & SCRAM-SHA-256 challenge flush fixes, binary `NUMERIC` codec, `pg_catalog.*` (`pg_type`, `pg_class`, `pg_namespace`, `pg_attribute`, `pg_index`, `pg_indexes`, `pg_constraint`, `pg_database`, `pg_settings`, `pg_tables`, `pg_am`, `pg_range`, `pg_description`), and `information_schema.*` (`schemata`, `tables`, `columns`, `table_constraints`, `key_column_usage`, `constraint_column_usage`).
- [x] **SQL Dialect & Constraints**: Added `ParseAllSQL` multi-statement + `-- comment` empty-query support, CTEs (`WITH`), subqueries, `UNION [ALL]`, `DISTINCT`, `CASE`, `CAST`/`::`, `ARRAY[...]`/`ANY`/`ALL`, `ON CONFLICT DO NOTHING / DO UPDATE (EXCLUDED)`, `RETURNING`, `SERIAL`/`DEFAULT`/`NOT NULL` (`23502`), PK/`UNIQUE` enforcement (`23505`), comma implicit cross joins, `JOIN ... USING (...)`, and table-valued `FROM current_schema()`.
- [x] **Vectorized & Fast-Path Optimizations**: Implemented O(1) `PointGet` fast-path bypassing `BatchChunk`, direct columnar decoding without `[]any` boxing, zero-alloc `WriteDataRowFromChunk` wire serialization, stack-allocated bitset kernels, streaming hash aggregation (`COUNT`/`SUM`/`AVG`/`MIN`/`MAX`/`ARRAY_AGG`), O(1) LRU `PlanCache`, secondary index backfill/maintenance, and `IndexScanExecutor`.
- [x] **Multi-Language ORM Verification**: Verified 100% live protocol compatibility (`73 / 73 PASS`) across Go (`pgx/v5`, `pgx/stdlib`, `lib/pq`, `GORM` both modes incl. `PreferSimpleProtocol: true` `AutoMigrate`), Python (`psycopg2`, `psycopg3`, `asyncpg`, `SQLAlchemy 2.1`), and Node.js (`pg`, `postgres.js`, `Drizzle ORM`, `Sequelize 6.x` `authenticate()` + `Model.sync()`, `TypeORM 0.3.x` `DataSource.initialize`).
- [x] **Recursive Optimization Pass (Storage -> Executor/Parser/Planner -> PG Wire)**:
  - Storage: Atomic `Clock.Now()`/`Last()`, striped `shardedRowCache` with seqlocks & `tableEpoch`, slab-backed `Txn`, single-row `Engine` fast-paths (`PutCommittedRow`, `PutCommittedRowIfAbsent`, `DeleteCommittedRowIfExists`).
  - Parser/Planner/Catalog/Executor: Byte-direct `Lexer`, 32-shard `RWMutex` `PlanCache` (`Get` + zero-alloc `GetBytes`), precomputed `SlotToOut`, `StrArena` `unsafe.String` decoding, column projection pushdown (`pushProjectionDown`), and safe string cloning in materializing operators.
  - PG Wire: Inline `unnamedPortal` + reusable bind slices, lazy parameter binding bypass (`tryExecuteFastPortal`), zero-alloc stack `writer.go` & direct `WriteDataRowFromRawPayload` wire framing, and stack single-row DML + `RETURNING` fast paths (`dml_fast.go`).
- [x] **Architectural Performance & Scaling Sprint (Group Commit, CBO, Parallel Morsels, Embedded API, Replication)**:
  - **Storage Engine**: Upgraded `shardedRowCache` to 4-way set-associative buckets backed by zero-GC shard ring slabs supporting up to 2 KB payloads; implemented adaptive leader-follower WAL Group Commit (`group_commit.go`, `wal_group_commit_us`), table-version counters, MVCC-safe `FindTableSplitKeys`, memcomparable key segment decoders (`codec_decode.go`), and WAL CDC ring (`cdc.go`).
  - **Planner & CBO**: Added `StatsCatalog` + `ANALYZE` (`stats.go`, `pgwire/executor.go`), composite/range/`BETWEEN`/`IN` + covering index-only scans (`index_select.go`, `index_select_range.go`, `index_range.go`, `index_covering.go`), uncorrelated `IN (SELECT ...)` decorrelation, and smaller-side hash-join build ordering (`join.go`).
  - **Parallel Execution & Columnar Cache**: Added `BETWEEN`, `IS NULL`, `NOT`, `IN`, `LIKE`/`ILIKE` vector kernels and `HasSel` bitset intersection in `filter.go`; added MVCC-validated snapshot `GlobalColumnCache` (`column_cache.go`) and morsel-driven multi-core `ParallelScanExecutor` & `ParallelScalarAggExecutor` (`parallel_scan.go`, `parallel_morsel.go`, `parallel_agg.go`, `parallel_agg_helpers.go`).
  - **Wire & Ecosystem**: Added `PreparedStmt` atomic-epoch precompiled table/RowDescription caching (`precompile.go`), buffered zero-copy message framing (`ReadMessageBuffered`), `TCP_NODELAY` & `unix://` domain sockets (`server.go`), idle timeouts, streaming `COPY ... FROM STDIN` (`copy.go`), embedded Go API (`pkg/gosql`), and TCP WAL CDC replication + consistent-hash shard router (`internal/cluster`).
- [x] **Peak Performance Pass (Storage Slab Scaling, Vectorized Analytical Operators & Zero-Box Embedded/Wire SDK)**:
  - **Storage, Cache & Codecs**: Dynamic `shardedRowCache` scaling (256 shards, dynamic slot/slab sizing up to 256 MB at `cacheSizeMB >= 1024`), `ExistsRow` zero-copy lookup, `MaxConcurrentCompactions=4`, `NoCompression` on `L0`/`L1`, `DisableWAL=true` on `OpenMemEngine`, monotonic `Engine.ID()`, pooled `gcReqPool`/`gcFlushBuf` WAL group commit, `EncodeString`/`DecodeString` byte-search fast path (`30.48 ns/op`), and slab-encoded `PutRow`.
  - **Vectorized Execution & AI Vector Math**: Engine-isolated `GlobalColumnCache` (`colCacheKey{engineID, tableID}`), zero-copy `borrowCachedChunkInto`, atomic `stopped` checks in morsels, `BytesArena`/`VectorArena`, typed `accumulateTypedCol`/`accumulateMinCol`/`accumulateMaxCol` (including `HasSel`), compiled vectorized arithmetic/string/`BETWEEN`/`IN`/vector-distance (`<=>`, `<->`, `<#>`) projections & predicates, 4x unrolled SIMD-friendly `vector_math.go` (`147.7 ns` 128D cosine, 0 allocs), single/parallel vectorized `GROUP BY` (`aggregate_group.go`, `parallel_group_agg.go`), `O(N log K)` bounded Top-K sort + typed sort (`sort_fast.go`), typed `DistinctExecutor`, and columnar `HashJoinExecutor` (`join_fast.go`).
  - **PG Wire & Embedded SDK**: Pre-baked `CommandComplete` wire frames, `WriteDataRowFormats` + `WriteDataChunk` (`16 KB` coalesced wire buffering), session-cached point-select `RowDescription` (`WritePointRowDesc`), zero-alloc `decodeBindParam`, batch parameter fast inserts & arithmetic updates (`dml_batch.go`), raw payload `Scan` without `[]any` boxing, lock-free `Stmt` (`Prepare`, `QueryRowScan`, `Exec`, `ExecBatch`), and comparative benchmarks vs SQLite, `modernc.org/sqlite`, DuckDB, Pebble, BadgerDB v4, and bbolt.
- [x] **Gap-Closing Optimization Sprint (Direct Batch Commit, Auto-Warm & Persisted Columnar Cache, HNSW Vector Index)**:
  - **Direct `ApplyBatch` Commit (`batch_commit.go`, `pgwire/dml_batch_direct.go`, `pkg/gosql/batch.go`)**: Lockless cache check + single sorted Pebble iterator guard, stack `[16]uint64` stripe bitset locking, single `ApplyBatch` write without `Txn.pendingRows` staging (`BenchmarkPreparedBatchInsert1K-8`: `470.5 µs` / `~2.13M rows/s`; SQL multi-row insert `701K` Disk / `514K` Mem rows/s; `ExecBatch` `1.82M` Mem / `1.06M` Disk rows/s).
  - **Auto-Warm & Restart-Persisted Columnar Cache (`col_persist.go`, `column_cache_live.go`, `column_cache_persist.go`, `parallel_*.go`)**: Incremental `AppendRawBatch`/`AppendRawRow` with immutable chunk string arenas, background + clean-close Pebble binary persistence under `'c'` with column offset skipping (`1M` Cold #1 query `409.8M rows/s` Filter+Agg / `496.8M rows/s` GROUP BY; `39 ms` Disk reopen + `18.0M rows/s` Cold Reopen), and `readTS >= maxTS` cold morsel timestamp skip.
  - **Native HNSW Vector Index (`hnsw*.go`, `vector_scan.go`, `sort_vector.go`, `vector_index.go`, `pgwire/ddl_index.go`)**: Added `CREATE INDEX ... USING hnsw` with contiguous float64 normalized-cosine graph storage, 8-slot prune hysteresis, zero-alloc pooled `Search`, binary Pebble persistence, live DML sync (`INSERT`/`UPDATE`/`DELETE`), exact brute-force unboxed Top-K optimization (`sort_vector.go`), and planner `VectorIndexScanExecutor` wiring (`810 ms` 10K 128D build, **`18.49 µs/query`** / **`54,092 QPS`**).
- [x] **#1 Across All Benchmarks Optimization Sprint (Lock-Free PK Guard, `ExecColumns`/Zero-AST SQL, Zone Maps & Fused Agg, Parallel Top-K, Parallel V2 Codec, Flat HashJoin, Parallel `float32` HNSW)**:
  - **Storage & Ingestion (`pk_guard.go`, `batch_commit.go`, `row_cache.go`, `parser_dml_fast.go`, `dml_raw.go`, `batch_cols.go`, `prepared_fast.go`, `column_cache_ingest.go`)**: Lock-free per-table monotonic `max8` + 512K-bit atomic Bloom guard (`BenchmarkPreparedPointInsert-8`: **`938.8 ns/op`, 1 alloc/op**; `10K` single-row **`1.086M ops/s`** / **`0.92 µs`** Mem, **`841K ops/s`** / **`1.19 µs`** Disk), Zero-AST multi-row literal parsing (`RawTuples`), precompiled slot encoding (`execFastCompiledSingleLocked`), and zero-boxing `Stmt.ExecColumns` with direct `AppendTypedColumns` (**`2.35M rows/s`** 100K Mem / **`1.83M rows/s`** 1M Mem).
  - **Zone Maps, Branchless Fused Agg & Parallel Top-K (`column_cache_zone*.go`, `agg_fused*.go`, `parallel_topk*.go`)**: Per-chunk Min/Max/Null Zone Maps enabling O(1) chunk skipping & full-match metadata aggregates + 8x unrolled no-null & 4x branchless bitmask fused filter+aggregates (`100K Filter+Agg` **`397.4M rows/s`** Mem / **`285.9M`** Disk; `1M` single-pred fused **`5.62B rows/s` (`178 µs`)**; `cmd/bench` `1M` agg **`2.87B ops/s`** / **`347.88 µs`**), plus multi-core zone-ordered `ParallelTopKSortExecutor` with late materialization (`100K Top-10` **`200 µs` Mem / `351 µs` Disk**; `1M Top-10` **`201 µs` / `4.98B rows/s`**).
  - **Parallel LE Column Reload, Flat `int32` HashJoin & Parallel `float32` HNSW (`column_cache_codec.go`, `join_flat*.go`, `vector_math32.go`, `hnsw_build.go`, `hnsw_edges.go`)**: Multi-core `GCO2` native Little-Endian bulk decode + zero-null elision (`56 ms` Disk reopen, `2.001 ms` cold 1st query), flat bucket-linked `int32` HashJoin with chunk-column gather (`4.91M rows/s` `20 ms` Mem / `4.03M` `25 ms` Disk), and concurrent `nodeMu`-locked normalized `float32` HNSW (`165 ms` Mem / `197 ms` Disk build for 10K 128D, **`11.06 µs/query` / `90,416 QPS`** Mem).
- [x] **Live Server End-to-End Audit & SQL/PGWire Reliability Fixes**:
  - Added compound aggregate rewriting ([aggregate_compound.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/sql/executor/aggregate_compound.go)) for `CASE WHEN SUM(x) = ...` and compound expressions over aggregates, plus `CaseExpr` type inference & missing-column checks in [projection.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/sql/executor/projection.go).
  - Mapped table/column planning errors to standard PostgreSQL SQLSTATE `42P01`/`42703` ([dml_raw.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/pgwire/dml_raw.go), [executor.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/pgwire/executor.go), [extended_helpers.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/pgwire/extended_helpers.go)).
  - Fixed table-qualified duplicate column lookups in vectorized predicates ([eval_vector.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/sql/executor/eval_vector.go), [eval_vector_extra.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/sql/executor/eval_vector_extra.go)) and `VectorLiteralExpr` handling in vector Top-K / HNSW planning ([sort_vector.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/sql/executor/sort_vector.go)).
  - Verified full end-to-end live TCP + HTTP suite (`15/15 PASS`, `live_regressions_test.go`) against rebuilt `gosql.exe`.
- [x] **Durability, Error Propagation & Differential / Crash-Recovery Confidence Sprint**:
  - **Catalog `SERIAL` & HNSW Persistence / Crash Recovery**: Fixed `NextAutoID()` race ([schema.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/catalog/schema.go)), synchronized `AutoIncr` on `Serialize()` ([persistence.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/catalog/persistence.go)) + clean shutdown (`SaveToStorage`), added startup `SyncCatalogSequences` via `MaxTableInt64PK` ([pk_guard.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/storage/pk_guard.go), [dml_raw.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/pgwire/dml_raw.go)), advanced `EnsureAutoIDAtLeast` uniformly across all wire/embedded `SERIAL` insert paths (`resolveInsertColVal` in [dml_helpers.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/pgwire/dml_helpers.go)), added HNSW mutation disk invalidation + clean-shutdown `PersistEngineIndexes` ([hnsw_persist.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/sql/executor/hnsw_persist.go), [hnsw_registry.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/sql/executor/hnsw_registry.go)), and added `repairOrphansLocked` + small-table exact scoring + empty-result fallback ([hnsw_build.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/sql/executor/hnsw_build.go), [hnsw_search.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/sql/executor/hnsw_search.go), [vector_scan.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/sql/executor/vector_scan.go)).
  - **Strict Error Propagation & Unselected `HAVING` Aggregates**: Added recursive `findMissingColInExpr` validation on empty/non-empty scans ([eval_missing.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/sql/executor/eval_missing.go), [filter.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/sql/executor/filter.go), [projection.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/sql/executor/projection.go)), error propagation in `Rows.Err()` ([rows.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/pkg/gosql/rows.go)) and vectorized arithmetic division by zero ([projection_arith.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/sql/executor/projection_arith.go), [projection_kernels.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/sql/executor/projection_kernels.go)), `DB.Begin()` / `*Tx` + explicit rejection of stateless `DB.Exec("BEGIN")` ([tx.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/pkg/gosql/tx.go), [db.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/pkg/gosql/db.go)), and compound/unselected `HAVING` aggregate gating across parallel & single-threaded group aggregators ([aggregate.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/sql/executor/aggregate.go), [aggregate_compound.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/sql/executor/aggregate_compound.go), [parallel_group_agg.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/internal/sql/executor/parallel_group_agg.go)).
  - **Verification**: Added [confidence_diff_test.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/pkg/gosql/confidence_diff_test.go) & [confidence_hnsw_conc_test.go](file:///C:/Users/rohit/Desktop/satyam/projects/go_sql/pkg/gosql/confidence_hnsw_conc_test.go); passed all Go package tests (`CGO_ENABLED=0`), `go vet ./...`, line-budget checks (`<= 300`), and 3-phase standalone `gosql.exe` E2E + graceful restart + simulated crash-recovery suite (`ALL 3 LIVE SERVER PHASES PASSED`).
