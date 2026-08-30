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
