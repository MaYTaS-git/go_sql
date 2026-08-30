# GoSQL Database Engine

> **GoSQL** is a modern, high-performance, single-binary relational SQL database engine built in pure Go. It provides wire-level compatibility with PostgreSQL (`pgwire` v3), powered by an LSM-Tree storage subsystem (Pebble) and a vectorized columnar execution engine.

---

## Key Features

- **PostgreSQL Wire Compatibility (`pgwire` v3):** Works seamlessly with unmodified PostgreSQL tools, clients, and ORMs including `psql`, `DBeaver`, `pgx`, Prisma, Django, Hibernate, and GORM.
- **Zero-Dependency Single Binary:** Compiled with `CGO_ENABLED=0`, producing a standalone `.exe` / ELF executable with no external runtime dependencies.
- **Supervisor Watchdog Auto-Restart:** Built-in process supervisor (`--supervised`) that automatically recovers and restarts the database within milliseconds on crashes, logging crash traces to `crash.log`.
- **Developer-Friendly Actionable Diagnostics:** Rich error responses with source code snippets, caret pointers (`^^^`), and Levenshtein typo suggestions (*"Did you mean ...?"*).
- **LSM-Tree Storage Engine & Auto-Recovery:** Powered by CockroachDB's Pebble LSM engine for write-heavy workloads, memtables, fast range scans, and automatic catalog schema recovery across restarts.
- **Vectorized Execution Engine:** Processes columnar batches (1024-row chunk vectors) with SIMD-friendly column batches and `sync.Pool` memory recycling.
- **ACID Transactions & MVCC:** Monotonic snapshot isolation (SI) for concurrent reads and writes without coarse table-level locks.
- **Production & Dev Ready:** Configurable sync modes, TLS support, authentication mechanisms (`trust`, `password`, `md5`), and Prometheus telemetry (`/metrics`, `/healthz`).

---

## Architecture Overview

```text
               +----------------------------------+
               |  PostgreSQL Client (psql, etc.)  |
               +-----------------+----------------+
                                 |  (pgwire v3 TCP :5432)
                                 v
               +----------------------------------+
               |     internal/pgwire Server       |
               +-----------------+----------------+
                                 |
                     +-----------v-----------+
                     |  SQL Lexer & Parser   |
                     +-----------+-----------+
                                 |  (AST)
                     +-----------v-----------+
                     | Query Planner / Phys  |
                     +-----------+-----------+
                                 |
       +-------------------------v-------------------------+
       |             Vectorized Execution Engine            |
       |  (Scan, Filter, Projection, HashJoin, Aggregate)   |
       +-------------------------+-------------------------+
                                 |  (BatchChunks: 1024 rows)
                     +-----------v-----------+
                     |   System Catalog      |
                     +-----------+-----------+
                                 |
       +-------------------------v-------------------------+
       |        Storage Subsystem (Pebble LSM + MVCC)      |
       |  (Order-Preserving Codec, Snapshot Isolation Txn) |
       +---------------------------------------------------+
```

---

## Quick Start

### 1. Build Single Executable

```bash
go build -ldflags="-s -w" -o gosql.exe ./cmd/gosql
```

### 2. Start GoSQL Server

You can run it directly without any flags—it will **automatically detect** `config.txt` (or `gosql.conf`) if present in the working directory, or smoothly fall back to built-in production defaults:

```bash
# Auto-detects config.txt or runs with defaults
./gosql.exe

# Or specify a custom config file explicitly if desired
./gosql.exe -config my_custom_config.txt
```

### 3. Connect via GoSQL Built-in Interactive CLI

You can launch the interactive SQL shell in several seamless ways:

- **Inside the Running Server:** Type `cli` + Enter directly in the GoSQL server terminal window to automatically pop up a new interactive shell window!
- **Via Subcommand:** Run `./gosql.exe cli` in any terminal.
- **Via Standalone Binary:** Run `./gosql-cli.exe`.
- **Or via standard `psql`:** `psql -h 127.0.0.1 -p 5432 -U postgres`

```text
gosql=# CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR, salary DOUBLE);
CREATE TABLE (1.20ms)

gosql=# INSERT INTO users VALUES (1, 'Alice', 95000.0), (2, 'Bob', 72000.0);
INSERT 0 2 (2.40ms)

gosql=# SELECT * FROM users;
id | name  | salary  
---+-------+---------
1  | Alice | 95000.00
2  | Bob   | 72000.00
(2 rows, 0.45ms)
```

### 4. Run SQL Queries

```sql
CREATE TABLE users (
    id INT PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    salary DOUBLE PRECISION,
    active BOOLEAN
);

INSERT INTO users (id, name, salary, active) VALUES
    (1, 'Alice', 95000.0, true),
    (2, 'Bob', 72000.0, true),
    (3, 'Charlie', 110000.0, false);

SELECT name, salary * 1.1 AS new_salary
FROM users
WHERE salary > 80000.0 AND active = true
ORDER BY salary DESC;
```

---

## Telemetry & Metrics

GoSQL exposes Prometheus metrics and health checks on port `9090`:

- Health check: `http://localhost:9090/healthz`
- Prometheus metrics: `http://localhost:9090/metrics`

---

## Benchmarking Suite

GoSQL includes a high-throughput benchmarking harness measuring write/read TPS, vectorized scan/filter throughput, and concurrency scaling.

### 1. Run the Standalone Benchmark Tool
```bash
# Build and run the benchmark executable
go build -ldflags="-s -w" -o gosql-bench.exe ./cmd/bench
.\gosql-bench.exe -rows 25000 -concurrency 4
```

### 2. Run Go Microbenchmarks
```bash
go test -bench="." -benchmem .\internal\storage\
go test -bench="." -benchmem .\internal\sql\executor\
```

---

## Running the Test Suite

Run the comprehensive test suite:

```bash
go test -v ./...
```
