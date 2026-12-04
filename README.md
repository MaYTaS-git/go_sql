# GoSQL Database Engine

> **GoSQL** is a high-performance, pure-Go, zero-dependency relational SQL database engine with native AI Vector Search, PostgreSQL wire protocol compatibility (`pgwire` v3), an LSM-Tree storage subsystem (Pebble), and a vectorized columnar execution engine.

---

## 📑 Table of Contents
- [Key Features](#key-features)
- [Usage & Drop-In Integration Guide](#usage--drop-in-integration-guide)
  - [Connection URL & Credentials](#connection-url--credentials)
  - [Quick Code Snippets Across Languages](#quick-code-snippets-across-languages)
- [Quick Start](#quick-start)
- [Command-Line Reference & Flags](#command-line-reference--flags)
  - [1. `gosql.exe` (Server & Multi-Tool)](#1-gosqlexe-server--multi-tool)
  - [2. `gosql-cli.exe` (Interactive SQL Shell)](#2-gosql-cliexe-interactive-sql-shell)
  - [3. `gosql-bench.exe` (Benchmarking Suite)](#3-gosql-benchexe-benchmarking-suite)
- [In-Server Keyboard Shortcuts](#in-server-keyboard-shortcuts)
- [Interactive CLI REPL Meta-Commands](#interactive-cli-repl-meta-commands)
- [SQL Syntax & Capability Reference](#sql-syntax--capability-reference)
  - [Full Relational Joins](#full-relational-joins)
  - [CRUD & Schema Alterations](#crud--schema-alterations)
  - [Native AI Vector Embeddings & Similarity Search](#native-ai-vector-embeddings--similarity-search)
  - [ACID Transactions & Savepoints](#acid-transactions--savepoints)
- [Hot Online Backup & Restore](#hot-online-backup--restore)
- [Embedded Developer Web Admin Dashboard](#embedded-developer-web-admin-dashboard)
- [Configuration Reference (`config.txt`)](#configuration-reference-configtxt)

---

## Key Features

- **PostgreSQL Wire Compatibility (`pgwire` v3):** Works out-of-the-box with `psql`, `DBeaver`, `pgx`, `lib/pq`, `GORM`, `psycopg2`, `psycopg3`, `asyncpg`, `SQLAlchemy`, `node-postgres`, `postgres.js`, `Drizzle`, `Sequelize`, and `TypeORM`.
- **Zero-Dependency Single Binary:** Pure Go (`CGO_ENABLED=0`) producing a standalone executable with no external runtime dependencies.
- **Native Embedded Go Client (`pkg/gosql`):** Optional in-process SQL engine handle (`gosql.Open` / `gosql.OpenInMemory`) bypassing TCP sockets completely for sub-microsecond Go point reads and writes.
- **Adaptive WAL Group Commit & 4-Way Slab Row Cache:** Coalesces concurrent durable (`sync_wal = true`) WAL commits into shared `pebble.Sync` batches (`wal_group_commit_us`) and caches rows up to 2 KB across 64 4-way set-associative shards with per-stripe seqlocks.
- **Morsel Parallel Engine & MVCC Columnar Cache:** Executes multi-core key-range table scans, bitset-intersected vector predicates (`BETWEEN`, `IN`, `LIKE`, `IS NULL`, `NOT`), ungrouped parallel scalar aggregations, and MVCC snapshot columnar caching (`GlobalColumnCache`).
- **Cost-Based Planner, Composite/Covering Indexes & `ANALYZE`:** Selects multi-column prefix, range, `BETWEEN`, `IN`, and zero-lookup covering index-only scans alongside smaller-side hash-join building and subquery decorrelation.
- **Wire Protocol Pipelining, Unix Sockets & `COPY FROM STDIN`:** Precompiles `PreparedStmt` schemas and `RowDescription` wire frames, uses zero-copy buffered frame peeking and `[512]byte` stack writers, supports `host = unix://...` domain sockets, and streams `COPY ... FROM STDIN` CSV/text batches.
- **Cluster WAL CDC Replication & Consistent-Hash Router (`internal/cluster`):** Built-in TCP WAL change-data capture streaming (`-repl-listen`, `-leader`) and deterministic consistent-hash sharding (`ShardRouter`).
- **Native AI Vector Search (`pgvector` Alternative):** Native `VECTOR(dim)` data type with cosine distance (`<=>`), Euclidean L2 (`<->`), and inner product (`<#>`) operators.
- **Supervisor Watchdog, Diagnostics & Online Backup:** 250ms auto-restart supervisor, syntax error pointers (`^^^`), `gosql dump`, and web dashboard on `http://localhost:9090/dashboard`.

---

## 🚀 Usage & Drop-In Integration Guide

GoSQL is designed as a **100% drop-in replacement for PostgreSQL**. Developers do **not** need to install PostgreSQL or import GoSQL packages into their application code. Simply run `gosql.exe` and point your application's database connection string to GoSQL.

### Connection URL & Credentials

Use the standard PostgreSQL connection URI in your application or `.env` file:

```text
postgres://postgres:postgres@127.0.0.1:5432/postgres?sslmode=disable
```

| Parameter | Default Value | Description |
| :--- | :--- | :--- |
| **Host** | `127.0.0.1` (or `localhost`) | Server hostname or IP address |
| **Port** | `5432` | Standard PostgreSQL TCP listener port |
| **Username** | `postgres` | Default administrator username |
| **Password** | `postgres` | Default password (ignored in `trust` auth mode) |
| **Database** | `postgres` | Default initial database |
| **SSL Mode** | `disable` | Standard unencrypted local TCP socket |

---

### Quick Code Snippets Across Languages

#### 0. Embedded Go In-Process API (`pkg/gosql` — Zero TCP)
```go
import (
    "context"
    "gosql/pkg/gosql"
)

func main() {
    db, err := gosql.OpenInMemory() // or gosql.Open("./data", gosql.DefaultOptions())
    if err != nil {
        panic(err)
    }
    defer db.Close()

    ctx := context.Background()
    _, _ = db.Exec(ctx, "CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR, balance DOUBLE)")
    _, _ = db.Exec(ctx, "INSERT INTO users (id, name, balance) VALUES ($1, $2, $3)", int64(1), "Alice", 99.5)

    rows, _ := db.Query(ctx, "SELECT name, balance FROM users WHERE id = $1", int64(1))
    defer rows.Close()
    if rows.Next() {
        var name string
        var bal float64
        _ = rows.Scan(&name, &bal)
    }
}
```

#### 1. Go Wire Driver (`database/sql`, `pgx`, or `GORM`)
```go
import (
    "database/sql"
    _ "github.com/jackc/pgx/v5/stdlib"
)

func main() {
    dsn := "postgres://postgres:postgres@127.0.0.1:5432/postgres?sslmode=disable"
    db, err := sql.Open("pgx", dsn)
    if err != nil {
        panic(err)
    }
    defer db.Close()
    
    // Use standard SQL as normal
    _, _ = db.Exec("CREATE TABLE IF NOT EXISTS users (id INT PRIMARY KEY, name VARCHAR);")
}
```

#### 2. Node.js / TypeScript (`pg`, `Prisma`, `TypeORM`, `Drizzle`)
```env
# .env file
DATABASE_URL="postgresql://postgres:postgres@127.0.0.1:5432/postgres?sslmode=disable"
```
```typescript
import { Client } from 'pg';

const client = new Client({
  connectionString: 'postgres://postgres:postgres@127.0.0.1:5432/postgres?sslmode=disable',
});
await client.connect();
const res = await client.query('SELECT 1;');
```

#### 3. Python (`psycopg2`, `SQLAlchemy`, `Django`, `FastAPI`)
```python
import psycopg2

conn = psycopg2.connect("postgres://postgres:postgres@127.0.0.1:5432/postgres?sslmode=disable")
cur = conn.cursor()
cur.execute("SELECT 1;")
print(cur.fetchall())
```

#### 4. Java / Kotlin (Spring Boot / JDBC / Hibernate)
```properties
# application.properties
spring.datasource.url=jdbc:postgresql://127.0.0.1:5432/postgres?sslmode=disable
spring.datasource.username=postgres
spring.datasource.password=postgres
spring.datasource.driver-class-name=org.postgresql.Driver
```

#### 5. Rust (`sqlx` / `tokio-postgres`)
```env
# .env file
DATABASE_URL="postgres://postgres:postgres@127.0.0.1:5432/postgres?sslmode=disable"
```

#### 6. Database GUI Clients & CLI Tools
- **psql CLI:**
  ```powershell
  psql "postgres://postgres:postgres@127.0.0.1:5432/postgres?sslmode=disable"
  ```
- **DBeaver / TablePlus / DataGrip / pgAdmin:**
  - **Host:** `127.0.0.1` | **Port:** `5432` | **Database:** `postgres` | **User:** `postgres` | **SSL:** `Disabled`

---

## Quick Start

### 1. Build Binaries
```bash
# Build server, CLI shell, and benchmarking suite
go build -ldflags="-s -w" -o gosql.exe ./cmd/gosql
go build -ldflags="-s -w" -o gosql-cli.exe ./cmd/cli
go build -ldflags="-s -w" -o gosql-bench.exe ./cmd/bench
```

### 2. Start GoSQL Server
```bash
# Automatically detects config.txt or runs with built-in production defaults
.\gosql.exe
```

### 3. Open Interactive SQL CLI Shell
- **Shortcut inside server:** Type `cli` + Enter in the server terminal to pop up an interactive shell window!
- **Or via CLI subcommand:** `.\gosql.exe cli`
- **Or standalone binary:** `.\gosql-cli.exe`
- **Or standard `psql`:** `psql -h 127.0.0.1 -p 5432 -U postgres`

---

## Command-Line Reference & Flags

### 1. `gosql.exe` (Server & Multi-Tool)

The main executable runs the database server, background supervisor, and subcommands.

```powershell
.\gosql.exe [subcommand] [flags]
```

#### Subcommands:
| Subcommand | Usage | Description |
| :--- | :--- | :--- |
| *(none)* | `.\gosql.exe` | Starts the GoSQL PostgreSQL Wire Server and background storage engine. |
| `cli`, `shell` | `.\gosql.exe cli` | Launches the interactive SQL REPL shell in the current terminal window. |
| `dump` | `.\gosql.exe dump [dbname]` | Exports a hot online SQL backup of all schemas and data to `stdout`. |

#### Flags:
| Flag | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `-config <path>` | string | `""` (auto-detect) | Path to configuration file (`config.txt`, `gosql.conf`, `gosql.txt`). |
| `-host <addr>` | string | `0.0.0.0` | Network interface (`0.0.0.0`) or Unix domain socket (`unix:///tmp/gosql.sock`). |
| `-port <port>` | int | `5432` | TCP port for PostgreSQL wire listener. |
| `-data-dir <path>`| string | `./data` | File path for Pebble LSM storage engine and WAL logs. |
| `-log-level <lvl>`| string | `info` | Logging verbosity: `debug`, `info`, `warn`, `error`. |
| `-supervised` | bool | `false` | Enable supervisor watchdog with 250ms automatic crash recovery. |
| `-repl-listen <addr>` | string | `""` | Enable Primary WAL CDC replication stream TCP listener (e.g. `:5433`). |
| `-leader <addr>` | string | `""` | Connect as a Read-Replica following Primary WAL stream (e.g. `127.0.0.1:5433`). |
| `-version` | bool | `false` | Print engine version and exit. |

#### Examples:
```powershell
# Run with custom port and data directory
.\gosql.exe -port 5433 -data-dir ./my_data

# Run in supervised mode with debug logs
.\gosql.exe -supervised -log-level debug

# Launch embedded interactive CLI shell
.\gosql.exe cli

# Dump database to a backup SQL file
.\gosql.exe dump postgres > backup.sql
```

---

### 2. `gosql-cli.exe` (Interactive SQL Shell)

A dedicated, lightweight client tool for executing interactive queries, inspecting schemas, and running scripts.

```powershell
.\gosql-cli.exe [flags]
```

#### Flags:
| Flag | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `-host <addr>` | string | `127.0.0.1` | GoSQL server hostname or IP address. |
| `-port <port>` | int | `5432` | GoSQL server TCP port. |
| `-database <name>`| string | `postgres` | Target database name to connect to. |
| `-user <user>` | string | `postgres` | Authentication username. |
| `-password <pass>`| string | `postgres` | User password. |

#### Examples:
```powershell
# Connect to local GoSQL instance
.\gosql-cli.exe

# Connect to a remote GoSQL server
.\gosql-cli.exe -host 192.168.1.50 -port 5432 -database production
```

---

### 3. `gosql-bench.exe` (Benchmarking Suite)

High-throughput stress benchmarking harness measuring write/read TPS, vectorized filter rates, and latency percentiles.

```powershell
.\gosql-bench.exe [flags]
```

#### Flags:
| Flag | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `-rows <num>` | int | `1000000` | Number of operations for read and write workload tests. |
| `-concurrency <n>`| int | `8` | Number of parallel worker goroutines. |
| `-cache <mb>` | int | `1024` | Pebble storage cache size in MB. |
| `-mem` | bool | `false` | Use 100% pure in-memory Pebble VFS storage. |
| `-data-dir <path>`| string | `""` | Custom directory for benchmark storage. |
| `-output <file>` | string | `performance.txt` | Output file path to persist benchmark metrics. |

#### Example:
```powershell
.\gosql-bench.exe -rows 1000000 -concurrency 8 -output performance.txt
```

---

## In-Server Keyboard Shortcuts

While `gosql.exe` server is running in your terminal, you can type any of the following shortcuts and press **Enter**:

| Shortcut | Action | Description |
| :--- | :--- | :--- |
| **`cli`** | **Open CLI** | **Automatically spawns a new interactive SQL terminal window!** |
| **`h`** | Help | Shows the interactive keyboard shortcuts cheat sheet. |
| **`s`** | Stats | Live RAM allocation, query count, active connections, and uptime. |
| **`t`** | Tables | Lists all tables, column schemas, and primary keys. |
| **`c`** | Clients | Shows active client connection count. |
| **`l <level>`** | Set Log Level | Changes log level on the fly (`l debug`, `l info`, `l warn`). |
| **`sync <on\|off>`**| WAL Sync Mode | Toggles synchronous disk persistence on the fly. |
| **`slow <ms>`** | Slow Query | Sets the slow query execution warning threshold (e.g. `slow 50`). |
| **`auth <mode>`**| Auth Method | Switches auth method on the fly (`auth trust`, `auth password`). |
| **`compact`** | Compaction | Triggers manual Pebble SSTable compaction and dead tuple cleanup. |
| **`flush`** | Flush Memtable | Manually flushes in-memory write buffers and syncs WAL to disk. |
| **`clear`** | Clear Screen | Clears the terminal screen. |
| **`q`** | Shutdown | Performs graceful server teardown without triggering supervisor restart. |

---

## Interactive CLI REPL Meta-Commands

When connected via `.\gosql-cli.exe` or `.\gosql.exe cli`:

| Meta-Command | Description |
| :--- | :--- |
| **`\dt`** or **`\d`** | Lists all tables in the current database. |
| **`\d <table_name>`** | Inspects column definitions, data types, and primary keys for a specific table. |
| **`\h`** or **`\?`** | Displays interactive SQL help and syntax reference. |
| **`clear`** or **`cls`** | Clears the terminal screen. |
| **`\q`**, **`exit`**, **`quit`** | Exits the interactive shell session. |
| **Multi-line entry** | Statements continue across multiple lines until closed with a semicolon (`;`). |

---

## SQL Syntax & Capability Reference

### Full Relational Joins
```sql
CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR, dept_id INT);
CREATE TABLE departments (id INT PRIMARY KEY, dept_name VARCHAR);

INSERT INTO departments VALUES (1, 'Engineering'), (2, 'Design');
INSERT INTO users VALUES (1, 'Alice', 1), (2, 'Bob', 1), (3, 'Charlie', 2);

-- Equi-Join with aliases
SELECT u.name, d.dept_name
FROM users AS u
LEFT JOIN departments AS d ON u.dept_id = d.id
WHERE d.dept_name = 'Engineering';
```

### CRUD & Schema Alterations
```sql
-- Create Table
CREATE TABLE products (id INT PRIMARY KEY, title VARCHAR, price DOUBLE, in_stock BOOL);

-- Insert Rows
INSERT INTO products VALUES 
    (1, 'Laptop', 1200.00, true),
    (2, 'Mouse', 25.50, true);

-- Update Rows
UPDATE products SET price = 1100.00, in_stock = false WHERE id = 1;

-- Alter Schema on the fly
ALTER TABLE products ADD COLUMN rating DOUBLE;
ALTER TABLE products DROP COLUMN rating;

-- Secondary Index Creation
CREATE INDEX idx_products_price ON products (price);
DROP INDEX idx_products_price;

-- Delete Rows
DELETE FROM products WHERE in_stock = false;
```

### Native AI Vector Embeddings & Similarity Search
```sql
-- Table with native AI Vector column
CREATE TABLE documents (
    id INT PRIMARY KEY,
    title VARCHAR,
    embedding VECTOR(4)
);

INSERT INTO documents VALUES
    (1, 'Go Programming', '[0.90, 0.10, 0.05, 0.20]'),
    (2, 'Database Internals', '[0.85, 0.15, 0.10, 0.25]'),
    (3, 'Cooking Recipes', '[0.05, 0.80, 0.90, 0.10]');

-- Semantic Search using Cosine Distance (<=>)
SELECT id, title, embedding <=> '[0.88, 0.12, 0.08, 0.22]' AS distance
FROM documents
ORDER BY embedding <=> '[0.88, 0.12, 0.08, 0.22]'
LIMIT 2;

-- Supported Distance Operators:
--   <=>  : Cosine Distance (1 - cosine_similarity)
--   <->  : Euclidean L2 Distance
--   <#>  : Negative Inner Product
```

### ACID Transactions, Savepoints, Bulk `COPY`, & Statistics (`ANALYZE`)
```sql
BEGIN;
INSERT INTO products VALUES (3, 'Keyboard', 75.00, true);

SAVEPOINT step1;
UPDATE products SET price = 80.00 WHERE id = 3;

ROLLBACK TO SAVEPOINT step1;
COMMIT;

-- High-speed streaming COPY ingestion & Cost-Based Optimizer stats update
COPY products (id, title, price, in_stock) FROM STDIN WITH (FORMAT csv);
ANALYZE products;
```

---

## Hot Online Backup & Restore

### Take a Hot Backup:
```powershell
.\gosql.exe dump postgres > backup.sql
```

### Restore a Backup:
```powershell
# Using GoSQL CLI
.\gosql.exe cli < backup.sql

# Or using standard psql
psql -h 127.0.0.1 -p 5432 -U postgres < backup.sql
```

---

## Embedded Developer Web Admin Dashboard

GoSQL serves an embedded developer console and telemetry endpoints on port `9090`:

- **Developer Web Console:** [`http://localhost:9090/dashboard`](http://localhost:9090/dashboard) (or `/ui`)
- **Prometheus Metrics:** [`http://localhost:9090/metrics`](http://localhost:9090/metrics)
- **Engine Health Check:** [`http://localhost:9090/healthz`](http://localhost:9090/healthz)
- **JSON Telemetry API:** [`http://localhost:9090/api/stats`](http://localhost:9090/api/stats)
- **JSON Schema API:** [`http://localhost:9090/api/tables`](http://localhost:9090/api/tables)

---

## Configuration Reference (`config.txt`)

GoSQL auto-detects `config.txt` in the root folder:

```ini
# Server Network Settings
host = 0.0.0.0
port = 5432

# Storage Engine Settings
data_dir = ./data
cache_size_mb = 512
max_open_files = 500
sync_wal = true
wal_group_commit_us = 250

# Server Limits
max_connections = 1000
connection_timeout = 30s

# Security & Authentication (trust, password, md5)
auth_method = trust

# Telemetry & Web Dashboard Settings
metrics_enabled = true
metrics_port = 9090

# High-Availability & Logging
supervised = false
log_level = info
slow_query_ms = 100
```
