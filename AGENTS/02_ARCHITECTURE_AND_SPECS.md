# Detailed Architecture, Technical Specifications & Engineering Rules

---

## 1. Project Directory Layout

```text
.
├── AGENTS/
│   ├── 01_OVERVIEW_AND_GUIDELINES.md
│   ├── 02_ARCHITECTURE_AND_SPECS.md
│   ├── 03_TASK_PROGRESS.md
│   └── 04_AGENT_CHANGELOG.md
├── cmd/
│   └── gosql/
│       └── main.go                  # Startup, config loading, graceful shutdown
├── config.txt                       # Configuration with defaults
├── internal/
│   ├── config/
│   │   ├── config.go                # Config struct, validator, config.txt parser
│   │   └── config_test.go
│   ├── pgwire/
│   │   ├── server.go                # TCP socket listener, handshake handler
│   │   ├── conn.go                  # Client connection loop & session context
│   │   ├── message.go               # Startup, Query, Parse, Bind, Execute frames
│   │   ├── writer.go                # RowDescription, DataRow, CommandComplete writers
│   │   ├── auth.go                  # Cleartext/MD5/SCRAM-SHA-256 verification
│   │   └── pgwire_test.go
│   ├── catalog/
│   │   ├── schema.go                # Database, Table, Column, Index definitions
│   │   ├── types.go                 # PostgreSQL OID mappings (int4, varchar, timestamp)
│   │   └── catalog_test.go
│   ├── sql/
│   │   ├── parser/
│   │   │   ├── lexer.go             # SQL token stream scanner
│   │   │   ├── parser.go            # Recursive descent / AST generator
│   │   │   └── ast.go               # AST node types (Select, Insert, Update, etc.)
│   │   ├── planner/
│   │   │   ├── logical_plan.go      # AST to Logical Operator tree
│   │   │   ├── optimizer.go         # Predicate pushdown, index selection
│   │   │   └── physical_plan.go     # Physical execution plan nodes
│   │   └── executor/
│   │       ├── vector.go            # ColumnVector and BatchChunk (1024 rows)
│   │       ├── scan.go              # Vectorized table scan iterator
│   │       ├── filter.go            # Vectorized predicate evaluation
│   │       ├── projection.go        # Column extraction & expression evaluation
│   │       ├── join.go              # Vectorized Hash Join
│   │       ├── aggregate.go         # Group-By and Hash Aggregation
│   │       └── executor_test.go
│   ├── storage/
│   │   ├── kv.go                    # Pebble engine wrapper and life-cycle manager
│   │   ├── codec.go                 # Memcomparable order-preserving key/value encoders
│   │   ├── mvcc.go                  # Timestamp generation, snapshot isolation, visibility
│   │   ├── txn.go                   # Transaction state machine (Begin, Commit, Rollback)
│   │   └── storage_test.go
│   └── telemetry/
│       ├── metrics.go               # Prometheus metrics HTTP listener
│       └── info.go                  # Engine runtime statistics
├── pkg/
│   └── util/
│       ├── byteconv.go              # Zero-alloc string/byte conversion routines
│       ├── mempool.go               # sync.Pool vector recycling
│       └── fileutil.go              # Atomic file & directory tools
├── go.mod
├── go.sum
├── Makefile
└── README.md
```

---

## 2. Subsystem Technical Specifications

### Module 1: PostgreSQL Wire Protocol v3 (`internal/pgwire`)
- **Handshake Flow:**
  1. Receive `StartupMessage` or `SSLRequest`.
  2. If `SSLRequest`, reply `'N'` (or proceed with TLS handshake if configured).
  3. Send `AuthenticationOk` (`'R'`, code 0) or request password (`'R'`, code 3).
  4. Emit `ParameterStatus` messages (`server_version=16.0`, `client_encoding=UTF8`).
  5. Send `ReadyForQuery` (`'Z'`, status `'I'` for idle, `'T'` for inside txn).
- **Query Pipelines:**
  - **Simple Query:** Handle `'Q'` packets; execute SQL string, return `RowDescription` (`'T'`), batch of `DataRow` (`'D'`), and `CommandComplete` (`'C'`).
  - **Extended Query:** Handle `'P'` (Parse), `'B'` (Bind), `'E'` (Execute), `'S'` (Sync) for prepared statements.

### Module 2: Binary Key-Value Encoding & Schema Mapping (`internal/storage`)
- **Tables to KV Encoding:**
  - Primary Row Key: `/t/{table_id}/0/{primary_key_bytes}/{version_ts}` -> `{encoded_columns_payload}`
  - Secondary Index Key: `/t/{table_id}/{index_id}/{indexed_col_val}/{primary_key_bytes}/{version_ts}` -> `nil`
- **Order-Preserving Encoding (Memcomparable):**
  - Big-endian integer bit-flips to ensure negative numbers sort before positive numbers.
  - Null bytes in strings escaped via `0x00 0x01`, terminated by `0x00 0x00`.

### Module 3: Vectorized Query Execution Engine (`internal/sql/executor`)
- Instead of returning one row at a time, each operator yields a `BatchChunk`:
  ```go
  type ColumnVector struct {
      TypeID   uint32
      Nulls    []bool
      Int64s   []int64
      Float64s []float64
      Bytes    [][]byte
  }
  type BatchChunk struct {
      Capacity int
      Length   int
      Columns  []ColumnVector
  }
  ```
- **Filter Evaluation:** Generates a selection vector (bitmap `[]uint16` of matching row indices) rather than cloning row objects.
- **Memory Recycling:** Reuse `BatchChunk` instances with `sync.Pool` to achieve zero allocation during full-table scans.

### Module 4: Concurrency & MVCC Snapshot Isolation (`internal/storage/mvcc.go`)
- **Transaction Lifecycle:**
  - Each transaction receives a monotonic `ReadTimestamp` on `BEGIN`.
  - Pebble iterators set upper bounds to ignore keys written with timestamp > ReadTimestamp.
  - On `COMMIT`, a new `CommitTimestamp` is assigned, writes are flushed as an atomic Pebble batch, and active reader locks are released.

---

## 3. Strict Coding & Scalability Rules

1. **DRY Principle:**
   - Centralize all binary serialization logic in `internal/storage/codec.go`. Never manually serialize integers in distinct query nodes.
2. **File Length Constraints:**
   - No `.go` file may exceed **300 lines**. Separate multi-case switch statements into dedicated handler files (e.g., `filter.go`, `projection.go`, `scan.go`).
3. **Zero-Allocation Guidelines:**
   - Use `unsafe.String` / `unsafe.SliceData` for read-only string/byte transitions.
   - Vector buffers must be recycled across chunk iterations using `mempool.go`.
4. **Lock Granularity:**
   - Table catalog modifications use read-write locks (`sync.RWMutex`).
   - Row-level transactions leverage MVCC timestamps without global table locking.
