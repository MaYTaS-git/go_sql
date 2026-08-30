# AGENTS System Overview & Executive Directive: GoSQL (High-Performance SQL Engine)

## 1. Project Mission & Identity
**GoSQL** is an ultra-fast, production-grade relational SQL database engine built in pure Go. It delivers full wire-level compatibility with PostgreSQL (`pgwire` v3), allowing unmodified tools (`psql`, `DBeaver`, `pgx`, Prisma, Django, Hibernate) to connect and execute SQL queries while leveraging modern database design:
- **Storage Subsystem:** Pebble-backed LSM-Tree storage (CockroachDB architecture) with zero-copy binary tuple encoders.
- **Query Execution Engine:** Vectorized batch-oriented execution engine (1024-row chunk vectors) with SIMD-friendly column batches rather than classical tuple-at-a-time (Volcano).
- **Concurrency & ACID:** Monotonic Multi-Version Concurrency Control (MVCC) providing Snapshot Isolation (SI) without coarse table-level locking.
- **Portability:** Single statically linked binary without CGO dependencies.

---

## 2. Documentation Map (AGENTS Framework)

1. `AGENTS/01_OVERVIEW_AND_GUIDELINES.md` (This file)
   - High-level vision, core guarantees, critical anti-patterns, and autonomous agent protocols.
2. `AGENTS/02_ARCHITECTURE_AND_SPECS.md`
   - Comprehensive technical breakdown of all 6 architectural subsystems, directory layout, memory layouts, key-encoding formulas, and modularity/DRY coding standards.
3. `AGENTS/03_TASK_PROGRESS.md`
   - Granular execution checklist organized across 7 project phases with state transitions (`PENDING`, `IN_PROGRESS`, `COMPLETED`, `BLOCKED`, `ON_HOLD`).
4. `AGENTS/04_AGENT_CHANGELOG.md`
   - Sequential audit log containing timestamps, modified files, diff summaries, and exact resumption markers.

---

## 3. Critical Anti-Patterns to Avoid (Mistakes to Never Make)

1. **DO NOT write a custom B-Tree disk manager from scratch:**
   - Raw disk block and page management in Go suffers from Garbage Collector interactions and complex write-ahead logging (ARIES). GoSQL must leverage **Pebble** (`cockroachdb/pebble`), which provides pure-Go, lock-free memtables, WAL pipelines, block caches, and SST compaction.
2. **DO NOT use standard Volcano (Row-at-a-Time) Iterators:**
   - Calling `.Next()` per row causes millions of Go interface function calls and CPU instruction cache misses. All physical plan operators must process `BatchChunk` structures (e.g., slices of column arrays, batch size 1024).
3. **DO NOT use reflection or standard JSON/GOB for record serialization:**
   - Row encoding must use binary order-preserving encodings (e.g., Memcomparable format) for primary/secondary keys and compact byte buffers for values to enable direct range scans without full deserialization.
4. **DO NOT introduce CGO dependencies:**
   - Retain `CGO_ENABLED=0` to ensure seamless cross-compilation to single self-contained binaries across Linux, macOS, and Windows.
5. **DO NOT perform blocking operations inside the network dispatcher:**
   - Connection read loops must delegate heavy query execution to worker pools or dedicated goroutines, preserving responsiveness to query cancellation packets (`CancelRequest`).
6. **DO NOT exceed ~300 lines per file:**
   - Decompose complex systems into dedicated sub-packages: parser, catalog, planner, executor, and storage.

---

## 4. Autonomous Agent Operational Protocol

When executing or continuing tasks:
1. Review `AGENTS/04_AGENT_CHANGELOG.md` to identify the latest checkpoint.
2. Inspect `AGENTS/03_TASK_PROGRESS.md` to identify the next priority task.
3. Implement code according to the architecture in `AGENTS/02_ARCHITECTURE_AND_SPECS.md`.
4. Run tests with race detection: `go test -race ./...`.
5. Update `AGENTS/03_TASK_PROGRESS.md` and append an entry in `AGENTS/04_AGENT_CHANGELOG.md`.
