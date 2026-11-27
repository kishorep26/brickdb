# BrickDB

BrickDB is a small relational database engine written from scratch in Go,
using only the standard library. It stores data in fixed-size pages
behind a buffer pool, indexes them with an on-disk B+tree, makes writes
durable with a write-ahead log and ARIES-style crash recovery, and runs SQL
through a planner and a Volcano-style executor. You can use it from an
interactive shell, from `psql` over the PostgreSQL wire protocol, or in a
browser via WebAssembly.

It is a learning and portfolio project, not a production database. The goal
was depth in each layer: page layouts, eviction, WAL rules, undo/redo, plan
selection. It is not a feature race, and the "Limitations" section below is
meant to be read.

```
$ brickdb shop.db
brickdb=> create table users (id int primary key, name text not null, age int);
CREATE TABLE
brickdb=> create index users_age on users (age);
CREATE INDEX
brickdb=> insert into users values (1, 'ada', 36), (2, 'linus', 28), (3, 'grace', 45);
INSERT 0 3
brickdb=> explain select name from users where age between 30 and 40;
 QUERY PLAN
--------------------------------------------------------------
 Project name
 -> IndexScan users USING users_age (age >= 30 AND age <= 40)
(2 rows)
```

## Architecture

```mermaid
flowchart TD
    subgraph Interfaces
        REPL["cmd/brickdb<br/>REPL & script runner"]
        PG["server/<br/>PostgreSQL wire protocol"]
        WASM["cmd/brickdb-wasm<br/>browser playground"]
    end
    REPL --> ENG
    PG --> ENG
    WASM --> ENG
    ENG["engine/<br/>sessions, DDL/DML, constraints,<br/>statement savepoints, checkpoints"]
    ENG --> SQL["sql/<br/>lexer + recursive-descent parser → AST"]
    ENG --> EXEC["exec/<br/>rule-based planner + Volcano operators"]
    ENG --> TXN["txn/<br/>transactions, 2PL lock manager,<br/>rollback, ARIES-lite recovery"]
    EXEC --> CAT["catalog/<br/>tables & indexes (stored in a heap file)"]
    EXEC --> BT["btree/<br/>B+tree on pages"]
    EXEC --> HEAP["heap/<br/>heap files of slotted pages"]
    CAT --> HEAP
    BT --> BUF
    HEAP --> BUF
    TXN --> WAL["wal/<br/>page-diff log records, CRC framing"]
    TXN --> BUF
    BUF["buffer/<br/>buffer pool: CLOCK eviction, pin counts,<br/>WAL-before-data rule"] --> STO["storage/<br/>4 KiB pages, disk manager, slotted layout"]
    BUF -. "FlushTo(pageLSN)" .-> WAL
    STO --> VFS["vfs/<br/>OS or in-memory files"]
    WAL --> VFS
```

Every page change in heap files, B+trees and the catalog goes through one
interface, `buffer.Mutator.Modify(frame, fn)`. A transaction implements it
like this: snapshot the page, run `fn`, diff the before and after bytes, and
append an UPDATE record with both images to the WAL before the page can reach
disk. So one mechanism makes every structure recoverable. The B+tree and heap
code contain no recovery logic of their own.

| Package    | Responsibility |
|------------|----------------|
| `storage`  | 4 KiB pages, page header (LSN, type), disk manager with lazy allocation, slotted heap-page layout with compaction |
| `buffer`   | Fixed-size buffer pool, CLOCK eviction, pin counts, dirty tracking; flushes the WAL up to a page's LSN before writing it |
| `heap`     | Heap files: chains of slotted pages, RIDs, insert/get/update (moves rows that outgrow their page)/delete, scans |
| `btree`    | B+tree with variable-length keys: search, insert with byte-balanced splits, delete with merge **and** redistribution, leaf-linked range scans, invariant checker |
| `wal`      | Log records (BEGIN/UPDATE/CLR/COMMIT/ABORT/CHECKPOINT), CRC32C framing, torn-tail truncation, page diffing, log truncation with monotonic LSNs |
| `txn`      | Transactions, savepoints, rollback with compensation log records, crash recovery (analysis, redo, undo), sharp checkpoints, shared/exclusive lock manager |
| `types`    | SQL values, three-valued comparisons, arithmetic, row encoding, order-preserving key encoding |
| `sql`      | Lexer, AST with canonical `String()`, recursive-descent parser |
| `catalog`  | Table/index definitions stored as rows of a system heap file (so DDL is transactional) |
| `exec`     | Planner (predicate pushdown, index selection, join algorithm choice) and operators |
| `engine`   | Opens files, runs recovery, sessions, autocommit/explicit transactions, constraints |
| `server`   | PostgreSQL v3 simple-query protocol |

Design notes for each layer are in [`docs/`](docs/).

## Design decisions and tradeoffs

- **Physiological page-diff logging.** WAL records hold `(page, offset,
  before, after)` byte ranges, computed by diffing the page around each
  modification. Redo and undo are then structure-agnostic and trivially
  idempotent (compare the page LSN, copy bytes). The cost: an insert into the
  middle of a B+tree node shifts bytes and logs a larger diff than a logical
  "insert key K" record would. Logical undo is also not possible, which is
  fine only because of the next point.
- **One writer at a time (database-level strict 2PL).** Any number of
  transactions may hold the shared lock, or one may hold the exclusive lock,
  until it ends. This makes every schedule serializable and lets byte-level
  undo be correct, since no other transaction can have touched the same
  bytes. A reader can upgrade to writer. Two simultaneous upgrades are
  detected as a deadlock and one transaction is rolled back. Waiting writers
  block new readers so writers cannot starve. Lock waits time out (5 s
  default). Tradeoff: no write concurrency. MVCC/snapshot isolation is not
  implemented.
- **Steal / no-force buffer management.** Dirty pages of uncommitted
  transactions may be evicted (so undo is needed). Commits force only the log
  (so redo is needed). This is the classic ARIES combination. Commit = append
  COMMIT plus one fsync of the WAL.
- **ARIES-lite recovery.** Analysis finds loser transactions. Redo repeats
  history for every UPDATE and CLR whose LSN is newer than the page LSN. Undo
  rolls losers back while writing CLRs with `undoNext` pointers, so a crash
  during recovery never undoes anything twice. It is "lite" because
  checkpoints are *sharp* rather than fuzzy. They run only when no
  transaction has uncommitted writes, flush every dirty page, and then
  truncate the log. That removes the need for a dirty-page table and
  transaction table in the checkpoint record. LSNs stay monotonic across
  truncations because each log file's header stores its base LSN.
- **Statement-level atomicity.** Each statement runs under a savepoint (the
  transaction's last LSN). If it fails, only that statement is rolled back
  with CLRs and an explicit transaction stays usable. PostgreSQL would
  instead mark the whole transaction as failed.
- **Stable B+tree roots.** A root split moves the root's contents into two
  new children, and a root left with one child absorbs it. The root page id
  therefore never changes, and the catalog never has to be updated when an
  index grows.
- **No in-memory caches that could disagree with pages.** The heap's
  last-page hint lives on its first page, and the catalog is reloaded after
  any rollback. Rollback and recovery therefore never leave stale state
  behind.
- **Index keys** are an order-preserving, prefix-free encoding of the value
  followed by the row's RID. This gives unique keys for non-unique indexes and
  lets range scans compare raw bytes.
- **Rule-based planner, no statistics.** Equality on an indexed column beats a
  range, which beats a sequential scan. Joins are left-deep in FROM order and
  use an index nested-loop join when the inner side has an index on the join
  column, otherwise a hash join for equi-joins, otherwise a nested loop.

## What's supported

**SQL**
- `CREATE TABLE [IF NOT EXISTS]` with `INTEGER`, `FLOAT`, `TEXT`, `BOOLEAN`
  (plus common aliases such as `VARCHAR(n)`, `BIGINT`, `DOUBLE PRECISION`) and
  column constraints `PRIMARY KEY`, `NOT NULL`, `UNIQUE`.
- `CREATE [UNIQUE] INDEX name ON t (col)` (single column), `DROP TABLE [IF EXISTS]`.
- `INSERT INTO t [(cols)] VALUES (...), (...)`.
- `SELECT [DISTINCT]` with `*` / `t.*`, expressions and aliases; `FROM` with
  `JOIN ... ON`, `CROSS JOIN` and comma joins (inner joins only); `WHERE`;
  `GROUP BY`; `HAVING`; `ORDER BY` (expressions, aliases or positions,
  `ASC`/`DESC`, NULLs first); `LIMIT`/`OFFSET`; `SELECT` without `FROM`.
- Aggregates `COUNT(*)`, `COUNT([DISTINCT] x)`, `SUM`, `AVG`, `MIN`, `MAX`;
  scalar functions `LOWER`, `UPPER`, `LENGTH`, `ABS`, `COALESCE`.
- Operators: `= <> != < <= > >=`, `AND OR NOT` with SQL three-valued logic,
  `+ - * / %`, `||`, `IS [NOT] NULL`, `[NOT] IN (...)`,
  `[NOT] BETWEEN`, `[NOT] LIKE` (`%`, `_`).
- `UPDATE ... SET ... [WHERE]`, `DELETE FROM ... [WHERE]` (both use indexes
  to find rows and keep every index in sync).
- `BEGIN` / `START TRANSACTION`, `COMMIT`, `ROLLBACK`. DDL is transactional.
- `EXPLAIN` for `SELECT`, `UPDATE` and `DELETE`; `CHECKPOINT`; `SHOW TABLES`.

**Interfaces**
- REPL with multi-line input, `\dt`, `\d table`, `\timing`, `\stats`, `\q`,
  script mode (`brickdb db < file.sql`) and `-c`.
- `brickdb serve` speaks the PostgreSQL v3 simple-query protocol: SSL is
  declined, no authentication, multi-statement queries, text-format rows,
  SQLSTATE error codes and transaction status in `ReadyForQuery`. It was
  verified with `psql` 14.20.
- WebAssembly build with a static playground page (`web/`).

## Limitations (what's not supported)

- **Concurrency:** one writer at a time. No MVCC, no row/page-level locks,
  no write concurrency. An idle open write transaction blocks readers until
  the lock timeout.
- **Durability assumptions:** page writes are assumed atomic. There are no
  checksums or full-page images to survive torn data pages on power loss. The
  crash harness kills *processes*, which does not tear pages. WAL records are
  CRC-protected, and a torn log tail is detected and truncated.
- **Space management:** pages freed by B+tree merges, row moves or
  `DROP TABLE` are never reused (no free-space map). Heap inserts append to
  the last page of the chain, and holes in earlier pages are reused only by
  in-page updates. The files never shrink.
- **Size limits:** a row must fit in one page (about 4 KB, no overflow
  pages). An indexed value must encode to at most about 249 bytes.
- **SQL:** no outer joins, subqueries, CTEs, views, `INSERT ... SELECT`,
  multi-column indexes or keys, table-level constraints, foreign keys,
  `ALTER TABLE`, default values, or date/time and decimal types. `FLOAT` is
  IEEE double. Division and modulo by zero are errors, and integer overflow
  wraps.
- **Planner:** rule-based, with no statistics or cost model. Joins keep FROM
  order. There is no sort avoidance via index order.
- **Wire protocol:** simple query protocol only. Drivers that use the
  extended protocol (Parse/Bind/Execute, which covers most ORMs and `pgx` by
  default) get a clear error. There is no authentication or TLS, cancel
  requests are ignored, and `psql` meta commands that query `pg_catalog`
  (`\d`) do not work.
- **WebAssembly:** the browser build is in-memory only (nothing persists across page loads).
- **Checkpoints** are sharp: they wait for a moment with no uncommitted writes
  (automatic ones run at commit when the WAL exceeds 32 MiB).

## Testing

| What | How |
|------|-----|
| Unit tests | Table-driven tests in every layer: slotted pages, disk manager, buffer pool (eviction, pinning, WAL rule, concurrent readers), heap files, WAL encoding/torn tails/truncation, lock manager, value/key encodings, parser round-trips, SQL semantics, plan choice, wire protocol |
| Model-based tests | Random operation streams against map/sorted-list models for slotted pages, heap files and the B+tree (with full invariant checks: ordering, separator bounds, uniform leaf depth, minimum fill, leaf chain) |
| Fuzzing | `FuzzBTree` (operation streams vs. model) and `FuzzParser` (no panics; every accepted statement prints to SQL that re-parses to the same text) |
| Transaction tests | Abort and savepoint rollback restore B+trees exactly. In-memory "crashes" with a tiny buffer pool (forcing steal) recover to exactly the committed state, including a second crash in the middle of recovery |
| **Crash-injection harness** | `engine/crash_test.go` re-executes the test binary as a child process that commits multi-statement transactions (inserts, a rewrite of the previous batch, periodic deletes). The parent kills it with `SIGKILL` at random times, or the child exits at injected points: right after an UPDATE is logged (optionally after first forcing the WAL and all dirty uncommitted pages to disk), before or after the commit fsync, and before or after the checkpoint page flush. After each of 12 cycles on the same files it verifies that every reported commit survived, every transaction is all-or-nothing, every batch rewrite is uniform, and every index matches its heap exactly |
| Race detector | `go test -race ./...` is clean, including concurrent reader/writer sessions that check for consistent reads |

Results from the last local run (Go 1.27.4, Apple M2):

```
$ go test -p 2 -race -count=1 ./...
ok   github.com/kishorep26/brickdb/btree    12.3s
ok   github.com/kishorep26/brickdb/buffer    1.4s
ok   github.com/kishorep26/brickdb/engine    6.0s
ok   github.com/kishorep26/brickdb/heap      1.4s
ok   github.com/kishorep26/brickdb/server    1.5s
ok   github.com/kishorep26/brickdb/sql       1.2s
ok   github.com/kishorep26/brickdb/storage   1.2s
ok   github.com/kishorep26/brickdb/txn      19.5s
ok   github.com/kishorep26/brickdb/types     1.1s
ok   github.com/kishorep26/brickdb/wal       1.2s
```

Total statement coverage across all packages (`-coverpkg=./...`): 82.4%.
`golangci-lint` v2.15.0 reports 0 issues for both native and `js/wasm`
targets, and `govulncheck` v1.10.0 reports no vulnerabilities.

## Benchmarks

Measured on an **Apple M2 MacBook Air (8 GB RAM), macOS 27.0.1, Go 1.27.4**,
on the internal SSD, with the default 4 MiB buffer pool. Other processes were
running at the same time, so treat these as rough numbers. Commit fsyncs on
macOS use `F_FULLFSYNC` (Go's `File.Sync`), which is much slower than a plain
`fsync`.

End to end through SQL (parse, plan, execute), `go test -bench . -benchtime 2s ./engine`:

| Benchmark | Time/op | Notes |
|-----------|---------|-------|
| `InsertInTxn` | 23.1 µs | single-row INSERT inside one transaction, updating heap + PK index + secondary index (≈43k rows/s) |
| `InsertAutocommit` | 3.34 ms | each INSERT is a durable transaction: dominated by one WAL `F_FULLFSYNC` (≈300 commits/s) |
| `PointLookup` | 6.1 µs | `SELECT ... WHERE k = ?` via the primary-key B+tree, 100k rows |
| `RangeScan100` | 25.4 µs | index range scan returning 100 rows, 100k rows |
| `SeqScanAggregate` | 14.2 ms | full scan + `GROUP BY` with 100 groups over 100k rows |

B+tree alone (no SQL, no logging), `go test -bench . ./btree`:

| Benchmark | Time/op |
|-----------|---------|
| `Get` (100k keys) | 289 ns |
| `InsertSequential` | 7.1 µs |
| `InsertRandom` | 7.1 µs |
| `RangeScan100` | 5.1 µs |

Inserts decode and re-encode the node they modify (see `docs/btree.md`),
which is why they cost far more than lookups. Lookups binary-search the raw
page.

### Against SQLite (same machine, same SQL scripts)

Both command-line tools were fed identical SQL files on stdin, with output
discarded and wall time measured by `/usr/bin/time -p`. Each column is the
range over 3 runs, each on a fresh database file. Table:
`kv(k INT PRIMARY KEY, grp INT, v TEXT)` with a secondary index on `grp`.
SQLite 3.54.0 ran with its defaults (`journal_mode=delete`, `synchronous=2`,
`fullfsync=0`).

| Workload | BrickDB | SQLite |
|----------|---------|--------|
| Load 50,000 rows (one INSERT per statement, one transaction) | 1.24–1.34 s | 0.12–0.13 s |
| 5,000 primary-key point SELECTs | 0.07–0.11 s | 0.05 s |
| 500 range SELECTs of 100 rows | 0.09–0.10 s | 0.02 s |
| 20 × `GROUP BY grp` over 50k rows | 0.15–0.16 s | 0.27 s |

SQLite is roughly 10× faster at loading and 1.5–5× faster on indexed reads,
which is expected for a mature C engine. The aggregate query was the one case
where BrickDB was faster in these runs. I did not investigate SQLite's plan
for it, so read nothing general into that. Both timings include each
CLI's statement parsing and output formatting. Reproduce with
[`scripts/compare_sqlite.sh`](scripts/compare_sqlite.sh) (fixed random seed).

## Running it

Requires Go 1.27 or newer.

```sh
make build                      # → bin/brickdb
./bin/brickdb mydata.db         # interactive shell (omit the file for an in-memory DB)
./bin/brickdb -c "select 1 + 1"
./bin/brickdb mydata.db < script.sql

./bin/brickdb serve -addr 127.0.0.1:5433 mydata.db
psql -h 127.0.0.1 -p 5433       # any user/database name is accepted

make race                       # tests with the race detector (includes the crash harness)
make fuzz FUZZTIME=30s          # B+tree and parser fuzzers
make bench BENCHTIME=1s
make lint vuln                  # golangci-lint and govulncheck must be installed
make wasm                       # builds web/brickdb.wasm + copies wasm_exec.js
python3 -m http.server -d web   # then open http://localhost:8000
```

`web/` is a self-contained static site (it includes a `vercel.json` that
serves `.wasm` with the right MIME type), so it can be deployed as-is after
`make wasm`. It has not been deployed.

A `Dockerfile` is included (`make docker`; serves on port 5433 with data in
`/data`). It was written for convenience and has **not** been built or run as
part of this project's verification.

## Project layout

```
storage/  buffer/  heap/  btree/  wal/  txn/   storage engine and recovery
types/    sql/     catalog/  exec/  engine/    query processing
server/   cmd/brickdb/  cmd/brickdb-wasm/  web/  interfaces
docs/                                          per-layer design notes
```
