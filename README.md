# BrickDB

**Try it in your browser:** https://brickdb-nu.vercel.app — the engine compiled to WebAssembly (in-memory only).

BrickDB is a small relational database engine written from scratch in Go,
using only the standard library. It stores data in fixed-size pages
behind a buffer pool, indexes them with an on-disk B+tree, makes writes
durable with a write-ahead log and ARIES-style redo/undo recovery with
sharp checkpoints, and runs SQL through a planner and a Volcano-style
executor. You can use it from an interactive shell, from `psql` over the
PostgreSQL wire protocol, or in a browser via WebAssembly.

Several nodes can run as one **replicated cluster**: the database is copied
to every node with a Raft implementation written for this project, a
transaction is acknowledged only once a majority has it, and the cluster
keeps serving when a minority of nodes fail. See
[Replication](#replication) below.

It is a learning and portfolio project, not a production database. The goal
was depth in each layer: page layouts, eviction, WAL rules, undo/redo,
durability testing under simulated power loss, plan selection. It is not a
feature race, and the "Limitations" section below is meant to be read.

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
    PG -. "serve -node" .-> CL
    WASM --> ENG
    CL["cluster/<br/>replicated sessions, apply loop,<br/>linearizable reads, TCP transport"]
    CL --> RAFT["raft/<br/>deterministic Raft core,<br/>durable log file"]
    CL --> ENG
    RAFT --> VFS
    ENG["engine/<br/>sessions, DDL/DML, constraints,<br/>statement savepoints, checkpoints"]
    ENG --> SQL["sql/<br/>lexer + recursive-descent parser → AST"]
    ENG --> EXEC["exec/<br/>rule-based planner + Volcano operators"]
    ENG --> TXN["txn/<br/>transactions, 2PL lock manager,<br/>rollback, ARIES-style recovery"]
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
    STO --> VFS["vfs/<br/>OS, in-memory, or power-loss simulator"]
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
| `storage`  | 4 KiB pages, page header (LSN, type), meta page (database UUID, checkpoint LSN), disk manager with lazy allocation, slotted heap-page layout with compaction |
| `buffer`   | Fixed-size buffer pool, CLOCK eviction, pin counts, dirty tracking; flushes the WAL up to a page's LSN before writing it |
| `heap`     | Heap files: chains of slotted pages, RIDs, insert/get/update (moves rows that outgrow their page)/delete, scans |
| `btree`    | B+tree with variable-length keys: search, in-place leaf edits, byte-balanced splits, delete with merge **and** redistribution, re-seeking range iterator, invariant checker |
| `wal`      | Log records (BEGIN/UPDATE/CLR/COMMIT/ABORT), CRC32C framing, a header bound to the data file's UUID, streaming scans, torn-tail truncation with diagnostics, sticky failures, log truncation with monotonic LSNs |
| `txn`      | Transactions, savepoints, rollback with compensation log records, crash recovery (analysis, redo, undo), sharp checkpoints, fail-stop on I/O errors, shared/exclusive lock manager |
| `types`    | SQL values, three-valued comparisons, overflow-checked arithmetic, row encoding, order-preserving key encoding |
| `sql`      | Lexer, AST with canonical `String()`, recursive-descent parser |
| `catalog`  | Table/index definitions stored as rows of a system heap file (so DDL is transactional) |
| `exec`     | Planner (predicate pushdown, index selection, join choice, plan-time type checks) and operators |
| `engine`   | Atomic database creation, recovery on open, sessions, autocommit/explicit transactions, constraints, row streaming |
| `dberr`    | Typed errors carrying PostgreSQL SQLSTATE codes |
| `server`   | PostgreSQL v3 simple-query protocol with connection limits, deadlines and optional password auth; serves a plain engine session or a replicated one through the same interface |
| `raft`     | Raft as a deterministic state machine (no goroutines, timers or sockets): pre-vote, check-quorum, conflict hints, ReadIndex; an append-only, CRC-framed log file |
| `cluster`  | Replication of the database over Raft: one log entry per transaction, exactly-once apply, linearizable reads, client outcomes (committed / aborted / unknown), TCP transport between nodes |
| `vfs`      | File-system abstraction: OS, in-memory, and `PowerLoss` (volatile-until-fsync writes, torn WAL writes, fault injection) |

Design notes for each layer are in [`docs/`](docs/).

## Design decisions and tradeoffs

- **Physical byte-range ("page-diff") logging.** WAL records hold `(page,
  offset, before, after)` byte ranges, computed by diffing the page around
  each modification. This is physical logging, not physiological or logical
  logging. Redo and undo are therefore structure-agnostic and trivially
  idempotent: compare the page LSN, copy bytes. The cost is write
  amplification. Anything that moves bytes inside a page is logged as all
  the moved bytes, twice (before and after). Originally every B+tree change
  re-encoded the whole node, which produced **3,421 WAL bytes per inserted
  row** (68.4 MB for 20k rows of ~35 bytes, with two indexes). Leaf
  inserts, deletes and value updates now edit the page in place, so only
  the new cell and the shifted slot entries change, and the same workload
  logs **828 bytes per row** (16.6 MB). A test guards this. Splits, merges
  and compactions still log whole nodes. A logical "insert key K into
  index I" record would be far smaller, but it would need logical undo,
  which byte-level undo avoids only because of the next point.
- **One writer at a time (database-level strict 2PL).** Any number of
  transactions may hold the shared lock, or one may hold the exclusive lock,
  until it ends. This makes every schedule serializable and lets byte-level
  undo be correct, since no other transaction can have touched the same
  bytes. A reader can upgrade to writer. Two simultaneous upgrades are
  detected as a deadlock and one transaction is rolled back; that is the
  only possible cycle with one lockable object, so there is no wait-for
  graph. Waiting writers block new readers so writers cannot starve, but
  under a steady stream of writers a reader can wait until its timeout. Lock
  waits time out (5 s default). Tradeoff: no write concurrency. MVCC and
  snapshot isolation are not implemented.
- **Steal / no-force buffer management.** Dirty pages of uncommitted
  transactions may be evicted (so undo is needed). Commits force only the log
  (so redo is needed). This is the classic ARIES combination. Commit = append
  COMMIT plus one fsync of the WAL.
- **ARIES-style redo/undo with sharp checkpoints.** Analysis finds loser
  transactions. Redo repeats history for every UPDATE and CLR whose LSN is
  newer than the page LSN. Undo rolls losers back while writing CLRs with
  `undoNext` pointers, so a crash during recovery never undoes anything
  twice. Checkpoints are sharp, not fuzzy. They run only when no
  transaction has uncommitted writes: record the log's end LSN in the meta
  page, flush every dirty page, then truncate the log. That removes the
  need for dirty-page and transaction tables. The consequence: a
  checkpoint cannot run in the middle of a long transaction, because undo
  still needs that transaction's records, so one huge transaction grows the
  WAL without bound. The 32 MiB auto-checkpoint therefore fires at commit.
  Recovery streams the log rather than loading it into memory.
- **The WAL is bound to its data file.** The meta page stores a database
  UUID and the checkpoint LSN, and the WAL header stores the same UUID. Open
  refuses a log from another database or a stale non-empty one. A missing
  or empty log restarts at the checkpoint LSN, never at 1. Earlier, deleting
  the WAL after a clean shutdown made later page LSNs look "newer" than the
  new log, so redo silently skipped committed changes after the next crash.
  A regression test covers this.
- **Fail-stop on I/O errors.** If a WAL write or fsync fails (or a
  checkpoint's data fsync), the outcome of in-flight commits is unknown, and
  retrying fsync can falsely report success ("fsyncgate"). As in PostgreSQL,
  the database then stops: every statement and `Close` return
  `txn.ErrFailed`, and a restart runs recovery from what is durable. Before
  this fix, a failed commit fsync left a zombie transaction that the next
  commit made durable.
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
  Comparisons between statically incompatible types (`FLOAT = TEXT`) are
  rejected at plan time, so every join algorithm reports the same error.

## Replication

`brickdb serve -node N -peers ...` runs a node of a fixed-size cluster
(three or five nodes in practice). The design note is
[`docs/replication.md`](docs/replication.md); the main decisions:

- **Raft as a deterministic state machine.** `raft.Node` has no goroutines,
  timers or sockets. Time and messages are passed in, messages to send come
  back, and storage must be durable before a call returns. Every schedule of
  crashes, partitions and message loss can therefore be replayed from a seed,
  and that is how it is tested.
- **One log entry per transaction, executed first on the leader.** The leader
  runs a transaction in its own engine without committing, so a failing
  statement never reaches the log. At `COMMIT` it proposes the statements as
  one entry, and commits locally only after a majority has stored it.
- **Exactly-once apply without a second file.** Each node stores the index of
  the last applied entry in a table inside the database, updated in the same
  engine transaction as the entry's effects. Crash recovery restores both or
  neither.
- **Linearizable reads.** A read first confirms, with one round of heartbeats,
  that the node still leads, then waits for everything committed so far to be
  applied. A leader cut off from the others fails the read instead of
  returning old data.
- **Three answers, never a wrong one.** Committed; definitely not committed
  (SQLSTATE `40001`, `25006`); or unknown (`08007`), when the leader lost
  contact after handing the transaction to Raft. The fault tests check that
  a definite answer is never wrong in either direction.
- **Statement replication with a divergence guard.** Entries hold SQL, which
  is sound here because the SQL dialect has nothing node-local (no clock, no
  random numbers). Each statement carries the leader's command tag, and a
  replica whose result differs stops instead of continuing with different
  data.

What it does not do: change membership, compact the log, repair a diverged
replica, or authenticate and encrypt traffic between nodes. The full list is
at the end of the design note.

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
  `+ - * / %` (integer overflow is an error, SQLSTATE 22003), `||`,
  `IS [NOT] NULL`, `[NOT] IN (...)`, `[NOT] BETWEEN`, `[NOT] LIKE` (`%`, `_`).
- `UPDATE ... SET ... [WHERE]`, `DELETE FROM ... [WHERE]` (both use indexes
  to find rows and keep every index in sync).
- `BEGIN` / `START TRANSACTION`, `COMMIT`, `ROLLBACK`. DDL is transactional.
- `EXPLAIN` for `SELECT`, `UPDATE` and `DELETE`; `CHECKPOINT`; `SHOW TABLES`.

**Interfaces**
- REPL with multi-line input, `\dt`, `\d table`, `\timing`, `\stats` (which
  includes WAL bytes written), `\q`, script mode (`brickdb db < file.sql`)
  and `-c`.
- `brickdb serve` speaks the PostgreSQL v3 simple-query protocol: SSL is
  declined, optional cleartext password authentication
  (`BRICKDB_PASSWORD`), multi-statement queries, text-format rows streamed
  as they are produced, typed SQLSTATE error codes, and transaction status in
  `ReadyForQuery`. Limits: a connection cap (default 64), a 10 s
  startup/auth deadline, an idle timeout, write deadlines, an 8 KiB startup
  packet and 1 KiB pre-auth message cap, and incremental message reads, so a
  large length header allocates nothing until the bytes arrive. It refuses
  to listen on a non-loopback address without a password unless
  `-insecure` is given. Verified with `psql` 14.20, including password auth.
- `brickdb serve -node N -peers ID=HOST:PORT,...` joins a replicated cluster.
  `SHOW CLUSTER` reports the node's role, term, leader and log positions. A
  follower refuses clients with SQLSTATE `25006` and the leader's address
  (or serves possibly stale reads with `-follower-reads`).
- WebAssembly build with a static playground page (`web/`).

## Limitations (what's not supported)

- **Concurrency:** one writer at a time. No MVCC, no row/page-level locks,
  no write concurrency. An idle open write transaction blocks readers until
  the lock timeout. The buffer pool holds a single mutex across disk I/O.
- **Durability assumptions:** page writes are assumed atomic. There are no
  page checksums or full-page images, so a torn *data* page on power loss is
  not detected or repaired. The power-loss tests model lost and reordered
  writes but not torn data pages. WAL records are CRC-protected and a torn
  log tail is truncated. If valid-looking records follow an invalid one,
  the log is still cut there (that is legitimate after reordered unsynced
  writes), but a warning is printed because it can also mean corruption.
- **Space management:** freed space is never reused across pages (no
  free-space map). Pages emptied by B+tree merges are marked free but not
  reallocated, and the pages of dropped tables are simply abandoned. Heap
  inserts append to the last page of the chain, and holes in earlier pages
  are reused only by in-page updates. The files never shrink.
- **Log growth:** a single transaction's log cannot be truncated until it
  ends (see the sharp-checkpoint design above).
- **Size limits:** a row must fit in one page (about 4 KB, no overflow
  pages). An indexed value must encode to at most 250 bytes, which means
  TEXT values up to 247 bytes (without NUL characters).
- **SQL:** no outer joins, subqueries, CTEs, views, `INSERT ... SELECT`,
  multi-column indexes or keys, table-level constraints, foreign keys,
  `ALTER TABLE`, default values, or date/time and decimal types. `FLOAT` is
  IEEE double. Sort, hash join and hash aggregation run in memory with no
  spilling to disk.
- **Planner:** rule-based, with no statistics or cost model. Joins keep FROM
  order. There is no sort avoidance via index order.
- **Wire protocol:** simple query protocol only. Drivers that use the
  extended protocol (Parse/Bind/Execute, which covers most ORMs and `pgx` by
  default) get a clear error. Password authentication is cleartext with no
  TLS, cancel requests are ignored, and `psql` meta commands that query
  `pg_catalog` (`\d`) do not work.
- **Replication:** fixed membership; no log compaction or snapshots, so the
  Raft log grows forever and a returning node replays all of it; a diverged
  replica stops and cannot be repaired in place; one writer at a time with no
  group commit; followers do not forward writes; no authentication or
  encryption between nodes; tested on one machine only (simulated faults and
  separate processes on loopback), not on separate hosts and not with the
  real Jepsen framework. Details in [`docs/replication.md`](docs/replication.md).
- **WebAssembly:** the browser build is in-memory only (nothing persists across page loads).
- **Range scans** copy one leaf at a time. A change to a leaf after it was
  copied is not seen by an iterator already past that point. (No current
  statement modifies a tree while scanning it.)

## Testing

| What | How |
|------|-----|
| Unit tests | Tests in every package, mostly table-driven: slotted pages, disk manager, buffer pool (eviction, pinning, WAL rule, concurrent readers), heap files, B+tree, WAL encoding/torn tails/UUID binding/sticky failures, lock manager, values, overflow and key encodings, parser round-trips, file systems, catalog, LIKE and three-valued logic, planner access paths and type errors, SQL semantics and SQLSTATE codes, wire protocol and its limits |
| Model-based tests | Random operation streams against map/sorted-list models for slotted pages, heap files and the B+tree (with full invariant checks: ordering, separator bounds, uniform leaf depth, minimum fill, leaf chain); an iterator test that modifies the tree between `Next` calls |
| Fuzzing | `FuzzBTree` (operation streams vs. model) and `FuzzParser` (no panics; every accepted statement prints to SQL that re-parses to the same text) |
| Transaction tests | Abort and savepoint rollback restore B+trees exactly. In-memory crashes with a tiny buffer pool (forcing steal) recover to exactly the committed state, including a second crash in the middle of recovery |
| **Power-loss tests** | `vfs.PowerLoss` keeps writes volatile until `Sync` and namespace changes volatile until `SyncDir`. It can cut power at a random operation, after which nothing more becomes durable although the process keeps running. On crash it keeps none, all, or a random subset of the unsynced writes, and may tear WAL writes. `TestPowerLossRandomized` runs random transactions (including large ones that force steal, rollbacks and checkpoints) for 4 crash cycles per seed. Each recovered table must equal the last acknowledged commit, or that plus the one commit in flight, and pass integrity checks. Regression tests cover a deleted WAL, a WAL from another database, a crash during database creation, and a failed commit fsync |
| **Deliberate-bug check** | Building with `-tags brickdb_nowalrule` makes the buffer pool skip the WAL-before-data rule. The power-loss test then fails (first at seed 10: acknowledged commits differ after recovery), while the real code passed **150 seeds × 4 crash cycles** (`BRICKDB_POWERLOSS_SEEDS=150`) |
| **Crash-injection harness** | `engine/crash_test.go` re-executes the test binary as a child process that commits multi-statement transactions. The parent kills it with `SIGKILL` at random times, or the child exits at injected points: right after an UPDATE is logged (optionally after first forcing the WAL and all dirty uncommitted pages to disk), before or after the commit fsync, and around the checkpoint page flush. After each of 12 cycles it verifies durability of reported commits, atomicity, and that every index matches its heap. Process kills keep the OS page cache, which is why the power-loss tests above exist |
| **Raft simulation** | `raft/sim_test.go` drives clusters of 1 to 7 nodes through seeded random schedules of crashes, fast reboots, paused processes, partitions, and dropped, duplicated and delayed messages, checking five safety invariants after every step and convergence at the end. Default run: 300 seeds, 7.3 million messages, 23,851 crashes, 5,445 partitions, 111,283 entries committed. Long run (`BRICKDB_SIM_SEEDS=2000`): **48.5 million messages, 157,522 crashes, 742,748 entries committed**. A second simulation keeps each node's log in the real log file on the power-loss file system (2,000 seeds: 52,546 power cuts) |
| **Fault test of the replicated database** | `TestLinearizableUnderFaults` is Jepsen-style: clients read, overwrite and increment registers through SQL while a nemesis partitions the network and cuts nodes' power mid-write. Afterwards all nodes must hold identical data and every register's history must be linearizable (a Wing and Gong style checker in which operations of unknown outcome may take effect later or never). Default run: 1,131 acknowledged operations, 21 power cuts, 18 partitions, 33 leader changes; with `BRICKDB_JEPSEN_SEEDS=20`: 4,130 operations, 107 power cuts, 96 partitions, 158 leader changes. `TestPowerCutAtEveryDiskOperation` cuts power before each disk operation of a replicated commit |
| **Deliberate-bug checks for replication** | Six planted bugs in the Raft core and its log file (such as committing an old-term entry, forgetting a vote across a restart, answering a read without confirming leadership) and four in the replication layer (such as acknowledging before a majority, or recording the applied index outside the transaction) are each required to make these tests fail. All ten are caught |
| Processes and sockets | Three nodes on real sockets and files with fsync; the wire protocol in front of a cluster; `scripts/cluster_demo.sh` starts three processes, kills the leader with `SIGKILL` mid-workload and checks that each acknowledged transfer is recorded exactly once. CI runs it on Linux on every push; in its first run there all 60 acknowledged transfers were recorded exactly once and another node took the next write 394 ms after the kill |
| Race detector | `go test -race ./...` is clean, including concurrent reader/writer sessions that check for consistent reads. Running the cluster tests repeatedly on two cores exposed a real bug: a commit could be reported as failed during shutdown and still take effect (see the design note) |

Results from the last local run (Go 1.27.5, Apple M2):

```
$ go test -p 2 -race -count=1 ./...
ok   github.com/kishorep26/brickdb/btree        2.9s
ok   github.com/kishorep26/brickdb/buffer       1.4s
ok   github.com/kishorep26/brickdb/catalog      1.2s
ok   github.com/kishorep26/brickdb/cluster     32.4s
ok   github.com/kishorep26/brickdb/cmd/brickdb  1.1s
ok   github.com/kishorep26/brickdb/engine      38.6s   (10 power-loss seeds under -race)
ok   github.com/kishorep26/brickdb/exec         1.2s
ok   github.com/kishorep26/brickdb/heap         1.3s
ok   github.com/kishorep26/brickdb/raft        48.1s   (30 simulation seeds under -race)
ok   github.com/kishorep26/brickdb/server       3.0s
ok   github.com/kishorep26/brickdb/sql          1.2s
ok   github.com/kishorep26/brickdb/storage      1.3s
ok   github.com/kishorep26/brickdb/txn          4.9s
ok   github.com/kishorep26/brickdb/types        1.2s
ok   github.com/kishorep26/brickdb/vfs          1.2s
ok   github.com/kishorep26/brickdb/wal          1.2s
```

Total statement coverage across all packages (`-coverpkg=./...`): 85.4%.
`golangci-lint` v2.16.0 reports 0 issues for both native and `js/wasm`
targets, and `govulncheck` v1.10.0 reports no vulnerabilities.

## Benchmarks

Measured on an **Apple M2 MacBook Air (8 GB RAM), macOS 27.0.1, Go 1.27.4**,
on the internal SSD, with the default 4 MiB buffer pool. Other processes were
running at the same time, so treat these as rough numbers. Commit fsyncs on
macOS use `F_FULLFSYNC` (Go's `File.Sync`), which is much slower than a plain
`fsync`.

End to end through SQL (parse, plan, execute), `go test -bench . -benchtime 1s ./engine`:

| Benchmark | Time/op | Notes |
|-----------|---------|-------|
| `InsertInTxn` | 13.2 µs | single-row INSERT inside one transaction, updating heap + PK index + secondary index (≈76k rows/s) |
| `InsertAutocommit` | 2.66 ms | each INSERT is a durable transaction: dominated by one WAL `F_FULLFSYNC` (≈380 commits/s) |
| `PointLookup` | 6.2 µs | `SELECT ... WHERE k = ?` via the primary-key B+tree, 100k rows |
| `RangeScan100` | 28.5 µs | index range scan returning 100 rows, 100k rows |
| `SeqScanAggregate` | 14.4 ms | full scan + `GROUP BY` with 100 groups over 100k rows |

B+tree alone (no SQL, no logging, in-memory file), `go test -bench . ./btree`:

| Benchmark | Time/op |
|-----------|---------|
| `Get` (100k keys) | 272 ns |
| `InsertSequential` | 370 ns |
| `InsertRandom` | 818 ns |
| `RangeScan100` | 5.1 µs |

An earlier version of this table reported about 7 µs per insert. Most of
that was an artifact: the in-memory test file system copied the whole file
whenever it grew. Separately, the in-place leaf edits removed a full node
decode and encode from each insert.

### Replication

Same machine, Go 1.27.5, default settings, real sockets on loopback and real
files with fsync (`go test -run '^$' -bench . ./cluster`, range over two
runs). All nodes shared the one SSD, so their fsyncs queued behind each
other; with a disk per node the followers would not slow the leader down.

| Benchmark | Time/op | Notes |
|-----------|---------|-------|
| `Commit/nodes=1/rows=1` | 5.6–5.8 ms | two fsyncs: the Raft log, then the engine's WAL |
| `Commit/nodes=3/rows=1` | 14.8–15.9 ms | majority-acknowledged, three processes' worth of fsyncs on one disk |
| `Commit/nodes=3/rows=100` | 15.3–15.6 ms | the cost is per transaction, not per row |
| `Read/nodes=1` | 8 µs | linearizable point read |
| `Read/nodes=3` | 41–42 µs | includes one heartbeat round to a majority |

After the leader is killed with `SIGKILL`, another node accepted the next
write 314–588 ms later in three runs of `scripts/cluster_demo.sh` (default
election timeout of 300–600 ms; the figure includes starting `psql`).

### Against SQLite (same machine, same SQL scripts)

Both command-line tools were fed identical SQL files on stdin, with output
discarded and wall time measured by `/usr/bin/time -p`. Each column is the
range over 3 runs, each on a fresh database file. Table:
`kv(k INT PRIMARY KEY, grp INT, v TEXT)` with a secondary index on `grp`.
SQLite 3.54.0 ran with its defaults (`journal_mode=delete`, `synchronous=2`,
`fullfsync=0`).

| Workload | BrickDB | SQLite |
|----------|---------|--------|
| Load 50,000 rows (one INSERT per statement, one transaction) | 0.70–0.75 s | 0.12–0.13 s |
| 5,000 primary-key point SELECTs | 0.07–0.08 s | 0.05 s |
| 500 range SELECTs of 100 rows | 0.09 s | 0.02–0.03 s |
| 20 × `GROUP BY grp` over 50k rows | 0.15–0.16 s | 0.27–0.33 s |

SQLite is roughly 6× faster at loading and 1.5–4× faster on indexed reads,
which is expected for a mature C engine. The aggregate query was the one case
where BrickDB was faster in these runs. I did not investigate SQLite's plan
for it, so read nothing general into that. Both timings include each
CLI's statement parsing and output formatting. Reproduce with
[`scripts/compare_sqlite.sh`](scripts/compare_sqlite.sh) (fixed random seed).

## Running it

Requires Go 1.27.5 or newer.

```sh
make build                      # → bin/brickdb
./bin/brickdb mydata.db         # interactive shell (omit the file for an in-memory DB)
./bin/brickdb -c "select 1 + 1"
./bin/brickdb mydata.db < script.sql

./bin/brickdb serve -addr 127.0.0.1:5433 mydata.db
psql -h 127.0.0.1 -p 5433       # any user/database name is accepted
BRICKDB_PASSWORD=secret ./bin/brickdb serve -addr 127.0.0.1:5433 mydata.db   # require a password

# a three-node cluster (run one per machine, or all three on one with different ports and files)
./bin/brickdb serve -node 1 -addr 127.0.0.1:5431 \
  -peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 \
  -sql-peers 1=127.0.0.1:5431,2=127.0.0.1:5432,3=127.0.0.1:5433 node1.db
psql -h 127.0.0.1 -p 5431 -c 'SHOW CLUSTER'
make cluster-demo               # three processes, kill -9 the leader mid-workload, verify (needs psql)

make race                       # tests with the race detector (includes crash and power-loss tests)
BRICKDB_SIM_SEEDS=2000 go test -run TestSimulation ./raft          # more Raft fault schedules
BRICKDB_JEPSEN_SEEDS=20 go test -run TestLinearizableUnderFaults ./cluster
BRICKDB_POWERLOSS_SEEDS=150 go test -run TestPowerLossRandomized ./engine
go test -tags brickdb_nowalrule -run TestPowerLossRandomized ./engine   # expected to FAIL
make fuzz FUZZTIME=30s          # B+tree, parser and replication-message fuzzers
make bench BENCHTIME=1s
make lint vuln                  # golangci-lint and govulncheck must be installed
make wasm                       # builds web/brickdb.wasm + copies wasm_exec.js
python3 -m http.server -d web   # then open http://localhost:8000
```

`web/` is a self-contained static site (it includes a `vercel.json` that
serves `.wasm` with the right MIME type), so it can be deployed as-is after
`make wasm`. It is deployed at https://brickdb-nu.vercel.app with
`make wasm && cd web && vercel deploy --prod` (the `.wasm` is a build output
and is not committed, so Git-triggered builds are disabled).

A `Dockerfile` is included. It listens on `0.0.0.0` inside the container,
so it refuses to start without `BRICKDB_PASSWORD`:
`docker run -e BRICKDB_PASSWORD=… -p 127.0.0.1:5433:5433 brickdb`. It was
written for convenience and has **not** been built or run as part of this
project's verification.

## Project layout

```
storage/  buffer/  heap/  btree/  wal/  txn/  vfs/   storage engine and recovery
types/    sql/     catalog/  exec/  engine/  dberr/  query processing
raft/     cluster/                                   consensus and replication
server/   cmd/brickdb/  cmd/brickdb-wasm/  web/      interfaces
docs/     scripts/                                   design notes, benchmark and demo scripts
```

## License

MIT. See [LICENSE](LICENSE).
