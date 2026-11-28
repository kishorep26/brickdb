# WAL, transactions and crash recovery

## Log records

```
len u32 | crc32c u32 | type u8 | txid u64 | prevLSN u64 | body
UPDATE body: page u32 | nseg u16 | { off u16 | len u16 | before[len] | after[len] }*
CLR body:    page u32 | undoNext u64 | nseg u16 | { off u16 | len u16 | after[len] }*
BEGIN / COMMIT / ABORT: no body
```

This is **physical** logging of byte ranges (not physiological or logical):
redo and undo copy bytes and need no knowledge of page formats. Its cost is
write amplification, which the B+tree reduces by editing leaves in place
(see `btree.md`): 828 WAL bytes per inserted row on the benchmark workload,
down from 3,421 when every change re-encoded the node.

A record's **LSN** is its byte position in the log: `base + offset`. Each log
file starts with a 48-byte header holding the `base` LSN, a transaction-id
hint and the **database UUID**. When a checkpoint truncates the log, the new
file's base is the old end, so LSNs (and therefore page LSNs) increase
forever.

### Binding the log to the data file

The data file's meta page (page 0) holds the same UUID and the **checkpoint
LSN**, the base of the log started by the last checkpoint. On open:

- a log with a different UUID is refused (`wal.ErrWrongDatabase`);
- a non-empty log that ends before the checkpoint LSN is refused
  (`wal.ErrStaleLog`);
- a missing or empty log is (re)created starting **at** the checkpoint LSN.

Without this, a log deleted after a clean shutdown (or a data file restored
without its log) restarted at LSN 1. New records then had LSNs below the
LSNs already on pages, redo skipped them, and committed data vanished after
the next crash. An external review reproduced this; a regression test now
covers it.

### Reading the log

Open and recovery stream the log through a buffered reader. It is never
loaded into memory whole. The first record with a bad length or CRC marks
the end, and anything after it, such as a torn tail, is truncated. If records
that decode cleanly appear after the bad one, Open still stops there,
because power loss can legitimately reorder unsynced writes. It then reports
a loud warning, because the same pattern can also mean mid-log corruption.

## Logging a change

`Txn.Modify(frame, fn)`:

1. copy the page into a scratch buffer;
2. run `fn` (heap or B+tree code mutating the page); on error, restore the
   copy and log nothing;
3. diff old against new into byte ranges, merging gaps under 8 bytes;
4. append BEGIN (first write only) and an UPDATE record with both images;
5. set the page LSN to the record's LSN and mark the frame dirty.

Appends go to an in-memory tail. `FlushTo(lsn)` writes and fsyncs the whole
tail. The buffer pool calls it before writing any dirty page, and commit
calls it for the COMMIT record. A flush makes other transactions' earlier
records durable too, but there is no deliberate batching (group commit).

### Failures are fatal

A failed log write or fsync is **sticky**: every later flush returns the
same error and never retries. After an fsync failure the kernel may have
dropped the dirty data, so a retry can report success without anything
being durable (PostgreSQL's "fsyncgate"). The transaction manager then
stops the database. A commit whose flush failed returns `txn.ErrFailed`,
because its outcome is unknown. Every later statement fails with the same
error, `Close` reports it and skips its checkpoint, and restarting runs
recovery from whatever is durable. A failed fsync of the data file during a
checkpoint is handled the same way.

## Rollback

`RollbackTo(savepoint)` follows the transaction's `prevLSN` chain backwards:

- UPDATE: write a **CLR** whose after-image is the update's before-image and
  whose `undoNext` is the update's `prevLSN`, then apply it;
- CLR: jump to its `undoNext`, skipping work that was already undone;
- BEGIN: stop.

Full abort is `RollbackTo(0)` followed by an ABORT record. Statement-level
atomicity uses the same function with the LSN taken at statement start.

## Recovery

1. **Analysis:** stream the whole log (it only covers the time since the
   last checkpoint). Transactions with records but no COMMIT or ABORT are
   losers.
2. **Redo (repeat history):** for every UPDATE and CLR in order, fetch the
   page (allocating it if the data file never saw it). If
   `pageLSN < record LSN`, apply the after-image and set the page LSN.
   Committed and uncommitted work is redone alike.
3. **Undo:** roll back each loser with the rollback procedure above, which
   writes CLRs, then append ABORT. If the system crashes during undo, the
   next recovery redoes those CLRs and continues from their `undoNext`, so
   no update is undone twice.
4. Finish with a checkpoint.

`RecoveryStats` reports records scanned, page changes redone, losers, and
updates undone (one CLR each).

## Checkpoints (sharp)

Checkpoints are **sharp**: they run only when no transaction has uncommitted
writes, which the engine guarantees by running them under the exclusive
database lock. The sequence is:

1. flush the log;
2. write the log's end LSN into the meta page;
3. flush and fsync every dirty page (the meta page included);
4. atomically replace the log with an empty one starting at that LSN (write
   a temp file, rename, fsync the directory).

There is no CHECKPOINT log record: the meta page's LSN plays that role.

A crash at any point is safe. Before the rename, the old log is still
complete and redo skips pages whose LSNs show they were already flushed.
After the rename, every change is already in the data file.

A checkpoint cannot run while a transaction has uncommitted writes, because
undoing them needs exactly the records that truncation would discard. So a
single very long transaction grows the log until it ends, and the 32 MiB
automatic checkpoint fires at commit rather than mid-transaction. Full ARIES uses
fuzzy checkpoints with a dirty-page table and transaction table, so normal
work can continue during a checkpoint. BrickDB trades that for simplicity,
since its single-writer design makes a quiescent point cheap to find.
Automatic checkpoints run at commit when the log exceeds 32 MiB.

## Locking

`txn.LockManager` implements strict two-phase locking at database
granularity. Locks are held until commit or abort:

- reads take the shared lock and writes take the exclusive lock (a holder of
  the shared lock can upgrade);
- a second concurrent upgrade gets `ErrDeadlock` at once, and the engine
  rolls that transaction back;
- writers that are waiting block new readers, so writers do not starve.
  Readers have no such guarantee and can wait out their timeout under a
  steady stream of writers;
- deadlock detection is a single "upgrader" slot. With one lockable object
  the only possible cycle is two concurrent upgrades, so there is no
  wait-for graph;
- every wait times out (5 s default; the error maps to SQLSTATE 55P03).

The single-writer rule is also what makes byte-level undo correct: no other
transaction can have modified the bytes being restored.

## Crash-injection harness

`engine/crash_test.go` re-runs the test binary as a child process that loops
over transactions, each doing:

1. insert batch *b* (25 rows);
2. rewrite every row of batch *b−1* to one value;
3. every 5th batch, delete half of batch *b−3*.

After each commit returns, the child prints `COMMITTED b`. The parent then
kills the child in one of these ways:

- `SIGKILL` after a random delay;
- `os.Exit` at an injected point: right after an UPDATE is logged; before or
  after the commit fsync; or before or after the checkpoint page flush;
- optionally, before exiting, forcing the WAL **and all dirty, uncommitted
  pages** to disk. This is the worst case for undo.

After each of 12 crash cycles on the same files, the parent reopens the
database (running recovery) and checks four things:

- every reported commit survived;
- each batch has either 25 rows or, if and only if batch *b+3* exists, 12
  rows, so the delete and its transaction are all-or-nothing;
- each batch except the newest has one distinct value, so rewrites are
  all-or-nothing;
- every B+tree is structurally valid and indexes match the heap one-to-one.

Recovery statistics are logged for each cycle. Runs routinely show losers
rolled back after stolen pages were written.

A process kill keeps everything in the OS page cache. Even a write that was
never fsynced survives, so this harness **cannot** detect missing fsyncs or
write-ordering bugs. That is what the power-loss tests are for.

## Power-loss tests

`vfs.PowerLoss` is an in-memory file system with an explicit durability
model:

- writes and truncates are visible at once but volatile until the file's
  `Sync`; file creation and removal are volatile until `SyncDir`; `Rename`
  is atomic and durable (matching `vfs.OS`, which syncs the directory);
- `Freeze(n)` cuts power after *n* more mutating operations. The process
  keeps running and every call still "succeeds", but nothing further
  becomes durable;
- `Crash(mode)` restarts the world keeping only synced state, all writes
  issued before the freeze, or a random subset of them in any order, with
  writes to the WAL possibly torn;
- `FailSync` injects fsync errors.

`TestPowerLossRandomized` runs, per seed, 4 cycles of:

1. open the database (running recovery) and cut power at a random point;
2. run random transactions: inserts, updates and deletes on a table with
   a secondary index, occasional rollbacks, and occasional 150–300-statement
   transactions that force steal with a 12-frame pool; automatic
   checkpoints run every 48 KiB of log;
3. sometimes leave an uncommitted transaction open;
4. crash with a random mode and reopen.

Each time, the table must equal the last acknowledged commit, or that commit
plus the single transaction in flight when power failed. Indexes must also
match the heap.

**Evidence that the test catches real bugs.** The build tag
`brickdb_nowalrule` removes the buffer pool's WAL-before-data rule (the
`FlushTo(pageLSN)` before a dirty page is written):

```
$ BRICKDB_POWERLOSS_SEEDS=150 go test -run TestPowerLossRandomized ./engine
ok      github.com/kishorep26/brickdb/engine    39.6s      # 150 seeds × 4 crash cycles pass

$ BRICKDB_POWERLOSS_SEEDS=150 go test -tags brickdb_nowalrule -run TestPowerLossRandomized ./engine
--- FAIL: TestPowerLossRandomized/seed10
    cycle 1 (crash mode 1): recovered state differs from the last acknowledged commit:
    100=426 want 39, 138=385 want 842, ...
```

With the rule disabled, a data page can reach disk carrying changes whose
log records were never written. After the power cut, recovery has no record
to undo or redo around those bytes, so the recovered table no longer matches
the last acknowledged commit. Seeds 1–9 passed and seed 10 failed. The
real code passes all 150.

Directed regression tests cover a WAL deleted after a clean shutdown, a WAL
belonging to another database, power loss during database creation (now
atomic: the file is formatted under a temporary name and renamed into
place), and a failed commit fsync.
