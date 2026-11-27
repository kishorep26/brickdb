# WAL, transactions and crash recovery

## Log records

```
len u32 | crc32c u32 | type u8 | txid u64 | prevLSN u64 | body
UPDATE body: page u32 | nseg u16 | { off u16 | len u16 | before[len] | after[len] }*
CLR body:    page u32 | undoNext u64 | nseg u16 | { off u16 | len u16 | after[len] }*
BEGIN / COMMIT / ABORT / CHECKPOINT: no body
```

A record's **LSN** is its byte position in the log: `base + offset`. Each log
file starts with a 32-byte header holding the `base` LSN and a transaction-id
hint. When a checkpoint truncates the log, the new file's base is the old
end, so LSNs (and therefore page LSNs) increase forever.

On open, the log is scanned and the first record with a bad length or CRC
marks the end. Anything after it, such as a torn tail from a crash mid-write,
is truncated.

## Logging a change

`Txn.Modify(frame, fn)`:

1. copy the page into a scratch buffer;
2. run `fn` (heap or B+tree code mutating the page); on error, restore the
   copy and log nothing;
3. diff old against new into byte ranges, merging gaps under 8 bytes;
4. append BEGIN (first write only) and an UPDATE record with both images;
5. set the page LSN to the record's LSN and mark the frame dirty.

Appends go to an in-memory tail. `FlushTo(lsn)` writes and fsyncs it. The
buffer pool calls it before writing any dirty page, and commit calls it for
the COMMIT record.

## Rollback

`RollbackTo(savepoint)` follows the transaction's `prevLSN` chain backwards:

- UPDATE: write a **CLR** whose after-image is the update's before-image and
  whose `undoNext` is the update's `prevLSN`, then apply it;
- CLR: jump to its `undoNext`, skipping work that was already undone;
- BEGIN: stop.

Full abort is `RollbackTo(0)` followed by an ABORT record. Statement-level
atomicity uses the same function with the LSN taken at statement start.

## Recovery

1. **Analysis:** scan the whole log (it only covers the time since the last
   checkpoint). Transactions with records but no COMMIT or ABORT are losers.
2. **Redo (repeat history):** for every UPDATE and CLR in order, fetch the
   page (allocating it if the data file never saw it). If
   `pageLSN < record LSN`, apply the after-image and set the page LSN.
   Committed and uncommitted work is redone alike.
3. **Undo:** roll back each loser with the rollback procedure above, which
   writes CLRs, then append ABORT. If the system crashes during undo, the
   next recovery redoes those CLRs and continues from their `undoNext`, so
   no update is undone twice.
4. Finish with a checkpoint.

## Checkpoints ("lite")

Checkpoints are **sharp**: they run only when no transaction has uncommitted
writes, which the engine guarantees by running them under the exclusive
database lock. The sequence is: flush the log, flush and fsync every dirty
page, write and flush a CHECKPOINT record, then atomically replace the log
with an empty one (write a temp file, rename, fsync the directory).

A crash at any point is safe. Before the rename, the old log is still
complete and redo skips pages whose LSNs show they were already flushed.
After the rename, every change is already in the data file. Full ARIES uses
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
- writers that are waiting block new readers, so writers do not starve;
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
rolled back after stolen pages were written. Process kills cannot tear a
data page, so torn page writes on power loss are outside what this harness
(and the engine) covers.
