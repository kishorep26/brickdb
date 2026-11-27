# Storage, buffer pool and heap files

## Files and pages

A database is two files: `NAME` (data) and `NAME.wal` (write-ahead log).
The data file is an array of 4 KiB pages addressed by `PageID` (uint32):

| Page | Contents |
|------|----------|
| 0 | meta page: magic `BRICKDB1` |
| 1 | first page of the catalog heap file |
| 2.. | heap pages and B+tree nodes, allocated on demand |

Every page starts with a 9-byte common header: the **page LSN** (LSN of the
last log record applied to the page; drives idempotent redo) and a page type.

`storage.DiskManager` allocates page ids from an in-memory counter. The file
grows only when a page is first written. Reading an allocated page that was
never written returns zeros, which is what redo needs after a crash in which
a new page's log record survived but the page itself did not. Recovery calls
`EnsureAllocated` for every page a log record mentions.

## Slotted heap pages

```
[0:8] LSN  [8] type  [12:16] next page  [16:18] slot count  [18:20] free-space end  [20:24] last-page hint
[24: ...] slot array (offset u16, length u16) grows up →        ← tuple data grows down from the end
```

- Deleting a tuple zeroes its slot, and trailing empty slots are trimmed.
  Empty slots are reused by later inserts, so RIDs (page, slot) of live rows
  never change except when an update moves a row.
- When contiguous free space is too small but total free space is enough,
  the page is compacted in place.
- Updates happen in place when the new tuple fits (after compaction if
  needed). Otherwise the heap deletes and re-inserts the tuple and returns
  the new RID, and the engine re-keys every index.
- The heap file's first page stores a **last-page hint**. Inserts go to the
  last page or extend the chain. The hint lives in a page, not in memory, so
  rollback and recovery restore it like any other byte.

## Buffer pool

`buffer.Pool` holds a fixed number of frames (default 1024 = 4 MiB).

- `Fetch` pins a page (reading it on a miss) and `Unpin` releases it. Pinned
  frames are never evicted. Running out of unpinned frames returns
  `ErrNoFreeFrames` rather than blocking.
- Eviction uses the **CLOCK** algorithm: each frame has a reference bit set on
  access, and the hand clears bits until it finds an unpinned frame whose bit
  is clear.
- **WAL rule:** before writing a dirty page, the pool calls
  `log.FlushTo(pageLSN)`. A data page can therefore never reach disk ahead of
  the log records that describe it. This is the property that makes "steal"
  (evicting uncommitted pages) safe.
- The pool is protected by one mutex. Page contents are not latched. That is
  safe because the transaction layer admits one writer at a time, while
  concurrent readers only read.

All page modifications go through `buffer.Mutator`. `buffer.Unlogged` is a
no-op implementation for unit tests and bootstrap. `txn.Txn` is the logged one.
