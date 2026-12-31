# Replication with Raft

A BrickDB cluster is a fixed set of nodes (three or five in practice), each
holding a full copy of the database. Clients talk to one node, the leader.
A transaction is acknowledged only after a majority of the nodes have stored
it, so the cluster keeps every acknowledged transaction, and keeps serving,
as long as a majority is up and connected.

Two packages implement it:

- `raft/` is the consensus algorithm on its own. It knows nothing about SQL.
- `cluster/` connects Raft to the engine: it decides what goes into the log,
  applies committed entries to the database, and answers clients.

## The Raft core (`raft/`)

`raft.Node` is a deterministic state machine. It has no goroutines, timers,
sockets or clock. Time passes when the caller invokes `Tick`, a message
arrives through `Step`, and both return the messages to send:

```go
msgs := node.Tick()                     // one unit of time
msgs  = node.Step(m)                    // a message from another node
index, term, msgs, err := node.Propose(data)
seq, msgs, err := node.ReadIndex()      // start a linearizable read
```

Persistent state goes through a `Storage` interface whose methods must be
durable before they return. A node therefore never says anything in a message
that is not already on disk, which is the rule Raft's safety depends on.
Because every input is explicit, a test can replay any schedule of crashes,
message loss and partitions from a seed.

Implemented:

- Leader election with **pre-vote**: a node first asks whether it could win,
  without raising its term. A node that was cut off cannot disrupt a healthy
  leader when it returns.
- **Check-quorum**: a leader that has not heard from a majority within an
  election timeout steps down, and nodes ignore vote requests while they
  have a live leader.
- Log replication with conflict hints, so a follower with a divergent log is
  repaired in a few round trips instead of one entry per round trip.
- A leader commits only entries of its own term by counting copies, and
  appends a no-op at the start of each term so it learns the true commit
  index. This is the rule that the "figure 8" scenario in the Raft paper
  exists to justify.
- **ReadIndex** for linearizable reads (see "Reads" below).
- Append messages are bounded in entries (64) and in bytes (1 MiB by
  default); a message always carries at least one entry.

Not implemented: membership changes and log compaction (snapshots).

### The log file

`raft.FileStorage` keeps the log and the node's term and vote in one
append-only file:

```
magic "BRKRAFT\x01"
frame: len u32 | crc32c u32 | payload
payload 'E': entries  { index u64 | term u64 | kind u8 | dataLen u32 | data }*
payload 'T': truncate the log from an index
payload 'H': term u64 | vote u64
```

Every operation is one write followed by one fsync. Opening the file replays
the frames. A damaged last frame is a torn write that nobody was told about,
so it is cut off. A damaged frame followed by a valid one cannot be a torn
write: it is corruption of data the node has promised to keep, and `Open`
refuses the file instead of quietly forgetting entries. After a failed write
or fsync the storage refuses all further writes, for the same reason the
engine's WAL does (see `recovery.md`, "Failures are fatal"). Entry data is
read from the file on demand; memory use is 24 bytes per entry.

## How a write is replicated (`cluster/`)

1. The client sends statements to the leader. The leader runs them against
   its own engine inside an open transaction, holding the engine's writer
   lock. Nothing is replicated yet, so a statement that fails (a duplicate
   key, a type error) never enters the log.
2. At `COMMIT` the leader proposes the transaction's write statements as one
   Raft entry: the canonical SQL text of each statement and the command tag
   it produced (such as `UPDATE 3`).
3. When a majority has stored the entry, the leader records the entry's index
   in the database, commits the engine transaction, and answers the client.
4. Every other node runs the same statements in log order when it learns the
   entry is committed.

One transaction writes at a time on the leader. That was already true of the
engine (one database-level lock), and here it also guarantees that the order
of entries in the log is the order in which the leader executed them.

### Exactly-once apply

Each node keeps the index of the last entry it applied in a table inside the
database, `_brickdb_raft`. The index is updated **in the same engine
transaction** as the entry's effects. After a crash the engine's recovery
restores both or neither, so replay continues from exactly the right entry
however the node died. No separate "applied" file has to be kept in step
with the data.

The power-cut test below exists for this property. Its deliberately broken
variant, which updates the index in a second transaction, is caught on the
first run.

### What the client is told

| Answer | Meaning |
|--------|---------|
| Success | Committed on a majority and applied on this node. |
| `40001` serialization failure | Aborted before it was committed (the node stopped being leader, or the transaction was in the way of replication). Nothing was applied. Safe to retry. |
| `25006` read-only transaction | This node is not the leader. Nothing ran. The message names the leader, and its address if `-sql-peers` is set. |
| `57P03` cannot connect now | No leader, or no majority reachable, within the wait timeout. Nothing ran. |
| `55P03` lock not available | Timed out waiting for another transaction that is writing. The statement did not run. |
| `54000` program limit exceeded | The statement would make the transaction larger than one log entry may be (8 MiB of statement text by default). Only that statement failed. |
| `08007` transaction resolution unknown | The transaction was handed to Raft, and the leader stopped waiting before it learned the outcome. It may still commit. |

The last one cannot be designed away: a leader that is cut off after sending
an entry cannot know whether a majority stored it. What matters is that a
definite answer is never wrong. The fault tests check both directions: a
transaction reported as failed must not appear later, and one reported as
committed must never be lost.

## Reads

A read on the leader asks Raft to confirm, with one round of heartbeats to a
majority, that this node is still the leader. It then waits until everything
committed before the read began has been applied locally, and reads from its
own database. A read therefore never misses a write that was acknowledged
before the read started, even on a leader that has just been cut off from the
others: that leader cannot get its confirmation, and the read fails instead
of returning old data.

`BEGIN` does this once; statements inside the transaction then read under the
engine's lock.

Followers refuse clients by default. With `-follower-reads` a follower
answers reads from its own copy, which can be behind. The fault tests treat
that mode as a planted bug and catch it.

## When a local transaction is in the way

Replication cannot wait for a client. If applying an entry needs the engine's
lock and a local session holds it (a follower read, or an open transaction on
a node that has just lost leadership), the node rolls that session's
transaction back and the client gets `40001`. PostgreSQL standbys make the
same choice when a query conflicts with recovery. A leader that steps down
also aborts every transaction that had begun writing, because those can no
longer commit.

## Replicating statements, and the limit of that

Log entries hold SQL, not row images. That is correct only if a statement has
the same effect on every node. BrickDB's SQL has no function that reads the
clock, random numbers or anything else local to a node, and every node runs
the same statements in the same order. What can still differ is the physical
order of rows inside a table, because only the leader runs statements that
later fail and are rolled back. So a `SELECT` without `ORDER BY` may return
rows in a different order on different nodes.

As a guard, each replicated statement carries the leader's command tag. A
replica whose own result differs stops and reports that it has diverged; it
does not continue with different data. Statement replication also means all
nodes must run the same build.

Replicating the engine's own WAL records would remove this assumption, since
they are byte ranges in pages and would keep every node's files identical.
The WAL would then have to be the Raft log: a leader could not make a record
durable before a majority had it, or would have to cut its WAL back after
losing leadership. That is a deep change to the recovery code, and I chose
the simpler design with a divergence check.

## Running a cluster

```sh
brickdb serve -node 1 -addr 127.0.0.1:5431 \
  -peers 1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003 \
  -sql-peers 1=127.0.0.1:5431,2=127.0.0.1:5432,3=127.0.0.1:5433 node1.db
# the same on the other two machines with -node 2 and -node 3

psql -h 127.0.0.1 -p 5431 -c 'SHOW CLUSTER'
 node | state  | term | leader | ready | last_index | commit_index | applied_index
```

`-peers` lists every member's replication address and must be the same on
all nodes. `-sql-peers` is optional; it lets a follower tell a client where
the leader is. The Raft log is stored next to the database as
`<file>.raft.wal`. Every member must start from an empty database. A node
refuses to start on a database that has tables but was never a cluster
member, or whose applied index lies beyond the end of its Raft log.

`scripts/cluster_demo.sh` (or `make cluster-demo`) starts three processes on
one machine, runs a transfer workload, kills the leader with `SIGKILL`, and
checks that every acknowledged transfer is recorded exactly once.

## Testing

### The Raft core

| Test | What it does | Last local run |
|------|--------------|----------------|
| `TestSimulation` | Runs clusters of 1 to 7 nodes through random schedules of crashes, fast reboots, paused processes, partitions, and dropped, duplicated and delayed messages. After every step it checks: at most one leader per term, logs that agree on an entry agree on everything before it, a leader holds every entry committed in an earlier term, no two nodes apply different entries at an index, and a confirmed read is never older than what was committed when it was requested. At the end the faults stop and the cluster must converge. | Default 300 seeds: 7,265,599 messages, 6,512 elections, 23,851 crashes, 5,445 partitions, 111,283 entries committed, 9,366 reads confirmed. With `BRICKDB_SIM_SEEDS=2000`: 48.5 million messages, 157,522 crashes, 36,112 partitions, 742,748 entries committed |
| `TestSimulationOnDisk` | The same, with each node's log in a `FileStorage` on the power-loss file system; power is cut in the middle of disk writes. | Default 100 seeds: 2,595 power cuts, 30,626 entries committed. With 2,000 seeds: 52,546 power cuts, 595,801 entries committed |
| `TestSimulationIsDeterministic` | A seed fully determines a run. | |
| `TestFileStoragePowerLossAtEveryPoint` | Cuts power before every single disk operation of a workload, in each crash mode, and reopens. The log must hold the last completed operation, or that plus the one in flight. | 1,410 power cuts |
| `TestAppendBatchesAreBoundedInBytes` | A follower falls behind by more than one message can carry and is caught up within the byte limit. | |

**Does the simulation notice mistakes?** `TestSimulationCatchesBugs` turns on
one deliberate bug at a time and requires a failure:

| Planted bug | Caught at | Reported as |
|-------------|-----------|-------------|
| Commit an old-term entry by counting copies (figure 8) | seed 134 | a leader without a committed entry |
| Grant a vote without checking the candidate's log | seed 1 | a leader without a committed entry |
| Forget the vote across a restart | seed 233 | two leaders in one term |
| Answer a read without confirming leadership | seed 95 | a stale read |
| Keep a conflicting log tail | seed 1 | the cluster never converges |
| A disk layer that never syncs | seed 1 | a log that cannot be reopened |

The first version of the simulation missed two of these in 2,000 seeds (the
forgotten vote and the figure 8 commit) and caught the stale read only
rarely. Catching them needed three more kinds of fault: fast reboots (a node
that is back before any election timer fires), single-entry append messages,
and paused processes whose first input after waking is a read. All three are
now part of every run.

### The replicated database

| Test | What it does | Last local run |
|------|--------------|----------------|
| `TestLinearizableUnderFaults` | Jepsen-style. Six clients read, overwrite and increment 12 registers through SQL on whichever node they pick, while a nemesis partitions the network, cuts nodes' power in the middle of writes, and restarts them. Every operation is recorded with its start and end time. Afterwards all nodes must hold identical data, and each register's history must be linearizable, checked with a Wing and Gong style search in which operations of unknown outcome may take effect at any later time or never. | Default 4 runs on 3 and 5 nodes: 1,131 operations acknowledged, 8 with unknown outcome, 21 power cuts, 18 partitions, 33 leader changes. With `BRICKDB_JEPSEN_SEEDS=20`: 4,130 acknowledged, 18 unknown, 107 power cuts, 96 partitions, 158 leader changes |
| `TestPowerCutAtEveryDiskOperation` | Replicates one increment at a time and cuts one node's power before each disk operation of the commit (4 on the node being cut). The node is a follower or the leader, and its unsynced writes are lost, kept, or randomly kept and torn. After restart every acknowledged increment must be counted exactly once on every node. | 5 variants |
| `TestUnconfirmedCommit` | A leader that can send but not receive must answer `08007`, and the row must then be present on every node. | |
| `TestShutdownNeverMisreportsACommit` | Stops a node cleanly under write load 40 times and compares every answer with the database after restart. | 813 acknowledged, 151 refused, 9 unknown |
| `TestIsolatedLeader`, `TestDeposedLeaderAbortsOpenTransaction`, `TestFollowerReadGivesWayToReplication`, `TestDivergedReplicaStops`, `TestOpenRefusesMismatchedState`, `TestTransactionTooLarge` | One scenario each. | |
| `TestClusterOverTCP`, `TestReplicatedServer` | Three nodes on real sockets and files with fsync; the wire protocol in front of a cluster, as `psql` sees it. | |
| `FuzzDecodeMessage`, `FuzzDecodeTxn` | The decoders for bytes that arrive from the network or the log never panic and never allocate from a length field alone. | |

`TestFaultTestCatchesBugs` plants four bugs in the replication layer. All
four are caught on the first or second run:

| Planted bug | Reported as |
|-------------|-------------|
| Answer reads from a node's own copy | a history that is not linearizable, or a read that sees no row |
| Acknowledge a commit before a majority has it | nodes hold different data |
| Report an unconfirmed commit as aborted | "the client was told aborted, but the transaction was committed" |
| Record the applied index outside the transaction | nodes hold different data after a power cut |

### What the tests found in my own code

A session that was handing its transaction to the Raft goroutine at the
moment the node was shut down could be told "this node is shutting down"
while the proposal was made a moment later. The entry then committed: a
definite error for a transaction that took effect. The race detector flagged
the hand-off when I ran the suite repeatedly on two cores, which is how I
found it. `TestShutdownNeverMisreportsACommit` was written to reproduce it
and failed on every run before the fix. The fix: once the Raft goroutine has
taken a request it always finishes it, and the caller always waits for it.

The first 2,000-seed run of the simulation failed twice with "leader
completeness". Both were mistakes in my checker, not in the algorithm. It
flagged a node that won an *old* term, on votes that were slow to arrive,
after a newer leader had already committed an entry. Raft allows that: the
property binds only leaders of later terms, and no majority follows the
stale one. With the check corrected, 2,000 seeds pass and the six planted
bugs are still caught at the same seeds.

Writing the limitations below turned up a third problem. Append messages
were limited in entries but not in bytes, and a transaction had no size
limit, while the transport refuses messages over 64 MiB. One very large
transaction would have been rejected by every follower on every attempt.
Messages are now bounded in bytes and a transaction in size, each with a
test.

## Measurements

Apple M2 MacBook Air (8 GB), macOS 27, Go 1.27.5, default settings (20 ms
ticks), real sockets on loopback and real files with fsync
(`go test -run '^$' -bench . ./cluster`, range over two runs). **All nodes
shared one SSD**, so their fsyncs queued behind each other; on macOS each is
an `F_FULLFSYNC`.

| | Time |
|-|------|
| Commit, 1 node, 1-row transaction | 5.6–5.8 ms |
| Commit, 3 nodes, 1-row transaction | 14.8–15.9 ms |
| Commit, 3 nodes, 100-row transaction | 15.3–15.6 ms |
| Linearizable point read, 1 node | 8 µs |
| Linearizable point read, 3 nodes | 41–42 µs |

For comparison, the engine alone commits a 1-row transaction in 2.9 ms on
this machine (one fsync; `BenchmarkInsertAutocommit`, run alongside these). A single-node cluster needs two (the Raft log, then
the engine's WAL). A three-node commit waits for the leader's log, one
follower's log, and the leader's WAL, while the followers' own WAL fsyncs
compete for the same disk. The cost is per transaction, not per row.

Failover, measured from killing the leader to the next accepted write:

- 53–88 ms over several runs of the in-process test (`TestLeaderFailure`,
  5 ms ticks, simulated network).
- 314–588 ms across three runs of `scripts/cluster_demo.sh` (separate
  processes, `kill -9`, default 20 ms ticks, so an election timeout of
  300–600 ms). This figure includes starting `psql` for each attempt.

## Limitations

- **Fixed membership.** The set of nodes is given at start. Nodes cannot be
  added, removed or replaced while the cluster runs.
- **No log compaction or snapshots.** The Raft log grows forever. A node that
  was away, and a database restored from nothing, replay the log from the
  first entry.
- **A diverged replica stops; it is not repaired.** There is no tool to
  rebuild a node from another one.
- **One writer at a time, including the replication round trip.** A write
  transaction holds the writer slot from its first write until `COMMIT`
  returns. There is no group commit: each transaction costs its own fsyncs.
- **The leader fsyncs its own log before it sends** the entry to followers,
  not in parallel.
- **Followers do not forward.** A client that reaches a follower gets
  `25006` with the leader's address and has to reconnect itself.
- **`08007` is left to the client.** There are no idempotency keys or
  server-side retry de-duplication.
- **Every linearizable read costs a heartbeat round.** There are no
  leader leases for reads.
- **A transaction's statements are held in memory until commit** and must
  fit in one log entry (8 MiB by default).
- **No authentication or encryption between nodes.** `serve` refuses a
  non-loopback replication address unless `-insecure` is given.
- **Tested on one machine only.** The fault injection is in-process (network
  and disk are simulated) plus separate processes on loopback. It has not
  run on separate hosts, and not under the real Jepsen framework with clock
  skew and real network faults.
