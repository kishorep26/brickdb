package cluster

import (
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kishorep26/brickdb/dberr"
	"github.com/kishorep26/brickdb/engine"
	"github.com/kishorep26/brickdb/raft"
	"github.com/kishorep26/brickdb/vfs"
)

func count(t testing.TB, c *testCluster, query string) int64 {
	t.Helper()
	for attempt := 0; ; attempt++ {
		res, err := c.leader().exec(query)
		if err == nil {
			return res[0].Rows[0][0].I
		}
		if attempt > 300 {
			t.Fatalf("%s: %v", query, err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestUnconfirmedCommit covers the one answer a client cannot act on without
// checking: the leader sent the transaction out, then lost the ability to
// hear back. The other nodes have the entry and commit it after electing a
// new leader, so "outcome unknown" must not be reported as "aborted".
func TestUnconfirmedCommit(t *testing.T) {
	if err := runUnconfirmedCommit(t, nil); err != nil {
		t.Fatal(err)
	}
}

func runUnconfirmedCommit(tb testing.TB, tweak func(*Config)) (err error) {
	t := &catcher{TB: tb}
	defer func() {
		if r := recover(); r != nil {
			if _, ok := r.(caught); !ok {
				panic(r)
			}
		}
		t.mu.Lock()
		err = t.err
		t.mu.Unlock()
	}()
	c := newCluster(t, 3, func(cfg *Config) {
		cfg.WaitTimeout = 40 * time.Millisecond // shorter than the election timeout
		if tweak != nil {
			tweak(cfg)
		}
	})
	defer c.close()
	c.write("CREATE TABLE t (id INT PRIMARY KEY)")
	c.converge()
	l := c.leader()
	c.net.deafen(l.id)
	_, werr := l.exec("INSERT INTO t VALUES (1)")
	if werr == nil {
		t.Fatalf("a leader that cannot hear its followers acknowledged a write")
	}
	c.net.heal()
	c.converge()
	n := count(t, c, "SELECT COUNT(*) FROM t")
	switch {
	case errors.Is(werr, ErrUnknownOutcome):
		// Either outcome is allowed; converge has checked that all nodes agree.
		tb.Logf("the leader answered %q; the row is present on every node: %v", dberr.Code(werr), n == 1)
	case definiteFailure(werr):
		if n != 0 {
			t.Fatalf("the client was told %q, but the transaction was committed", werr)
		}
	default:
		t.Fatalf("unexpected error: %v", werr)
	}
	return nil
}

// A leader cut off from everyone can neither commit nor answer a read, while
// the rest of the cluster carries on; once the network heals it adopts the
// majority's history.
func TestIsolatedLeader(t *testing.T) {
	c := newCluster(t, 3, func(cfg *Config) { cfg.WaitTimeout = 400 * time.Millisecond })
	c.write("CREATE TABLE t (id INT PRIMARY KEY, who TEXT)")
	c.write("INSERT INTO t VALUES (1, 'before')")
	c.converge()
	old := c.leader()
	c.net.isolate(old.id)

	if _, err := old.exec("INSERT INTO t VALUES (2, 'isolated leader')"); err == nil {
		t.Fatal("an isolated leader acknowledged a write")
	}
	if _, err := old.exec("SELECT * FROM t"); err == nil {
		t.Fatal("an isolated leader answered a read")
	} else if code := dberr.Code(err); code != dberr.ReadOnlyTransaction && code != dberr.CannotConnectNow {
		t.Fatalf("read on an isolated leader: %v (SQLSTATE %s)", err, code)
	}
	// The other two elect a leader and accept writes.
	var l *testNode
	for deadline := time.Now().Add(5 * time.Second); ; {
		if l = c.leader(); l != old {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the majority did not elect a new leader")
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.mustExec(l, "INSERT INTO t VALUES (3, 'majority')")
	c.net.heal()
	c.converge()
	res := c.mustExec(c.leader(), "SELECT id FROM t ORDER BY id")
	if len(res[0].Rows) != 2 || res[0].Rows[0][0].I != 1 || res[0].Rows[1][0].I != 3 {
		t.Fatalf("after healing: %v", res[0].Rows)
	}
}

// A transaction that was open on a leader when it lost leadership cannot
// commit: other writes have been committed since, which it never saw.
func TestDeposedLeaderAbortsOpenTransaction(t *testing.T) {
	c := newCluster(t, 3, func(cfg *Config) { cfg.WaitTimeout = 400 * time.Millisecond })
	c.write("CREATE TABLE acct (id INT PRIMARY KEY, bal INT NOT NULL)")
	c.write("INSERT INTO acct VALUES (1, 100)")
	c.converge()
	old := c.leader()
	s := old.n.NewSession()
	defer func() { _ = s.Close() }()
	if _, err := s.Exec("BEGIN; UPDATE acct SET bal = bal - 100 WHERE id = 1"); err != nil {
		t.Fatal(err)
	}
	c.net.isolate(old.id)
	var l *testNode
	for l = c.leader(); l == old; l = c.leader() {
		time.Sleep(5 * time.Millisecond)
	}
	c.mustExec(l, "UPDATE acct SET bal = bal + 1 WHERE id = 1")
	c.net.heal()
	// The old leader has to apply the new leader's write, for which its own
	// open transaction must give way.
	c.converge()
	_, err := s.Exec("COMMIT")
	if !errors.Is(err, ErrAborted) || dberr.Code(err) != dberr.SerializationFailure {
		t.Fatalf("COMMIT on the deposed leader: %v", err)
	}
	if s.InTransaction() {
		t.Fatal("still in a transaction after a failed COMMIT")
	}
	if got := count(t, c, "SELECT bal FROM acct WHERE id = 1"); got != 101 {
		t.Fatalf("balance %d, want 101", got)
	}
}

// With FollowerReads a follower answers from its own copy. A reader that
// keeps a transaction open there blocks replication on that node; after the
// lock timeout the reader is aborted and the node catches up.
func TestFollowerReadGivesWayToReplication(t *testing.T) {
	c := newCluster(t, 3, func(cfg *Config) { cfg.FollowerReads = true })
	c.write("CREATE TABLE t (id INT PRIMARY KEY)")
	c.write("INSERT INTO t VALUES (1)")
	c.converge()
	l := c.leader()
	f := c.nodes[int(l.id)%3]
	s := f.n.NewSession()
	defer func() { _ = s.Close() }()
	res, err := s.Exec("BEGIN; SELECT COUNT(*) FROM t")
	if err != nil || res[1].Rows[0][0].I != 1 {
		t.Fatalf("read on a follower: %v %v", res, err)
	}
	// A write on a follower is still refused.
	if _, err := s.Exec("INSERT INTO t VALUES (9)"); dberr.Code(err) != dberr.ReadOnlyTransaction {
		t.Fatalf("write on a follower: %v", err)
	}
	c.mustExec(l, "INSERT INTO t VALUES (2)")
	c.converge() // only possible once the follower's reader has been aborted
	_, err = s.Exec("SELECT COUNT(*) FROM t")
	if dberr.Code(err) != dberr.InFailedTransaction || !errors.Is(err, errReplicationConflict) {
		t.Fatalf("statement in the aborted transaction: %v", err)
	}
	if _, err := s.Exec("ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	res, err = s.Exec("SELECT COUNT(*) FROM t")
	if err != nil || res[0].Rows[0][0].I != 2 {
		t.Fatalf("read after the abort: %v %v", res, err)
	}
}

// A replica whose data no longer matches the log must stop rather than keep
// applying entries to different data.
func TestDivergedReplicaStops(t *testing.T) {
	c := newCluster(t, 3, nil)
	c.write("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
	c.converge()
	l := c.leader()
	f := c.nodes[int(l.id)%3]
	// Tamper with one follower's database behind the cluster's back.
	es := f.db.NewSession()
	if _, err := es.Exec("INSERT INTO t VALUES (7, 'local only')"); err != nil {
		t.Fatal(err)
	}
	_ = es.Close()
	c.mustExec(l, "INSERT INTO t VALUES (7, 'replicated')")
	deadline := time.Now().Add(5 * time.Second)
	for f.n.Err() == nil {
		if time.Now().After(deadline) {
			t.Fatal("the tampered follower kept running")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err := f.n.Err(); !strings.Contains(err.Error(), "diverged") {
		t.Fatalf("follower stopped with: %v", err)
	}
	if _, err := f.exec("SELECT * FROM t"); err == nil {
		t.Fatal("a stopped node answered a query")
	}
	// The other two nodes are a majority and carry on.
	c.mustExec(l, "INSERT INTO t VALUES (8, 'still available')")
	c.stop(f)
	c.converge()
}

func TestOpenRefusesMismatchedState(t *testing.T) {
	open := func(fs vfs.FS, prepare string) error {
		db, err := engine.Open("x.db", &engine.Options{FS: fs})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = db.Close() }()
		if prepare != "" {
			s := db.NewSession()
			if _, err := s.Exec(prepare); err != nil {
				t.Fatal(err)
			}
			_ = s.Close()
		}
		st, err := raft.OpenFileStorage(fs, "x.db.raft.wal")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = st.Close() }()
		n, err := Open(db, st, Config{ID: 1, Peers: []raft.NodeID{1}, Transport: &memEndpoint{net: newMemNet(1), id: 1}})
		if err == nil {
			_ = n.Close()
		}
		return err
	}
	// A database with data that never went through the log cannot join.
	if err := open(vfs.NewMem(), "CREATE TABLE existing (id INT)"); err == nil || !strings.Contains(err.Error(), "empty database") {
		t.Fatalf("non-empty database: %v", err)
	}
	// A database that has applied entries its log does not contain.
	fs := vfs.NewMem()
	if err := open(fs, ""); err != nil {
		t.Fatal(err)
	}
	if err := open(fs, "UPDATE "+MetaTable+" SET v = 99 WHERE k = 1"); err == nil || !strings.Contains(err.Error(), "do not belong together") {
		t.Fatalf("database ahead of its log: %v", err)
	}
	if _, err := Open(nil, nil, Config{}); err == nil {
		t.Fatal("Open without a transport succeeded")
	}
}

// A cluster of one is a majority of one: it commits on its own.
func TestSingleNode(t *testing.T) {
	c := newCluster(t, 1, nil)
	l := c.leader()
	c.mustExec(l, "CREATE TABLE t (id INT PRIMARY KEY); INSERT INTO t VALUES (1), (2)")
	c.crash(l, vfs.CrashSyncedOnly, 0)
	c.start(l)
	if got := count(t, c, "SELECT COUNT(*) FROM t"); got != 2 {
		t.Fatalf("%d rows after restart", got)
	}
	c.converge()
}

// TestShutdownNeverMisreportsACommit stops a node cleanly while clients are
// committing on it, over and over. A commit that was answered with a definite
// error must not be in the database afterwards. On a single node whatever
// reached the log is committed when the node comes back, so a transaction
// that was handed to Raft and then reported as "not done" shows up here.
func TestShutdownNeverMisreportsACommit(t *testing.T) {
	rounds := 40
	if testing.Short() {
		rounds = 8
	}
	c := newCluster(t, 1, nil)
	c.mustExec(c.leader(), "CREATE TABLE t (id INT PRIMARY KEY)")
	type result struct {
		id  int64
		err error
	}
	var next atomic.Int64
	var acked, refused, unknown int
	rng := rand.New(rand.NewSource(1))
	for round := 0; round < rounds; round++ {
		l := c.leader()
		var mu sync.Mutex
		var results []result
		var wg sync.WaitGroup
		for w := 0; w < 4; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					id := next.Add(1)
					_, err := l.exec(fmt.Sprintf("INSERT INTO t VALUES (%d)", id))
					mu.Lock()
					results = append(results, result{id, err})
					mu.Unlock()
					if errors.Is(err, errDown) || errors.Is(err, ErrClosed) || errors.Is(err, ErrUnknownOutcome) {
						return // the node is going down
					}
				}
			}()
		}
		time.Sleep(time.Duration(500+rng.Intn(4000)) * time.Microsecond)
		c.stop(l)
		wg.Wait()
		c.start(l)
		have := map[int64]bool{}
		for _, row := range c.mustExec(c.leader(), "SELECT id FROM t")[0].Rows {
			have[row[0].I] = true
		}
		for _, r := range results {
			switch {
			case r.err == nil:
				acked++
				if !have[r.id] {
					t.Fatalf("round %d: insert %d was acknowledged but is gone after a clean restart", round, r.id)
				}
			case errors.Is(r.err, ErrUnknownOutcome):
				unknown++
			default:
				refused++
				if have[r.id] {
					t.Fatalf("round %d: insert %d was answered with %q but is in the database", round, r.id, r.err)
				}
			}
		}
	}
	t.Logf("%d shutdowns under load: %d inserts acknowledged, %d refused, %d with unknown outcome", rounds, acked, refused, unknown)
	if acked == 0 || refused == 0 {
		t.Fatalf("the test did not exercise both outcomes")
	}
}

// TestTransactionTooLarge checks the cap on one transaction's statements. A
// transaction is one log entry and an entry travels in one message, so an
// unbounded transaction could wedge replication for good.
func TestTransactionTooLarge(t *testing.T) {
	c := newCluster(t, 3, func(cfg *Config) { cfg.MaxTxnBytes = 2000 })
	l := c.leader()
	c.mustExec(l, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
	wantLimit := func(err error) {
		t.Helper()
		var e *Error
		if !errors.As(err, &e) || e.Code != dberr.ProgramLimitExceeded {
			t.Fatalf("got %v, want SQLSTATE %s", err, dberr.ProgramLimitExceeded)
		}
	}
	big := strings.Repeat("x", 3000)
	// On its own: refused before anything runs.
	_, err := l.exec("INSERT INTO t VALUES (1, '" + big + "')")
	wantLimit(err)

	// Inside a transaction only the statement that crosses the limit fails;
	// what came before it can still be committed.
	if err := l.session(func(s *Session) error {
		if _, err := s.Exec("BEGIN"); err != nil {
			return err
		}
		filler := strings.Repeat("y", 400)
		inserted := 0
		for id := 10; ; id++ {
			_, err := s.Exec(fmt.Sprintf("INSERT INTO t VALUES (%d, '%s')", id, filler))
			if err != nil {
				wantLimit(err)
				break
			}
			if inserted++; inserted > 10 {
				t.Fatal("the limit was never reached")
			}
		}
		if inserted == 0 {
			t.Fatal("no statement fit")
		}
		if _, err := s.Exec("COMMIT"); err != nil {
			return err
		}
		if got := count(t, c, "SELECT COUNT(*) FROM t"); got != int64(inserted) {
			t.Fatalf("%d rows committed, %d statements succeeded", got, inserted)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// The limit is per transaction: the next one starts from zero.
	c.mustExec(l, "INSERT INTO t VALUES (2, 'small')")
	c.converge()

	if _, err := Open(nil, nil, Config{Transport: &memEndpoint{}, MaxTxnBytes: maxMessage}); err == nil || !strings.Contains(err.Error(), "MaxTxnBytes") {
		t.Fatalf("Open accepted a limit no message can carry: %v", err)
	}
}
