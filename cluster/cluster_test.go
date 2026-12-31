package cluster

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/kishorep26/brickdb/dberr"
	"github.com/kishorep26/brickdb/vfs"
)

func TestWritesReachEveryNode(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.leader()
	c.mustExec(l, "CREATE TABLE kv (k INT PRIMARY KEY, v TEXT)")
	for i := 0; i < 20; i++ {
		c.mustExec(l, fmt.Sprintf("INSERT INTO kv VALUES (%d, 'v%d')", i, i))
	}
	c.mustExec(l, "UPDATE kv SET v = 'changed' WHERE k < 5; DELETE FROM kv WHERE k >= 15")
	c.converge()

	res := c.mustExec(l, "SELECT COUNT(*) FROM kv")
	if got := res[0].Rows[0][0].I; got != 15 {
		t.Fatalf("leader has %d rows, want 15", got)
	}
	// A node that is not the leader refuses reads and writes and says where
	// the leader is.
	for _, tn := range c.nodes {
		if tn == l {
			continue
		}
		for _, q := range []string{"SELECT * FROM kv", "INSERT INTO kv VALUES (99, 'x')", "BEGIN"} {
			_, err := tn.exec(q)
			var nl *NotLeaderError
			if !errors.As(err, &nl) || nl.Leader != l.id {
				t.Fatalf("node %d: %s: got %v, want a redirect to node %d", tn.id, q, err, l.id)
			}
			if dberr.Code(err) != dberr.ReadOnlyTransaction {
				t.Fatalf("SQLSTATE %q", dberr.Code(err))
			}
		}
	}
	res = c.mustExec(l, "SHOW CLUSTER")
	if row := res[0].Rows[0]; row[1].S != "leader" || row[3].I != int64(l.id) || !row[4].B || row[6].I != row[7].I {
		t.Fatalf("SHOW CLUSTER on the leader: %v", row)
	}
}

func TestExplicitTransactions(t *testing.T) {
	c := newCluster(t, 3, nil)
	l := c.leader()
	c.mustExec(l, "CREATE TABLE acct (id INT PRIMARY KEY, bal INT NOT NULL)")
	c.mustExec(l, "INSERT INTO acct VALUES (1, 100), (2, 100)")

	s := l.n.NewSession()
	defer func() { _ = s.Close() }()
	lastIndex := func() uint64 { return l.status().LastIndex }
	must := func(q string) {
		t.Helper()
		if _, err := s.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	// A committed transfer is atomic on every node.
	must("BEGIN; UPDATE acct SET bal = bal - 30 WHERE id = 1; UPDATE acct SET bal = bal + 30 WHERE id = 2")
	if !s.InTransaction() {
		t.Fatal("not in a transaction after BEGIN")
	}
	// The transaction sees its own writes before it commits ...
	res, err := s.Exec("SELECT bal FROM acct WHERE id = 1")
	if err != nil || res[0].Rows[0][0].I != 70 {
		t.Fatalf("read inside the transaction: %v %v", res, err)
	}
	// ... and nobody else's log has it yet.
	before := lastIndex()
	must("COMMIT")
	if got := lastIndex(); got != before+1 {
		t.Fatalf("a transaction of two statements took %d log entries, want 1", got-before)
	}
	// A rolled-back transaction leaves no trace in the log.
	before = lastIndex()
	must("BEGIN; UPDATE acct SET bal = 0 WHERE id = 1; ROLLBACK")
	// A statement that fails inside a transaction is not replicated, and the
	// rest of the transaction still is.
	must("BEGIN; UPDATE acct SET bal = bal + 1 WHERE id = 2")
	if _, err := s.Exec("INSERT INTO acct VALUES (1, 5)"); !dberr.Is(err, dberr.UniqueViolation) {
		t.Fatalf("duplicate key: %v", err)
	}
	must("COMMIT")
	if got := lastIndex(); got != before+1 {
		t.Fatalf("log grew by %d entries, want 1", got-before)
	}
	// A read-only transaction replicates nothing.
	must("BEGIN; SELECT * FROM acct; COMMIT")
	if got := lastIndex(); got != before+1 {
		t.Fatalf("a read-only transaction wrote to the log")
	}
	c.converge()
	res = c.mustExec(l, "SELECT id, bal FROM acct ORDER BY id")
	if res[0].Rows[0][1].I != 70 || res[0].Rows[1][1].I != 131 {
		t.Fatalf("balances: %v", res[0].Rows)
	}
	// The replication table is visible but cannot be changed by clients.
	for _, q := range []string{"UPDATE " + MetaTable + " SET v = 0", "DROP TABLE " + MetaTable, "DELETE FROM " + MetaTable,
		"INSERT INTO " + MetaTable + " VALUES (2, 2)", "CREATE INDEX i ON " + MetaTable + " (v)"} {
		if _, err := s.Exec(q); !errors.Is(err, errReserved) {
			t.Fatalf("%s: %v", q, err)
		}
	}
	c.mustExec(l, "SELECT v FROM "+MetaTable)
}

func TestLeaderFailure(t *testing.T) {
	c := newCluster(t, 3, nil)
	c.write("CREATE TABLE t (id INT PRIMARY KEY, v INT)")
	for i := 0; i < 10; i++ {
		c.write(fmt.Sprintf("INSERT INTO t VALUES (%d, %d)", i, i))
	}
	old := c.leader()
	c.crash(old, vfs.CrashRandom, 0)
	start := time.Now()
	l := c.leader()
	if l == old {
		t.Fatal("the stopped node is still the leader")
	}
	t.Logf("a new leader (node %d) was ready %v after node %d crashed", l.id, time.Since(start).Round(time.Millisecond), old.id)
	// Everything acknowledged before the crash is still there.
	res := c.mustExec(l, "SELECT COUNT(*), SUM(v) FROM t")
	if res[0].Rows[0][0].I != 10 || res[0].Rows[0][1].I != 45 {
		t.Fatalf("after failover: %v", res[0].Rows)
	}
	for i := 10; i < 20; i++ {
		c.write(fmt.Sprintf("INSERT INTO t VALUES (%d, %d)", i, i))
	}
	// The crashed node recovers from its own files and catches up.
	c.start(old)
	c.converge()
	res = c.mustExec(c.leader(), "SELECT COUNT(*) FROM t")
	if res[0].Rows[0][0].I != 20 {
		t.Fatalf("after recovery: %v", res[0].Rows)
	}
}
