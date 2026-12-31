package server

import (
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/kishorep26/brickdb/cluster"
	"github.com/kishorep26/brickdb/engine"
	"github.com/kishorep26/brickdb/raft"
	"github.com/kishorep26/brickdb/vfs"
)

// TestReplicatedServer puts the wire protocol in front of a three-node
// cluster, as `brickdb serve -node` does, and talks to it as psql would.
func TestReplicatedServer(t *testing.T) {
	const size = 3
	listen := func() net.Listener {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		return ln
	}
	raftLns, sqlLns := map[raft.NodeID]net.Listener{}, map[raft.NodeID]net.Listener{}
	raftAddrs, sqlAddrs := map[raft.NodeID]string{}, map[raft.NodeID]string{}
	var ids []raft.NodeID
	for id := raft.NodeID(1); id <= size; id++ {
		ids = append(ids, id)
		raftLns[id], sqlLns[id] = listen(), listen()
		raftAddrs[id], sqlAddrs[id] = raftLns[id].Addr().String(), sqlLns[id].Addr().String()
	}
	nodes := map[raft.NodeID]*cluster.Node{}
	for _, id := range ids {
		fs := vfs.NewMem()
		db, err := engine.Open("n.db", &engine.Options{FS: fs, LockTimeout: 300 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		st, err := raft.OpenFileStorage(fs, "n.db.raft.wal")
		if err != nil {
			t.Fatal(err)
		}
		node, err := cluster.Open(db, st, cluster.Config{ID: id, Peers: ids, SQLAddrs: sqlAddrs,
			Transport: cluster.NewTCPTransport(id, raftLns[id], raftAddrs), TickInterval: 5 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		nodes[id] = node
		srv := NewWithSessions(func() Session { return node.NewSession() }, Config{})
		done := make(chan error, 1)
		go func() { done <- srv.Serve(sqlLns[id]) }()
		t.Cleanup(func() {
			_ = srv.Close()
			if err := <-done; err != nil {
				t.Errorf("serve: %v", err)
			}
			_ = node.Close()
			_ = db.Close()
			_ = st.Close()
		})
	}
	var leader raft.NodeID
	for deadline := time.Now().Add(10 * time.Second); leader == 0; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("no leader")
		}
		for id, n := range nodes {
			if st := n.Status(); st.State == raft.Leader && st.Ready {
				leader = id
			}
		}
	}
	follower := leader%size + 1

	lc := dial(t, sqlAddrs[leader])
	if got := lc.query("CREATE TABLE t (id INT PRIMARY KEY, v TEXT); INSERT INTO t VALUES (1, 'a'), (2, 'b')"); got != "[CREATE TABLE] [INSERT 0 2] ZI" {
		t.Fatalf("setup: %s", got)
	}
	// An explicit transaction: the ready status shows it, and it commits as one.
	if got := lc.query("BEGIN; UPDATE t SET v = 'c' WHERE id = 1"); got != "[BEGIN] [UPDATE 1] ZT" {
		t.Fatalf("in transaction: %s", got)
	}
	if got := lc.query("COMMIT; SELECT v FROM t ORDER BY id"); !strings.HasSuffix(got, "c b [SELECT 2] ZI") {
		t.Fatalf("after commit: %s", got)
	}
	if got := lc.query("SHOW CLUSTER"); !strings.Contains(got, fmt.Sprintf("%d,leader,", leader)) || !strings.Contains(got, "[SHOW 1]") {
		t.Fatalf("SHOW CLUSTER on the leader: %s", got)
	}

	// A follower refuses with SQLSTATE 25006 and names the leader's address.
	fc := dial(t, sqlAddrs[follower])
	if got := fc.query("SELECT * FROM t"); got != "!25006 ZI" {
		t.Fatalf("read on a follower: %s", got)
	}
	fc.send('Q', cstr(nil, "INSERT INTO t VALUES (3, 'x')"))
	msgs := fc.untilReady()
	if msgs[0].typ != 'E' || !strings.Contains(string(msgs[0].body), sqlAddrs[leader]) {
		t.Fatalf("the redirect does not name the leader's address %s: %q", sqlAddrs[leader], msgs[0].body)
	}
	if got := fc.query("SHOW CLUSTER"); !strings.Contains(got, fmt.Sprintf("%d,follower,", follower)) {
		t.Fatalf("SHOW CLUSTER on a follower: %s", got)
	}
	// The write reached the follower's own database all the same.
	deadline := time.Now().Add(5 * time.Second)
	for nodes[follower].Status().Applied < nodes[leader].Status().LastIndex {
		if time.Now().After(deadline) {
			t.Fatal("the follower did not catch up")
		}
		time.Sleep(5 * time.Millisecond)
	}
	// Without a cluster the statement is refused, not misread.
	plain := dial(t, startServer(t))
	if got := plain.query("SHOW CLUSTER"); got != "!0A000 ZI" {
		t.Fatalf("SHOW CLUSTER on a single server: %s", got)
	}
}
