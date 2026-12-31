package cluster

import (
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/kishorep26/brickdb/engine"
	"github.com/kishorep26/brickdb/raft"
	"github.com/kishorep26/brickdb/vfs"
)

// These benchmarks use real sockets and real files, fsync included, with the
// default configuration. All nodes share this machine's disk, so their
// fsyncs queue behind each other; with a disk per node the followers would
// not slow the leader down.

// benchCluster starts size nodes and returns the leader.
func benchCluster(b *testing.B, size int) *Node {
	b.Helper()
	dir := b.TempDir()
	var peers []raft.NodeID
	addrs := map[raft.NodeID]string{}
	lns := map[raft.NodeID]net.Listener{}
	for id := raft.NodeID(1); int(id) <= size; id++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			b.Fatal(err)
		}
		peers = append(peers, id)
		lns[id], addrs[id] = ln, ln.Addr().String()
	}
	var nodes []*Node
	for _, id := range peers {
		path := fmt.Sprintf("%s/node%d.db", dir, id)
		db, err := engine.Open(path, nil)
		if err != nil {
			b.Fatal(err)
		}
		st, err := raft.OpenFileStorage(vfs.OS{}, path+".raft.wal")
		if err != nil {
			b.Fatal(err)
		}
		n, err := Open(db, st, Config{ID: id, Peers: peers, Transport: NewTCPTransport(id, lns[id], addrs)})
		if err != nil {
			b.Fatal(err)
		}
		nodes = append(nodes, n)
		b.Cleanup(func() {
			_ = n.Close()
			_ = db.Close()
			_ = st.Close()
		})
	}
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		for _, n := range nodes {
			if st := n.Status(); st.State == raft.Leader && st.Ready {
				return n
			}
		}
	}
	b.Fatal("no leader")
	return nil
}

func mustExec(b *testing.B, s *Session, query string) {
	b.Helper()
	if _, err := s.Exec(query); err != nil {
		b.Fatalf("%s: %v", query, err)
	}
}

// BenchmarkCommit measures one durable transaction: replicated to a majority
// and committed on the leader. rows is the number of single-row INSERTs in
// the transaction, which shows that the cost is per transaction, not per row.
func BenchmarkCommit(b *testing.B) {
	for _, tc := range []struct{ nodes, rows int }{{1, 1}, {3, 1}, {3, 100}} {
		b.Run(fmt.Sprintf("nodes=%d/rows=%d", tc.nodes, tc.rows), func(b *testing.B) {
			s := benchCluster(b, tc.nodes).NewSession()
			defer func() { _ = s.Close() }()
			mustExec(b, s, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var q strings.Builder
				q.WriteString("BEGIN;")
				for r := 0; r < tc.rows; r++ {
					fmt.Fprintf(&q, "INSERT INTO t VALUES (%d, 'row');", i*tc.rows+r)
				}
				q.WriteString("COMMIT")
				mustExec(b, s, q.String())
			}
		})
	}
}

// BenchmarkRead measures a linearizable point read on the leader: one round
// of heartbeats to a majority confirms it still leads, then the row is read
// from its own database.
func BenchmarkRead(b *testing.B) {
	for _, nodes := range []int{1, 3} {
		b.Run(fmt.Sprintf("nodes=%d", nodes), func(b *testing.B) {
			s := benchCluster(b, nodes).NewSession()
			defer func() { _ = s.Close() }()
			var q strings.Builder
			q.WriteString("CREATE TABLE t (id INT PRIMARY KEY, v TEXT); BEGIN;")
			for r := 0; r < 1000; r++ {
				fmt.Fprintf(&q, "INSERT INTO t VALUES (%d, 'row');", r)
			}
			q.WriteString("COMMIT")
			mustExec(b, s, q.String())
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				mustExec(b, s, fmt.Sprintf("SELECT v FROM t WHERE id = %d", i%1000))
			}
		})
	}
}
