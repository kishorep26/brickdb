package cluster

import (
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kishorep26/brickdb/engine"
	"github.com/kishorep26/brickdb/raft"
	"github.com/kishorep26/brickdb/vfs"
)

// memNet is an in-process network with faults: it can cut links, drop
// messages and delay them (which also reorders them). Every message goes
// through the wire encoding on the way.
type memNet struct {
	mu       sync.Mutex
	handlers map[raft.NodeID]func(raft.Message)
	cut      map[[2]raft.NodeID]bool
	dropPct  int
	maxDelay time.Duration
	rng      *rand.Rand
}

func newMemNet(seed int64) *memNet {
	return &memNet{handlers: map[raft.NodeID]func(raft.Message){}, cut: map[[2]raft.NodeID]bool{},
		rng: rand.New(rand.NewSource(seed))}
}

type memEndpoint struct {
	net *memNet
	id  raft.NodeID
	// dead reports that the sending machine has lost power: whatever its
	// process still tries to send goes nowhere.
	dead func() bool
}

func (e *memEndpoint) Start(handle func(raft.Message)) error {
	e.net.mu.Lock()
	e.net.handlers[e.id] = handle
	e.net.mu.Unlock()
	return nil
}

func (e *memEndpoint) Close() error {
	e.net.mu.Lock()
	delete(e.net.handlers, e.id)
	e.net.mu.Unlock()
	return nil
}

func (e *memEndpoint) Send(msgs []raft.Message) {
	if e.dead != nil && e.dead() {
		return
	}
	for _, m := range msgs {
		wire, err := decodeMessage(appendMessage(nil, m))
		if err != nil {
			panic(err)
		}
		e.net.mu.Lock()
		drop := e.net.cut[[2]raft.NodeID{m.From, m.To}] || e.net.rng.Intn(100) < e.net.dropPct
		var delay time.Duration
		if e.net.maxDelay > 0 {
			delay = time.Duration(e.net.rng.Int63n(int64(e.net.maxDelay)))
		}
		e.net.mu.Unlock()
		if drop {
			continue
		}
		time.AfterFunc(delay, func() {
			e.net.mu.Lock()
			h := e.net.handlers[wire.To]
			blocked := e.net.cut[[2]raft.NodeID{wire.From, wire.To}]
			e.net.mu.Unlock()
			if h != nil && !blocked {
				h(wire)
			}
		})
	}
}

// isolate cuts every link to and from the given nodes; heal restores all.
func (m *memNet) isolate(ids ...raft.NodeID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range ids {
		for other := raft.NodeID(1); other <= 9; other++ {
			if other != id {
				m.cut[[2]raft.NodeID{id, other}] = true
				m.cut[[2]raft.NodeID{other, id}] = true
			}
		}
	}
}

// deafen cuts the links into a node but not out of it: the node keeps
// talking and hears nothing back.
func (m *memNet) deafen(id raft.NodeID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for other := raft.NodeID(1); other <= 9; other++ {
		if other != id {
			m.cut[[2]raft.NodeID{other, id}] = true
		}
	}
}

// rejoin removes the cuts around one node.
func (m *memNet) rejoin(id raft.NodeID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for link := range m.cut {
		if link[0] == id || link[1] == id {
			delete(m.cut, link)
		}
	}
}

func (m *memNet) heal() {
	m.mu.Lock()
	m.cut = map[[2]raft.NodeID]bool{}
	m.mu.Unlock()
}

// testNode is one cluster member. Its database and Raft log live on an
// in-memory file system that models power loss, so the node can be stopped
// cleanly or have its power cut at any instant, and then be reopened from
// whatever its "disk" kept.
type testNode struct {
	id  raft.NodeID
	fs  *vfs.PowerLoss
	cfg Config

	// use guards db, st and n. A client holds it for reading while it runs a
	// statement on the node; stopping and starting the node hold it for
	// writing, so a restart never overlaps a statement on the old instance.
	use sync.RWMutex
	db  *engine.DB
	st  *raft.FileStorage
	n   *Node
}

type testCluster struct {
	t     testing.TB
	net   *memNet
	nodes []*testNode
}

func newCluster(t testing.TB, size int, tweak func(*Config)) *testCluster {
	t.Helper()
	c := &testCluster{t: t, net: newMemNet(1)}
	var peers []raft.NodeID
	for i := 1; i <= size; i++ {
		peers = append(peers, raft.NodeID(i))
	}
	for _, id := range peers {
		cfg := Config{ID: id, Peers: peers, TickInterval: 5 * time.Millisecond, HeartbeatTicks: 2,
			ElectionTicks: 12, WaitTimeout: 3 * time.Second, Seed: int64(id) * 7919}
		if tweak != nil {
			tweak(&cfg)
		}
		tn := &testNode{id: id, fs: vfs.NewPowerLoss(int64(id) * 104729), cfg: cfg}
		c.nodes = append(c.nodes, tn)
		c.start(tn)
	}
	t.Cleanup(c.close)
	return c
}

func (c *testCluster) start(tn *testNode) {
	c.t.Helper()
	tn.use.Lock()
	defer tn.use.Unlock()
	db, err := engine.Open("node.db", &engine.Options{FS: tn.fs, LockTimeout: 300 * time.Millisecond})
	if err != nil {
		c.t.Fatalf("node %d: open database: %v", tn.id, err)
	}
	st, err := raft.OpenFileStorage(tn.fs, "node.db.raft.wal")
	if err != nil {
		c.t.Fatalf("node %d: open raft log: %v", tn.id, err)
	}
	cfg := tn.cfg
	cfg.Transport = &memEndpoint{net: c.net, id: tn.id, dead: tn.fs.Frozen}
	n, err := Open(db, st, cfg)
	if err != nil {
		c.t.Fatalf("node %d: %v", tn.id, err)
	}
	tn.db, tn.st, tn.n = db, st, n
}

// stop shuts a node down cleanly: the database is checkpointed and closed.
func (c *testCluster) stop(tn *testNode) {
	n := tn.handle()
	if n == nil {
		return
	}
	_ = n.Close()
	tn.use.Lock()
	defer tn.use.Unlock()
	if err := tn.db.Close(); err != nil && n.Err() == nil {
		c.t.Errorf("node %d: close database: %v", tn.id, err)
	}
	_ = tn.st.Close()
	tn.n, tn.db, tn.st = nil, nil, nil
}

// crash cuts a node's power after it has done `after` more disk operations,
// so the cut lands in the middle of whatever the node is writing (a node
// that is idle is cut where it stands). From that operation on nothing
// reaches its disk and nothing it sends leaves the machine; the disk keeps,
// loses or tears what was not yet synced according to mode. The node must be
// started again to come back.
func (c *testCluster) crash(tn *testNode, mode vfs.CrashMode, after int) {
	n := tn.handle()
	if n == nil {
		return
	}
	tn.fs.Freeze(after)
	for i := 0; i < 30 && !tn.fs.Frozen(); i++ {
		time.Sleep(time.Millisecond)
	}
	c.net.isolate(tn.id)
	tn.fs.Freeze(0)
	_ = n.Close() // statements still running on the dead instance fail fast
	tn.use.Lock()
	defer tn.use.Unlock()
	tn.fs.Crash(mode)
	tn.n, tn.db, tn.st = nil, nil, nil
	c.net.rejoin(tn.id)
}

// handle returns the node's running instance, or nil if it is down.
func (tn *testNode) handle() *Node {
	tn.use.RLock()
	defer tn.use.RUnlock()
	return tn.n
}

func (c *testCluster) close() {
	for _, tn := range c.nodes {
		c.stop(tn)
	}
}

func (c *testCluster) node(id raft.NodeID) *testNode { return c.nodes[id-1] }

// leader waits for a ready leader among the running nodes that a majority
// agrees on, and returns it.
func (c *testCluster) leader() *testNode {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var best *testNode
		var bestTerm uint64
		for _, tn := range c.nodes {
			n := tn.handle()
			if n == nil {
				continue
			}
			st := n.Status()
			if st.State == raft.Leader && st.Ready && (best == nil || st.Term > bestTerm) {
				best, bestTerm = tn, st.Term
			}
		}
		if best != nil {
			return best
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.t.Fatal("no leader within 10s")
	return nil
}

// errDown is returned by exec and session for a node that is not running.
var errDown = errors.New("node is down")

// session runs f with a fresh session on the node, keeping the node from
// being restarted meanwhile.
func (tn *testNode) session(f func(s *Session) error) error {
	tn.use.RLock()
	defer tn.use.RUnlock()
	if tn.n == nil {
		return errDown
	}
	s := tn.n.NewSession()
	defer func() { _ = s.Close() }()
	return f(s)
}

// exec runs SQL on a node through a fresh session.
func (tn *testNode) exec(query string) (res []*engine.Result, err error) {
	serr := tn.session(func(s *Session) error {
		res, err = s.Exec(query)
		return nil
	})
	return res, errors.Join(err, serr)
}

func (c *testCluster) mustExec(tn *testNode, query string) []*engine.Result {
	c.t.Helper()
	res, err := tn.exec(query)
	if err != nil {
		c.t.Fatalf("node %d: %s: %v", tn.id, query, err)
	}
	return res
}

// write runs SQL on whichever node is the leader, retrying while leadership
// moves. It is for test setup, where the statement is safe to repeat.
func (c *testCluster) write(query string) {
	c.t.Helper()
	var err error
	for attempt := 0; attempt < 50; attempt++ {
		if _, err = c.leader().exec(query); err == nil {
			return
		}
		var nl *NotLeaderError
		if !errors.As(err, &nl) && !errors.Is(err, ErrAborted) && !errors.Is(err, errUnavailable) && !errors.Is(err, errDown) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("%s: %v", query, err)
}

// dump returns the logical contents of a node's database, read directly from
// its engine: one line per row, sorted, so two nodes with the same data give
// the same text whatever their physical row order.
func (tn *testNode) dump(t testing.TB) string {
	t.Helper()
	tn.use.RLock()
	defer tn.use.RUnlock()
	s := tn.db.NewSession()
	defer func() { _ = s.Close() }()
	tables, err := s.Exec("SHOW TABLES")
	if err != nil {
		t.Fatalf("node %d: %v", tn.id, err)
	}
	var lines []string
	for _, row := range tables[0].Rows {
		name := row[0].S
		res, err := s.Exec("SELECT * FROM " + name)
		if err != nil {
			t.Fatalf("node %d: dump %s: %v", tn.id, name, err)
		}
		for _, r := range res[0].Rows {
			lines = append(lines, fmt.Sprintf("%s %v", name, r))
		}
		lines = append(lines, "table "+name+" "+strings.Join(res[0].Columns, ","))
	}
	sort.Strings(lines)
	return strings.Join(lines, "\n")
}

// converge waits until every running node has applied the same log prefix as
// the leader, then checks that all of them hold identical data and that each
// database passes its integrity check.
func (c *testCluster) converge() {
	c.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for {
		target := c.leader().status()
		done := target.Applied == target.LastIndex
		for _, tn := range c.nodes {
			if n := tn.handle(); n != nil && n.Status().Applied != target.LastIndex {
				done = false
			}
		}
		if done {
			break
		}
		if time.Now().After(deadline) {
			for _, tn := range c.nodes {
				if n := tn.handle(); n != nil {
					c.t.Logf("node %d: %+v err=%v", tn.id, n.Status(), n.Err())
				}
			}
			c.t.Fatal("the cluster did not converge within 15s")
		}
		time.Sleep(10 * time.Millisecond)
	}
	var want string
	var from raft.NodeID
	for _, tn := range c.nodes {
		if tn.handle() == nil {
			continue
		}
		if err := tn.db.CheckIntegrity(); err != nil {
			c.t.Fatalf("node %d: integrity check: %v", tn.id, err)
		}
		got := tn.dump(c.t)
		if from == 0 {
			want, from = got, tn.id
		} else if got != want {
			c.t.Fatalf("nodes %d and %d hold different data:\n--- node %d\n%s\n--- node %d\n%s", from, tn.id, from, want, tn.id, got)
		}
	}
}

// status returns the node's status; the zero Status if it is down.
func (tn *testNode) status() Status {
	if n := tn.handle(); n != nil {
		return n.Status()
	}
	return Status{}
}
