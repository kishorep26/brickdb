package cluster

import (
	"encoding/binary"
	"fmt"
	"net"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/kishorep26/brickdb/engine"
	"github.com/kishorep26/brickdb/raft"
	"github.com/kishorep26/brickdb/vfs"
)

type inbox struct {
	mu   sync.Mutex
	msgs []raft.Message
}

func (b *inbox) handle(m raft.Message) {
	b.mu.Lock()
	b.msgs = append(b.msgs, m)
	b.mu.Unlock()
}

func (b *inbox) wait(t *testing.T, n int) []raft.Message {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		b.mu.Lock()
		got := append([]raft.Message(nil), b.msgs...)
		b.mu.Unlock()
		if len(got) >= n {
			return got
		}
		if time.Now().After(deadline) {
			t.Fatalf("got %d messages, want %d", len(got), n)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return ln
}

func TestTCPTransport(t *testing.T) {
	ln1, ln2 := listen(t), listen(t)
	addrs := map[raft.NodeID]string{1: ln1.Addr().String(), 2: ln2.Addr().String()}
	t1, t2 := NewTCPTransport(1, ln1, addrs), NewTCPTransport(2, ln2, addrs)
	var in1, in2 inbox
	if err := t1.Start(in1.handle); err != nil {
		t.Fatal(err)
	}
	if err := t2.Start(in2.handle); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = t1.Close() }()

	want := []raft.Message{
		{Type: raft.MsgApp, From: 1, To: 2, Term: 3, PrevIndex: 9, PrevTerm: 2, Commit: 8, ReadSeq: 4,
			Entries: []raft.Entry{{Index: 10, Term: 3, Data: []byte("hello")}, {Index: 11, Term: 3}, {Index: 12, Term: 3, Data: []byte{}}}},
		{Type: raft.MsgVote, From: 1, To: 2, Term: 4, LastLogIndex: 12, LastLogTerm: 3},
		{Type: raft.MsgApp, From: 1, To: 2, Term: 4, Entries: []raft.Entry{{Index: 13, Term: 4, Data: make([]byte, 300<<10)}}},
	}
	t1.Send(want)
	t1.Send([]raft.Message{{Type: raft.MsgVote, From: 1, To: 7}}) // unknown peer: ignored
	if got := in2.wait(t, len(want)); !reflect.DeepEqual(got, want) {
		t.Fatalf("node 2 received something else than node 1 sent")
	}
	t2.Send([]raft.Message{{Type: raft.MsgVoteResp, From: 2, To: 1, Term: 4, Granted: true}})
	if got := in1.wait(t, 1); got[0].Type != raft.MsgVoteResp || !got[0].Granted {
		t.Fatalf("node 1 received %+v", got)
	}

	// Node 2 goes away and comes back on the same address: node 1 redials.
	if err := t2.Close(); err != nil {
		t.Fatal(err)
	}
	t1.Send([]raft.Message{{Type: raft.MsgVote, From: 1, To: 2, Term: 5}}) // lost, like any message to a dead node
	ln2b, err := net.Listen("tcp", addrs[2])
	if err != nil {
		t.Skipf("cannot listen on %s again: %v", addrs[2], err)
	}
	t2b := NewTCPTransport(2, ln2b, addrs)
	var in2b inbox
	if err := t2b.Start(in2b.handle); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = t2b.Close() }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		t1.Send([]raft.Message{{Type: raft.MsgVote, From: 1, To: 2, Term: 6}})
		in2b.mu.Lock()
		n := len(in2b.msgs)
		in2b.mu.Unlock()
		if n > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("node 1 did not reconnect to the restarted node 2")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A peer connection is not trusted: wrong magic, an unknown sender, a message
// that claims another sender, an oversized length and garbage are all refused
// by closing the connection, and none of it reaches the node.
func TestTCPTransportRejectsBadPeers(t *testing.T) {
	ln := listen(t)
	addrs := map[raft.NodeID]string{1: ln.Addr().String(), 2: "127.0.0.1:1"}
	tr := NewTCPTransport(1, ln, addrs)
	var in inbox
	if err := tr.Start(in.handle); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tr.Close() }()

	hello := func(id uint64) []byte {
		b := append([]byte(helloMagic), make([]byte, 8)...)
		binary.LittleEndian.PutUint64(b[len(helloMagic):], id)
		return b
	}
	frame := func(payload []byte) []byte {
		b := make([]byte, 4, 4+len(payload))
		binary.LittleEndian.PutUint32(b, uint32(len(payload)))
		return append(b, payload...)
	}
	good := appendMessage(nil, raft.Message{Type: raft.MsgVote, From: 2, To: 1, Term: 1})
	cases := map[string][]byte{
		"wrong magic":     []byte("GET / HTTP/1.1\r\nHost: x\r\n\r\n"),
		"unknown sender":  append(hello(9), frame(good)...),
		"spoofed sender":  append(hello(2), frame(appendMessage(nil, raft.Message{Type: raft.MsgVote, From: 3, To: 1}))...),
		"wrong recipient": append(hello(2), frame(appendMessage(nil, raft.Message{Type: raft.MsgVote, From: 2, To: 3}))...),
		"garbage message": append(hello(2), frame([]byte{0xff, 0xff, 0xff})...),
		"huge length":     append(hello(2), 0xff, 0xff, 0xff, 0xff),
	}
	for name, payload := range cases {
		c, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Write(payload); err != nil {
			t.Fatal(err)
		}
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		if n, err := c.Read(make([]byte, 1)); err == nil {
			t.Errorf("%s: the connection stayed open (read %d bytes)", name, n)
		}
		_ = c.Close()
	}
	// A well-formed peer is accepted.
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	if _, err := c.Write(append(hello(2), frame(good)...)); err != nil {
		t.Fatal(err)
	}
	if got := in.wait(t, 1); len(got) != 1 || got[0].From != 2 {
		t.Fatalf("received %+v", got)
	}
}

// TestClusterOverTCP runs three nodes with real sockets and real files
// (fsync included): writes, a leader that disappears, and its return.
func TestClusterOverTCP(t *testing.T) {
	dir := t.TempDir()
	type member struct {
		id   raft.NodeID
		addr string
		db   *engine.DB
		st   *raft.FileStorage
		n    *Node
	}
	members := make([]*member, 3)
	addrs := map[raft.NodeID]string{}
	lns := map[raft.NodeID]net.Listener{}
	for i := range members {
		id := raft.NodeID(i + 1)
		lns[id] = listen(t)
		addrs[id] = lns[id].Addr().String()
		members[i] = &member{id: id, addr: addrs[id]}
	}
	start := func(m *member, ln net.Listener) {
		t.Helper()
		path := fmt.Sprintf("%s/node%d.db", dir, m.id)
		db, err := engine.Open(path, &engine.Options{LockTimeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		st, err := raft.OpenFileStorage(vfs.OS{}, path+".raft.wal")
		if err != nil {
			t.Fatal(err)
		}
		n, err := Open(db, st, Config{ID: m.id, Peers: []raft.NodeID{1, 2, 3}, Transport: NewTCPTransport(m.id, ln, addrs),
			TickInterval: 10 * time.Millisecond, WaitTimeout: 5 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		m.db, m.st, m.n = db, st, n
	}
	stop := func(m *member) {
		if m.n != nil {
			_ = m.n.Close()
			_ = m.db.Close()
			_ = m.st.Close()
			m.n = nil
		}
	}
	for _, m := range members {
		start(m, lns[m.id])
	}
	defer func() {
		for _, m := range members {
			stop(m)
		}
	}()
	leader := func() *member {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
			for _, m := range members {
				if m.n != nil {
					if st := m.n.Status(); st.State == raft.Leader && st.Ready {
						return m
					}
				}
			}
		}
		t.Fatal("no leader")
		return nil
	}
	exec := func(m *member, q string) []*engine.Result {
		t.Helper()
		s := m.n.NewSession()
		defer func() { _ = s.Close() }()
		res, err := s.Exec(q)
		if err != nil {
			t.Fatalf("node %d: %s: %v", m.id, q, err)
		}
		return res
	}
	l := leader()
	exec(l, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
	begin := time.Now()
	const rows = 50
	for i := 0; i < rows; i++ {
		exec(l, fmt.Sprintf("INSERT INTO t VALUES (%d, 'row %d')", i, i))
	}
	t.Logf("%d single-row transactions over TCP with fsync on three nodes: %v each", rows, (time.Since(begin) / rows).Round(10*time.Microsecond))

	stop(l)
	begin = time.Now()
	l2 := leader()
	t.Logf("new leader ready %v after the old one stopped", time.Since(begin).Round(time.Millisecond))
	if got := exec(l2, "SELECT COUNT(*) FROM t")[0].Rows[0][0].I; got != rows {
		t.Fatalf("%d rows after failover, want %d", got, rows)
	}
	exec(l2, "INSERT INTO t VALUES (1000, 'after failover')")

	// The old leader returns on its old address and catches up.
	ln, err := net.Listen("tcp", l.addr)
	if err != nil {
		t.Skipf("cannot listen on %s again: %v", l.addr, err)
	}
	start(l, ln)
	want := l2.n.Status().LastIndex
	for deadline := time.Now().Add(10 * time.Second); l.n.Status().Applied < want; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the restarted node did not catch up: %+v", l.n.Status())
		}
	}
	s := l.db.NewSession()
	res, err := s.Exec("SELECT COUNT(*) FROM t")
	_ = s.Close()
	if err != nil || res[0].Rows[0][0].I != rows+1 {
		t.Fatalf("restarted node: %v %v", res, err)
	}
}
