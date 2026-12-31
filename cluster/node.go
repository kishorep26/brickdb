// Package cluster replicates a BrickDB database across several nodes with
// Raft, so the database stays available, and loses no committed transaction,
// when a minority of the nodes fail.
//
// # How a write is replicated
//
// Clients talk to the leader. The leader runs a transaction against its own
// engine first, holding the engine's writer lock, without committing. At
// COMMIT it proposes the transaction's write statements as one Raft entry and
// waits. Only when a majority has stored the entry does the leader commit
// locally and answer the client. The other nodes run the same statements, in
// log order, when they learn the entry is committed.
//
// A node records the index of the last entry it applied in a table inside
// the database, in the same engine transaction as the entry's effects. After
// a crash the engine's own recovery restores both together, so an entry is
// applied exactly once however the node dies.
//
// # What the client is told
//
//   - Success: the transaction is committed on a majority and applied here.
//   - A definite failure (SQLSTATE 40001 or 25006): it was not committed.
//   - Unknown (SQLSTATE 08007): the leader lost contact while waiting. The
//     transaction may still commit; the client must check before retrying.
//
// # Reads
//
// A read asks Raft to confirm, with a round of heartbeats, that this node is
// still the leader, and then waits until everything committed before the read
// began has been applied. Reads are therefore linearizable: a read never
// misses a write that was acknowledged before it started, even on a leader
// that has just been cut off from the rest of the cluster.
//
// # Replicating statements, and its limit
//
// Entries hold SQL, not row images. That is correct only if a statement has
// the same effect on every node. BrickDB has no function that reads the
// clock, random numbers or any other node-local state, and all nodes run the
// same statements in the same order. What can still differ is physical row
// order inside a table, because only the leader executes statements that
// later fail. Each replicated statement therefore carries the leader's
// command tag (such as "UPDATE 3"); a replica whose result differs stops and
// reports that it diverged instead of continuing with different data.
package cluster

import (
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand"
	"strconv"
	"sync"
	"time"

	"github.com/kishorep26/brickdb/dberr"
	"github.com/kishorep26/brickdb/engine"
	"github.com/kishorep26/brickdb/raft"
	"github.com/kishorep26/brickdb/sql"
	"github.com/kishorep26/brickdb/txn"
)

// MetaTable is the table in which a node records the last log entry it has
// applied. Clients may read it but not change it.
const MetaTable = "_brickdb_raft"

// Config configures a Node.
type Config struct {
	// ID is this node; Peers lists every member, including ID.
	ID    raft.NodeID
	Peers []raft.NodeID
	// SQLAddrs gives each node's client address, used only to tell a client
	// where the leader is. Optional.
	SQLAddrs map[raft.NodeID]string
	// Transport carries Raft messages.
	Transport Transport
	// TickInterval is the unit of Raft time (default 20ms). A leader sends a
	// heartbeat every HeartbeatTicks (default 3); a follower starts an
	// election after ElectionTicks to twice that (default 15) without one.
	TickInterval   time.Duration
	HeartbeatTicks int
	ElectionTicks  int
	// WaitTimeout bounds how long a statement waits for the cluster: for a
	// leader to be ready, a read to be confirmed, or a commit to reach a
	// majority (default 10s).
	WaitTimeout time.Duration
	// MaxTxnBytes caps the statement text of one transaction (default
	// 8 MiB, at most 32 MiB). A transaction is replicated as one log entry
	// and an entry travels in one message, so without a cap a single huge
	// transaction could never reach the other nodes.
	MaxTxnBytes int
	// FollowerReads lets a node that is not the leader answer reads from its
	// own copy. Such reads can be stale.
	FollowerReads bool
	// Seed randomizes election timeouts (default: from the clock).
	Seed   int64
	Logger *log.Logger

	// bug deliberately breaks one guarantee. Only this package's tests can
	// set it; they use it to prove that the fault tests notice each kind of
	// mistake (see TestFaultTestCatchesBugs).
	bug bug
}

// bug is a deliberately injected mistake.
type bug uint8

const (
	_ bug = iota
	// bugAckBeforeMajority commits locally and answers the client as soon as
	// the transaction is in the leader's own log.
	bugAckBeforeMajority
	// bugApplyNotAtomic records the applied index in a second engine
	// transaction, after the entry's effects are committed.
	bugApplyNotAtomic
	// bugUnknownAsAborted tells the client "aborted, nothing was applied"
	// when the leader merely stopped waiting.
	bugUnknownAsAborted
)

func (c *Config) defaults() {
	if c.TickInterval <= 0 {
		c.TickInterval = 20 * time.Millisecond
	}
	if c.HeartbeatTicks <= 0 {
		c.HeartbeatTicks = 3
	}
	if c.ElectionTicks <= 0 {
		c.ElectionTicks = 15
	}
	if c.WaitTimeout <= 0 {
		c.WaitTimeout = 10 * time.Second
	}
	if c.MaxTxnBytes <= 0 {
		c.MaxTxnBytes = 8 << 20
	}
	if c.Seed == 0 {
		c.Seed = time.Now().UnixNano()
	}
	if c.Logger == nil {
		c.Logger = log.New(io.Discard, "", 0)
	}
}

// Status is a node's view of the cluster.
type Status struct {
	ID     raft.NodeID
	State  raft.State
	Term   uint64
	Leader raft.NodeID // raft.None if unknown
	// Ready is true on a leader that can serve: it has committed an entry
	// in its own term.
	Ready     bool
	LastIndex uint64 // last entry in this node's log
	Commit    uint64 // highest entry known to be committed
	Applied   uint64 // highest entry applied to this node's database
}

// Node is one member of a replicated database.
type Node struct {
	cfg Config
	db  *engine.DB
	st  raft.Storage
	rn  *raft.Node // used only by the run goroutine

	inc     chan raft.Message
	reqc    chan request
	stopc   chan struct{}
	stop    sync.Once
	wg      sync.WaitGroup
	writeMu chan struct{} // capacity 1: the one writer slot on this node

	mu       sync.Mutex
	notify   chan struct{} // closed and replaced whenever the fields below change
	status   Status        // Applied is kept in applied, not here
	applied  uint64
	pending  *pendingCommit
	sessions map[*Session]struct{}
	fatal    error
	closed   bool

	reads map[uint64]readWaiter // used only by the run goroutine
}

type request struct {
	f    func(rn *raft.Node) []raft.Message
	done chan struct{}
}

type readWaiter struct {
	term uint64
	ch   chan uint64 // receives the read index, or is closed if leadership changed
}

// pendingCommit is a transaction this node proposed and has not yet committed
// in its own engine. There is at most one, because a session holds the writer
// slot from its first write to the end of its transaction.
type pendingCommit struct {
	index, term uint64
	state       pendingState  // guarded by Node.mu
	decided     chan struct{} // closed when state leaves pendingWaiting
	done        chan struct{} // closed when the session has committed or rolled back
}

type pendingState uint8

const (
	pendingWaiting pendingState = iota
	pendingCommitted
	pendingLost      // another entry was committed at this index
	pendingAbandoned // the session gave up waiting; the entry may still commit
)

// Open starts a node on db, whose Raft log is st. The database must be either
// empty or one that this node has used before: every member has to start
// from the same (empty) state.
func Open(db *engine.DB, st raft.Storage, cfg Config) (*Node, error) {
	cfg.defaults()
	if cfg.Transport == nil {
		return nil, errors.New("cluster: Config.Transport is required")
	}
	if cfg.MaxTxnBytes > maxMessage/2 {
		return nil, fmt.Errorf("cluster: MaxTxnBytes is %d; the most a message can carry safely is %d", cfg.MaxTxnBytes, maxMessage/2)
	}
	applied, err := bootstrap(db)
	if err != nil {
		return nil, err
	}
	if applied > st.LastIndex() {
		return nil, fmt.Errorf("cluster: the database has applied log entry %d but the Raft log ends at %d: the two do not belong together",
			applied, st.LastIndex())
	}
	rng := rand.New(rand.NewSource(cfg.Seed + int64(cfg.ID)))
	rn, err := raft.New(raft.Config{ID: cfg.ID, Peers: cfg.Peers, ElectionTicks: cfg.ElectionTicks,
		HeartbeatTicks: cfg.HeartbeatTicks, Rand: rng.Int}, st)
	if err != nil {
		return nil, err
	}
	n := &Node{cfg: cfg, db: db, st: st, rn: rn, applied: applied,
		inc: make(chan raft.Message, 4096), reqc: make(chan request), stopc: make(chan struct{}),
		writeMu: make(chan struct{}, 1), notify: make(chan struct{}),
		sessions: map[*Session]struct{}{}, reads: map[uint64]readWaiter{}}
	n.status = n.snapshot()
	if err := cfg.Transport.Start(n.receive); err != nil {
		return nil, err
	}
	n.wg.Add(2)
	go n.run()
	go n.apply()
	return n, nil
}

// bootstrap creates the metadata table in an empty database, or reads the
// applied index from an existing one.
func bootstrap(db *engine.DB) (uint64, error) {
	s := db.NewSession()
	defer func() { _ = s.Close() }()
	res, err := s.Exec("SELECT v FROM " + MetaTable + " WHERE k = 1")
	switch {
	case err == nil:
		if len(res) != 1 || len(res[0].Rows) != 1 || res[0].Rows[0][0].I < 0 {
			return 0, fmt.Errorf("cluster: table %s is damaged", MetaTable)
		}
		return uint64(res[0].Rows[0][0].I), nil
	case !dberr.Is(err, dberr.UndefinedTable):
		return 0, err
	}
	res, err = s.Exec("SHOW TABLES")
	if err != nil {
		return 0, err
	}
	if len(res[0].Rows) != 0 {
		return 0, errors.New("cluster: this database already has tables but has never been a cluster member; every member must start from an empty database")
	}
	_, err = s.Exec("BEGIN; CREATE TABLE " + MetaTable + " (k INT PRIMARY KEY, v INT NOT NULL); INSERT INTO " +
		MetaTable + " VALUES (1, 0); COMMIT")
	return 0, err
}

// Close stops the node. Open sessions fail from then on; the database and
// the Raft storage are left open for the caller to close.
func (n *Node) Close() error {
	n.mu.Lock()
	n.closed = true
	n.wake()
	n.mu.Unlock()
	n.stop.Do(func() { close(n.stopc) })
	err := n.cfg.Transport.Close()
	n.wg.Wait()
	return err
}

// Status reports the node's current view.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	st := n.status
	st.Applied = n.applied
	return st
}

// Err reports the error that stopped the node, if any.
func (n *Node) Err() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.fatal
}

// wake wakes every goroutine waiting in wait. Caller holds n.mu.
func (n *Node) wake() {
	close(n.notify)
	n.notify = make(chan struct{})
}

// fail stops the node for good.
func (n *Node) fail(err error) {
	n.mu.Lock()
	if n.fatal == nil {
		n.fatal = &Error{Code: dberr.IOError, Msg: "this node has stopped: " + err.Error(), Err: err}
		n.cfg.Logger.Printf("cluster: node %d stopped: %v", n.cfg.ID, err)
		n.wake()
	}
	n.mu.Unlock()
	n.stop.Do(func() { close(n.stopc) })
}

func (n *Node) receive(m raft.Message) {
	select {
	case n.inc <- m:
	default: // overloaded: drop, Raft resends
	}
}

// do runs f on the goroutine that owns the Raft node. It returns nil if and
// only if f ran. Once the run loop has taken a request it always finishes it,
// so do waits for that even when the node is stopping: a caller must never be
// told "stopped" about a proposal that was made anyway.
func (n *Node) do(f func(rn *raft.Node) []raft.Message) error {
	r := request{f: f, done: make(chan struct{})}
	select {
	case n.reqc <- r:
	case <-n.stopc:
		return n.stopErr()
	}
	<-r.done
	return nil
}

func (n *Node) stopErr() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.fatal != nil {
		return n.fatal
	}
	return ErrClosed
}

func (n *Node) snapshot() Status {
	return Status{ID: n.cfg.ID, State: n.rn.State(), Term: n.rn.Term(), Leader: n.rn.Leader(),
		Ready: n.rn.Ready(), LastIndex: n.st.LastIndex(), Commit: n.rn.CommitIndex()}
}

// run owns the Raft state machine: every call into it happens here.
func (n *Node) run() {
	defer n.wg.Done()
	ticker := time.NewTicker(n.cfg.TickInterval)
	defer ticker.Stop()
	for {
		var msgs []raft.Message
		select {
		case <-n.stopc:
			for _, w := range n.reads {
				close(w.ch)
			}
			return
		case <-ticker.C:
			msgs = n.rn.Tick()
		case m := <-n.inc:
			msgs = n.rn.Step(m)
		case r := <-n.reqc:
			msgs = r.f(n.rn)
			close(r.done)
		}
		n.cfg.Transport.Send(msgs)
		if err := n.rn.Err(); err != nil {
			n.fail(err)
			continue // the next iteration sees stopc
		}
		for _, r := range n.rn.TakeReads() {
			if w, ok := n.reads[r.Seq]; ok {
				w.ch <- r.Index
				delete(n.reads, r.Seq)
			}
		}
		st := n.snapshot()
		if len(n.reads) > 0 {
			for seq, w := range n.reads {
				if st.State != raft.Leader || st.Term != w.term {
					close(w.ch)
					delete(n.reads, seq)
				}
			}
		}
		n.mu.Lock()
		lostLeadership := n.status.State == raft.Leader && st.State != raft.Leader
		if st != n.status {
			if st.State != n.status.State || st.Term != n.status.Term || st.Leader != n.status.Leader {
				n.cfg.Logger.Printf("cluster: node %d is %v in term %d (leader: %d)", st.ID, st.State, st.Term, st.Leader)
			}
			n.status = st
			n.wake()
		}
		n.mu.Unlock()
		if lostLeadership {
			// Transactions that were writing here can no longer commit.
			go n.abortSessions(true, errLostLeadership)
		}
	}
}

// wait blocks until pred, called with n.mu held, returns true or an error.
func (n *Node) wait(deadline time.Time, pred func() (bool, error)) error {
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	for {
		n.mu.Lock()
		var ok bool
		var err error
		switch {
		case n.fatal != nil:
			err = n.fatal
		case n.closed:
			err = ErrClosed
		default:
			ok, err = pred()
		}
		ch := n.notify
		n.mu.Unlock()
		if err != nil {
			return err
		}
		if ok {
			return nil
		}
		select {
		case <-ch:
		case <-timer.C:
			return errUnavailable
		case <-n.stopc:
			return n.stopErr()
		}
	}
}

// notLeader builds the error for a request this node cannot serve. Caller
// holds n.mu.
func (n *Node) notLeader() error {
	leader := n.status.Leader
	if leader == n.cfg.ID {
		leader = raft.None // deposed a moment ago; the new leader is not known yet
	}
	return &NotLeaderError{Leader: leader, Addr: n.cfg.SQLAddrs[leader]}
}

// entry fetches one log entry through the run goroutine, so any Storage can
// be used without being safe for concurrent use.
func (n *Node) entry(index uint64) (raft.Entry, error) {
	var e raft.Entry
	var ferr error
	err := n.do(func(*raft.Node) []raft.Message {
		es, err := n.st.Entries(index, index+1)
		if err != nil {
			ferr = err
			return nil
		}
		e = es[0]
		return nil
	})
	return e, errors.Join(err, ferr)
}

// apply runs committed entries against the database, in order.
func (n *Node) apply() {
	defer n.wg.Done()
	es := n.db.NewSession()
	defer func() { _ = es.Close() }()
	for {
		n.mu.Lock()
		for n.applied >= n.status.Commit && !n.closed && n.fatal == nil {
			ch := n.notify
			n.mu.Unlock()
			select {
			case <-ch:
			case <-n.stopc:
				return
			}
			n.mu.Lock()
		}
		if n.closed || n.fatal != nil {
			n.mu.Unlock()
			return
		}
		index := n.applied + 1
		p := n.pending
		n.mu.Unlock()

		e, err := n.entry(index)
		if err != nil {
			if !errors.Is(err, ErrClosed) {
				n.fail(fmt.Errorf("read log entry %d: %w", index, err))
			}
			return
		}
		if p != nil && p.index == index {
			// A local session is waiting to commit this very index. If the
			// entry here is its own, the session commits its open engine
			// transaction; otherwise it rolls back and the entry is applied
			// like any other.
			n.mu.Lock()
			if p.state == pendingWaiting {
				p.state = pendingLost
				if e.Term == p.term {
					p.state = pendingCommitted
				}
				close(p.decided)
			}
			state := p.state
			n.mu.Unlock()
			select {
			case <-p.done:
			case <-n.stopc:
				return
			}
			if state == pendingCommitted {
				continue
			}
		}
		if err := n.applyEntry(es, e); err != nil {
			if !errors.Is(err, ErrClosed) {
				n.fail(err)
			}
			return
		}
	}
}

func (n *Node) setApplied(index uint64) {
	n.mu.Lock()
	n.applied = index
	n.wake()
	n.mu.Unlock()
}

func (n *Node) applyEntry(es *engine.Session, e raft.Entry) error {
	if e.Data == nil { // a leader's no-op
		n.setApplied(e.Index)
		return nil
	}
	stmts, err := decodeTxn(e.Data)
	if err != nil {
		return fmt.Errorf("log entry %d: %w", e.Index, err)
	}
	for {
		err := execReplicated(es, stmts, e.Index, n.cfg.bug == bugApplyNotAtomic)
		if err == nil {
			n.setApplied(e.Index)
			return nil
		}
		if es.InTransaction() {
			_, _ = es.ExecStmt(&sql.Rollback{})
		}
		if !isLockConflict(err) {
			return fmt.Errorf("this replica has diverged from the log at entry %d: %w", e.Index, err)
		}
		// A local transaction holds the lock. Replication cannot wait for a
		// client, so local transactions give way (as queries on a PostgreSQL
		// standby do when they conflict with recovery).
		n.abortSessions(false, errReplicationConflict)
		select {
		case <-n.stopc:
			return ErrClosed
		default:
		}
	}
}

func isLockConflict(err error) bool {
	return errors.Is(err, txn.ErrLockTimeout) || errors.Is(err, txn.ErrDeadlock) || errors.Is(err, engine.ErrDeadlockAborted)
}

// execReplicated runs one replicated transaction and records index as applied,
// atomically.
func execReplicated(es *engine.Session, stmts []statement, index uint64, splitBug bool) error {
	if _, err := es.ExecStmt(&sql.Begin{}); err != nil {
		return err
	}
	if splitBug {
		defer func() {
			if _, err := es.ExecStmt(&sql.Begin{}); err == nil {
				_ = recordApplied(es, index)
				_, _ = es.ExecStmt(&sql.Commit{})
			}
		}()
	}
	for _, s := range stmts {
		st, err := sql.Parse(s.sql)
		if err != nil {
			return fmt.Errorf("statement %q does not parse: %w", s.sql, err)
		}
		res, err := es.ExecStmt(st)
		if err != nil {
			if isLockConflict(err) {
				return err
			}
			return fmt.Errorf("statement %q failed here but succeeded on the leader: %w", s.sql, err)
		}
		if res.Tag != s.tag {
			return fmt.Errorf("statement %q gave %q here and %q on the leader", s.sql, res.Tag, s.tag)
		}
	}
	if !splitBug {
		if err := recordApplied(es, index); err != nil {
			return err
		}
	}
	_, err := es.ExecStmt(&sql.Commit{})
	return err
}

// recordApplied stores index in the metadata table, inside the session's
// open transaction.
func recordApplied(es *engine.Session, index uint64) error {
	st, err := sql.Parse("UPDATE " + MetaTable + " SET v = " + strconv.FormatUint(index, 10) + " WHERE k = 1")
	if err != nil {
		return err
	}
	res, err := es.ExecStmt(st)
	if err != nil {
		return err
	}
	if res.Tag != "UPDATE 1" {
		return fmt.Errorf("cluster: table %s is damaged (%s)", MetaTable, res.Tag)
	}
	return nil
}

// abortSessions rolls back the open transactions of local sessions (only
// those that have written, if writersOnly) and waits until that is done.
func (n *Node) abortSessions(writersOnly bool, reason error) {
	n.mu.Lock()
	sessions := make([]*Session, 0, len(n.sessions))
	for s := range n.sessions {
		sessions = append(sessions, s)
	}
	n.mu.Unlock()
	var wg sync.WaitGroup
	for _, s := range sessions {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.abort(writersOnly, reason)
		}()
	}
	wg.Wait()
}

// NewSession returns a session for one client.
func (n *Node) NewSession() *Session {
	s := &Session{n: n, es: n.db.NewSession()}
	n.mu.Lock()
	n.sessions[s] = struct{}{}
	n.mu.Unlock()
	return s
}
