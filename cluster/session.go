package cluster

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kishorep26/brickdb/dberr"
	"github.com/kishorep26/brickdb/engine"
	"github.com/kishorep26/brickdb/raft"
	"github.com/kishorep26/brickdb/sql"
	"github.com/kishorep26/brickdb/types"
)

// Session executes one client's statements against the replicated database.
// It has the same methods as engine.Session and, like it, must not be used
// by two goroutines at once.
type Session struct {
	n *Node

	// mu is held while a statement runs. The node takes it to roll back the
	// session's transaction when the transaction is in the way of
	// replication.
	mu sync.Mutex
	es *engine.Session
	// explicit is true between the client's BEGIN and its COMMIT or
	// ROLLBACK, even after the transaction itself has been aborted.
	explicit bool
	// aborted is why the node rolled the open transaction back, if it did.
	aborted error
	// writes are the successful write statements of the open transaction;
	// wbytes is an upper bound on their encoded size.
	writes []statement
	wbytes int
	// holdsWrite is true while the session occupies the node's writer slot;
	// term is the leadership term in which it took it.
	holdsWrite bool
	term       uint64
	closed     bool

	// doomed is set by the node, without mu, to make a running statement
	// stop at its next wait.
	doomed   atomic.Pointer[error]
	isWriter atomic.Bool
}

// InTransaction reports whether the client is inside BEGIN ... COMMIT.
func (s *Session) InTransaction() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.explicit
}

// Close rolls back any open transaction and releases the session.
func (s *Session) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	s.rollback()
	s.n.mu.Lock()
	delete(s.n.sessions, s)
	s.n.mu.Unlock()
	return s.es.Close()
}

// rollback ends the engine transaction, if any, and gives up the writer slot.
func (s *Session) rollback() {
	if s.es.InTransaction() {
		_, _ = s.es.ExecStmt(&sql.Rollback{})
	}
	s.writes, s.wbytes = nil, 0
	if s.holdsWrite {
		s.holdsWrite = false
		s.isWriter.Store(false)
		<-s.n.writeMu
		s.n.mu.Lock()
		s.n.wake()
		s.n.mu.Unlock()
	}
}

// abort is called by the node to get the session's transaction out of the
// way. It returns once the transaction is rolled back.
func (s *Session) abort(writersOnly bool, reason error) {
	if writersOnly && !s.isWriter.Load() {
		return
	}
	tok := &reason
	s.doomed.Store(tok)
	s.n.mu.Lock()
	s.n.wake() // a statement waiting for the cluster notices the flag
	s.n.mu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	// The statement that was running may have handled the flag already.
	if s.doomed.CompareAndSwap(tok, nil) {
		s.abortLocked(reason)
	}
}

func (s *Session) abortLocked(reason error) {
	if s.closed || (!s.es.InTransaction() && !s.holdsWrite) {
		return
	}
	s.rollback()
	if s.explicit {
		s.aborted = reason
	}
}

func (s *Session) doom() error {
	if d := s.doomed.Load(); d != nil {
		return *d
	}
	return nil
}

// ExecStream executes one statement; SELECT rows go to sink if it is not nil.
func (s *Session) ExecStream(st sql.Statement, sink engine.RowSink) (*engine.Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	res, err := s.exec(st, sink)
	if tok := s.doomed.Swap(nil); tok != nil {
		s.abortLocked(*tok)
	}
	return res, err
}

// ExecStmt executes one statement and collects its rows.
func (s *Session) ExecStmt(st sql.Statement) (*engine.Result, error) { return s.ExecStream(st, nil) }

// Exec parses and executes one or more statements, stopping at the first
// error.
func (s *Session) Exec(query string) ([]*engine.Result, error) {
	stmts, err := sql.ParseAll(query)
	if err != nil {
		return nil, err
	}
	var out []*engine.Result
	for _, st := range stmts {
		r, err := s.ExecStmt(st)
		if err != nil {
			return out, err
		}
		out = append(out, r)
	}
	return out, nil
}

func isRead(st sql.Statement) bool {
	switch st.(type) {
	case *sql.Select, *sql.Explain, *sql.ShowTables:
		return true
	}
	return false
}

// target returns the table a write statement changes.
func target(st sql.Statement) string {
	switch st := st.(type) {
	case *sql.CreateTable:
		return st.Name
	case *sql.CreateIndex:
		return st.Table
	case *sql.DropTable:
		return st.Name
	case *sql.Insert:
		return st.Table
	case *sql.Update:
		return st.Table
	case *sql.Delete:
		return st.Table
	}
	return ""
}

func (s *Session) exec(st sql.Statement, sink engine.RowSink) (*engine.Result, error) {
	n := s.n
	if err := n.Err(); err != nil {
		return nil, err
	}
	switch st.(type) {
	case *sql.ShowCluster:
		return n.showCluster(), nil
	case *sql.Begin:
		if s.explicit {
			return nil, dberr.New(dberr.ActiveTransaction, "there is already a transaction in progress")
		}
		// The transaction must not see a state older than its own start.
		if err := s.linearize(); err != nil {
			return nil, err
		}
		if _, err := s.es.ExecStmt(st); err != nil {
			return nil, err
		}
		s.explicit = true
		return &engine.Result{Tag: "BEGIN"}, nil
	case *sql.Rollback:
		if !s.explicit {
			return nil, dberr.New(dberr.NoActiveTransaction, "there is no transaction in progress")
		}
		s.rollback()
		s.explicit, s.aborted = false, nil
		return &engine.Result{Tag: "ROLLBACK"}, nil
	case *sql.Commit:
		if !s.explicit {
			return nil, dberr.New(dberr.NoActiveTransaction, "there is no transaction in progress")
		}
		s.explicit = false
		if err := s.aborted; err != nil {
			s.aborted = nil
			return nil, err
		}
		if len(s.writes) == 0 {
			// Read-only: nothing to replicate.
			_, err := s.es.ExecStmt(st)
			s.rollback() // releases the writer slot if a write statement failed earlier
			if err != nil {
				return nil, err
			}
			return &engine.Result{Tag: "COMMIT"}, nil
		}
		if err := s.commit(); err != nil {
			return nil, err
		}
		return &engine.Result{Tag: "COMMIT"}, nil
	case *sql.Checkpoint:
		// Local maintenance: it changes no data, so it is not replicated.
		return s.es.ExecStmt(st)
	}
	if s.aborted != nil {
		return nil, inFailedTxn(s.aborted)
	}
	if isRead(st) {
		if !s.explicit {
			if err := s.linearize(); err != nil {
				return nil, err
			}
		}
		if sink != nil {
			sink = &doomSink{RowSink: sink, s: s}
		}
		return s.es.ExecStream(st, sink)
	}
	return s.write(st)
}

// doomSink stops a long SELECT when the node needs the session's lock.
type doomSink struct {
	engine.RowSink
	s *Session
}

func (d *doomSink) Row(row []types.Value) error {
	if err := d.s.doom(); err != nil {
		return err
	}
	return d.RowSink.Row(row)
}

func (s *Session) write(st sql.Statement) (*engine.Result, error) {
	n := s.n
	if target(st) == MetaTable {
		return nil, errReserved
	}
	// Replicas execute the statement's canonical text. The leader executes
	// the same text, re-parsed, so that both run exactly the same tree.
	text := st.String()
	st, err := sql.Parse(text)
	if err != nil {
		return nil, dberr.New(dberr.InternalError, "cannot replicate statement %q: %w", text, err)
	}
	if s.wbytes+len(text)+statementOverhead > n.cfg.MaxTxnBytes {
		return nil, &Error{Code: dberr.ProgramLimitExceeded, Msg: fmt.Sprintf(
			"this statement would make the transaction too large to replicate (limit: %d bytes of statements); split the work into smaller transactions",
			n.cfg.MaxTxnBytes)}
	}
	if !s.holdsWrite {
		if err := s.acquireWrite(); err != nil {
			return nil, err
		}
		// Wait until this node leads and its database holds every entry of
		// its log, so the statement runs on the state the entry will follow.
		err := n.wait(time.Now().Add(n.cfg.WaitTimeout), func() (bool, error) {
			if err := s.doom(); err != nil {
				return false, err
			}
			if n.status.State != raft.Leader {
				return false, n.notLeader()
			}
			if !n.status.Ready || n.applied != n.status.LastIndex {
				return false, nil
			}
			s.term = n.status.Term
			return true, nil
		})
		if err != nil {
			if !s.explicit || !s.es.InTransaction() {
				s.rollback()
			} else {
				s.releaseWrite()
			}
			return nil, err
		}
	}
	implicit := !s.explicit
	if implicit {
		if _, err := s.es.ExecStmt(&sql.Begin{}); err != nil {
			s.rollback()
			return nil, err
		}
	}
	res, err := s.es.ExecStmt(st)
	if err != nil {
		switch {
		case implicit:
			s.rollback()
		case !s.es.InTransaction():
			// The engine rolled the whole transaction back (a lock-upgrade
			// deadlock); the client still has to end its block.
			s.rollback()
			s.aborted = err
		case len(s.writes) == 0:
			s.releaseWrite() // still read-only: let other writers in
		}
		return nil, err
	}
	s.writes = append(s.writes, statement{sql: text, tag: res.Tag})
	s.wbytes += len(text) + statementOverhead
	if implicit {
		if err := s.commit(); err != nil {
			return nil, err
		}
	}
	return res, nil
}

// acquireWrite takes the node's writer slot.
func (s *Session) acquireWrite() error {
	n := s.n
	timer := time.NewTimer(n.cfg.WaitTimeout)
	defer timer.Stop()
	for {
		n.mu.Lock()
		ch := n.notify
		n.mu.Unlock()
		if err := s.doom(); err != nil {
			return err
		}
		select {
		case n.writeMu <- struct{}{}:
			s.holdsWrite = true
			s.isWriter.Store(true)
			return nil
		case <-ch:
		case <-timer.C:
			return errWriterBusy
		case <-n.stopc:
			return n.stopErr()
		}
	}
}

// releaseWrite gives up the writer slot without touching the engine
// transaction.
func (s *Session) releaseWrite() {
	if s.holdsWrite {
		s.holdsWrite = false
		s.isWriter.Store(false)
		<-s.n.writeMu
		s.n.mu.Lock()
		s.n.wake()
		s.n.mu.Unlock()
	}
}

// linearize makes sure a read that starts now sees every transaction that
// was acknowledged before now: Raft confirms this node still leads, and the
// read waits until the entries committed so far are applied here.
func (s *Session) linearize() error {
	n := s.n
	deadline := time.Now().Add(n.cfg.WaitTimeout)
	for {
		stale := false
		err := n.wait(deadline, func() (bool, error) {
			if err := s.doom(); err != nil {
				return false, err
			}
			if n.status.State != raft.Leader {
				if n.cfg.FollowerReads {
					stale = true
					return true, nil
				}
				return false, n.notLeader()
			}
			return n.status.Ready, nil
		})
		if err != nil || stale {
			return err
		}
		ch := make(chan uint64, 1)
		var seq uint64
		var rerr error
		if err := n.do(func(rn *raft.Node) []raft.Message {
			sq, msgs, err := rn.ReadIndex()
			if err != nil {
				rerr = err
				return nil
			}
			seq = sq
			n.reads[sq] = readWaiter{term: rn.Term(), ch: ch}
			return msgs
		}); err != nil {
			return err
		}
		if rerr != nil {
			if errors.Is(rerr, raft.ErrNotLeader) || errors.Is(rerr, raft.ErrNotReady) {
				continue // the status has changed; look again
			}
			return rerr
		}
		timer := time.NewTimer(time.Until(deadline))
		select {
		case index, ok := <-ch:
			timer.Stop()
			if !ok {
				continue // leadership changed before the read was confirmed
			}
			return n.wait(deadline, func() (bool, error) {
				if err := s.doom(); err != nil {
					return false, err
				}
				return n.applied >= index, nil
			})
		case <-timer.C:
			_ = n.do(func(*raft.Node) []raft.Message {
				delete(n.reads, seq)
				return nil
			})
			return errUnavailable
		case <-n.stopc:
			timer.Stop()
			return n.stopErr()
		}
	}
}

// commit replicates the open transaction and, once a majority has it,
// commits it in the local engine.
func (s *Session) commit() error {
	n := s.n
	payload := encodeTxn(s.writes)
	var p *pendingCommit
	var perr error
	if err := n.do(func(rn *raft.Node) []raft.Message {
		n.mu.Lock()
		applied := n.applied
		n.mu.Unlock()
		// The transaction ran on this node's state as leader of s.term. It
		// may only be proposed if that is still the whole story.
		if rn.State() != raft.Leader || rn.Term() != s.term || n.st.LastIndex() != applied {
			perr = errLostLeadership
			return nil
		}
		index, term, msgs, err := rn.Propose(payload)
		if err != nil {
			perr = err
			return nil
		}
		p = &pendingCommit{index: index, term: term, decided: make(chan struct{}), done: make(chan struct{})}
		n.mu.Lock()
		n.pending = p
		n.mu.Unlock()
		return msgs
	}); err != nil && p == nil {
		perr = err
	}
	if p == nil {
		s.rollback()
		return perr
	}
	// From here on the entry is in the log and may be committed whatever
	// this session does. The session must end in exactly one of two ways:
	// commit the engine transaction because the entry was committed, or roll
	// it back and leave the entry to the apply loop.
	finish := func(state pendingState) {
		n.mu.Lock()
		if state == pendingCommitted {
			n.applied = p.index
		}
		n.pending = nil
		n.wake()
		n.mu.Unlock()
		close(p.done)
	}
	werr := recordApplied(s.es, p.index)
	if n.cfg.bug == bugAckBeforeMajority {
		n.mu.Lock()
		if p.state == pendingWaiting {
			p.state = pendingCommitted
			close(p.decided)
		}
		n.mu.Unlock()
	}
	if werr == nil {
		timer := time.NewTimer(n.cfg.WaitTimeout)
		select {
		case <-p.decided:
		case <-timer.C:
		case <-n.stopc:
		}
		timer.Stop()
	}
	n.mu.Lock()
	if p.state == pendingWaiting {
		p.state = pendingAbandoned
		close(p.decided)
	}
	state := p.state
	n.mu.Unlock()

	switch state {
	case pendingCommitted:
		if werr == nil {
			_, werr = s.es.ExecStmt(&sql.Commit{})
		}
		if werr != nil {
			// The cluster has committed the transaction but this node could
			// not. It must stop; it applies the entry when it restarts.
			s.rollback()
			finish(pendingAbandoned)
			n.fail(fmt.Errorf("transaction at log entry %d is committed in the cluster but could not be committed here: %w", p.index, werr))
			// Not a failure of the transaction: the cluster has it. Answer
			// with the "may have committed" code so no client retries it as
			// if nothing had happened.
			return &Error{Code: dberr.ResolutionUnknown, Err: n.Err(),
				Msg: "the transaction is committed in the cluster, but this node failed while applying it and has stopped: " + werr.Error()}
		}
		s.writes, s.wbytes = nil, 0
		finish(pendingCommitted)
		s.releaseWrite()
		return nil
	case pendingLost:
		s.rollback()
		finish(pendingLost)
		return errLostLeadership
	default:
		s.rollback()
		finish(pendingAbandoned)
		if n.cfg.bug == bugUnknownAsAborted {
			return ErrAborted
		}
		return ErrUnknownOutcome
	}
}

func (n *Node) showCluster() *engine.Result {
	st := n.Status()
	leader := types.Value{}
	if st.Leader != raft.None {
		leader = types.NewInt(int64(st.Leader))
	}
	return &engine.Result{
		Columns: []string{"node", "state", "term", "leader", "ready", "last_index", "commit_index", "applied_index"},
		Types:   []types.Type{types.Int, types.Text, types.Int, types.Int, types.Bool, types.Int, types.Int, types.Int},
		Rows: [][]types.Value{{types.NewInt(int64(st.ID)), types.NewText(st.State.String()), types.NewInt(int64(st.Term)),
			leader, types.NewBool(st.Ready), types.NewInt(int64(st.LastIndex)), types.NewInt(int64(st.Commit)),
			types.NewInt(int64(st.Applied))}},
		Tag: "SHOW 1",
	}
}
