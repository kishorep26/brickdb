// Package txn provides transactions on top of the WAL: logged page
// modifications, rollback (full or to a savepoint) with compensation log
// records, ARIES-style crash recovery, checkpoints, and a database-level
// shared/exclusive lock manager.
package txn

import (
	"errors"
	"fmt"
	"sort"
	"sync"

	"github.com/kishorep26/brickdb/buffer"
	"github.com/kishorep26/brickdb/storage"
	"github.com/kishorep26/brickdb/wal"
)

// ErrTxnDone is returned when using a committed or aborted transaction.
var ErrTxnDone = errors.New("txn: transaction already finished")

// Manager creates transactions and runs recovery and checkpoints.
type Manager struct {
	log  *wal.Log
	pool *buffer.Pool

	mu     sync.Mutex
	nextID uint64
	active map[uint64]*Txn

	// Locks is the database-level lock manager.
	Locks *LockManager
	// SyncCommit forces the log on commit (default true). Disabling it trades
	// durability of the last few commits for speed; atomicity is unaffected.
	SyncCommit bool

	// CrashHook, if set, is called at named points so the crash-injection
	// harness can kill the process mid-operation.
	CrashHook func(point string)

	fatal error // set when durability can no longer be guaranteed
}

// ErrFailed wraps the error that stopped the database. Once a write or
// fsync of the WAL (or an fsync of the data file) fails, the database cannot
// know what reached disk, and retrying fsync may falsely report success
// (PostgreSQL's "fsyncgate"). Like PostgreSQL, BrickDB then refuses all
// further work; restarting runs crash recovery from what is durable.
var ErrFailed = errors.New("database stopped after an I/O failure; restart to run recovery")

func (m *Manager) setFatal(err error) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fatal == nil {
		m.fatal = fmt.Errorf("%w: %w", ErrFailed, err)
	}
	return m.fatal
}

// Err returns a non-nil error if the database has stopped (see ErrFailed).
func (m *Manager) Err() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fatal != nil {
		return m.fatal
	}
	if err := m.log.Err(); err != nil {
		m.fatal = fmt.Errorf("%w: %w", ErrFailed, err)
	}
	return m.fatal
}

// NewManager returns a manager over the given log and buffer pool.
func NewManager(log *wal.Log, pool *buffer.Pool) *Manager {
	pool.SetLogFlusher(log)
	return &Manager{
		log: log, pool: pool,
		nextID:     max(log.NextTxHint(), 1),
		active:     map[uint64]*Txn{},
		Locks:      NewLockManager(),
		SyncCommit: true,
	}
}

func (m *Manager) crash(point string) {
	if m.CrashHook != nil {
		m.CrashHook(point)
	}
}

// Txn is a transaction. It implements buffer.Mutator: every page change made
// through Modify is logged before the page can reach disk.
type Txn struct {
	mgr     *Manager
	id      uint64
	lastLSN uint64 // most recent log record of this txn (0 = none)
	done    bool
	scratch [storage.PageSize]byte
}

// Begin starts a transaction. Nothing is logged until its first write.
func (m *Manager) Begin() *Txn {
	m.mu.Lock()
	defer m.mu.Unlock()
	t := &Txn{mgr: m, id: m.nextID}
	m.nextID++
	m.active[t.id] = t
	return t
}

// ID returns the transaction id.
func (t *Txn) ID() uint64 { return t.id }

// Wrote reports whether the transaction has logged any change.
func (t *Txn) Wrote() bool { return t.lastLSN != 0 }

// Modify applies fn to the page held by f and logs the resulting byte diff
// as an UPDATE record. If fn fails the page is restored and nothing is
// logged. The frame must be pinned by the caller.
func (t *Txn) Modify(f *buffer.Frame, fn func(page []byte) error) error {
	if t.done {
		return ErrTxnDone
	}
	if err := t.mgr.Err(); err != nil {
		return err
	}
	page := f.Data()
	copy(t.scratch[:], page)
	if err := fn(page); err != nil {
		copy(page, t.scratch[:])
		return err
	}
	segs := wal.Diff(t.scratch[:], page)
	if len(segs) == 0 {
		return nil
	}
	if t.lastLSN == 0 {
		t.lastLSN = t.mgr.log.Append(&wal.Record{Type: wal.RecBegin, TxID: t.id})
	}
	lsn := t.mgr.log.Append(&wal.Record{
		Type: wal.RecUpdate, TxID: t.id, PrevLSN: t.lastLSN, Page: f.ID(), Segs: segs,
	})
	storage.SetPageLSN(page, lsn)
	f.MarkDirty()
	t.lastLSN = lsn
	t.mgr.crash("after-update-logged")
	return nil
}

// Savepoint returns a marker that RollbackTo can roll back to.
func (t *Txn) Savepoint() uint64 { return t.lastLSN }

// RollbackTo undoes every change made after savepoint sp, writing a CLR for
// each undone update so the undo itself is redone after a crash and never
// undone twice.
func (t *Txn) RollbackTo(sp uint64) error {
	_, err := t.rollbackTo(sp)
	return err
}

// rollbackTo implements RollbackTo and returns the number of updates undone
// (equal to the number of CLRs written).
func (t *Txn) rollbackTo(sp uint64) (int, error) {
	if t.done {
		return 0, ErrTxnDone
	}
	undone := 0
	lsn := t.lastLSN
	for lsn > sp {
		rec, err := t.mgr.log.Read(lsn)
		if err != nil {
			return undone, err
		}
		switch rec.Type {
		case wal.RecUpdate:
			if err := t.undo(rec); err != nil {
				return undone, err
			}
			undone++
			lsn = rec.PrevLSN
		case wal.RecCLR:
			lsn = rec.UndoNext
		case wal.RecBegin:
			lsn = 0
		default:
			return undone, fmt.Errorf("txn %d: unexpected %v record at lsn %d during undo", t.id, rec.Type, lsn)
		}
	}
	return undone, nil
}

func (t *Txn) undo(rec *wal.Record) error {
	f, err := t.mgr.pool.FetchForRedo(rec.Page)
	if err != nil {
		return err
	}
	defer t.mgr.pool.Unpin(f, true)
	clr := &wal.Record{Type: wal.RecCLR, TxID: t.id, PrevLSN: t.lastLSN, Page: rec.Page, UndoNext: rec.PrevLSN}
	for _, s := range rec.Segs {
		clr.Segs = append(clr.Segs, wal.Segment{Off: s.Off, After: s.Before})
	}
	lsn := t.mgr.log.Append(clr)
	wal.ApplyAfter(f.Data(), clr.Segs)
	storage.SetPageLSN(f.Data(), lsn)
	f.MarkDirty()
	t.lastLSN = lsn
	return nil
}

// Commit makes the transaction durable (if SyncCommit) and ends it. Locks
// are not released here: the caller releases them (after an optional
// checkpoint) with Manager.Locks.Release, which keeps locking strict.
func (t *Txn) Commit() error {
	if t.done {
		return ErrTxnDone
	}
	if t.lastLSN != 0 {
		lsn := t.mgr.log.Append(&wal.Record{Type: wal.RecCommit, TxID: t.id, PrevLSN: t.lastLSN})
		t.mgr.crash("before-commit-flush")
		if t.mgr.SyncCommit {
			if err := t.mgr.log.FlushTo(lsn); err != nil {
				// The outcome is unknown (the COMMIT record may or may not be
				// on disk). Stop the database rather than leave a zombie.
				t.finish()
				return t.mgr.setFatal(err)
			}
		}
		t.mgr.crash("after-commit-flush")
	}
	t.finish()
	return nil
}

// Abort rolls back every change and ends the transaction.
func (t *Txn) Abort() error {
	if t.done {
		return ErrTxnDone
	}
	if err := t.RollbackTo(0); err != nil {
		return err
	}
	if t.lastLSN != 0 {
		t.mgr.log.Append(&wal.Record{Type: wal.RecAbort, TxID: t.id, PrevLSN: t.lastLSN})
	}
	t.finish()
	return nil
}

func (t *Txn) finish() {
	t.done = true
	t.mgr.mu.Lock()
	delete(t.mgr.active, t.id)
	t.mgr.mu.Unlock()
}

// ErrActiveWriters is returned by Checkpoint while a transaction has
// uncommitted changes.
var ErrActiveWriters = errors.New("txn: cannot checkpoint with active writing transactions")

// Checkpoint takes a sharp checkpoint: it flushes all dirty pages and then
// truncates the log. It requires that no transaction has uncommitted writes,
// because undoing them would need the log records being discarded (BrickDB
// runs it while holding the exclusive database lock). For the same reason a
// single long transaction can grow the log without bound.
//
// Order: flush the log; record the log's end LSN in the meta page; flush and
// fsync every dirty page (meta included); then atomically replace the log
// with an empty one starting at that LSN. A crash before the replace leaves
// the old log, which redo replays harmlessly; after it, everything is in the
// data file. The meta page's LSN lets Open recreate a lost log without
// reusing LSNs already stamped on pages.
func (m *Manager) Checkpoint() error {
	if err := m.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	for _, t := range m.active {
		if t.lastLSN != 0 {
			m.mu.Unlock()
			return ErrActiveWriters
		}
	}
	next := m.nextID
	m.mu.Unlock()
	if err := m.log.Flush(); err != nil {
		return m.setFatal(err)
	}
	end := m.log.End()
	m.crash("checkpoint-before-flush-pages")
	meta, err := m.pool.Fetch(storage.MetaPage)
	if err != nil {
		return err
	}
	storage.SetMetaCheckpointLSN(meta.Data(), end)
	m.pool.Unpin(meta, true)
	if err := m.pool.FlushAll(); err != nil {
		return m.setFatal(err)
	}
	m.crash("checkpoint-after-flush-pages")
	if err := m.log.Truncate(next); err != nil {
		return m.setFatal(err)
	}
	return nil
}

// LogSize returns the current size of the log in bytes.
func (m *Manager) LogSize() uint64 { return m.log.Size() }

// RecoveryStats describes what crash recovery did.
type RecoveryStats struct {
	Records int // log records scanned
	Redone  int // page changes reapplied
	Losers  int // uncommitted transactions rolled back
	Undone  int // updates undone (CLRs written) while rolling back losers
}

// Recover brings the database to a consistent state after a crash:
//
//  1. Analysis: scan the log, find transactions without COMMIT/ABORT (losers).
//  2. Redo: repeat history by reapplying every UPDATE and CLR whose LSN is
//     newer than the target page's LSN.
//  3. Undo: roll back losers newest-first, writing CLRs.
//
// It finishes with a checkpoint so the log starts empty.
func (m *Manager) Recover() (RecoveryStats, error) {
	var st RecoveryStats
	lastLSN := map[uint64]uint64{}
	maxTx := uint64(0)
	// Analysis (streams the log; it is never held in memory whole).
	err := m.log.Scan(func(r *wal.Record) error {
		st.Records++
		maxTx = max(maxTx, r.TxID)
		switch r.Type {
		case wal.RecCommit, wal.RecAbort:
			delete(lastLSN, r.TxID)
		case wal.RecBegin, wal.RecUpdate, wal.RecCLR:
			lastLSN[r.TxID] = r.LSN
		}
		return nil
	})
	if err != nil {
		return st, err
	}
	m.mu.Lock()
	m.nextID = max(m.nextID, maxTx+1)
	m.mu.Unlock()

	// Redo: repeat history.
	err = m.log.Scan(func(r *wal.Record) error {
		if r.Type != wal.RecUpdate && r.Type != wal.RecCLR {
			return nil
		}
		f, err := m.pool.FetchForRedo(r.Page)
		if err != nil {
			return err
		}
		if storage.PageLSN(f.Data()) < r.LSN {
			wal.ApplyAfter(f.Data(), r.Segs)
			storage.SetPageLSN(f.Data(), r.LSN)
			f.MarkDirty()
			st.Redone++
		}
		m.pool.Unpin(f, false)
		return nil
	})
	if err != nil {
		return st, err
	}

	type loser struct{ id, last uint64 }
	var losers []loser
	for id, l := range lastLSN {
		losers = append(losers, loser{id, l})
	}
	// BrickDB allows one writer at a time, so at most one loser can have
	// changes; rolling back newest-first is still correct in general because
	// transactions never interleave writes on the same page.
	sort.Slice(losers, func(i, j int) bool { return losers[i].last > losers[j].last })
	for _, l := range losers {
		t := &Txn{mgr: m, id: l.id, lastLSN: l.last}
		n, err := t.rollbackTo(0)
		if err != nil {
			return st, err
		}
		st.Undone += n
		m.log.Append(&wal.Record{Type: wal.RecAbort, TxID: l.id, PrevLSN: t.lastLSN})
		st.Losers++
	}
	if err := m.log.Flush(); err != nil {
		return st, err
	}
	return st, m.Checkpoint()
}
