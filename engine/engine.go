// Package engine ties BrickDB's layers together: it opens the data file and
// WAL, runs crash recovery, and executes SQL statements for sessions with
// autocommit or explicit transactions.
package engine

import (
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/kishorep26/brickdb/dberr"

	"github.com/kishorep26/brickdb/btree"
	"github.com/kishorep26/brickdb/buffer"
	"github.com/kishorep26/brickdb/catalog"
	"github.com/kishorep26/brickdb/exec"
	"github.com/kishorep26/brickdb/heap"
	"github.com/kishorep26/brickdb/sql"
	"github.com/kishorep26/brickdb/storage"
	"github.com/kishorep26/brickdb/txn"
	"github.com/kishorep26/brickdb/types"
	"github.com/kishorep26/brickdb/vfs"
	"github.com/kishorep26/brickdb/wal"
)

// Options configures a database.
type Options struct {
	// FS is the file system (default: the OS). Path ":memory:" always uses
	// an in-memory file system.
	FS vfs.FS
	// PoolFrames is the buffer pool size in 4 KiB pages (default 1024 = 4 MiB).
	PoolFrames int
	// NoSyncCommit skips the fsync at commit. Committed transactions may be
	// lost on a crash, but the database still recovers to a consistent state.
	NoSyncCommit bool
	// CheckpointBytes triggers an automatic checkpoint when the WAL grows
	// beyond this size (default 32 MiB).
	CheckpointBytes uint64
	// LockTimeout bounds lock waits (default 5s).
	LockTimeout time.Duration
	// CrashHook is called at named points; used by the crash-test harness.
	CrashHook func(point string)
}

// DB is an open database.
type DB struct {
	opts     Options
	disk     *storage.DiskManager
	pool     *buffer.Pool
	log      *wal.Log
	mgr      *txn.Manager
	cat      *catalog.Catalog
	planner  *exec.Planner
	recovery txn.RecoveryStats
}

// Open opens (creating if necessary) the database stored at path; the WAL
// lives next to it at path + ".wal". Crash recovery runs before Open returns.
func Open(path string, opts *Options) (*DB, error) {
	var o Options
	if opts != nil {
		o = *opts
	}
	if path == ":memory:" {
		o.FS = vfs.NewMem()
	}
	if o.FS == nil {
		o.FS = vfs.OS{}
	}
	if o.PoolFrames == 0 {
		o.PoolFrames = 1024
	}
	if o.CheckpointBytes == 0 {
		o.CheckpointBytes = 32 << 20
	}
	walPath := path + ".wal"
	if err := bootstrapIfNeeded(o.FS, path, walPath); err != nil {
		return nil, fmt.Errorf("bootstrap: %w", err)
	}
	f, err := o.FS.OpenFile(path)
	if err != nil {
		return nil, err
	}
	disk, err := storage.NewDiskManager(f)
	if err != nil {
		return nil, err
	}
	pool := buffer.New(disk, o.PoolFrames)
	uuid, ckptLSN, err := catalog.ReadMeta(pool)
	if err != nil {
		return nil, err
	}
	log, err := wal.Open(o.FS, walPath, uuid, ckptLSN)
	if err != nil {
		return nil, err
	}
	mgr := txn.NewManager(log, pool)
	mgr.SyncCommit = !o.NoSyncCommit
	mgr.CrashHook = o.CrashHook
	if o.LockTimeout > 0 {
		mgr.Locks.Timeout = o.LockTimeout
	}
	stats, err := mgr.Recover()
	if err != nil {
		return nil, fmt.Errorf("recovery: %w", err)
	}
	cat, err := catalog.Load(pool)
	if err != nil {
		return nil, err
	}
	return &DB{
		opts: o, disk: disk, pool: pool, log: log, mgr: mgr, cat: cat,
		planner:  &exec.Planner{Pool: pool, Cat: cat},
		recovery: stats,
	}, nil
}

// bootstrapIfNeeded creates a new database atomically: it is formatted in a
// temporary file which is renamed into place (the rename syncs the
// directory), so a crash during creation never leaves a half-written data
// file under the real name.
func bootstrapIfNeeded(fs vfs.FS, path, walPath string) error {
	if fs.Exists(path) {
		f, err := fs.OpenFile(path)
		if err != nil {
			return err
		}
		size, err := f.Size()
		_ = f.Close()
		if err != nil || size > 0 {
			return err
		}
	}
	tmp := path + ".init"
	if fs.Exists(tmp) {
		if err := fs.Remove(tmp); err != nil {
			return err
		}
	}
	f, err := fs.OpenFile(tmp)
	if err != nil {
		return err
	}
	disk, err := storage.NewDiskManager(f)
	if err != nil {
		return err
	}
	var uuid [16]byte
	if _, err := rand.Read(uuid[:]); err != nil {
		return err
	}
	if err := catalog.Bootstrap(buffer.New(disk, 8), uuid); err != nil {
		return err
	}
	if err := disk.Close(); err != nil {
		return err
	}
	if err := fs.Rename(tmp, path); err != nil {
		return err
	}
	if fs.Exists(walPath) {
		// A WAL left over from a previous database at this path cannot belong
		// to the new one (its UUID would not match); remove it.
		if err := fs.Remove(walPath); err != nil {
			return err
		}
		return fs.SyncDir(walPath)
	}
	return nil
}

// Err reports whether the database has stopped after an I/O failure (see
// txn.ErrFailed). A stopped database rejects every statement.
func (db *DB) Err() error { return db.mgr.Err() }

// Warnings returns diagnostics produced while opening the database.
func (db *DB) Warnings() []string {
	if w := db.log.Warning(); w != "" {
		return []string{w}
	}
	return nil
}

// RecoveryStats reports what crash recovery did when the database opened.
func (db *DB) RecoveryStats() txn.RecoveryStats { return db.recovery }

// Stats returns buffer pool and I/O counters.
func (db *DB) Stats() string {
	st := db.pool.Stats()
	r, w := db.disk.Stats()
	return fmt.Sprintf("pages=%d pool_frames=%d hits=%d misses=%d evictions=%d page_reads=%d page_writes=%d wal_bytes=%d wal_bytes_since_open=%d wal_fsyncs=%d",
		db.disk.NumPages(), db.pool.Size(), st.Hits, st.Misses, st.Evictions, r, w, db.log.Size(), db.log.Appended(), db.log.Syncs())
}

// Close checkpoints and closes the database. Sessions must be closed first.
// If the database has stopped after an I/O failure, Close skips the
// checkpoint (nothing more may be written) and returns that failure.
func (db *DB) Close() error {
	if err := db.mgr.Err(); err != nil {
		_ = db.disk.Close()
		return err
	}
	err := db.mgr.Checkpoint()
	if errors.Is(err, txn.ErrActiveWriters) {
		err = nil // uncommitted work is rolled back by recovery on next open
	}
	return errors.Join(err, db.log.Close(), db.disk.Close())
}

// Result is the outcome of one statement.
type Result struct {
	Columns []string
	// Types holds each column's static type when known (types.Null if not).
	Types []types.Type
	Rows  [][]types.Value // nil when the rows were streamed to a RowSink
	// Tag is the PostgreSQL-style command tag, e.g. "INSERT 0 3".
	Tag string
}

// RowSink receives a query's rows as they are produced (see ExecStream).
type RowSink interface {
	Columns(names []string, types []types.Type) error
	Row(row []types.Value) error
}

// Session executes statements; it holds at most one open transaction. A
// session must not be used concurrently, but many sessions may run at once.
type Session struct {
	db   *DB
	tx   *txn.Txn
	sink RowSink
}

// ExecStream executes one statement; if it is a SELECT, its rows are passed
// to sink one at a time instead of being collected in the Result. (Sort,
// hash aggregation and hash-join build sides still materialize internally.)
func (s *Session) ExecStream(st sql.Statement, sink RowSink) (*Result, error) {
	s.sink = sink
	defer func() { s.sink = nil }()
	return s.ExecStmt(st)
}

// NewSession creates a session.
func (db *DB) NewSession() *Session { return &Session{db: db} }

// InTransaction reports whether an explicit transaction is open.
func (s *Session) InTransaction() bool { return s.tx != nil }

// Close rolls back any open transaction.
func (s *Session) Close() error {
	if s.tx == nil {
		return nil
	}
	return s.endTx(false)
}

// Exec parses and executes one or more statements. It stops at the first
// error, returning the results of the statements that succeeded.
func (s *Session) Exec(query string) ([]*Result, error) {
	stmts, err := sql.ParseAll(query)
	if err != nil {
		return nil, err
	}
	var out []*Result
	for _, st := range stmts {
		r, err := s.ExecStmt(st)
		if err != nil {
			return out, err
		}
		out = append(out, r)
	}
	return out, nil
}

// ErrDeadlockAborted is returned when a lock upgrade deadlock forced the
// session's transaction to roll back.
var ErrDeadlockAborted = errors.New("deadlock detected: transaction rolled back")

func (s *Session) endTx(commit bool) error {
	t := s.tx
	s.tx = nil
	defer s.db.mgr.Locks.Release(t.ID())
	if !commit {
		wrote := t.Wrote()
		err := t.Abort()
		if wrote {
			err = errors.Join(err, s.db.cat.Reload())
		}
		return err
	}
	exclusive := s.db.mgr.Locks.Held(t.ID()) == txn.Exclusive
	if err := t.Commit(); err != nil {
		return err
	}
	// Checkpoint while still holding the exclusive lock, so no other
	// transaction can be writing.
	if exclusive && s.db.mgr.LogSize() > s.db.opts.CheckpointBytes {
		return s.db.mgr.Checkpoint()
	}
	return nil
}

func lockMode(st sql.Statement) txn.Mode {
	switch st.(type) {
	case *sql.Select, *sql.Explain, *sql.ShowTables, *sql.ShowCluster:
		return txn.Shared
	}
	return txn.Exclusive
}

// ExecStmt executes one parsed statement. Each statement is atomic: if it
// fails, its partial effects are rolled back (via a savepoint) and an
// explicit transaction stays open.
func (s *Session) ExecStmt(st sql.Statement) (*Result, error) {
	if err := s.db.mgr.Err(); err != nil {
		if s.tx != nil {
			t := s.tx
			s.tx = nil
			s.db.mgr.Locks.Release(t.ID())
		}
		return nil, err
	}
	switch st.(type) {
	case *sql.Begin:
		if s.tx != nil {
			return nil, dberr.New(dberr.ActiveTransaction, "there is already a transaction in progress")
		}
		s.tx = s.db.mgr.Begin()
		return &Result{Tag: "BEGIN"}, nil
	case *sql.Commit:
		if s.tx == nil {
			return nil, dberr.New(dberr.NoActiveTransaction, "there is no transaction in progress")
		}
		return &Result{Tag: "COMMIT"}, s.endTx(true)
	case *sql.Rollback:
		if s.tx == nil {
			return nil, dberr.New(dberr.NoActiveTransaction, "there is no transaction in progress")
		}
		return &Result{Tag: "ROLLBACK"}, s.endTx(false)
	case *sql.Checkpoint:
		if s.tx != nil {
			return nil, dberr.New(dberr.ActiveTransaction, "CHECKPOINT cannot run inside a transaction")
		}
	}

	auto := s.tx == nil
	if auto {
		s.tx = s.db.mgr.Begin()
	}
	t := s.tx
	if err := s.db.mgr.Locks.Lock(t.ID(), lockMode(st)); err != nil {
		if auto || errors.Is(err, txn.ErrDeadlock) {
			_ = s.endTx(false)
			if !auto {
				return nil, ErrDeadlockAborted
			}
		}
		return nil, err
	}
	sp := t.Savepoint()
	res, err := s.run(st, t)
	if err != nil {
		if t.Savepoint() != sp {
			if rbErr := t.RollbackTo(sp); rbErr != nil {
				return nil, errors.Join(err, rbErr)
			}
			if rlErr := s.db.cat.Reload(); rlErr != nil {
				return nil, errors.Join(err, rlErr)
			}
		}
		if auto {
			_ = s.endTx(false)
		}
		return nil, err
	}
	if auto {
		if err := s.endTx(true); err != nil {
			return nil, err
		}
	}
	return res, nil
}

func (s *Session) run(st sql.Statement, t *txn.Txn) (*Result, error) {
	db := s.db
	switch st := st.(type) {
	case *sql.Select:
		op, err := db.planner.PlanSelect(st)
		if err != nil {
			return nil, err
		}
		res := &Result{}
		for _, c := range op.Columns() {
			res.Columns = append(res.Columns, c.Name)
			res.Types = append(res.Types, c.Type)
		}
		if s.sink == nil {
			rows, err := exec.Run(op)
			if err != nil {
				return nil, err
			}
			res.Rows, res.Tag = rows, fmt.Sprintf("SELECT %d", len(rows))
			return res, nil
		}
		if err := s.sink.Columns(res.Columns, res.Types); err != nil {
			return nil, err
		}
		if err := op.Open(); err != nil {
			return nil, err
		}
		defer op.Close()
		n := 0
		for {
			row, ok, err := op.Next()
			if err != nil {
				return nil, err
			}
			if !ok {
				break
			}
			if err := s.sink.Row(row); err != nil {
				return nil, err
			}
			n++
		}
		res.Tag = fmt.Sprintf("SELECT %d", n)
		return res, nil
	case *sql.Explain:
		lines, err := s.explain(st.Stmt)
		if err != nil {
			return nil, err
		}
		res := &Result{Columns: []string{"QUERY PLAN"}, Tag: "EXPLAIN"}
		for _, l := range lines {
			res.Rows = append(res.Rows, []types.Value{types.NewText(l)})
		}
		return res, nil
	case *sql.ShowTables:
		res := &Result{Columns: []string{"table_name"}}
		for _, tb := range db.cat.Tables() {
			res.Rows = append(res.Rows, []types.Value{types.NewText(tb.Name)})
		}
		res.Tag = fmt.Sprintf("SELECT %d", len(res.Rows))
		return res, nil
	case *sql.CreateTable:
		return s.createTable(st, t)
	case *sql.CreateIndex:
		tb, ok := db.cat.Table(st.Table)
		if !ok {
			return nil, dberr.New(dberr.UndefinedTable, "table %q does not exist", st.Table)
		}
		return &Result{Tag: "CREATE INDEX"}, s.createIndex(t, tb, st.Name, st.Column, st.Unique, false)
	case *sql.DropTable:
		if _, ok := db.cat.Table(st.Name); !ok && st.IfExists {
			return &Result{Tag: "DROP TABLE"}, nil
		}
		return &Result{Tag: "DROP TABLE"}, db.cat.DropTable(t, st.Name)
	case *sql.Insert:
		n, err := s.insert(st, t)
		return &Result{Tag: fmt.Sprintf("INSERT 0 %d", n)}, err
	case *sql.Update:
		n, err := s.update(st, t)
		return &Result{Tag: fmt.Sprintf("UPDATE %d", n)}, err
	case *sql.Delete:
		n, err := s.delete(st, t)
		return &Result{Tag: fmt.Sprintf("DELETE %d", n)}, err
	case *sql.Checkpoint:
		return &Result{Tag: "CHECKPOINT"}, db.mgr.Checkpoint()
	case *sql.ShowCluster:
		return nil, dberr.New(dberr.FeatureNotSupported, "this server is not part of a cluster")
	}
	return nil, dberr.New(dberr.FeatureNotSupported, "unsupported statement: %s", st.String())
}

func (s *Session) explain(st sql.Statement) ([]string, error) {
	switch st := st.(type) {
	case *sql.Select:
		op, err := s.db.planner.PlanSelect(st)
		if err != nil {
			return nil, err
		}
		return exec.Explain(op), nil
	case *sql.Update, *sql.Delete:
		var table string
		var where sql.Expr
		verb := "Update"
		if u, ok := st.(*sql.Update); ok {
			table, where = u.Table, u.Where
		} else {
			d := st.(*sql.Delete)
			table, where, verb = d.Table, d.Where, "Delete"
		}
		tb, ok := s.db.cat.Table(table)
		if !ok {
			return nil, dberr.New(dberr.UndefinedTable, "table %q does not exist", table)
		}
		op, err := s.db.planner.PlanAccess(tb, where)
		if err != nil {
			return nil, err
		}
		lines := exec.Explain(op)
		for i := range lines {
			lines[i] = "  -> " + lines[i]
		}
		return append([]string{verb + " " + table}, lines...), nil
	}
	return nil, dberr.New(dberr.FeatureNotSupported, "EXPLAIN supports SELECT, UPDATE and DELETE")
}

func (s *Session) createTable(st *sql.CreateTable, t *txn.Txn) (*Result, error) {
	res := &Result{Tag: "CREATE TABLE"}
	if _, exists := s.db.cat.Table(st.Name); exists {
		if st.IfNotExists {
			return res, nil
		}
		return nil, dberr.New(dberr.DuplicateObject, "table %q already exists", st.Name)
	}
	var cols []catalog.Column
	seen := map[string]bool{}
	for _, c := range st.Columns {
		if seen[c.Name] {
			return nil, dberr.New(dberr.DuplicateColumn, "column %q specified more than once", c.Name)
		}
		seen[c.Name] = true
		cols = append(cols, catalog.Column{Name: c.Name, Type: c.Type, NotNull: c.NotNull})
	}
	tb, err := s.db.cat.CreateTable(t, st.Name, cols)
	if err != nil {
		return nil, err
	}
	for _, c := range st.Columns {
		switch {
		case c.PrimaryKey:
			err = s.createIndex(t, tb, st.Name+"_pkey", c.Name, true, true)
		case c.Unique:
			err = s.createIndex(t, tb, st.Name+"_"+c.Name+"_key", c.Name, true, false)
		}
		if err != nil {
			return nil, err
		}
	}
	return res, nil
}

func (s *Session) createIndex(t *txn.Txn, tb *catalog.Table, name, column string, unique, primary bool) error {
	col := tb.ColumnIndex(column)
	if col < 0 {
		return dberr.New(dberr.UndefinedColumn, "column %q does not exist in table %q", column, tb.Name)
	}
	ix := &catalog.Index{Name: name, Column: column, Col: col, Unique: unique, Primary: primary}
	tree, err := s.db.cat.AddIndex(t, tb, ix)
	if err != nil {
		return err
	}
	sc := heap.Open(s.db.pool, tb.Heap).Scan()
	for {
		rid, tup, ok, err := sc.Next()
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		row, err := types.DecodeRow(tup)
		if err != nil {
			return err
		}
		if err := s.indexInsert(t, tb, ix, tree, row[col], rid); err != nil {
			if dberr.Is(err, dberr.UniqueViolation) {
				return fmt.Errorf("could not create unique index %q: %w", name, err)
			}
			return err
		}
	}
}

// indexInsert adds a row's key to an index, enforcing uniqueness.
func (s *Session) indexInsert(t *txn.Txn, tb *catalog.Table, ix *catalog.Index, tree *btree.Tree, v types.Value, rid heap.RID) error {
	if ix.Unique && !v.IsNull() {
		prefix := types.EncodeKey(v)
		it, err := tree.Seek(prefix)
		if err != nil {
			return err
		}
		k, _, ok, err := it.Next()
		if err != nil {
			return err
		}
		if ok && len(k) == len(prefix)+6 && string(k[:len(prefix)]) == string(prefix) {
			return dberr.New(dberr.UniqueViolation, "duplicate key value violates unique constraint %q: %s=%s", ix.Name, ix.Column, v.SQL())
		}
	}
	err := tree.Insert(t, exec.IndexKey(v, rid), nil)
	if errors.Is(err, btree.ErrKeyTooLarge) {
		return dberr.New(dberr.ProgramLimitExceeded, "value too large for index %q on %s.%s: index keys hold at most %d bytes "+
			"of encoded value (TEXT values up to %d bytes without NUL characters)",
			ix.Name, tb.Name, ix.Column, btree.MaxKeySize-ridKeySuffix, btree.MaxKeySize-ridKeySuffix-3)
	}
	return err
}

// ridKeySuffix is the RID appended to every index key.
const ridKeySuffix = 6

// checkRow coerces values to column types and enforces NOT NULL.
func checkRow(tb *catalog.Table, row []types.Value) error {
	for i, c := range tb.Columns {
		v, err := types.Coerce(row[i], c.Type)
		if err != nil {
			return fmt.Errorf("column %q: %w", c.Name, err)
		}
		if v.IsNull() && c.NotNull {
			return dberr.New(dberr.NotNullViolation, "null value in column %q violates not-null constraint", c.Name)
		}
		row[i] = v
	}
	return nil
}

func (s *Session) insertRow(t *txn.Txn, tb *catalog.Table, row []types.Value) error {
	if err := checkRow(tb, row); err != nil {
		return err
	}
	rid, err := heap.Open(s.db.pool, tb.Heap).Insert(t, types.EncodeRow(row))
	if err != nil {
		return err
	}
	for _, ix := range tb.Indexes {
		if err := s.indexInsert(t, tb, ix, btree.Open(s.db.pool, ix.Root), row[ix.Col], rid); err != nil {
			return err
		}
	}
	return nil
}

func (s *Session) insert(st *sql.Insert, t *txn.Txn) (int, error) {
	tb, ok := s.db.cat.Table(st.Table)
	if !ok {
		return 0, dberr.New(dberr.UndefinedTable, "table %q does not exist", st.Table)
	}
	positions := make([]int, 0, len(tb.Columns))
	if len(st.Columns) == 0 {
		for i := range tb.Columns {
			positions = append(positions, i)
		}
	} else {
		seen := map[int]bool{}
		for _, c := range st.Columns {
			i := tb.ColumnIndex(c)
			if i < 0 {
				return 0, dberr.New(dberr.UndefinedTable, "column %q of table %q does not exist", c, tb.Name)
			}
			if seen[i] {
				return 0, dberr.New(dberr.DuplicateColumn, "column %q specified more than once", c)
			}
			seen[i] = true
			positions = append(positions, i)
		}
	}
	for n, exprs := range st.Rows {
		if len(exprs) != len(positions) {
			return n, dberr.New(dberr.SyntaxError, "INSERT has %d expressions but %d target columns", len(exprs), len(positions))
		}
		row := make([]types.Value, len(tb.Columns))
		for i, e := range exprs {
			v, err := exec.EvalConst(e)
			if err != nil {
				return n, err
			}
			row[positions[i]] = v
		}
		if err := s.insertRow(t, tb, row); err != nil {
			return n, err
		}
	}
	return len(st.Rows), nil
}

type target struct {
	rid heap.RID
	row []types.Value
}

// collect materializes the rows matched by a WHERE clause before modifying
// anything, which avoids the Halloween problem.
func (s *Session) collect(tb *catalog.Table, where sql.Expr) ([]target, error) {
	op, err := s.db.planner.PlanAccess(tb, where)
	if err != nil {
		return nil, err
	}
	if err := op.Open(); err != nil {
		return nil, err
	}
	defer op.Close()
	var out []target
	for {
		row, ok, err := op.Next()
		if err != nil {
			return nil, err
		}
		if !ok {
			return out, nil
		}
		out = append(out, target{op.CurrentRID(), row})
	}
}

func (s *Session) update(st *sql.Update, t *txn.Txn) (int, error) {
	tb, ok := s.db.cat.Table(st.Table)
	if !ok {
		return 0, dberr.New(dberr.UndefinedTable, "table %q does not exist", st.Table)
	}
	type setter struct {
		col int
		fn  func(exec.Row) (types.Value, error)
	}
	var sets []setter
	for _, a := range st.Sets {
		col := tb.ColumnIndex(a.Column)
		if col < 0 {
			return 0, dberr.New(dberr.UndefinedTable, "column %q of table %q does not exist", a.Column, tb.Name)
		}
		fn, err := exec.CompileRowExpr(a.Value, tb)
		if err != nil {
			return 0, err
		}
		sets = append(sets, setter{col, fn})
	}
	targets, err := s.collect(tb, st.Where)
	if err != nil {
		return 0, err
	}
	h := heap.Open(s.db.pool, tb.Heap)
	for _, tg := range targets {
		newRow := append([]types.Value(nil), tg.row...)
		for _, set := range sets {
			if newRow[set.col], err = set.fn(tg.row); err != nil {
				return 0, err
			}
		}
		if err := checkRow(tb, newRow); err != nil {
			return 0, err
		}
		var changed []*catalog.Index
		for _, ix := range tb.Indexes {
			if types.CompareNullsFirst(tg.row[ix.Col], newRow[ix.Col]) != 0 || tg.row[ix.Col].T != newRow[ix.Col].T {
				changed = append(changed, ix)
			}
		}
		newRID, err := h.Update(t, tg.rid, types.EncodeRow(newRow))
		if err != nil {
			return 0, err
		}
		if newRID != tg.rid {
			changed = tb.Indexes // the row moved: every index entry must be re-keyed
		}
		for _, ix := range changed {
			tree := btree.Open(s.db.pool, ix.Root)
			if _, err := tree.Delete(t, exec.IndexKey(tg.row[ix.Col], tg.rid)); err != nil {
				return 0, err
			}
		}
		for _, ix := range changed {
			if err := s.indexInsert(t, tb, ix, btree.Open(s.db.pool, ix.Root), newRow[ix.Col], newRID); err != nil {
				return 0, err
			}
		}
	}
	return len(targets), nil
}

func (s *Session) delete(st *sql.Delete, t *txn.Txn) (int, error) {
	tb, ok := s.db.cat.Table(st.Table)
	if !ok {
		return 0, dberr.New(dberr.UndefinedTable, "table %q does not exist", st.Table)
	}
	targets, err := s.collect(tb, st.Where)
	if err != nil {
		return 0, err
	}
	h := heap.Open(s.db.pool, tb.Heap)
	for _, tg := range targets {
		for _, ix := range tb.Indexes {
			if _, err := btree.Open(s.db.pool, ix.Root).Delete(t, exec.IndexKey(tg.row[ix.Col], tg.rid)); err != nil {
				return 0, err
			}
		}
		if err := h.Delete(t, tg.rid); err != nil {
			return 0, err
		}
	}
	return len(targets), nil
}

// CheckIntegrity verifies every B+tree's invariants and that each index
// contains exactly one entry per row. Used by tests and the crash harness.
func (db *DB) CheckIntegrity() error {
	for _, tb := range db.cat.Tables() {
		sc := heap.Open(db.pool, tb.Heap).Scan()
		var all []target
		for {
			rid, tup, ok, err := sc.Next()
			if err != nil {
				return err
			}
			if !ok {
				break
			}
			row, err := types.DecodeRow(tup)
			if err != nil {
				return fmt.Errorf("%s: row %v: %w", tb.Name, rid, err)
			}
			all = append(all, target{rid, row})
		}
		for _, ix := range tb.Indexes {
			tree := btree.Open(db.pool, ix.Root)
			n, err := tree.Check()
			if err != nil {
				return fmt.Errorf("index %s: %w", ix.Name, err)
			}
			if n != len(all) {
				return fmt.Errorf("index %s has %d entries, table %s has %d rows", ix.Name, n, tb.Name, len(all))
			}
			for _, tg := range all {
				if _, ok, err := tree.Get(exec.IndexKey(tg.row[ix.Col], tg.rid)); err != nil || !ok {
					return fmt.Errorf("index %s missing entry for row %v", ix.Name, tg.rid)
				}
			}
		}
	}
	return nil
}

// Describe returns a human-readable description of a table's columns and
// indexes (used by the REPL's \d command).
func (db *DB) Describe(name string) (string, error) {
	t := db.mgr.Begin()
	defer func() { _ = t.Commit(); db.mgr.Locks.Release(t.ID()) }()
	if err := db.mgr.Locks.Lock(t.ID(), txn.Shared); err != nil {
		return "", err
	}
	tb, ok := db.cat.Table(name)
	if !ok {
		return "", dberr.New(dberr.UndefinedTable, "table %q does not exist", name)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Table %q (heap starts at page %d)\n", tb.Name, tb.Heap)
	for _, c := range tb.Columns {
		null := ""
		if c.NotNull {
			null = " NOT NULL"
		}
		fmt.Fprintf(&b, "  %-20s %s%s\n", c.Name, c.Type, null)
	}
	if len(tb.Indexes) > 0 {
		b.WriteString("Indexes:\n")
		for _, ix := range tb.Indexes {
			kind := "btree"
			switch {
			case ix.Primary:
				kind = "PRIMARY KEY, btree"
			case ix.Unique:
				kind = "UNIQUE, btree"
			}
			fmt.Fprintf(&b, "  %s %s (%s) root page %d\n", ix.Name, kind, ix.Column, ix.Root)
		}
	}
	return b.String(), nil
}
