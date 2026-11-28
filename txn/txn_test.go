package txn

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/kishorep26/brickdb/btree"
	"github.com/kishorep26/brickdb/buffer"
	"github.com/kishorep26/brickdb/storage"
	"github.com/kishorep26/brickdb/vfs"
	"github.com/kishorep26/brickdb/wal"
)

// env is a database "process": a log, disk manager, pool and manager over a
// shared in-memory file system. Dropping an env without flushing simulates a
// crash: unflushed log records and dirty pages are lost.
type env struct {
	fs   *vfs.Mem
	log  *wal.Log
	pool *buffer.Pool
	mgr  *Manager
}

func open(t *testing.T, fs *vfs.Mem, frames int) *env {
	t.Helper()
	l, err := wal.Open(fs, "wal", [16]byte{7}, 0)
	if err != nil {
		t.Fatal(err)
	}
	f, _ := fs.OpenFile("data")
	d, _ := storage.NewDiskManager(f)
	if d.NumPages() == 0 {
		d.AllocatePage() // meta page
	}
	pool := buffer.New(d, frames)
	return &env{fs: fs, log: l, pool: pool, mgr: NewManager(l, pool)}
}

func key(i int) []byte {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], uint64(i))
	return b[:]
}

func contents(t *testing.T, tr *btree.Tree) map[int]string {
	t.Helper()
	if _, err := tr.Check(); err != nil {
		t.Fatalf("tree invariant: %v", err)
	}
	out := map[int]string{}
	it, err := tr.Seek(nil)
	if err != nil {
		t.Fatal(err)
	}
	for {
		k, v, ok, err := it.Next()
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			return out
		}
		out[int(binary.BigEndian.Uint64(k))] = string(v)
	}
}

func equal(a, b map[int]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

func TestCommitAbortSavepoint(t *testing.T) {
	e := open(t, vfs.NewMem(), 16)
	setup := e.mgr.Begin()
	tr, err := btree.Create(e.pool, setup)
	if err != nil {
		t.Fatal(err)
	}
	model := map[int]string{}
	for i := 0; i < 3000; i++ {
		if err := tr.Insert(setup, key(i), []byte("v")); err != nil {
			t.Fatal(err)
		}
		model[i] = "v"
	}
	if err := setup.Commit(); err != nil {
		t.Fatal(err)
	}

	// A transaction that inserts and deletes enough to split and merge pages,
	// then aborts, must leave the tree exactly as it was.
	tx := e.mgr.Begin()
	for i := 3000; i < 6000; i++ {
		_ = tr.Insert(tx, key(i), []byte("x"))
	}
	for i := 0; i < 2500; i++ {
		_, _ = tr.Delete(tx, key(i))
	}
	if err := tx.Abort(); err != nil {
		t.Fatal(err)
	}
	if !equal(contents(t, tr), model) {
		t.Fatal("abort did not restore the tree")
	}
	if !errors.Is(tx.Commit(), ErrTxnDone) {
		t.Fatal("commit after abort should fail")
	}

	// Savepoint: keep the first batch, roll back the second.
	tx = e.mgr.Begin()
	for i := 10000; i < 10100; i++ {
		_ = tr.Insert(tx, key(i), []byte("a"))
		model[i] = "a"
	}
	sp := tx.Savepoint()
	for i := 0; i < 1000; i++ {
		_, _ = tr.Delete(tx, key(i))
	}
	if err := tx.RollbackTo(sp); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if !equal(contents(t, tr), model) {
		t.Fatal("savepoint rollback wrong")
	}
	if e.pool.PinnedCount() != 0 {
		t.Fatal("pin leak")
	}
}

// TestCrashRecovery runs random committed transactions plus one in-flight
// transaction with a tiny buffer pool (so dirty, uncommitted pages are stolen
// to disk), "crashes" by discarding all in-memory state, recovers, and checks
// that exactly the committed data survives. Recovery is then interrupted and
// rerun to check it is idempotent.
func TestCrashRecovery(t *testing.T) {
	for seed := int64(1); seed <= 4; seed++ {
		t.Run(fmt.Sprint("seed", seed), func(t *testing.T) {
			rng := rand.New(rand.NewSource(seed))
			fs := vfs.NewMem()
			e := open(t, fs, 8)
			boot := e.mgr.Begin()
			tr, _ := btree.Create(e.pool, boot)
			_ = boot.Commit()
			root := tr.Root()
			model := map[int]string{}
			for txn := 0; txn < 30; txn++ {
				tx := e.mgr.Begin()
				local := map[int]string{}
				for k, v := range model {
					local[k] = v
				}
				for op := 0; op < 200; op++ {
					k := rng.Intn(3000)
					if rng.Intn(3) == 0 {
						if ok, _ := tr.Delete(tx, key(k)); ok {
							delete(local, k)
						}
					} else {
						v := fmt.Sprintf("t%d-%d", txn, op)
						if err := tr.Put(tx, key(k), []byte(v)); err != nil {
							t.Fatal(err)
						}
						local[k] = v
					}
				}
				if rng.Intn(4) == 0 {
					_ = tx.Abort()
				} else {
					_ = tx.Commit()
					model = local
				}
				if txn == 15 {
					if err := e.mgr.Checkpoint(); err != nil {
						t.Fatal(err)
					}
				}
			}
			// In-flight loser: many changes, some pages already on disk.
			loser := e.mgr.Begin()
			for op := 0; op < 1500; op++ {
				_ = tr.Put(loser, key(rng.Intn(5000)), []byte("LOSER"))
			}
			_ = e.log.FlushTo(loser.lastLSN - 1) // part of its log is durable

			// Crash 1: everything in memory is lost.
			e2 := open(t, fs, 8)
			crashed := errors.New("crash")
			e2.mgr.CrashHook = func(p string) {
				if p == "checkpoint-before-flush-pages" {
					panic(crashed)
				}
			}
			func() {
				defer func() {
					if r, _ := recover().(error); !errors.Is(r, crashed) {
						t.Fatalf("expected injected crash, got %v", r)
					}
				}()
				_, _ = e2.mgr.Recover()
			}()
			// Crash 2 in the middle of recovery: CLRs written so far are in the
			// log; recovery must not undo them twice.
			_ = e2.log.Flush()
			e3 := open(t, fs, 8)
			st, err := e3.mgr.Recover()
			if err != nil {
				t.Fatal(err)
			}
			got := contents(t, btree.Open(e3.pool, root))
			if !equal(got, model) {
				t.Fatalf("recovered %d keys, want %d (stats %+v)", len(got), len(model), st)
			}
			if e3.log.Size() != 0 {
				t.Fatal("log not truncated after recovery")
			}
		})
	}
}

func TestLockManager(t *testing.T) {
	lm := NewLockManager()
	lm.Timeout = 50 * time.Millisecond
	if err := lm.Lock(1, Shared); err != nil {
		t.Fatal(err)
	}
	if err := lm.Lock(2, Shared); err != nil {
		t.Fatal("shared locks should be compatible")
	}
	if err := lm.Lock(3, Exclusive); !errors.Is(err, ErrLockTimeout) {
		t.Fatalf("want timeout, got %v", err)
	}
	// Both readers try to upgrade: the second must fail fast with deadlock.
	done := make(chan error)
	go func() { done <- lm.Lock(1, Exclusive) }()
	time.Sleep(10 * time.Millisecond)
	if err := lm.Lock(2, Exclusive); !errors.Is(err, ErrDeadlock) {
		t.Fatalf("want deadlock, got %v", err)
	}
	lm.Release(2)
	if err := <-done; err != nil {
		t.Fatalf("upgrade after release: %v", err)
	}
	if lm.Held(1) != Exclusive {
		t.Fatal("upgrade not recorded")
	}
	if err := lm.Lock(4, Shared); !errors.Is(err, ErrLockTimeout) {
		t.Fatal("reader admitted while writer holds lock")
	}
	go func() {
		time.Sleep(10 * time.Millisecond)
		lm.Release(1)
	}()
	lm.Timeout = time.Second
	if err := lm.Lock(4, Exclusive); err != nil {
		t.Fatalf("waiting writer: %v", err)
	}
}
