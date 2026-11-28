package engine

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/kishorep26/brickdb/txn"
	"github.com/kishorep26/brickdb/vfs"
	"github.com/kishorep26/brickdb/wal"
)

func queryRows(t *testing.T, db *DB, q string) string {
	t.Helper()
	return render(mustExec(t, db.NewSession(), q))
}

// Regression: after a clean shutdown the WAL is empty, so losing it (or
// restoring only the .db file) used to make the next log restart at LSN 1.
// Page LSNs were higher, so redo skipped every change and committed data was
// silently lost after a crash. The meta page now records the checkpoint LSN
// and the log restarts from there.
func TestWALDeletedAfterCleanClose(t *testing.T) {
	fs := vfs.NewPowerLoss(1)
	db, err := Open("c.db", &Options{FS: fs})
	if err != nil {
		t.Fatal(err)
	}
	s := db.NewSession()
	mustExec(t, s, "create table acct (id int primary key, bal int)")
	for i := 0; i < 200; i++ {
		mustExec(t, s, fmt.Sprintf("insert into acct values (%d, 100)", i))
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := fs.Remove("c.db.wal"); err != nil {
		t.Fatal(err)
	}
	_ = fs.SyncDir("c.db.wal")
	db, err = Open("c.db", &Options{FS: fs})
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db.NewSession(), "begin; update acct set bal = bal - 50 where id = 1; "+
		"update acct set bal = bal + 50 where id = 2; insert into acct values (1000, 7); commit")
	fs.Crash(vfs.CrashSyncedOnly) // the commit was fsynced; data pages were not
	db, err = Open("c.db", &Options{FS: fs})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if got := queryRows(t, db, "select id, bal from acct where id in (1, 2, 1000) order by id"); got != "1|50\n2|150\n1000|7" {
		t.Fatalf("committed data lost after recreating the WAL: %q (recovery %+v)", got, db.RecoveryStats())
	}
	if err := db.CheckIntegrity(); err != nil {
		t.Fatal(err)
	}
}

func TestForeignWALRejected(t *testing.T) {
	fs := vfs.NewMem()
	for _, name := range []string{"a.db", "b.db"} {
		db, err := Open(name, &Options{FS: fs})
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := fs.Rename("b.db.wal", "a.db.wal"); err != nil {
		t.Fatal(err)
	}
	if _, err := Open("a.db", &Options{FS: fs}); !errors.Is(err, wal.ErrWrongDatabase) {
		t.Fatalf("want ErrWrongDatabase, got %v", err)
	}
}

func TestBootstrapIsAtomic(t *testing.T) {
	fs := vfs.NewPowerLoss(2)
	fs.Freeze(3) // power fails part-way through creating the database
	if db, err := Open("n.db", &Options{FS: fs}); err == nil {
		_ = db
	}
	fs.Crash(vfs.CrashRandom)
	// Either the database does not exist yet or it is complete; both open.
	db, err := Open("n.db", &Options{FS: fs})
	if err != nil {
		t.Fatalf("database unusable after a crash during creation: %v", err)
	}
	mustExec(t, db.NewSession(), "create table t (x int); insert into t values (1)")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

// Regression: a failed WAL fsync at COMMIT used to leave a zombie
// transaction (visible row, checkpoint impossible, made durable by the next
// commit, error swallowed by Close). Now the database stops.
func TestCommitFsyncFailureStopsDatabase(t *testing.T) {
	fs := vfs.NewPowerLoss(3)
	fail := false
	fs.FailSync(func(name string) error {
		if fail && strings.HasSuffix(name, ".wal") {
			fail = false // a retry would succeed -- it must not be attempted
			return errors.New("injected EIO on fsync")
		}
		return nil
	})
	db, err := Open("b.db", &Options{FS: fs})
	if err != nil {
		t.Fatal(err)
	}
	s := db.NewSession()
	mustExec(t, s, "create table t (id int primary key)")
	fail = true
	if _, err := s.Exec("insert into t values (1)"); !errors.Is(err, txn.ErrFailed) {
		t.Fatalf("commit: want ErrFailed, got %v", err)
	}
	for _, q := range []string{"select id from t", "insert into t values (2)", "checkpoint", "begin"} {
		if _, err := db.NewSession().Exec(q); !errors.Is(err, txn.ErrFailed) {
			t.Fatalf("%s after failure: want ErrFailed, got %v", q, err)
		}
	}
	if err := db.Close(); !errors.Is(err, txn.ErrFailed) {
		t.Fatalf("Close must report the failure, got %v", err)
	}
	fs.Crash(vfs.CrashSyncedOnly)
	db, err = Open("b.db", &Options{FS: fs})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if got := queryRows(t, db, "select count(*) from t"); got != "0" {
		t.Fatalf("unacknowledged row survived: %s", got)
	}
	if err := db.CheckIntegrity(); err != nil {
		t.Fatal(err)
	}
	mustExec(t, db.NewSession(), "insert into t values (2)")
}

// TestPowerLossRandomized drives random transactions against the power-loss
// file system, cuts power at a random moment, discards unsynced writes
// (keeping none, all, or a random subset with torn WAL writes), recovers,
// and checks the table equals the last acknowledged committed state -- or
// that plus the one commit that was in flight when power failed. Several
// crash cycles run per seed. BRICKDB_POWERLOSS_SEEDS overrides the number
// of seeds (default 40, or 10 under -race).
//
// The test is sensitive to write-ordering bugs: building with
// -tags brickdb_nowalrule (data pages written without flushing the WAL
// first) makes it fail within a few seeds; see docs/recovery.md.
func TestPowerLossRandomized(t *testing.T) {
	seeds := 40
	if raceEnabled {
		seeds = 10 // the race detector makes each seed ~10x slower
	}
	if v, err := strconv.Atoi(os.Getenv("BRICKDB_POWERLOSS_SEEDS")); err == nil {
		seeds = v
	}
	if testing.Short() {
		seeds = 5
	}
	for seed := 1; seed <= seeds; seed++ {
		if !t.Run(fmt.Sprint("seed", seed), func(t *testing.T) { powerLossSeed(t, int64(seed)) }) {
			return
		}
	}
}

func snapshot(t *testing.T, db *DB) map[int]int {
	t.Helper()
	rs, err := db.NewSession().Exec("select k, v from kv")
	if err != nil {
		t.Fatal(err)
	}
	out := map[int]int{}
	for _, r := range rs[0].Rows {
		out[int(r[0].I)] = int(r[1].I)
	}
	return out
}

func sameMap(a, b map[int]int) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || w != v {
			return false
		}
	}
	return true
}

func describeDiff(got, want map[int]int) string {
	var d []string
	for k, v := range want {
		if w, ok := got[k]; !ok {
			d = append(d, fmt.Sprintf("missing %d", k))
		} else if w != v {
			d = append(d, fmt.Sprintf("%d=%d want %d", k, w, v))
		}
	}
	for k := range got {
		if _, ok := want[k]; !ok {
			d = append(d, fmt.Sprintf("extra %d", k))
		}
	}
	sort.Strings(d)
	if len(d) > 8 {
		d = append(d[:8], "...")
	}
	return strings.Join(d, ", ")
}

func powerLossSeed(t *testing.T, seed int64) {
	rng := rand.New(rand.NewSource(seed))
	fs := vfs.NewPowerLoss(seed)
	opts := &Options{FS: fs, PoolFrames: 12, CheckpointBytes: 48 << 10}
	db, err := Open("p.db", opts)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db.NewSession(), "create table kv (k int primary key, v int); create index kv_v on kv (v)")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	model := map[int]int{}
	for cycle := 0; cycle < 4; cycle++ {
		db, err := Open("p.db", opts)
		if err != nil {
			t.Fatalf("cycle %d open: %v", cycle, err)
		}
		s := db.NewSession()
		fs.Freeze(50 + rng.Intn(600))
		var inFlight map[int]int
		for n := 0; n < 150 && !fs.Frozen(); n++ {
			local := make(map[int]int, len(model))
			for k, v := range model {
				local[k] = v
			}
			var q strings.Builder
			q.WriteString("begin;")
			ops := 1 + rng.Intn(6)
			if rng.Intn(10) == 0 {
				ops = 150 + rng.Intn(150) // big transaction: forces steal mid-transaction
			}
			for i := 0; i < ops; i++ {
				k := rng.Intn(400)
				switch _, exists := local[k]; {
				case !exists:
					v := rng.Intn(1000)
					fmt.Fprintf(&q, "insert into kv values (%d, %d);", k, v)
					local[k] = v
				case rng.Intn(2) == 0:
					v := rng.Intn(1000)
					fmt.Fprintf(&q, "update kv set v = %d where k = %d;", v, k)
					local[k] = v
				default:
					fmt.Fprintf(&q, "delete from kv where k = %d;", k)
					delete(local, k)
				}
			}
			if rng.Intn(6) == 0 {
				q.WriteString("rollback")
				local = model
			} else {
				q.WriteString("commit")
			}
			if _, err := s.Exec(q.String()); err != nil {
				t.Fatalf("cycle %d: %v", cycle, err)
			}
			if fs.Frozen() {
				inFlight = local // power failed during this transaction
				break
			}
			model = local
		}
		if !fs.Frozen() && rng.Intn(2) == 0 {
			// leave an uncommitted transaction behind at the crash
			loser := db.NewSession()
			mustExec(t, loser, "begin")
			for i := 0; i < rng.Intn(200); i++ {
				_, _ = loser.Exec(fmt.Sprintf("update kv set v = -1 where k = %d", rng.Intn(400)))
			}
		}
		mode := vfs.CrashMode(rng.Intn(3))
		fs.Crash(mode)

		db, err = Open("p.db", opts)
		if err != nil {
			t.Fatalf("cycle %d (crash mode %d): reopen: %v", cycle, mode, err)
		}
		got := snapshot(t, db)
		switch {
		case sameMap(got, model):
		case inFlight != nil && sameMap(got, inFlight):
			model = inFlight
		default:
			t.Fatalf("cycle %d (crash mode %d): recovered state differs from the last acknowledged commit: %s",
				cycle, mode, describeDiff(got, model))
		}
		if err := db.CheckIntegrity(); err != nil {
			t.Fatalf("cycle %d: %v", cycle, err)
		}
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
