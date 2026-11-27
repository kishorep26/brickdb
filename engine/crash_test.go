//go:build unix

package engine

import (
	"bufio"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The crash harness runs a workload in a child process (this same test
// binary, re-executed), kills it -- either with SIGKILL at a random moment or
// by exiting at an injected crash point inside the engine -- and then opens
// the database in the parent to check that recovery produced a consistent
// state:
//
//   - every batch the child reported as committed is fully present;
//   - every batch is all-or-nothing (atomicity);
//   - within a batch, all rows carry the same value, because each
//     transaction rewrites the whole previous batch;
//   - B+tree invariants hold and indexes match the heap exactly.
//
// Several crash/recover cycles run against the same database files.

const (
	crashEnvDB    = "BRICKDB_CRASH_DB"
	crashEnvPoint = "BRICKDB_CRASH_POINT"
	crashEnvAfter = "BRICKDB_CRASH_AFTER"
	crashEnvSteal = "BRICKDB_CRASH_STEAL"
	batchRows     = 25
)

// TestCrashChild is the child workload; it is skipped unless run by the
// harness.
func TestCrashChild(t *testing.T) {
	path := os.Getenv(crashEnvDB)
	if path == "" {
		t.Skip("crash harness child only")
	}
	opts := &Options{PoolFrames: 32, CheckpointBytes: 256 << 10}
	var db *DB
	if point := os.Getenv(crashEnvPoint); point != "" {
		after, _ := strconv.Atoi(os.Getenv(crashEnvAfter))
		hits := 0
		opts.CrashHook = func(p string) {
			if p == point {
				hits++
				if hits >= after {
					if os.Getenv(crashEnvSteal) != "" && db != nil {
						// Worst case for undo: the log and every dirty page of
						// the in-flight transaction reach disk before the crash.
						_ = db.log.Flush()
						_ = db.pool.FlushAll()
					}
					os.Exit(77) // die mid-operation: no deferred cleanup, no flushes
				}
			}
		}
	}
	var err error
	db, err = Open(path, opts)
	if err != nil {
		fmt.Println("OPEN-ERROR", err)
		os.Exit(2)
	}
	s := db.NewSession()
	if _, err := s.Exec("create table if not exists acct (id int primary key, batch int not null, v text)"); err != nil {
		fmt.Println("ERROR", err)
		os.Exit(2)
	}
	if _, err := s.Exec("create index if_batch on acct (batch)"); err != nil && !strings.Contains(err.Error(), "already exists") {
		fmt.Println("ERROR", err)
		os.Exit(2)
	}
	rs, err := s.Exec("select coalesce(max(batch), 0) from acct")
	if err != nil {
		fmt.Println("ERROR", err)
		os.Exit(2)
	}
	start := int(rs[0].Rows[0][0].I) + 1
	for b := start; ; b++ {
		var q strings.Builder
		q.WriteString("begin;")
		for i := 0; i < batchRows; i++ {
			fmt.Fprintf(&q, "insert into acct values (%d, %d, 'b%d-%s');", b*1000+i, b, b, strings.Repeat("x", (b*7+i)%60))
		}
		// rewrite the previous batch so undo has real work to do
		fmt.Fprintf(&q, "update acct set v = 'rewritten-by-%d' where batch = %d;", b, b-1)
		if b%5 == 0 {
			fmt.Fprintf(&q, "delete from acct where batch = %d and id %% 2 = 0;", b-3)
		}
		q.WriteString("commit")
		if _, err := s.Exec(q.String()); err != nil {
			fmt.Println("ERROR", err)
			os.Exit(2)
		}
		fmt.Printf("COMMITTED %d\n", b)
	}
}

type crashCase struct {
	point string // "" = SIGKILL after a random delay
	after int
	steal bool // flush log + dirty pages right before dying
}

func TestCrashRecoveryHarness(t *testing.T) {
	if testing.Short() {
		t.Skip("crash harness is slow")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "crash.db")
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	cases := []crashCase{
		{"", 0, false}, {"after-update-logged", 400, true}, {"before-commit-flush", 3, true},
		{"", 0, false}, {"after-commit-flush", 4, false}, {"checkpoint-after-flush-pages", 2, false},
		{"after-update-logged", 2500, false}, {"after-update-logged", 1700, true}, {"", 0, false},
		{"checkpoint-before-flush-pages", 3, false}, {"after-update-logged", 90, true}, {"", 0, false},
	}
	committed := map[int]bool{}
	for cycle, c := range cases {
		cmd := exec.Command(os.Args[0], "-test.run=^TestCrashChild$", "-test.count=1")
		cmd.Env = append(os.Environ(), crashEnvDB+"="+path)
		if c.point != "" {
			cmd.Env = append(cmd.Env, crashEnvPoint+"="+c.point, fmt.Sprintf("%s=%d", crashEnvAfter, c.after))
			if c.steal {
				cmd.Env = append(cmd.Env, crashEnvSteal+"=1")
			}
		}
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		if c.point == "" {
			delay := time.Duration(150+rng.Intn(400)) * time.Millisecond
			time.AfterFunc(delay, func() { _ = cmd.Process.Signal(syscall.SIGKILL) })
		} else {
			// safety net in case the crash point is never reached
			time.AfterFunc(20*time.Second, func() { _ = cmd.Process.Signal(syscall.SIGKILL) })
		}
		sc := bufio.NewScanner(out)
		last := 0
		for sc.Scan() {
			line := sc.Text()
			if strings.HasPrefix(line, "ERROR") || strings.HasPrefix(line, "OPEN-ERROR") {
				t.Fatalf("cycle %d child: %s", cycle, line)
			}
			if n, ok := strings.CutPrefix(line, "COMMITTED "); ok {
				b, _ := strconv.Atoi(n)
				committed[b] = true
				last = b
			}
		}
		_ = cmd.Wait()
		t.Logf("cycle %d (%s): child reached batch %d", cycle, describe(c), last)

		db, err := Open(path, &Options{PoolFrames: 32})
		if err != nil {
			t.Fatalf("cycle %d: reopen: %v", cycle, err)
		}
		st := db.RecoveryStats()
		t.Logf("cycle %d: recovery scanned %d records, redid %d page changes, rolled back %d loser txn(s)",
			cycle, st.Records, st.Redone, st.Losers)
		if err := db.CheckIntegrity(); err != nil {
			t.Fatalf("cycle %d: integrity: %v", cycle, err)
		}
		verifyBatches(t, cycle, db, committed)
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func describe(c crashCase) string {
	if c.point == "" {
		return "SIGKILL"
	}
	d := fmt.Sprintf("exit at %s #%d", c.point, c.after)
	if c.steal {
		d += " after stealing dirty pages"
	}
	return d
}

func verifyBatches(t *testing.T, cycle int, db *DB, committed map[int]bool) {
	t.Helper()
	s := db.NewSession()
	rs, err := s.Exec("select batch, count(*), count(distinct v) from acct group by batch order by batch")
	if err != nil {
		t.Fatal(err)
	}
	present := map[int]int{}
	maxB := 0
	for _, row := range rs[0].Rows {
		b, n, distinct := int(row[0].I), int(row[1].I), int(row[2].I)
		present[b] = n
		maxB = max(maxB, b)
		// Rows of a batch are rewritten together by one transaction, so they
		// share one value -- except the newest batch, whose rows are distinct.
		if distinct != 1 && distinct != n {
			t.Fatalf("cycle %d: batch %d has %d distinct values over %d rows (partial update)", cycle, b, distinct, n)
		}
	}
	const afterDelete = batchRows / 2 // ids with odd i survive
	for b, n := range present {
		// Batch b+3 (when a multiple of 5) deletes half of batch b in the
		// same transaction, so the delete happened iff batch b+3 exists.
		_, deleter := present[b+3]
		want := batchRows
		if (b+3)%5 == 0 && deleter {
			want = afterDelete
		}
		if n != want {
			t.Fatalf("cycle %d: batch %d has %d rows, want %d (torn transaction)", cycle, b, n, want)
		}
	}
	for b := 1; b <= maxB; b++ {
		if _, ok := present[b]; !ok {
			t.Fatalf("cycle %d: batch %d missing below max batch %d", cycle, b, maxB)
		}
	}
	for b := range committed {
		if _, ok := present[b]; !ok {
			t.Fatalf("cycle %d: committed batch %d lost", cycle, b)
		}
	}
}
