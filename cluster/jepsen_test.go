package cluster

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kishorep26/brickdb/engine"
	"github.com/kishorep26/brickdb/raft"
	"github.com/kishorep26/brickdb/sql"
	"github.com/kishorep26/brickdb/txn"
	"github.com/kishorep26/brickdb/vfs"
)

// TestLinearizableUnderFaults is a small Jepsen-style test. Clients read,
// overwrite and increment a handful of registers through SQL, on whichever
// node they happen to pick, while a nemesis partitions the network, cuts
// nodes' power in the middle of whatever they are doing, and restarts them.
// Every operation is recorded with the time it was sent and the time it was
// answered. Afterwards the faults stop, the cluster must converge to
// identical databases, and the recorded history of every register must be
// linearizable.
//
// What a client was told is taken at its word:
//   - success: the operation happened, with that result;
//   - a definite failure (not the leader, aborted, lock timeout): it did not
//     happen. If one of these actually took effect, the check fails;
//   - "outcome unknown": it may have happened at any later time, or never.
func TestLinearizableUnderFaults(t *testing.T) {
	seeds := 4
	if v := os.Getenv("BRICKDB_JEPSEN_SEEDS"); v != "" {
		seeds, _ = strconv.Atoi(v)
	} else if testing.Short() {
		seeds = 1
	}
	var total jepsenStats
	for seed := int64(1); seed <= int64(seeds); seed++ {
		st, err := runJepsen(t, seed, []int{3, 5}[seed%2], 3*time.Second, nil)
		if err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		total.add(st)
	}
	t.Logf("%d runs: %d reads, %d writes and %d increments acknowledged; %d refused or aborted; %d with unknown outcome; %d power cuts, %d partitions, %d leader changes",
		seeds, total.reads, total.writes, total.adds, total.failed, total.unknown, total.crashes, total.partitions, total.terms)
	if total.reads == 0 || total.writes == 0 || total.adds == 0 || total.crashes == 0 || total.partitions == 0 {
		t.Fatalf("the test did not exercise everything: %+v", total)
	}
}

// TestFaultTestCatchesBugs breaks one guarantee of the replication layer at a
// time and requires the fault test above to notice. It shows the test can
// fail, and for which mistakes.
func TestFaultTestCatchesBugs(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	jepsen := func(tweak func(*Config)) func(seed int64) error {
		return func(seed int64) error {
			_, err := runJepsen(t, seed, []int{3, 5}[seed%2], 3*time.Second, tweak)
			return err
		}
	}
	cases := []struct {
		name string
		run  func(seed int64) error
	}{
		{"answer reads from a node's own copy without asking the cluster",
			jepsen(func(c *Config) { c.FollowerReads = true })},
		{"acknowledge a commit before a majority has it",
			jepsen(func(c *Config) { c.bug = bugAckBeforeMajority })},
		{"report an unconfirmed commit as aborted", func(int64) error {
			return runUnconfirmedCommit(t, func(c *Config) { c.bug = bugUnknownAsAborted })
		}},
		{"record the applied index outside the transaction", func(int64) error {
			_, err := runPowerCutSweep(t, false, vfs.CrashSyncedOnly, func(c *Config) { c.bug = bugApplyNotAtomic })
			return err
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			const budget = 12
			for seed := int64(1); seed <= budget; seed++ {
				if err := tc.run(seed); err != nil {
					t.Logf("caught at run %d: %v", seed, err)
					return
				}
			}
			t.Fatalf("the fault tests did not notice the bug in %d runs", budget)
		})
	}
}

// catcher turns test failures inside a run into an error, so a run that is
// expected to fail can be observed instead of failing the test.
type catcher struct {
	testing.TB
	mu  sync.Mutex
	err error
}

type caught struct{}

func (c *catcher) note(msg string) {
	c.mu.Lock()
	if c.err == nil {
		c.err = errors.New(msg)
	}
	c.mu.Unlock()
}

func (c *catcher) Errorf(format string, args ...any) { c.note(fmt.Sprintf(format, args...)) }
func (c *catcher) Fatalf(format string, args ...any) {
	c.note(fmt.Sprintf(format, args...))
	panic(caught{})
}
func (c *catcher) Fatal(args ...any) {
	c.note(fmt.Sprint(args...))
	panic(caught{})
}
func (c *catcher) Logf(string, ...any) {}

type jepsenStats struct {
	reads, writes, adds, failed, unknown int64
	crashes, partitions                  int
	terms                                uint64
}

func (a *jepsenStats) add(b jepsenStats) {
	a.reads += b.reads
	a.writes += b.writes
	a.adds += b.adds
	a.failed += b.failed
	a.unknown += b.unknown
	a.crashes += b.crashes
	a.partitions += b.partitions
	a.terms += b.terms
}

// definiteFailure reports whether err promises that the statement or
// transaction had no effect.
func definiteFailure(err error) bool {
	var nl *NotLeaderError
	return errors.As(err, &nl) || errors.Is(err, ErrAborted) || errors.Is(err, errReplicationConflict) ||
		errors.Is(err, errWriterBusy) || errors.Is(err, errUnavailable) || errors.Is(err, ErrClosed) ||
		errors.Is(err, errDown) || errors.Is(err, txn.ErrLockTimeout) || errors.Is(err, txn.ErrDeadlock)
}

// errNoRegister is what a client gets from a node that shows no row for a
// register. Every register is created, and acknowledged, before the first
// client starts, so only a node serving an older state can answer like that.
var errNoRegister = errors.New("the node shows no such register")

// register returns the value a single-register query read.
func register(res []*engine.Result) (int64, error) {
	if len(res) != 1 || len(res[0].Rows) != 1 {
		return 0, errNoRegister
	}
	return res[0].Rows[0][0].I, nil
}

const (
	jepsenKeys  = 12
	opsPerKey   = 60 // the checker handles 64 operations per register
	jepsenTable = "reg"
)

func runJepsen(tb testing.TB, seed int64, size int, duration time.Duration, tweak func(*Config)) (stats jepsenStats, err error) {
	t := &catcher{TB: tb}
	defer func() {
		if r := recover(); r != nil {
			if _, ok := r.(caught); !ok {
				panic(r)
			}
		}
		t.mu.Lock()
		err = t.err
		t.mu.Unlock()
	}()
	// A short wait makes a leader that is cut off in the middle of a commit
	// give up and report "outcome unknown" while the fault is still active.
	c := newCluster(t, size, func(cfg *Config) {
		cfg.WaitTimeout = 250 * time.Millisecond
		if tweak != nil {
			tweak(cfg)
		}
	})
	defer c.close()
	c.net.mu.Lock()
	c.net.rng = rand.New(rand.NewSource(seed))
	c.net.maxDelay, c.net.dropPct = 2*time.Millisecond, 1
	c.net.mu.Unlock()

	c.write("CREATE TABLE " + jepsenTable + " (k INT PRIMARY KEY, v INT NOT NULL)")
	for k := 0; k < jepsenKeys; k++ {
		c.write(fmt.Sprintf("INSERT INTO %s VALUES (%d, 0)", jepsenTable, k))
	}

	start := time.Now()
	now := func() int64 { return int64(time.Since(start)) }
	var mu sync.Mutex
	history := make([][]op, jepsenKeys)
	record := func(key int, o op) {
		mu.Lock()
		history[key] = append(history[key], o)
		mu.Unlock()
	}
	room := func(key int) bool {
		mu.Lock()
		defer mu.Unlock()
		return len(history[key]) < opsPerKey
	}
	var nextValue atomic.Int64
	var hint atomic.Int64 // the node that last answered as leader
	stop := make(chan struct{})
	var wg sync.WaitGroup

	client := func(id int) {
		defer wg.Done()
		rng := rand.New(rand.NewSource(seed*100 + int64(id)))
		for {
			select {
			case <-stop:
				return
			default:
			}
			key := rng.Intn(jepsenKeys)
			if !room(key) {
				full := true
				for k := 0; k < jepsenKeys; k++ {
					full = full && !room(k)
				}
				if full {
					return
				}
				continue
			}
			tn := c.nodes[rng.Intn(size)]
			if h := hint.Load(); h != 0 && rng.Intn(4) > 0 {
				tn = c.node(raft.NodeID(h))
			}
			o := op{call: now()}
			var err error
			switch choice := rng.Intn(10); {
			case choice < 4: // read
				o.kind = opRead
				err = tn.session(func(s *Session) error {
					res, err := s.Exec(fmt.Sprintf("SELECT v FROM %s WHERE k = %d", jepsenTable, key))
					if err == nil {
						o.value, err = register(res)
					}
					return err
				})
			case choice < 7: // write a value nobody else writes
				o.kind, o.value = opWrite, nextValue.Add(1)*1000
				err = tn.session(func(s *Session) error {
					_, err := s.Exec(fmt.Sprintf("UPDATE %s SET v = %d WHERE k = %d", jepsenTable, o.value, key))
					return err
				})
			case choice < 8: // increment in one statement
				o.kind, o.value = opAdd, 1
				err = tn.session(func(s *Session) error {
					_, err := s.Exec(fmt.Sprintf("UPDATE %s SET v = v + 1 WHERE k = %d", jepsenTable, key))
					return err
				})
			default: // increment as a read-modify-write transaction
				o.kind, o.value = opAdd, 1
				err = tn.session(func(s *Session) error {
					if _, err := s.Exec("BEGIN"); err != nil {
						return err
					}
					res, err := s.Exec(fmt.Sprintf("SELECT v FROM %s WHERE k = %d", jepsenTable, key))
					var v int64
					if err == nil {
						v, err = register(res)
					}
					if err == nil {
						_, err = s.Exec(fmt.Sprintf("UPDATE %s SET v = %d WHERE k = %d", jepsenTable, v+1, key))
					}
					if err != nil {
						// Nothing was sent to the cluster yet.
						_, _ = s.ExecStmt(&sql.Rollback{})
						return errors.Join(err, errDown)
					}
					_, err = s.Exec("COMMIT")
					return err
				})
			}
			o.ret = now()
			// Clients are paced so the operations spread over the whole run
			// instead of finishing before the first fault.
			pause := time.Duration(4+rng.Intn(16)) * time.Millisecond
			switch {
			case errors.Is(err, errNoRegister):
				t.Errorf("node %d answered a read of register %d with no row; the registers exist since before the first operation, so this is a stale read", tn.id, key)
			case err == nil:
				hint.Store(int64(tn.id))
				record(key, o)
				switch o.kind {
				case opRead:
					atomic.AddInt64(&stats.reads, 1)
				case opWrite:
					atomic.AddInt64(&stats.writes, 1)
				default:
					atomic.AddInt64(&stats.adds, 1)
				}
			case definiteFailure(err):
				atomic.AddInt64(&stats.failed, 1)
				var nl *NotLeaderError
				if errors.As(err, &nl) {
					hint.Store(int64(nl.Leader))
				}
				pause = time.Millisecond // look for the leader
			case o.kind == opRead:
				t.Errorf("read failed with an unexpected error: %v", err)
			case errors.Is(err, ErrUnknownOutcome):
				atomic.AddInt64(&stats.unknown, 1)
				o.ret, o.optional = maxTime, true
				record(key, o)
			default:
				t.Errorf("node %d: unexpected error: %v", tn.id, err)
				o.ret, o.optional = maxTime, true
				record(key, o)
			}
			time.Sleep(pause)
		}
	}
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go client(i)
	}

	// The nemesis alternates faults with quiet periods, so the cluster is
	// hit both while it is healthy and while it is still recovering from the
	// previous fault. At most a minority of nodes is down at any time.
	nrng := rand.New(rand.NewSource(seed * 7))
	down := map[raft.NodeID]bool{}
	pick := func() *testNode { // usually the node clients think is the leader
		if h := hint.Load(); h != 0 && nrng.Intn(3) > 0 {
			return c.node(raft.NodeID(h))
		}
		return c.nodes[nrng.Intn(size)]
	}
	deadline := time.Now().Add(duration)
	for time.Now().Before(deadline) {
		switch nrng.Intn(4) {
		case 0, 1: // cut a node's power in the middle of whatever it is doing
			if tn := pick(); len(down) < (size-1)/2 && !down[tn.id] {
				c.crash(tn, []vfs.CrashMode{vfs.CrashSyncedOnly, vfs.CrashAllWrites, vfs.CrashRandom}[nrng.Intn(3)], nrng.Intn(25))
				down[tn.id] = true
				stats.crashes++
			}
		case 2: // cut one node off from the others
			c.net.isolate(pick().id)
			stats.partitions++
		case 3: // split the cluster in two
			for id := raft.NodeID(1); id <= raft.NodeID(size); id++ {
				if nrng.Intn(2) == 0 {
					c.net.isolate(id)
				}
			}
			stats.partitions++
		}
		time.Sleep(time.Duration(40+nrng.Intn(260)) * time.Millisecond)
		if nrng.Intn(4) == 0 {
			continue // sometimes the next fault lands on top of this one
		}
		c.net.heal()
		for id := range down {
			c.start(c.node(id))
			delete(down, id)
		}
		time.Sleep(time.Duration(40+nrng.Intn(200)) * time.Millisecond)
	}
	close(stop)
	wg.Wait()

	// Recovery: no more faults.
	c.net.heal()
	for id := range down {
		c.start(c.node(id))
	}
	c.converge()

	// One last linearizable read of every register closes each history: it
	// pins down which of the operations really took effect.
	final := now()
	for key := 0; key < jepsenKeys; key++ {
		var v int64
		for attempt := 0; ; attempt++ {
			res, err := c.leader().exec(fmt.Sprintf("SELECT v FROM %s WHERE k = %d", jepsenTable, key))
			if err == nil {
				v, err = register(res)
			}
			if err == nil {
				break
			}
			if attempt > 100 {
				t.Fatalf("final read: %v", err)
			}
			time.Sleep(10 * time.Millisecond)
		}
		h := append(append([]op(nil), history[key]...), op{kind: opRead, value: v, call: final, ret: final + 1})
		if !linearizable(h, 0) {
			t.Fatalf("the history of register %d is not linearizable (%d operations, final value %d)", key, len(h), v)
		}
	}
	stats.terms = c.leader().status().Term
	return stats, nil
}
