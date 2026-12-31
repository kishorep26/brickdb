package cluster

import (
	"errors"
	"testing"
	"time"

	"github.com/kishorep26/brickdb/vfs"
)

// TestPowerCutAtEveryDiskOperation replicates one increment at a time and
// cuts the power of one node before the 1st, 2nd, 3rd ... disk operation it
// performs for that increment, until a cut point is reached that the node
// never gets to. The node is then restarted from what its disk kept.
//
// Every acknowledged increment must be counted exactly once on every node:
// not lost, and not applied twice by the node that was interrupted between
// writing the transaction and recording that it had. When the node that
// loses power is the leader, the client may instead be told that the outcome
// is unknown, and then the increment must be either on every node or on none.
func TestPowerCutAtEveryDiskOperation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		leader bool
		mode   vfs.CrashMode
	}{
		{"follower, unsynced writes lost", false, vfs.CrashSyncedOnly},
		{"follower, unsynced writes kept", false, vfs.CrashAllWrites},
		{"follower, unsynced writes random or torn", false, vfs.CrashRandom},
		{"leader, unsynced writes lost", true, vfs.CrashSyncedOnly},
		{"leader, unsynced writes random or torn", true, vfs.CrashRandom},
	} {
		t.Run(tc.name, func(t *testing.T) {
			points, err := runPowerCutSweep(t, tc.leader, tc.mode, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("power cut at each of %d disk operations", points)
			if points < 4 {
				t.Fatalf("only %d cut points: the sweep did not reach the commit", points)
			}
		})
	}
}

func runPowerCutSweep(tb testing.TB, cutLeader bool, mode vfs.CrashMode, tweak func(*Config)) (points int, err error) {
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
	c := newCluster(t, 3, func(cfg *Config) {
		cfg.WaitTimeout = 150 * time.Millisecond
		if tweak != nil {
			tweak(cfg)
		}
	})
	defer c.close()
	c.write("CREATE TABLE counter (id INT PRIMARY KEY, n INT NOT NULL)")
	c.write("INSERT INTO counter VALUES (1, 0)")
	var count int64 // increments known to have happened
	for cut := 0; cut < 200; cut++ {
		c.converge()
		l := c.leader()
		victim := l
		if !cutLeader {
			victim = c.nodes[int(l.id)%len(c.nodes)]
		}
		victim.fs.Freeze(cut)
		_, err := l.exec("UPDATE counter SET n = n + 1 WHERE id = 1")
		maybe := int64(0)
		switch {
		case err == nil:
			count++
		case errors.Is(err, ErrUnknownOutcome):
			maybe = 1
		case !definiteFailure(err):
			t.Fatalf("cut %d: unexpected error: %v", cut, err)
		}
		// Give the victim time to get as far as it will.
		frozen := false
		for i := 0; i < 60 && !frozen; i++ {
			if frozen = victim.fs.Frozen(); !frozen {
				time.Sleep(time.Millisecond)
			}
		}
		c.crash(victim, mode, 0)
		c.start(victim)
		c.converge() // identical data on all three nodes, integrity checks pass
		var n int64
		for attempt := 0; ; attempt++ {
			res, err := c.leader().exec("SELECT n FROM counter WHERE id = 1")
			if err == nil {
				n = res[0].Rows[0][0].I
				break
			}
			if attempt > 200 {
				t.Fatalf("cut %d: read: %v", cut, err)
			}
			time.Sleep(5 * time.Millisecond)
		}
		if n < count || n > count+maybe {
			t.Fatalf("cut %d: the counter is %d after %d acknowledged increments (%d with unknown outcome)", cut, n, count, maybe)
		}
		count = n
		if !frozen {
			return cut, nil // the node finished the increment without reaching this cut
		}
	}
	t.Fatalf("no end to the sweep after 200 cut points")
	return 0, nil
}
