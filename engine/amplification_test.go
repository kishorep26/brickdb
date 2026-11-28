package engine

import (
	"fmt"
	"math/rand"
	"testing"
)

// TestWALAmplification measures WAL bytes per inserted row for 20k rows with
// random primary keys and a secondary index (the workload an external review
// used: ~35-byte rows produced ~3.4 KB of WAL each before B+tree leaves were
// updated in place). It guards against regressing to whole-node rewrites.
func TestWALAmplification(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	s := db.NewSession()
	mustExec(t, s, "create table kv (k int primary key, grp int, v text); create index kv_grp on kv (grp); begin")
	rng := rand.New(rand.NewSource(1))
	const n = 20000
	before := db.log.Appended()
	for i := 0; i < n; i++ {
		mustExec(t, s, fmt.Sprintf("insert into kv values (%d, %d, 'value-%08d')", rng.Int63(), i%100, i))
	}
	mustExec(t, s, "commit")
	perRow := float64(db.log.Appended()-before) / n
	t.Logf("WAL: %.0f bytes per inserted row (%.1f MB total)", perRow, float64(db.log.Appended()-before)/1e6)
	if perRow > maxWALBytesPerRow {
		t.Fatalf("WAL amplification regressed: %.0f bytes/row > %d", perRow, maxWALBytesPerRow)
	}
}

const maxWALBytesPerRow = 1000
