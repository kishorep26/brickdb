package engine

import (
	"fmt"
	"math/rand"
	"path/filepath"
	"strings"
	"testing"
)

// Benchmarks run end to end through the SQL layer (parse, plan, execute) on
// the real OS file system with the default 4 MiB buffer pool.

func benchDB(b *testing.B, rows int) (*DB, *Session) {
	b.Helper()
	db, err := Open(filepath.Join(b.TempDir(), "bench.db"), nil)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = db.Close() })
	s := db.NewSession()
	if _, err := s.Exec("create table kv (k int primary key, grp int, v text); create index kv_grp on kv (grp)"); err != nil {
		b.Fatal(err)
	}
	const batch = 500
	for start := 0; start < rows; start += batch {
		var q strings.Builder
		q.WriteString("insert into kv values ")
		for i := start; i < min(start+batch, rows); i++ {
			if i > start {
				q.WriteString(",")
			}
			fmt.Fprintf(&q, "(%d, %d, 'value-%08d')", i, i%100, i)
		}
		if _, err := s.Exec(q.String()); err != nil {
			b.Fatal(err)
		}
	}
	return db, s
}

// BenchmarkInsertInTxn: single-row INSERT statements inside one transaction
// (one fsync at the end), maintaining a primary-key and a secondary index.
func BenchmarkInsertInTxn(b *testing.B) {
	_, s := benchDB(b, 0)
	if _, err := s.Exec("begin"); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := s.Exec(fmt.Sprintf("insert into kv values (%d, %d, 'value-%08d')", i, i%100, i)); err != nil {
			b.Fatal(err)
		}
	}
	if _, err := s.Exec("commit"); err != nil {
		b.Fatal(err)
	}
}

// BenchmarkInsertAutocommit: each INSERT is its own durable transaction, so
// every iteration includes a WAL fsync (F_FULLFSYNC on macOS).
func BenchmarkInsertAutocommit(b *testing.B) {
	_, s := benchDB(b, 0)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := s.Exec(fmt.Sprintf("insert into kv values (%d, %d, 'value-%08d')", i, i%100, i)); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkPointLookup: primary-key equality lookups on a 100k-row table.
func BenchmarkPointLookup(b *testing.B) {
	const n = 100000
	_, s := benchDB(b, n)
	rng := rand.New(rand.NewSource(1))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rs, err := s.Exec(fmt.Sprintf("select v from kv where k = %d", rng.Intn(n)))
		if err != nil || len(rs[0].Rows) != 1 {
			b.Fatal(err)
		}
	}
}

// BenchmarkRangeScan100: index range scans returning 100 rows each.
func BenchmarkRangeScan100(b *testing.B) {
	const n = 100000
	_, s := benchDB(b, n)
	rng := rand.New(rand.NewSource(1))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		lo := rng.Intn(n - 100)
		rs, err := s.Exec(fmt.Sprintf("select k, v from kv where k >= %d and k < %d", lo, lo+100))
		if err != nil || len(rs[0].Rows) != 100 {
			b.Fatal(err)
		}
	}
}

// BenchmarkSeqScanAggregate: full scan + GROUP BY over 100k rows.
func BenchmarkSeqScanAggregate(b *testing.B) {
	const n = 100000
	_, s := benchDB(b, n)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rs, err := s.Exec("select grp, count(*), max(k) from kv group by grp")
		if err != nil || len(rs[0].Rows) != 100 {
			b.Fatal(err)
		}
	}
}
