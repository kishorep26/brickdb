package sql

import (
	"strings"
	"testing"
)

func TestParseRoundTrip(t *testing.T) {
	tests := []struct {
		in, want string
	}{
		{"select 1", "SELECT 1"},
		{"SELECT a, b AS c, t.* FROM t WHERE a = 1 AND b <> 'x''y'",
			"SELECT a, b AS c, t.* FROM t WHERE ((a = 1) AND (b <> 'x''y'))"},
		{"select * from a join b on a.id = b.aid, c where x != 2 order by a.id desc, 2 limit 10 offset 5",
			"SELECT * FROM a JOIN b ON (a.id = b.aid) CROSS JOIN c WHERE (x <> 2) ORDER BY a.id DESC, 2 LIMIT 10 OFFSET 5"},
		{"select dept, count(*), avg(salary) from emp group by dept having count(*) > 1",
			"SELECT dept, COUNT(*), AVG(salary) FROM emp GROUP BY dept HAVING (COUNT(*) > 1)"},
		{"select 1 + 2 * 3 - -4", "SELECT ((1 + (2 * 3)) - (-4))"},
		{"select not a or b and c", "SELECT ((NOT a) OR (b AND c))"},
		{"select x from t where x is not null and y in (1,2) and z not between 1 and 5 and w like 'a%'",
			"SELECT x FROM t WHERE ((((x IS NOT NULL) AND (y IN (1, 2))) AND (z NOT BETWEEN 1 AND 5)) AND (w LIKE 'a%'))"},
		{"select distinct a from t u", "SELECT DISTINCT a FROM t AS u"},
		{"create table users (id int primary key, name varchar(40) not null, email text unique, score double precision)",
			"CREATE TABLE users (id INTEGER PRIMARY KEY NOT NULL, name TEXT NOT NULL, email TEXT UNIQUE, score FLOAT)"},
		{"create unique index ix on users(email)", "CREATE UNIQUE INDEX ix ON users (email)"},
		{"insert into t values (1, 'a', null, true), (2, 'b', 1.5, false)",
			"INSERT INTO t VALUES (1, 'a', NULL, TRUE), (2, 'b', 1.5, FALSE)"},
		{"insert into t (a, b) values (1, 2)", "INSERT INTO t (a, b) VALUES (1, 2)"},
		{"update t set a = a + 1, b = 'x' where id = 3", "UPDATE t SET a = (a + 1), b = 'x' WHERE (id = 3)"},
		{"delete from t", "DELETE FROM t"},
		{"explain select * from t where id = 1", "EXPLAIN SELECT * FROM t WHERE (id = 1)"},
		{"begin transaction", "BEGIN"},
		{"start transaction", "BEGIN"},
		{"commit work", "COMMIT"},
		{"rollback", "ROLLBACK"},
		{`select "Weird Col" from "Order"`, `SELECT "Weird Col" FROM "Order"`},
		{"select 1e3, .5, 2.0", "SELECT 1000.0, 0.5, 2.0"},
		{"select count(distinct a) from t -- comment\n", "SELECT COUNT(DISTINCT a) FROM t"},
		{"drop table if exists t", "DROP TABLE IF EXISTS t"},
		{"checkpoint", "CHECKPOINT"},
		{"show tables", "SHOW TABLES"},
	}
	for _, tc := range tests {
		t.Run(tc.in, func(t *testing.T) {
			s, err := Parse(tc.in)
			if err != nil {
				t.Fatal(err)
			}
			if got := s.String(); got != tc.want {
				t.Fatalf("\n got: %s\nwant: %s", got, tc.want)
			}
			s2, err := Parse(s.String())
			if err != nil || s2.String() != s.String() {
				t.Fatalf("round trip failed: %v", err)
			}
		})
	}
}

func TestParseErrors(t *testing.T) {
	bad := []string{
		"select", "select * from", "select 'abc", "insert into t values", "create table t ()",
		"select * from a left join b on a.x = b.x", "select (1", "selec 1", "create table t (a blob)",
		"select 1 2", "explain insert into t values (1)", "select @", "create index i on t (a, b)",
		"select " + strings.Repeat("(", 500) + "1" + strings.Repeat(")", 500),
		"select " + strings.Repeat("-", 1000) + "1",
	}
	for _, in := range bad {
		if _, err := Parse(in); err == nil {
			t.Errorf("expected error for %q", in)
		}
	}
}

func TestParseAll(t *testing.T) {
	stmts, err := ParseAll("begin; insert into t values (1);; commit;")
	if err != nil || len(stmts) != 3 {
		t.Fatalf("got %d stmts, %v", len(stmts), err)
	}
}

// FuzzParser checks that the parser never panics and that every statement it
// accepts prints to SQL that reparses to the same tree.
func FuzzParser(f *testing.F) {
	for _, s := range []string{
		"select a, count(*) from t where x > 1 and y like 'a%' group by a order by 2 desc limit 3",
		"insert into t values (1, 'x', null)", "update t set a = -a where b in (1,2)",
		"create table t (a int primary key, b text)", "select * from a join b on a.x = b.y",
		"delete from t where not (a between 1 and 2)", "select 1.5e10 || 'x'",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, in string) {
		stmts, err := ParseAll(in)
		if err != nil {
			return
		}
		for _, s := range stmts {
			out := s.String()
			s2, err := Parse(out)
			if err != nil {
				t.Fatalf("reparse of %q failed: %v", out, err)
			}
			if s2.String() != out {
				t.Fatalf("round trip mismatch:\n%s\n%s", out, s2.String())
			}
		}
	})
}
