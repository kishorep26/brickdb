package engine

import (
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/kishorep26/brickdb/dberr"
	"github.com/kishorep26/brickdb/vfs"
)

// render formats the last result's rows as "a|b" lines.
func render(rs []*Result) string {
	if len(rs) == 0 {
		return ""
	}
	r := rs[len(rs)-1]
	var lines []string
	for _, row := range r.Rows {
		var cells []string
		for _, v := range row {
			cells = append(cells, v.String())
		}
		lines = append(lines, strings.Join(cells, "|"))
	}
	return strings.Join(lines, "\n")
}

func mustExec(t *testing.T, s *Session, q string) []*Result {
	t.Helper()
	rs, err := s.Exec(q)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return rs
}

func newDB(t *testing.T) (*DB, *Session) {
	t.Helper()
	db, err := Open(":memory:", &Options{PoolFrames: 64})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db, db.NewSession()
}

const schema = `
create table dept (id int primary key, name text not null unique);
create table emp (id int primary key, name text not null, dept_id int, salary float, active bool);
create index emp_dept on emp (dept_id);
insert into dept values (1, 'eng'), (2, 'sales'), (3, 'empty');
insert into emp values
  (1, 'ada', 1, 120.5, true), (2, 'bob', 1, 100, true), (3, 'cy', 2, 90, false),
  (4, 'di', 2, 95, true), (5, 'ed', null, 50, null);
`

func TestQueries(t *testing.T) {
	_, s := newDB(t)
	mustExec(t, s, schema)
	tests := []struct{ q, want string }{
		{"select 1 + 2, 'a' || 'b', 7 / 2, 7.0 / 2, -3 % 2", "3|ab|3|3.5|-1"},
		{"select name from emp where id = 3", "cy"},
		{"select name from emp where salary > 95 order by salary desc", "ada\nbob"},
		{"select name from emp where dept_id is null", "ed"},
		{"select count(*) from emp where active", "3"},
		{"select count(*) from emp where not active", "1"},
		{"select count(active), count(*) from emp", "4|5"},
		{"select name from emp where name like '_d' order by name", "ed"},
		{"select name from emp where name like '_d%' order by name", "ada\ned"},
		{"select name from emp where name like '%a%' order by 1", "ada"},
		{"select id from emp where id in (2, 4, 9) order by id", "2\n4"},
		{"select id from emp where id not between 2 and 4 order by id", "1\n5"},
		{"select id from emp order by id limit 2 offset 1", "2\n3"},
		{"select id from emp order by dept_id, id desc", "5\n2\n1\n4\n3"},
		{"select distinct dept_id from emp order by dept_id", "NULL\n1\n2"},
		{"select dept_id, count(*), sum(salary), min(name), max(salary) from emp group by dept_id order by dept_id",
			"NULL|1|50|ed|50\n1|2|220.5|ada|120.5\n2|2|185|cy|95"},
		{"select dept_id, avg(salary) as a from emp group by dept_id having count(*) > 1 order by a desc",
			"1|110.25\n2|92.5"},
		{"select sum(id), avg(id), count(distinct dept_id) from emp", "15|3|2"},
		{"select sum(salary) from emp where id > 100", "NULL"},
		{"select count(*) from emp where id > 100", "0"},
		{"select e.name, d.name from emp e join dept d on e.dept_id = d.id order by e.id",
			"ada|eng\nbob|eng\ncy|sales\ndi|sales"},
		{"select d.name, count(*) from dept d join emp e on e.dept_id = d.id group by d.name order by d.name",
			"eng|2\nsales|2"},
		{"select e.name from emp e, dept d where e.dept_id = d.id and d.name = 'sales' order by e.name", "cy\ndi"},
		{"select count(*) from emp, dept", "15"},
		{"select a.name, b.name from emp a join emp b on a.salary < b.salary and a.dept_id = b.dept_id order by a.id",
			"bob|ada\ncy|di"},
		{"select upper(name), length(name), abs(-2), coalesce(dept_id, 0) from emp where id = 5", "ED|2|2|0"},
		{"select name n from emp order by n desc limit 1", "ed"},
		{"select * from dept where id = 2", "2|sales"},
		{"select d.* from dept d where d.id = 3", "3|empty"},
		{"select id from emp where salary = 100", "2"},
		{"select id from emp where id >= 4.5", "5"},
		{"select null = null, null is null, true and null, false and null, true or null", "NULL|true|NULL|false|true"},
		{"show tables", "dept\nemp"},
	}
	for _, tc := range tests {
		t.Run(tc.q, func(t *testing.T) {
			if got := render(mustExec(t, s, tc.q)); got != tc.want {
				t.Fatalf("\n got: %q\nwant: %q", got, tc.want)
			}
		})
	}
}

func TestErrors(t *testing.T) {
	_, s := newDB(t)
	mustExec(t, s, schema)
	bad := []string{
		"select nope from emp",
		"select id from emp, dept",
		"select name, count(*) from emp",
		"select * from missing",
		"insert into dept values (1, 'dup')",
		"insert into dept values (9, 'eng')",
		"insert into dept values (9, null)",
		"insert into emp (id, name) values ('x', 'y')",
		"insert into dept values (1)",
		"select 1 / 0",
		"select count(*) from emp where count(*) > 1",
		"select id from emp limit -1",
		"create table dept (x int)",
		"update emp set nope = 1",
		"select distinct name from emp order by salary",
		"select 1 + 'a'",
		"select * from emp where name",
		"create unique index bad on emp (dept_id)",
		"commit",
	}
	for _, q := range bad {
		if _, err := s.Exec(q); err == nil {
			t.Errorf("expected error for %q", q)
		}
	}
	// failed statements left no partial effects
	if got := render(mustExec(t, s, "select count(*) from dept")); got != "3" {
		t.Fatalf("dept rows = %s", got)
	}
}

func TestExplainChoosesPlans(t *testing.T) {
	_, s := newDB(t)
	mustExec(t, s, schema)
	tests := []struct{ q, want string }{
		{"explain select * from emp where id = 3", "IndexScan emp USING emp_pkey (id = 3)"},
		{"explain select * from emp where id > 1 and id <= 4", "IndexScan emp USING emp_pkey (id > 1 AND id <= 4)"},
		{"explain select * from emp where dept_id = 1 and id > 0", "IndexScan emp USING emp_dept (dept_id = 1)"},
		{"explain select * from emp where salary > 3", "SeqScan emp filter=(salary > 3)"},
		{"explain select * from emp e join dept d on e.dept_id = d.id", "IndexNestedLoopJoin dept AS d USING dept_pkey"},
		{"explain select * from dept d join emp e on e.salary = d.id", "HashJoin on d.id = e.salary"},
		{"explain select * from emp a join emp b on a.salary < b.salary", "NestedLoopJoin on (a.salary < b.salary)"},
		{"explain select dept_id, count(*) from emp group by dept_id order by 2 limit 1", "HashAggregate group=[dept_id] aggs=[COUNT(*)]"},
		{"explain delete from emp where id = 1", "IndexScan emp USING emp_pkey (id = 1)"},
	}
	for _, tc := range tests {
		got := render(mustExec(t, s, tc.q))
		if !strings.Contains(got, tc.want) {
			t.Errorf("%s:\n%s\nwant substring %q", tc.q, got, tc.want)
		}
	}
}

func TestUpdateDeleteMaintainIndexes(t *testing.T) {
	db, s := newDB(t)
	mustExec(t, s, schema)
	mustExec(t, s, "update emp set dept_id = 2, name = name || '-moved-with-a-much-longer-name-that-forces-a-move' where dept_id = 1")
	if got := render(mustExec(t, s, "select count(*) from emp where dept_id = 2")); got != "4" {
		t.Fatalf("got %s", got)
	}
	mustExec(t, s, "update emp set id = id + 100")
	if got := render(mustExec(t, s, "select name from emp where id = 103")); got != "cy" {
		t.Fatalf("got %s", got)
	}
	if _, err := s.Exec("update emp set id = 103 where id = 104"); err == nil {
		t.Fatal("expected unique violation")
	}
	mustExec(t, s, "delete from emp where dept_id = 2 and salary < 95")
	if got := render(mustExec(t, s, "select id from emp order by id")); got != "101\n102\n104\n105" {
		t.Fatalf("got %s", got)
	}
	if err := db.CheckIntegrity(); err != nil {
		t.Fatal(err)
	}
}

func TestTransactions(t *testing.T) {
	db, s := newDB(t)
	mustExec(t, s, "create table t (id int primary key, v text)")
	mustExec(t, s, "insert into t values (1, 'a')")
	mustExec(t, s, "begin; insert into t values (2, 'b'); update t set v = 'z'; create table t2 (x int); insert into t2 values (1)")
	if !s.InTransaction() {
		t.Fatal("expected open transaction")
	}
	// a failing statement inside the transaction rolls back only itself
	if _, err := s.Exec("insert into t values (3, 'c'), (1, 'dup')"); err == nil {
		t.Fatal("expected duplicate error")
	}
	if got := render(mustExec(t, s, "select id, v from t order by id")); got != "1|z\n2|z" {
		t.Fatalf("in txn: %s", got)
	}
	mustExec(t, s, "rollback")
	if got := render(mustExec(t, s, "select id, v from t order by id")); got != "1|a" {
		t.Fatalf("after rollback: %s", got)
	}
	if _, err := s.Exec("select * from t2"); err == nil {
		t.Fatal("rolled-back CREATE TABLE still visible")
	}
	mustExec(t, s, "begin; insert into t values (5, 'e'); commit")
	if got := render(mustExec(t, s, "select count(*) from t")); got != "2" {
		t.Fatalf("after commit: %s", got)
	}
	if err := db.CheckIntegrity(); err != nil {
		t.Fatal(err)
	}
}

func TestPersistenceAndCheckpoint(t *testing.T) {
	fs := vfs.NewMem()
	path := "db"
	db, err := Open(path, &Options{FS: fs, PoolFrames: 16, CheckpointBytes: 64 << 10})
	if err != nil {
		t.Fatal(err)
	}
	s := db.NewSession()
	mustExec(t, s, "create table kv (k int primary key, v text)")
	for i := 0; i < 2000; i++ {
		mustExec(t, s, fmt.Sprintf("insert into kv values (%d, 'value-%d')", i, i))
	}
	if db.log.Size() > 64<<10+8<<10 {
		t.Fatalf("auto checkpoint did not truncate the log: %d bytes", db.log.Size())
	}
	mustExec(t, s, "delete from kv where k % 2 = 0")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, &Options{FS: fs, PoolFrames: 16})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	s = db.NewSession()
	if got := render(mustExec(t, s, "select count(*), sum(k) from kv")); got != "1000|1000000" {
		t.Fatalf("after reopen: %s", got)
	}
	if err := db.CheckIntegrity(); err != nil {
		t.Fatal(err)
	}
}

func TestOSFileSystem(t *testing.T) {
	path := filepath.Join(t.TempDir(), "x.db")
	db, err := Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db.NewSession(), "create table a (x int); insert into a values (1), (2)")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if got := render(mustExec(t, db.NewSession(), "select sum(x) from a")); got != "3" {
		t.Fatal(got)
	}
}

// TestConcurrentSessions runs readers and writers in parallel (run with
// -race). Database-level 2PL must keep every reader's view consistent: the
// two counters are always updated together, so readers must see equal sums.
func TestConcurrentSessions(t *testing.T) {
	db, s := newDB(t)
	mustExec(t, s, "create table c (id int primary key, n int)")
	mustExec(t, s, "insert into c values (1, 0), (2, 0)")
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ss := db.NewSession()
			for i := 0; i < 40; i++ {
				if _, err := ss.Exec("begin; update c set n = n + 1 where id = 1; update c set n = n + 1 where id = 2; commit"); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	for r := 0; r < 3; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ss := db.NewSession()
			for i := 0; i < 40; i++ {
				rs, err := ss.Exec("select n from c order by id")
				if err != nil {
					errs <- err
					return
				}
				if rows := rs[0].Rows; rows[0][0] != rows[1][0] {
					errs <- fmt.Errorf("inconsistent read %v %v", rows[0][0], rows[1][0])
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if got := render(mustExec(t, s, "select n from c where id = 2")); got != "120" {
		t.Fatalf("final count %s", got)
	}
}

func TestIntegerOverflowAndTypedErrors(t *testing.T) {
	_, s := newDB(t)
	mustExec(t, s, "create table n (id int primary key, x int, f float, s text)")
	mustExec(t, s, "insert into n values (1, 9223372036854775807, 1.5, 'a'), (2, 1, 2.0, 'b')")
	ok := []struct{ q, want string }{
		{"select -9223372036854775808", "-9223372036854775808"},
		{"select -9223372036854775807 - 1", "-9223372036854775808"},
		{"select 3037000499 * 3037000499", "9223372030926249001"},
		{"select -4611686018427387904 * 2", "-9223372036854775808"},
		{"select x from n where id = 1", "9223372036854775807"},
	}
	for _, tc := range ok {
		if got := render(mustExec(t, s, tc.q)); got != tc.want {
			t.Errorf("%s = %s, want %s", tc.q, got, tc.want)
		}
	}
	bad := []struct{ q, code string }{
		{"select 9223372036854775807 + 1", dberr.NumericOutOfRange},
		{"select -9223372036854775808 - 1", dberr.NumericOutOfRange},
		{"select 3037000500 * 3037000500", dberr.NumericOutOfRange},
		{"select -(-9223372036854775808)", dberr.NumericOutOfRange},
		{"select abs(-9223372036854775808)", dberr.NumericOutOfRange},
		{"select -9223372036854775808 / -1", dberr.NumericOutOfRange},
		{"select sum(x) from n", dberr.NumericOutOfRange},
		{"select 1 / 0", dberr.DivisionByZero},
		{"select * from nope", dberr.UndefinedTable},
		{"select nope from n", dberr.UndefinedColumn},
		{"insert into n values (1, 0, 0, 'dup')", dberr.UniqueViolation},
		{"insert into n (x) values (1)", dberr.NotNullViolation},
		{"create table n (a int)", dberr.DuplicateObject},
		{"select x, count(*) from n", dberr.GroupingError},
		{"select * from n where f = s", dberr.DatatypeMismatch},
		{"select * from n a join n b on a.f = b.s", dberr.DatatypeMismatch},
		{"select * from n a join n b on a.id = b.s", dberr.DatatypeMismatch},
		{"commit", dberr.NoActiveTransaction},
	}
	for _, tc := range bad {
		_, err := s.Exec(tc.q)
		if got := dberr.Code(err); got != tc.code {
			t.Errorf("%s: code %q (%v), want %q", tc.q, got, err, tc.code)
		}
	}
	// AVG of large values does not overflow (it accumulates in float).
	if got := render(mustExec(t, s, "select avg(x) > 0 from n")); got != "true" {
		t.Errorf("avg: %s", got)
	}
}

func TestIndexKeySizeLimit(t *testing.T) {
	_, s := newDB(t)
	mustExec(t, s, "create table w (id int primary key, s text); create index w_s on w (s)")
	mustExec(t, s, fmt.Sprintf("insert into w values (1, '%s')", strings.Repeat("a", 247)))
	_, err := s.Exec(fmt.Sprintf("insert into w values (2, '%s')", strings.Repeat("a", 248)))
	if !dberr.Is(err, dberr.ProgramLimitExceeded) || !strings.Contains(err.Error(), "up to 247 bytes") {
		t.Fatalf("248-byte key: %v", err)
	}
}
