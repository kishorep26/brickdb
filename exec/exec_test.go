package exec

import (
	"strings"
	"testing"

	"github.com/kishorep26/brickdb/buffer"
	"github.com/kishorep26/brickdb/catalog"
	"github.com/kishorep26/brickdb/dberr"
	"github.com/kishorep26/brickdb/heap"
	"github.com/kishorep26/brickdb/sql"
	"github.com/kishorep26/brickdb/storage"
	"github.com/kishorep26/brickdb/types"
	"github.com/kishorep26/brickdb/vfs"
)

func TestLikeMatch(t *testing.T) {
	tests := []struct {
		s, p string
		want bool
	}{
		{"hello", "hello", true}, {"hello", "h%", true}, {"hello", "%llo", true},
		{"hello", "h_llo", true}, {"hello", "h_l", false}, {"", "%", true},
		{"", "_", false}, {"abcabc", "%b%c", true}, {"aaa", "a%a%a", true},
		{"ab", "a%%b", true}, {"héllo", "h_llo", true}, {"x", "", false},
	}
	for _, tc := range tests {
		if got := likeMatch(tc.s, tc.p); got != tc.want {
			t.Errorf("likeMatch(%q, %q) = %v", tc.s, tc.p, got)
		}
	}
}

func TestEvalConstThreeValuedLogic(t *testing.T) {
	tests := []struct{ expr, want string }{
		{"NULL AND FALSE", "false"}, {"NULL AND TRUE", "NULL"}, {"NULL OR TRUE", "true"},
		{"NULL OR FALSE", "NULL"}, {"NOT NULL", "NULL"}, {"1 IN (2, NULL)", "NULL"},
		{"1 IN (1, NULL)", "true"}, {"NULL IS NULL", "true"}, {"2 BETWEEN 1 AND 3", "true"},
		{"'abc' LIKE 'a%'", "true"}, {"1 = 1.0", "true"}, {"COALESCE(NULL, 3)", "3"},
	}
	for _, tc := range tests {
		st, err := sql.Parse("select " + tc.expr)
		if err != nil {
			t.Fatal(err)
		}
		v, err := EvalConst(st.(*sql.Select).Items[0].Expr)
		if err != nil || v.String() != tc.want {
			t.Errorf("%s = %v (%v), want %s", tc.expr, v, err, tc.want)
		}
	}
}

func TestHashKeyClasses(t *testing.T) {
	k1, _ := hashKey(types.NewInt(1))
	k2, _ := hashKey(types.NewFloat(1.0))
	if k1 != k2 {
		t.Fatal("1 and 1.0 must hash equally")
	}
	kt, _ := hashKey(types.NewText("\x80\x00\x00\x00\x00\x00\x00\x01"))
	if kt == k1 {
		t.Fatal("text and int keys collided")
	}
	if _, ok := hashKey(types.Value{}); ok {
		t.Fatal("NULL must not be a join key")
	}
}

// fixture builds a catalog with t(id INT, name TEXT, score FLOAT), an index
// on id, and some rows.
func fixture(t *testing.T) *Planner {
	t.Helper()
	f, _ := vfs.NewMem().OpenFile("db")
	d, _ := storage.NewDiskManager(f)
	pool := buffer.New(d, 32)
	if err := catalog.Bootstrap(pool, [16]byte{1}); err != nil {
		t.Fatal(err)
	}
	cat, _ := catalog.Load(pool)
	m := buffer.Unlogged{}
	tb, _ := cat.CreateTable(m, "t", []catalog.Column{{Name: "id", Type: types.Int}, {Name: "name", Type: types.Text}, {Name: "score", Type: types.Float}})
	ix := &catalog.Index{Name: "t_id", Column: "id", Col: 0}
	tree, _ := cat.AddIndex(m, tb, ix)
	h := heap.Open(pool, tb.Heap)
	for i := 0; i < 50; i++ {
		row := []types.Value{types.NewInt(int64(i)), types.NewText("n"), types.NewFloat(float64(i) / 2)}
		rid, err := h.Insert(m, types.EncodeRow(row))
		if err != nil {
			t.Fatal(err)
		}
		if err := tree.Insert(m, IndexKey(row[0], rid), nil); err != nil {
			t.Fatal(err)
		}
	}
	return &Planner{Pool: pool, Cat: cat}
}

func TestPlannerAccessPaths(t *testing.T) {
	p := fixture(t)
	tests := []struct {
		q, plan string
		rows    int
	}{
		{"select * from t where id = 7", "IndexScan t USING t_id (id = 7)", 1},
		{"select * from t where id >= 10 and id < 20 and score > 6", "IndexScan t USING t_id (id >= 10 AND id < 20) filter=(score > 6)", 7},
		{"select * from t where 5 > id", "IndexScan t USING t_id (id < 5)", 5},
		{"select * from t where id between 3 and 4", "IndexScan t USING t_id (id >= 3 AND id <= 4)", 2},
		{"select * from t where id = 2.5", "SeqScan t filter=(id = 2.5)", 0},
		{"select * from t where score < 1", "SeqScan t filter=(score < 1)", 2},
		{"select count(*) from t a join t b on a.id = b.id", "IndexNestedLoopJoin t AS b USING t_id", 1},
		{"select count(*) from t a join t b on a.score = b.score", "HashJoin on a.score = b.score", 1},
	}
	for _, tc := range tests {
		st, err := sql.Parse(tc.q)
		if err != nil {
			t.Fatal(err)
		}
		op, err := p.PlanSelect(st.(*sql.Select))
		if err != nil {
			t.Fatalf("%s: %v", tc.q, err)
		}
		if plan := strings.Join(Explain(op), "\n"); !strings.Contains(plan, tc.plan) {
			t.Errorf("%s:\n%s\nwant %q", tc.q, plan, tc.plan)
		}
		rows, err := Run(op)
		if err != nil || len(rows) != tc.rows {
			t.Errorf("%s: %d rows, %v", tc.q, len(rows), err)
		}
	}
}

func TestPlannerTypeErrors(t *testing.T) {
	p := fixture(t)
	for _, q := range []string{
		"select * from t where name = 1",
		"select * from t a join t b on a.name = b.score",
		"select * from t where score > 'x'",
	} {
		st, _ := sql.Parse(q)
		if _, err := p.PlanSelect(st.(*sql.Select)); !dberr.Is(err, dberr.DatatypeMismatch) {
			t.Errorf("%s: want a plan-time type error, got %v", q, err)
		}
	}
}
