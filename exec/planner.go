package exec

import (
	"bytes"
	"fmt"
	"strings"

	"github.com/kishorep26/brickdb/dberr"

	"github.com/kishorep26/brickdb/buffer"
	"github.com/kishorep26/brickdb/catalog"
	"github.com/kishorep26/brickdb/sql"
	"github.com/kishorep26/brickdb/types"
)

// Planner turns parsed statements into operator trees. It is rule-based:
//
//   - WHERE/ON conjuncts that reference one table are pushed into that
//     table's access path;
//   - an index scan is chosen when a conjunct compares an indexed column
//     with a constant (equality preferred over ranges), otherwise a
//     sequential scan;
//   - joins are left-deep in FROM order; each join uses an index nested
//     loop join if the inner side has an index on an equi-join column, a
//     hash join for other equi-joins, and a nested loop join otherwise.
type Planner struct {
	Pool *buffer.Pool
	Cat  *catalog.Catalog
}

type fromItem struct {
	ref   string
	table *catalog.Table
	cols  []Column
}

type conj struct {
	e      sql.Expr
	tables map[int]bool
	used   bool
}

func (p *Planner) resolveFrom(s *sql.Select) ([]fromItem, error) {
	if s.From == nil {
		return nil, nil
	}
	refs := append([]sql.TableRef{*s.From}, func() []sql.TableRef {
		var out []sql.TableRef
		for _, j := range s.Joins {
			out = append(out, j.Table)
		}
		return out
	}()...)
	var items []fromItem
	seen := map[string]bool{}
	for _, r := range refs {
		t, ok := p.Cat.Table(r.Name)
		if !ok {
			return nil, dberr.New(dberr.UndefinedTable, "table %q does not exist", r.Name)
		}
		if seen[r.Ref()] {
			return nil, dberr.New(dberr.DuplicateObject, "table name %q specified more than once", r.Ref())
		}
		seen[r.Ref()] = true
		items = append(items, fromItem{ref: r.Ref(), table: t, cols: tableColumns(r.Ref(), t)})
	}
	return items, nil
}

// tablesOf returns which FROM items an expression references.
func tablesOf(e sql.Expr, items []fromItem) (map[int]bool, error) {
	out := map[int]bool{}
	for _, r := range refs(e, nil) {
		found := -1
		for i, it := range items {
			if r.Table != "" && r.Table != it.ref {
				continue
			}
			if it.table.ColumnIndex(r.Column) >= 0 {
				if found >= 0 {
					return nil, dberr.New(dberr.AmbiguousColumn, "column reference %q is ambiguous", r.String())
				}
				found = i
			}
		}
		if found < 0 {
			return nil, dberr.New(dberr.UndefinedColumn, "column %q does not exist", r.String())
		}
		out[found] = true
	}
	return out, nil
}

func subset(a, b map[int]bool) bool {
	for k := range a {
		if !b[k] {
			return false
		}
	}
	return true
}

func compilePred(es []sql.Expr, s *scope) (*predicate, error) {
	e := andAll(es)
	if e == nil {
		return nil, nil
	}
	f, err := compile(e, s)
	if err != nil {
		return nil, err
	}
	return &predicate{fn: f, text: e.String()}, nil
}

// PlanAccess plans a single-table scan with a WHERE clause (used by UPDATE
// and DELETE).
func (p *Planner) PlanAccess(t *catalog.Table, where sql.Expr) (RIDSource, error) {
	if where != nil && len(aggregates(where, nil)) > 0 {
		return nil, dberr.New(dberr.GroupingError, "aggregate functions are not allowed in WHERE")
	}
	return p.access(fromItem{ref: t.Name, table: t, cols: tableColumns(t.Name, t)}, conjuncts(where))
}

func (p *Planner) access(it fromItem, cs []sql.Expr) (RIDSource, error) {
	sc := &scope{cols: it.cols}
	var best *catalog.Index
	var bestLo, bestHi bound
	var bestUsed map[int]bool
	bestEq := false
	for _, ix := range it.table.Indexes {
		lo, hi, eq, used := indexBounds(ix, it, cs, sc)
		if lo.key == nil && hi.key == nil {
			continue
		}
		if best == nil || (eq && !bestEq) {
			best, bestLo, bestHi, bestEq, bestUsed = ix, lo, hi, eq, used
		}
	}
	if best == nil {
		filter, err := compilePred(cs, sc)
		if err != nil {
			return nil, err
		}
		return &SeqScan{pool: p.Pool, table: it.table, ref: it.ref, filter: filter}, nil
	}
	// Conjuncts fully captured by the index range need no residual check.
	var residual []sql.Expr
	for i, e := range cs {
		if !bestUsed[i] {
			residual = append(residual, e)
		}
	}
	filter, err := compilePred(residual, sc)
	if err != nil {
		return nil, err
	}
	// Compile every conjunct anyway so errors (e.g. unknown columns) surface.
	if _, err := compilePred(cs, sc); err != nil {
		return nil, err
	}
	return &IndexScan{pool: p.Pool, table: it.table, index: best, ref: it.ref, lo: bestLo, hi: bestHi, filter: filter}, nil
}

func isConst(e sql.Expr) bool {
	return len(refs(e, nil)) == 0 && len(aggregates(e, nil)) == 0
}

// indexBounds derives the tightest key range on ix from conjuncts of the
// form "col op constant" or "col BETWEEN c1 AND c2".
func indexBounds(ix *catalog.Index, it fromItem, cs []sql.Expr, sc *scope) (lo, hi bound, eq bool, used map[int]bool) {
	used = map[int]bool{}
	colType := it.table.Columns[ix.Col].Type
	isCol := func(e sql.Expr) bool {
		c, ok := e.(*sql.ColumnRef)
		if !ok {
			return false
		}
		i, err := sc.resolve(c)
		return err == nil && i == ix.Col
	}
	constKey := func(e sql.Expr) ([]byte, string, bool) {
		v, err := EvalConst(e)
		if err != nil || v.IsNull() {
			return nil, "", false
		}
		cv, err := types.Coerce(v, colType)
		if err != nil {
			return nil, "", false
		}
		return types.EncodeKey(cv), cv.SQL(), true
	}
	tightenLo := func(k []byte, text string, incl bool) {
		if lo.key == nil {
			lo = bound{k, incl, text}
			return
		}
		c := bytes.Compare(k, lo.key)
		if c > 0 || (c == 0 && !incl) {
			lo = bound{k, incl, text}
		}
	}
	tightenHi := func(k []byte, text string, incl bool) {
		if hi.key == nil {
			hi = bound{k, incl, text}
			return
		}
		c := bytes.Compare(k, hi.key)
		if c < 0 || (c == 0 && !incl) {
			hi = bound{k, incl, text}
		}
	}
	flip := map[string]string{"=": "=", "<": ">", "<=": ">=", ">": "<", ">=": "<="}
	for ci, e := range cs {
		switch e := e.(type) {
		case *sql.Binary:
			op, ok := flip[e.Op]
			if !ok {
				continue
			}
			var c sql.Expr
			switch {
			case isCol(e.L) && isConst(e.R):
				op, c = e.Op, e.R
			case isCol(e.R) && isConst(e.L):
				c = e.L
			default:
				continue
			}
			k, text, ok := constKey(c)
			if !ok {
				continue
			}
			used[ci] = true
			switch op {
			case "=":
				tightenLo(k, text, true)
				tightenHi(k, text, true)
				eq = true
			case ">":
				tightenLo(k, text, false)
			case ">=":
				tightenLo(k, text, true)
			case "<":
				tightenHi(k, text, false)
			case "<=":
				tightenHi(k, text, true)
			}
		case *sql.Between:
			if e.Not || !isCol(e.X) || !isConst(e.Lo) || !isConst(e.Hi) {
				continue
			}
			lk, ltext, lok := constKey(e.Lo)
			hk, htext, hok := constKey(e.Hi)
			if lok {
				tightenLo(lk, ltext, true)
			}
			if hok {
				tightenHi(hk, htext, true)
			}
			used[ci] = lok && hok
		}
	}
	eq = eq && lo.key != nil && hi.key != nil && bytes.Equal(lo.key, hi.key)
	return lo, hi, eq, used
}

// PlanSelect plans a SELECT query.
func (p *Planner) PlanSelect(s *sql.Select) (Operator, error) {
	items, err := p.resolveFrom(s)
	if err != nil {
		return nil, err
	}
	all := conjuncts(s.Where)
	for _, j := range s.Joins {
		all = append(all, conjuncts(j.On)...)
	}
	var cs []*conj
	for _, e := range all {
		if len(aggregates(e, nil)) > 0 {
			return nil, dberr.New(dberr.GroupingError, "aggregate functions are not allowed in WHERE or ON")
		}
		ts, err := tablesOf(e, items)
		if err != nil {
			return nil, err
		}
		cs = append(cs, &conj{e: e, tables: ts})
	}
	take := func(pred func(c *conj) bool) []sql.Expr {
		var out []sql.Expr
		for _, c := range cs {
			if !c.used && pred(c) {
				c.used = true
				out = append(out, c.e)
			}
		}
		return out
	}

	var cur Operator
	var curCols []Column
	if len(items) == 0 {
		cur = &Values{}
	} else {
		first, err := p.access(items[0], take(func(c *conj) bool { return subset(c.tables, map[int]bool{0: true}) }))
		if err != nil {
			return nil, err
		}
		cur, curCols = first, items[0].cols
		joined := map[int]bool{0: true}
		for i := 1; i < len(items); i++ {
			inner := items[i]
			innerOnly := take(func(c *conj) bool { return len(c.tables) == 1 && c.tables[i] })
			withI := map[int]bool{i: true}
			for k := range joined {
				withI[k] = true
			}
			joinConds := take(func(c *conj) bool { return c.tables[i] && subset(c.tables, withI) })
			cur, err = p.planJoin(cur, curCols, joined, inner, i, items, innerOnly, joinConds)
			if err != nil {
				return nil, err
			}
			curCols = append(append([]Column(nil), curCols...), inner.cols...)
			joined[i] = true
		}
		if rest := take(func(*conj) bool { return true }); len(rest) > 0 {
			pred, err := compilePred(rest, &scope{cols: curCols})
			if err != nil {
				return nil, err
			}
			cur = &Filter{child: cur, pred: pred}
		}
	}
	if len(items) == 0 {
		if rest := take(func(*conj) bool { return true }); len(rest) > 0 {
			pred, err := compilePred(rest, &scope{})
			if err != nil {
				return nil, err
			}
			cur = &Filter{child: cur, pred: pred}
		}
	}
	return p.planOutput(s, cur, curCols)
}

func (p *Planner) planJoin(left Operator, leftCols []Column, joined map[int]bool, inner fromItem, i int,
	items []fromItem, innerOnly, joinConds []sql.Expr) (Operator, error) {
	combined := &scope{cols: append(append([]Column(nil), leftCols...), inner.cols...)}
	innerScope := &scope{cols: inner.cols}
	leftScope := &scope{cols: leftCols}
	for _, e := range joinConds {
		if b, ok := e.(*sql.Binary); ok {
			if err := checkComparable(b, combined); err != nil {
				return nil, err
			}
		}
	}

	// Equi-join candidates: one side references only the inner table, the
	// other only already-joined tables.
	type equi struct {
		idx         int
		left, right sql.Expr
	}
	var equis []equi
	for k, e := range joinConds {
		b, ok := e.(*sql.Binary)
		if !ok || b.Op != "=" {
			continue
		}
		lt, err1 := tablesOf(b.L, items)
		rt, err2 := tablesOf(b.R, items)
		if err1 != nil || err2 != nil || len(lt) == 0 || len(rt) == 0 {
			continue
		}
		innerSet := map[int]bool{i: true}
		switch {
		case subset(lt, joined) && subset(rt, innerSet):
			equis = append(equis, equi{k, b.L, b.R})
		case subset(rt, joined) && subset(lt, innerSet):
			equis = append(equis, equi{k, b.R, b.L})
		}
	}
	others := func(skip int) []sql.Expr {
		var out []sql.Expr
		for k, e := range joinConds {
			if k != skip {
				out = append(out, e)
			}
		}
		return out
	}

	// 1. Index nested loop join on an indexed inner column.
	for _, eq := range equis {
		cr, ok := eq.right.(*sql.ColumnRef)
		if !ok {
			continue
		}
		col, err := innerScope.resolve(cr)
		if err != nil {
			continue
		}
		for _, ix := range inner.table.Indexes {
			if ix.Col != col {
				continue
			}
			lk, err := compile(eq.left, leftScope)
			if err != nil {
				return nil, err
			}
			extra, err := compilePred(append(append([]sql.Expr(nil), innerOnly...), others(eq.idx)...), combined)
			if err != nil {
				return nil, err
			}
			return &IndexNestedLoopJoin{
				pool: p.Pool, left: left, table: inner.table, index: ix, ref: inner.ref,
				leftKey: lk, keyText: fmt.Sprintf("%s = %s", eq.left, eq.right), extra: extra,
			}, nil
		}
	}

	right, err := p.access(inner, innerOnly)
	if err != nil {
		return nil, err
	}
	// 2. Hash join on any equi-join condition.
	if len(equis) > 0 {
		eq := equis[0]
		lk, err := compile(eq.left, leftScope)
		if err != nil {
			return nil, err
		}
		rk, err := compile(eq.right, innerScope)
		if err != nil {
			return nil, err
		}
		extra, err := compilePred(others(eq.idx), combined)
		if err != nil {
			return nil, err
		}
		return &HashJoin{left: left, right: right, leftKey: lk, rightKey: rk,
			keyText: fmt.Sprintf("%s = %s", eq.left, eq.right), extra: extra}, nil
	}
	// 3. Nested loop join.
	pred, err := compilePred(joinConds, combined)
	if err != nil {
		return nil, err
	}
	return &NestedLoopJoin{left: left, right: right, pred: pred}, nil
}

func outputName(it sql.SelectItem) string {
	if it.Alias != "" {
		return it.Alias
	}
	switch e := it.Expr.(type) {
	case *sql.ColumnRef:
		return e.Column
	case *sql.FuncCall:
		return strings.ToLower(e.Name)
	}
	return "?column?"
}

// planOutput adds aggregation, HAVING, projection, DISTINCT, ORDER BY and
// LIMIT on top of the FROM/WHERE plan.
func (p *Planner) planOutput(s *sql.Select, cur Operator, cols []Column) (Operator, error) {
	var aggCalls []*sql.FuncCall
	for _, it := range s.Items {
		if it.Expr != nil {
			aggCalls = aggregates(it.Expr, aggCalls)
		}
	}
	if s.Having != nil {
		aggCalls = aggregates(s.Having, aggCalls)
	}
	for _, o := range s.OrderBy {
		aggCalls = aggregates(o.Expr, aggCalls)
	}
	for _, g := range s.GroupBy {
		if len(aggregates(g, nil)) > 0 {
			return nil, dberr.New(dberr.GroupingError, "aggregate functions are not allowed in GROUP BY")
		}
	}
	base := &scope{cols: cols}
	projScope := base
	if len(s.GroupBy) > 0 || len(aggCalls) > 0 {
		agg := &HashAggregate{child: cur}
		post := &scope{groups: map[string]int{}, aggs: map[string]int{}, agg: true}
		for _, g := range s.GroupBy {
			f, err := compile(g, base)
			if err != nil {
				return nil, err
			}
			post.groups[g.String()] = len(agg.groups)
			agg.groups = append(agg.groups, f)
			agg.groupText = append(agg.groupText, g.String())
			name := g.String()
			if cr, ok := g.(*sql.ColumnRef); ok {
				name = cr.Column
			}
			post.cols = append(post.cols, Column{Name: name, Type: staticType(g, base)})
		}
		for _, fc := range aggCalls {
			key := fc.String()
			if _, dup := post.aggs[key]; dup {
				continue
			}
			spec := &aggSpec{name: fc.Name, distinct: fc.Distinct, text: key}
			switch {
			case fc.Star:
				if fc.Name != "COUNT" {
					return nil, dberr.New(dberr.FeatureNotSupported, "%s(*) is not supported", fc.Name)
				}
			case len(fc.Args) != 1:
				return nil, dberr.New(dberr.GroupingError, "aggregate %s takes exactly one argument", fc.Name)
			default:
				if len(aggregates(fc.Args[0], nil)) > 0 {
					return nil, dberr.New(dberr.GroupingError, "aggregate function calls cannot be nested")
				}
				f, err := compile(fc.Args[0], base)
				if err != nil {
					return nil, err
				}
				spec.arg = f
			}
			post.aggs[key] = len(agg.groups) + len(agg.aggs)
			agg.aggs = append(agg.aggs, spec)
			post.cols = append(post.cols, Column{Name: key, Type: aggType(fc, base)})
		}
		agg.cols = post.cols
		cur = agg
		if s.Having != nil {
			pred, err := compilePred([]sql.Expr{s.Having}, post)
			if err != nil {
				return nil, err
			}
			cur = &Filter{child: cur, pred: pred}
		}
		projScope = post
	} else if s.Having != nil {
		return nil, dberr.New(dberr.GroupingError, "HAVING requires GROUP BY or an aggregate")
	}

	proj := &Project{child: cur}
	var itemTexts []string
	for _, it := range s.Items {
		if it.Star {
			if projScope.agg {
				return nil, dberr.New(dberr.GroupingError, "SELECT * is not allowed with GROUP BY or aggregates")
			}
			n := 0
			for i, c := range cols {
				if it.Table != "" && c.Table != it.Table {
					continue
				}
				proj.exprs = append(proj.exprs, slot(i))
				proj.cols = append(proj.cols, Column{Name: c.Name, Type: c.Type})
				proj.texts = append(proj.texts, (&sql.ColumnRef{Table: c.Table, Column: c.Name}).String())
				itemTexts = append(itemTexts, "")
				n++
			}
			if n == 0 {
				if it.Table != "" {
					return nil, dberr.New(dberr.UndefinedTable, "missing FROM-clause entry for table %q", it.Table)
				}
				return nil, dberr.New(dberr.InvalidParameter, "SELECT * with no tables specified is not valid")
			}
			continue
		}
		f, err := compile(it.Expr, projScope)
		if err != nil {
			return nil, err
		}
		proj.exprs = append(proj.exprs, f)
		proj.cols = append(proj.cols, Column{Name: outputName(it), Type: staticType(it.Expr, projScope)})
		proj.texts = append(proj.texts, it.Expr.String())
		itemTexts = append(itemTexts, it.Expr.String())
	}
	visible := len(proj.exprs)

	var keys []sortKey
	for _, o := range s.OrderBy {
		k := sortKey{col: -1, desc: o.Desc, text: o.Expr.String()}
		if lit, ok := o.Expr.(*sql.Literal); ok && lit.Value.T == types.Int {
			if lit.Value.I < 1 || lit.Value.I > int64(visible) {
				return nil, dberr.New(dberr.InvalidParameter, "ORDER BY position %d is not in select list", lit.Value.I)
			}
			k.col = int(lit.Value.I - 1)
		}
		if k.col < 0 {
			if cr, ok := o.Expr.(*sql.ColumnRef); ok && cr.Table == "" {
				match := -1
				for i := 0; i < visible; i++ {
					if proj.cols[i].Name == cr.Column {
						if match >= 0 && itemTexts[i] != itemTexts[match] {
							match = -2
							break
						}
						if match == -1 {
							match = i
						}
					}
				}
				if match == -2 {
					return nil, dberr.New(dberr.AmbiguousColumn, "ORDER BY %q is ambiguous", cr.Column)
				}
				k.col = match
			}
		}
		if k.col < 0 {
			for i := 0; i < visible; i++ {
				if itemTexts[i] == o.Expr.String() {
					k.col = i
					break
				}
			}
		}
		if k.col < 0 {
			if s.Distinct {
				return nil, dberr.New(dberr.InvalidParameter, "for SELECT DISTINCT, ORDER BY expressions must appear in select list")
			}
			f, err := compile(o.Expr, projScope)
			if err != nil {
				return nil, err
			}
			k.col = len(proj.exprs)
			proj.exprs = append(proj.exprs, f)
			proj.cols = append(proj.cols, Column{Name: o.Expr.String()})
			proj.texts = append(proj.texts, o.Expr.String())
		}
		keys = append(keys, k)
	}

	var out Operator = proj
	if s.Distinct {
		out = &Distinct{child: out}
	}
	if len(keys) > 0 {
		out = &Sort{child: out, keys: keys}
	}
	if s.Limit != nil || s.Offset != nil {
		lim := &Limit{child: out, limit: -1}
		var err error
		if s.Limit != nil {
			if lim.limit, err = constInt(s.Limit, "LIMIT"); err != nil {
				return nil, err
			}
		}
		if s.Offset != nil {
			if lim.offset, err = constInt(s.Offset, "OFFSET"); err != nil {
				return nil, err
			}
		}
		out = lim
	}
	if len(proj.exprs) > visible {
		trim := &Project{child: out}
		for i := 0; i < visible; i++ {
			trim.exprs = append(trim.exprs, slot(i))
			trim.cols = append(trim.cols, proj.cols[i])
			trim.texts = append(trim.texts, proj.cols[i].Name)
		}
		out = trim
	}
	return out, nil
}

func constInt(e sql.Expr, what string) (int64, error) {
	if !isConst(e) {
		return 0, dberr.New(dberr.InvalidParameter, "%s must be a constant", what)
	}
	v, err := EvalConst(e)
	if err != nil {
		return 0, err
	}
	if v.T != types.Int || v.I < 0 {
		return 0, dberr.New(dberr.InvalidParameter, "%s must be a non-negative integer", what)
	}
	return v.I, nil
}

// CompileRowExpr compiles an expression over the columns of one table (used
// for UPDATE ... SET).
func CompileRowExpr(e sql.Expr, t *catalog.Table) (func(Row) (types.Value, error), error) {
	if len(aggregates(e, nil)) > 0 {
		return nil, dberr.New(dberr.GroupingError, "aggregate functions are not allowed in UPDATE")
	}
	f, err := compile(e, &scope{cols: tableColumns(t.Name, t)})
	if err != nil {
		return nil, err
	}
	return f, nil
}
