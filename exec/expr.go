package exec

import (
	"math"
	"strings"
	"unicode/utf8"

	"github.com/kishorep26/brickdb/dberr"

	"github.com/kishorep26/brickdb/sql"
	"github.com/kishorep26/brickdb/types"
)

// Row is a tuple flowing between operators.
type Row = []types.Value

// Column describes one column of an operator's output.
type Column struct {
	Table string // qualifier (table name or alias); empty for computed columns
	Name  string
	Type  types.Type // static type when known (table columns); Null = unknown
}

// evalFn evaluates a compiled expression against a row.
type evalFn func(Row) (types.Value, error)

// scope resolves names while compiling expressions.
type scope struct {
	cols []Column
	// Post-aggregation scopes map the canonical text of GROUP BY expressions
	// and aggregate calls to output slots; plain columns must be grouped.
	groups map[string]int
	aggs   map[string]int
	agg    bool
}

var aggregateFuncs = map[string]bool{"COUNT": true, "SUM": true, "AVG": true, "MIN": true, "MAX": true}

func (s *scope) resolve(c *sql.ColumnRef) (int, error) {
	idx := -1
	for i, col := range s.cols {
		if col.Name == c.Column && (c.Table == "" || c.Table == col.Table) {
			if idx >= 0 {
				return 0, dberr.New(dberr.AmbiguousColumn, "column reference %q is ambiguous", c.String())
			}
			idx = i
		}
	}
	if idx < 0 {
		return 0, dberr.New(dberr.UndefinedColumn, "column %q does not exist", c.String())
	}
	return idx, nil
}

func slot(i int) evalFn { return func(r Row) (types.Value, error) { return r[i], nil } }

// compile turns an AST expression into an evaluator bound to scope s.
func compile(e sql.Expr, s *scope) (evalFn, error) {
	if s.agg {
		if i, ok := s.groups[e.String()]; ok {
			return slot(i), nil
		}
		if f, ok := e.(*sql.FuncCall); ok && aggregateFuncs[f.Name] {
			if i, ok := s.aggs[f.String()]; ok {
				return slot(i), nil
			}
		}
	}
	switch e := e.(type) {
	case *sql.Literal:
		v := e.Value
		return func(Row) (types.Value, error) { return v, nil }, nil
	case *sql.ColumnRef:
		if s.agg {
			return nil, dberr.New(dberr.GroupingError, "column %q must appear in the GROUP BY clause or be used in an aggregate function", e.String())
		}
		i, err := s.resolve(e)
		if err != nil {
			return nil, err
		}
		return slot(i), nil
	case *sql.Unary:
		x, err := compile(e.X, s)
		if err != nil {
			return nil, err
		}
		if e.Op == "NOT" {
			return func(r Row) (types.Value, error) {
				v, err := x(r)
				if err != nil || v.IsNull() {
					return types.Value{}, err
				}
				if v.T != types.Bool {
					return types.Value{}, dberr.New(dberr.DatatypeMismatch, "argument of NOT must be boolean, not %v", v.T)
				}
				return types.NewBool(!v.B), nil
			}, nil
		}
		return func(r Row) (types.Value, error) {
			v, err := x(r)
			if err != nil {
				return v, err
			}
			return types.Arith("-", types.NewInt(0), v)
		}, nil
	case *sql.Binary:
		l, err := compile(e.L, s)
		if err != nil {
			return nil, err
		}
		r, err := compile(e.R, s)
		if err != nil {
			return nil, err
		}
		if err := checkComparable(e, s); err != nil {
			return nil, err
		}
		return binaryOp(e.Op, l, r), nil
	case *sql.IsNull:
		x, err := compile(e.X, s)
		if err != nil {
			return nil, err
		}
		return func(r Row) (types.Value, error) {
			v, err := x(r)
			return types.NewBool(v.IsNull() != e.Not), err
		}, nil
	case *sql.Between:
		x, err := compile(e.X, s)
		if err != nil {
			return nil, err
		}
		lo, err := compile(e.Lo, s)
		if err != nil {
			return nil, err
		}
		hi, err := compile(e.Hi, s)
		if err != nil {
			return nil, err
		}
		f := binaryOp("AND", binaryOp(">=", x, lo), binaryOp("<=", x, hi))
		if e.Not {
			return not(f), nil
		}
		return f, nil
	case *sql.InList:
		x, err := compile(e.X, s)
		if err != nil {
			return nil, err
		}
		var list []evalFn
		for _, it := range e.List {
			f, err := compile(it, s)
			if err != nil {
				return nil, err
			}
			list = append(list, f)
		}
		f := func(r Row) (types.Value, error) {
			v, err := x(r)
			if err != nil || v.IsNull() {
				return types.Value{}, err
			}
			sawNull := false
			for _, it := range list {
				w, err := it(r)
				if err != nil {
					return w, err
				}
				if w.IsNull() {
					sawNull = true
					continue
				}
				c, err := types.Compare(v, w)
				if err != nil {
					return types.Value{}, err
				}
				if c == 0 {
					return types.NewBool(true), nil
				}
			}
			if sawNull {
				return types.Value{}, nil
			}
			return types.NewBool(false), nil
		}
		if e.Not {
			return not(f), nil
		}
		return f, nil
	case *sql.Like:
		x, err := compile(e.X, s)
		if err != nil {
			return nil, err
		}
		p, err := compile(e.Pattern, s)
		if err != nil {
			return nil, err
		}
		return func(r Row) (types.Value, error) {
			v, err := x(r)
			if err != nil {
				return v, err
			}
			pv, err := p(r)
			if err != nil || v.IsNull() || pv.IsNull() {
				return types.Value{}, err
			}
			if v.T != types.Text || pv.T != types.Text {
				return types.Value{}, dberr.New(dberr.DatatypeMismatch, "LIKE requires text operands")
			}
			return types.NewBool(likeMatch(v.S, pv.S) != e.Not), nil
		}, nil
	case *sql.FuncCall:
		if aggregateFuncs[e.Name] {
			return nil, dberr.New(dberr.GroupingError, "aggregate function %s is not allowed here", e.Name)
		}
		return compileScalarFunc(e, s)
	}
	return nil, dberr.New(dberr.FeatureNotSupported, "unsupported expression %s", e.String())
}

// staticType infers the type of e when it is evident at plan time; Null
// means unknown (the check is then left to run time).
func staticType(e sql.Expr, s *scope) types.Type {
	if s.agg {
		if i, ok := s.groups[e.String()]; ok {
			return s.cols[i].Type
		}
		if f, ok := e.(*sql.FuncCall); ok && aggregateFuncs[f.Name] {
			if i, ok := s.aggs[f.String()]; ok {
				return s.cols[i].Type
			}
		}
	}
	switch e := e.(type) {
	case *sql.FuncCall:
		switch e.Name {
		case "LOWER", "UPPER":
			return types.Text
		case "LENGTH":
			return types.Int
		case "ABS":
			if len(e.Args) == 1 {
				return staticType(e.Args[0], s)
			}
		case "COALESCE":
			for _, a := range e.Args {
				if t := staticType(a, s); t != types.Null {
					return t
				}
			}
		}
	case *sql.Unary:
		if e.Op == "NOT" {
			return types.Bool
		}
		return staticType(e.X, s)
	case *sql.IsNull, *sql.InList, *sql.Between, *sql.Like:
		return types.Bool
	case *sql.Literal:
		return e.Value.T
	case *sql.ColumnRef:
		if s.agg {
			return types.Null
		}
		if i, err := s.resolve(e); err == nil {
			return s.cols[i].Type
		}
	case *sql.Binary:
		switch e.Op {
		case "+", "-", "*", "/", "%":
			l, r := staticType(e.L, s), staticType(e.R, s)
			switch {
			case l == types.Int && r == types.Int:
				return types.Int
			case (l == types.Int || l == types.Float) && (r == types.Int || r == types.Float):
				return types.Float
			}
		case "||":
			return types.Text
		case "=", "<>", "<", "<=", ">", ">=", "AND", "OR":
			return types.Bool
		}
	}
	return types.Null
}

// aggType is the result type of an aggregate call.
func aggType(f *sql.FuncCall, base *scope) types.Type {
	switch f.Name {
	case "COUNT":
		return types.Int
	case "AVG":
		return types.Float
	}
	if len(f.Args) == 1 {
		return staticType(f.Args[0], base)
	}
	return types.Null
}

// checkComparable rejects comparisons between statically incompatible
// types (for example FLOAT = TEXT) at plan time, so every plan -- a hash
// join included -- reports the same error instead of silently matching
// nothing.
func checkComparable(e *sql.Binary, s *scope) error {
	switch e.Op {
	case "=", "<>", "<", "<=", ">", ">=":
	default:
		return nil
	}
	l, r := staticType(e.L, s), staticType(e.R, s)
	numeric := func(t types.Type) bool { return t == types.Int || t == types.Float }
	if l == types.Null || r == types.Null || l == r || (numeric(l) && numeric(r)) {
		return nil
	}
	return dberr.New(dberr.DatatypeMismatch, "operator does not exist: %v %s %v", l, e.Op, r)
}

func not(f evalFn) evalFn {
	return func(r Row) (types.Value, error) {
		v, err := f(r)
		if err != nil || v.IsNull() {
			return types.Value{}, err
		}
		return types.NewBool(!v.B), nil
	}
}

func asBool(v types.Value, op string) (types.Value, error) {
	if v.IsNull() || v.T == types.Bool {
		return v, nil
	}
	return types.Value{}, dberr.New(dberr.DatatypeMismatch, "argument of %s must be boolean, not %v", op, v.T)
}

func binaryOp(op string, l, r evalFn) evalFn {
	switch op {
	case "AND", "OR":
		isAnd := op == "AND"
		return func(row Row) (types.Value, error) {
			a, err := l(row)
			if err != nil {
				return a, err
			}
			if a, err = asBool(a, op); err != nil {
				return a, err
			}
			// short circuit: FALSE AND x = FALSE, TRUE OR x = TRUE
			if !a.IsNull() && a.B != isAnd {
				return a, nil
			}
			b, err := r(row)
			if err != nil {
				return b, err
			}
			if b, err = asBool(b, op); err != nil {
				return b, err
			}
			if !b.IsNull() && b.B != isAnd {
				return b, nil
			}
			if a.IsNull() || b.IsNull() {
				return types.Value{}, nil
			}
			return types.NewBool(isAnd), nil
		}
	case "=", "<>", "<", "<=", ">", ">=":
		return func(row Row) (types.Value, error) {
			a, err := l(row)
			if err != nil {
				return a, err
			}
			b, err := r(row)
			if err != nil || a.IsNull() || b.IsNull() {
				return types.Value{}, err
			}
			c, err := types.Compare(a, b)
			if err != nil {
				return types.Value{}, err
			}
			var res bool
			switch op {
			case "=":
				res = c == 0
			case "<>":
				res = c != 0
			case "<":
				res = c < 0
			case "<=":
				res = c <= 0
			case ">":
				res = c > 0
			case ">=":
				res = c >= 0
			}
			return types.NewBool(res), nil
		}
	}
	return func(row Row) (types.Value, error) {
		a, err := l(row)
		if err != nil {
			return a, err
		}
		b, err := r(row)
		if err != nil {
			return b, err
		}
		return types.Arith(op, a, b)
	}
}

func compileScalarFunc(e *sql.FuncCall, s *scope) (evalFn, error) {
	if e.Star || e.Distinct {
		return nil, dberr.New(dberr.InvalidParameter, "invalid use of * or DISTINCT in %s", e.Name)
	}
	var args []evalFn
	for _, a := range e.Args {
		f, err := compile(a, s)
		if err != nil {
			return nil, err
		}
		args = append(args, f)
	}
	arity := func(n int) error {
		if len(args) != n {
			return dberr.New(dberr.InvalidParameter, "function %s takes %d argument(s)", e.Name, n)
		}
		return nil
	}
	unaryFn := func(fn func(types.Value) (types.Value, error)) (evalFn, error) {
		if err := arity(1); err != nil {
			return nil, err
		}
		return func(r Row) (types.Value, error) {
			v, err := args[0](r)
			if err != nil || v.IsNull() {
				return types.Value{}, err
			}
			return fn(v)
		}, nil
	}
	text := func(name string, v types.Value) error {
		if v.T != types.Text {
			return dberr.New(dberr.DatatypeMismatch, "function %s requires text, got %v", name, v.T)
		}
		return nil
	}
	switch e.Name {
	case "LOWER", "UPPER":
		return unaryFn(func(v types.Value) (types.Value, error) {
			if err := text(e.Name, v); err != nil {
				return v, err
			}
			if e.Name == "LOWER" {
				return types.NewText(strings.ToLower(v.S)), nil
			}
			return types.NewText(strings.ToUpper(v.S)), nil
		})
	case "LENGTH":
		return unaryFn(func(v types.Value) (types.Value, error) {
			if err := text(e.Name, v); err != nil {
				return v, err
			}
			return types.NewInt(int64(utf8.RuneCountInString(v.S))), nil
		})
	case "ABS":
		return unaryFn(func(v types.Value) (types.Value, error) {
			switch v.T {
			case types.Int:
				if v.I < 0 {
					r, err := types.SubInt(0, v.I) // ABS(MinInt64) overflows
					return types.NewInt(r), err
				}
				return v, nil
			case types.Float:
				return types.NewFloat(math.Abs(v.F)), nil
			}
			return v, dberr.New(dberr.DatatypeMismatch, "function ABS requires a number, got %v", v.T)
		})
	case "COALESCE":
		if len(args) == 0 {
			return nil, dberr.New(dberr.InvalidParameter, "function COALESCE requires arguments")
		}
		return func(r Row) (types.Value, error) {
			for _, a := range args {
				v, err := a(r)
				if err != nil || !v.IsNull() {
					return v, err
				}
			}
			return types.Value{}, nil
		}, nil
	}
	return nil, dberr.New(dberr.UndefinedFunction, "function %s does not exist", strings.ToLower(e.Name))
}

// likeMatch implements SQL LIKE with % (any run) and _ (one character).
func likeMatch(s, pattern string) bool {
	sr, pr := []rune(s), []rune(pattern)
	// iterative matcher with backtracking on the last %
	si, pi, star, mark := 0, 0, -1, 0
	for si < len(sr) {
		switch {
		case pi < len(pr) && (pr[pi] == '_' || pr[pi] == sr[si]):
			si++
			pi++
		case pi < len(pr) && pr[pi] == '%':
			star, mark = pi, si
			pi++
		case star >= 0:
			pi = star + 1
			mark++
			si = mark
		default:
			return false
		}
	}
	for pi < len(pr) && pr[pi] == '%' {
		pi++
	}
	return pi == len(pr)
}

// refs returns every column reference in e.
func refs(e sql.Expr, out []*sql.ColumnRef) []*sql.ColumnRef {
	switch e := e.(type) {
	case *sql.ColumnRef:
		out = append(out, e)
	case *sql.Unary:
		out = refs(e.X, out)
	case *sql.Binary:
		out = refs(e.R, refs(e.L, out))
	case *sql.IsNull:
		out = refs(e.X, out)
	case *sql.Between:
		out = refs(e.Hi, refs(e.Lo, refs(e.X, out)))
	case *sql.InList:
		out = refs(e.X, out)
		for _, x := range e.List {
			out = refs(x, out)
		}
	case *sql.Like:
		out = refs(e.Pattern, refs(e.X, out))
	case *sql.FuncCall:
		for _, x := range e.Args {
			out = refs(x, out)
		}
	}
	return out
}

// aggregates collects aggregate calls in e (not descending into them).
func aggregates(e sql.Expr, out []*sql.FuncCall) []*sql.FuncCall {
	switch e := e.(type) {
	case *sql.FuncCall:
		if aggregateFuncs[e.Name] {
			return append(out, e)
		}
		for _, x := range e.Args {
			out = aggregates(x, out)
		}
	case *sql.Unary:
		out = aggregates(e.X, out)
	case *sql.Binary:
		out = aggregates(e.R, aggregates(e.L, out))
	case *sql.IsNull:
		out = aggregates(e.X, out)
	case *sql.Between:
		out = aggregates(e.Hi, aggregates(e.Lo, aggregates(e.X, out)))
	case *sql.InList:
		out = aggregates(e.X, out)
		for _, x := range e.List {
			out = aggregates(x, out)
		}
	case *sql.Like:
		out = aggregates(e.Pattern, aggregates(e.X, out))
	}
	return out
}

// conjuncts splits an AND tree.
func conjuncts(e sql.Expr) []sql.Expr {
	if e == nil {
		return nil
	}
	if b, ok := e.(*sql.Binary); ok && b.Op == "AND" {
		return append(conjuncts(b.L), conjuncts(b.R)...)
	}
	return []sql.Expr{e}
}

// andAll joins expressions with AND (nil for none).
func andAll(es []sql.Expr) sql.Expr {
	var out sql.Expr
	for _, e := range es {
		if out == nil {
			out = e
		} else {
			out = &sql.Binary{Op: "AND", L: out, R: e}
		}
	}
	return out
}

// EvalConst evaluates an expression that references no columns.
func EvalConst(e sql.Expr) (types.Value, error) {
	f, err := compile(e, &scope{})
	if err != nil {
		return types.Value{}, err
	}
	return f(nil)
}

// truthy reports whether a predicate result selects the row (NULL does not).
func truthy(v types.Value) bool { return v.T == types.Bool && v.B }
