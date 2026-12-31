package sql

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/kishorep26/brickdb/types"
)

// maxDepth bounds expression nesting so hostile input cannot overflow the
// stack.
const maxDepth = 200

type parser struct {
	toks  []Token
	pos   int
	depth int
}

// Parse parses exactly one statement (a trailing semicolon is allowed).
func Parse(input string) (Statement, error) {
	stmts, err := ParseAll(input)
	if err != nil {
		return nil, err
	}
	if len(stmts) != 1 {
		return nil, fmt.Errorf("expected one statement, got %d", len(stmts))
	}
	return stmts[0], nil
}

// ParseAll parses a semicolon-separated list of statements.
func ParseAll(input string) ([]Statement, error) {
	toks, err := Lex(input)
	if err != nil {
		return nil, err
	}
	p := &parser{toks: toks}
	var out []Statement
	for {
		for p.acceptOp(";") {
		}
		if p.peek().Kind == TEOF {
			return out, nil
		}
		s, err := p.statement()
		if err != nil {
			return nil, err
		}
		out = append(out, s)
		if p.peek().Kind != TEOF && !p.acceptOp(";") {
			return nil, p.errorf("expected ; or end of input, got %v", p.peek())
		}
	}
}

func (p *parser) peek() Token { return p.toks[p.pos] }

func (p *parser) next() Token {
	t := p.toks[p.pos]
	if t.Kind != TEOF {
		p.pos++
	}
	return t
}

func (p *parser) errorf(format string, args ...any) error {
	return &SyntaxError{Pos: p.peek().Pos, Msg: fmt.Sprintf(format, args...)}
}

func (p *parser) isKw(kw string) bool {
	t := p.peek()
	return t.Kind == TKeyword && t.Text == kw
}

func (p *parser) acceptKw(kws ...string) bool {
	save := p.pos
	for _, kw := range kws {
		if !p.isKw(kw) {
			p.pos = save
			return false
		}
		p.next()
	}
	return true
}

func (p *parser) expectKw(kws ...string) error {
	for _, kw := range kws {
		if !p.acceptKw(kw) {
			return p.errorf("expected %s, got %v", kw, p.peek())
		}
	}
	return nil
}

func (p *parser) isOp(op string) bool {
	t := p.peek()
	return t.Kind == TOp && t.Text == op
}

func (p *parser) acceptOp(op string) bool {
	if p.isOp(op) {
		p.next()
		return true
	}
	return false
}

func (p *parser) expectOp(op string) error {
	if !p.acceptOp(op) {
		return p.errorf("expected %q, got %v", op, p.peek())
	}
	return nil
}

func (p *parser) ident() (string, error) {
	t := p.peek()
	if t.Kind != TIdent {
		return "", p.errorf("expected identifier, got %v", t)
	}
	p.next()
	return t.Text, nil
}

func (p *parser) statement() (Statement, error) {
	t := p.peek()
	if t.Kind != TKeyword {
		return nil, p.errorf("expected a statement, got %v", t)
	}
	switch t.Text {
	case "SELECT":
		return p.selectStmt()
	case "INSERT":
		return p.insert()
	case "UPDATE":
		return p.update()
	case "DELETE":
		return p.delete()
	case "CREATE":
		return p.create()
	case "DROP":
		p.next()
		if err := p.expectKw("TABLE"); err != nil {
			return nil, err
		}
		s := &DropTable{IfExists: p.acceptKw("IF", "EXISTS")}
		var err error
		s.Name, err = p.ident()
		return s, err
	case "BEGIN", "START":
		p.next()
		if t.Text == "START" {
			if err := p.expectKw("TRANSACTION"); err != nil {
				return nil, err
			}
		} else if !p.acceptKw("TRANSACTION") {
			p.acceptKw("WORK")
		}
		return &Begin{}, nil
	case "COMMIT", "ROLLBACK":
		p.next()
		if !p.acceptKw("TRANSACTION") {
			p.acceptKw("WORK")
		}
		if t.Text == "COMMIT" {
			return &Commit{}, nil
		}
		return &Rollback{}, nil
	case "EXPLAIN":
		p.next()
		inner, err := p.statement()
		if err != nil {
			return nil, err
		}
		switch inner.(type) {
		case *Select, *Update, *Delete:
		default:
			return nil, p.errorf("EXPLAIN supports SELECT, UPDATE and DELETE")
		}
		return &Explain{Stmt: inner}, nil
	case "CHECKPOINT":
		p.next()
		return &Checkpoint{}, nil
	case "SHOW":
		p.next()
		// CLUSTER is matched as an identifier so it does not become a
		// reserved word.
		if t := p.peek(); t.Kind == TIdent && t.Text == "cluster" {
			p.next()
			return &ShowCluster{}, nil
		}
		if err := p.expectKw("TABLES"); err != nil {
			return nil, err
		}
		return &ShowTables{}, nil
	}
	return nil, p.errorf("unsupported statement %s", t.Text)
}

func (p *parser) create() (Statement, error) {
	p.next() // CREATE
	unique := p.acceptKw("UNIQUE")
	if p.acceptKw("INDEX") {
		s := &CreateIndex{Unique: unique}
		var err error
		if s.Name, err = p.ident(); err != nil {
			return nil, err
		}
		if err := p.expectKw("ON"); err != nil {
			return nil, err
		}
		if s.Table, err = p.ident(); err != nil {
			return nil, err
		}
		if err := p.expectOp("("); err != nil {
			return nil, err
		}
		if s.Column, err = p.ident(); err != nil {
			return nil, err
		}
		if p.isOp(",") {
			return nil, p.errorf("multi-column indexes are not supported")
		}
		return s, p.expectOp(")")
	}
	if unique {
		return nil, p.errorf("expected INDEX after UNIQUE")
	}
	if err := p.expectKw("TABLE"); err != nil {
		return nil, err
	}
	s := &CreateTable{IfNotExists: p.acceptKw("IF", "NOT", "EXISTS")}
	var err error
	if s.Name, err = p.ident(); err != nil {
		return nil, err
	}
	if err := p.expectOp("("); err != nil {
		return nil, err
	}
	for {
		if p.isKw("PRIMARY") {
			return nil, p.errorf("table-level PRIMARY KEY is not supported; mark the column instead")
		}
		var c ColumnDef
		if c.Name, err = p.ident(); err != nil {
			return nil, err
		}
		tt := p.next()
		if tt.Kind != TIdent && tt.Kind != TKeyword {
			return nil, p.errorf("expected a type for column %s", c.Name)
		}
		typ, ok := types.ParseType(tt.Text)
		if !ok {
			return nil, &SyntaxError{tt.Pos, fmt.Sprintf("unknown type %s", tt.Text)}
		}
		c.Type = typ
		if p.acceptOp("(") { // VARCHAR(20), NUMERIC(10,2): size is accepted and ignored
			for !p.acceptOp(")") {
				if p.peek().Kind == TEOF {
					return nil, p.errorf("unterminated type modifier")
				}
				p.next()
			}
		}
		if typ == types.Float && strings.EqualFold(tt.Text, "double") {
			p.acceptKw("PRECISION")
			if p.peek().Kind == TIdent && p.peek().Text == "precision" {
				p.next()
			}
		}
		for {
			switch {
			case p.acceptKw("PRIMARY", "KEY"):
				c.PrimaryKey, c.NotNull = true, true
			case p.acceptKw("NOT", "NULL"):
				c.NotNull = true
			case p.acceptKw("UNIQUE"):
				c.Unique = true
			case p.acceptKw("NULL"):
			default:
				goto doneCons
			}
		}
	doneCons:
		s.Columns = append(s.Columns, c)
		if p.acceptOp(")") {
			break
		}
		if err := p.expectOp(","); err != nil {
			return nil, err
		}
	}
	pk := 0
	for _, c := range s.Columns {
		if c.PrimaryKey {
			pk++
		}
	}
	if pk > 1 {
		return nil, p.errorf("multiple primary keys are not supported")
	}
	return s, nil
}

func (p *parser) insert() (Statement, error) {
	p.next()
	if err := p.expectKw("INTO"); err != nil {
		return nil, err
	}
	s := &Insert{}
	var err error
	if s.Table, err = p.ident(); err != nil {
		return nil, err
	}
	if p.acceptOp("(") {
		for {
			c, err := p.ident()
			if err != nil {
				return nil, err
			}
			s.Columns = append(s.Columns, c)
			if p.acceptOp(")") {
				break
			}
			if err := p.expectOp(","); err != nil {
				return nil, err
			}
		}
	}
	if err := p.expectKw("VALUES"); err != nil {
		return nil, err
	}
	for {
		if err := p.expectOp("("); err != nil {
			return nil, err
		}
		row, err := p.exprList()
		if err != nil {
			return nil, err
		}
		if err := p.expectOp(")"); err != nil {
			return nil, err
		}
		s.Rows = append(s.Rows, row)
		if !p.acceptOp(",") {
			return s, nil
		}
	}
}

func (p *parser) update() (Statement, error) {
	p.next()
	s := &Update{}
	var err error
	if s.Table, err = p.ident(); err != nil {
		return nil, err
	}
	if err := p.expectKw("SET"); err != nil {
		return nil, err
	}
	for {
		var a Assignment
		if a.Column, err = p.ident(); err != nil {
			return nil, err
		}
		if err := p.expectOp("="); err != nil {
			return nil, err
		}
		if a.Value, err = p.expr(); err != nil {
			return nil, err
		}
		s.Sets = append(s.Sets, a)
		if !p.acceptOp(",") {
			break
		}
	}
	if p.acceptKw("WHERE") {
		if s.Where, err = p.expr(); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (p *parser) delete() (Statement, error) {
	p.next()
	if err := p.expectKw("FROM"); err != nil {
		return nil, err
	}
	s := &Delete{}
	var err error
	if s.Table, err = p.ident(); err != nil {
		return nil, err
	}
	if p.acceptKw("WHERE") {
		if s.Where, err = p.expr(); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (p *parser) tableRef() (TableRef, error) {
	var t TableRef
	var err error
	if t.Name, err = p.ident(); err != nil {
		return t, err
	}
	if p.acceptKw("AS") {
		t.Alias, err = p.ident()
	} else if p.peek().Kind == TIdent {
		t.Alias, err = p.ident()
	}
	return t, err
}

func (p *parser) selectStmt() (Statement, error) {
	p.next()
	s := &Select{Distinct: p.acceptKw("DISTINCT")}
	for {
		var it SelectItem
		switch {
		case p.acceptOp("*"):
			it.Star = true
		case p.peek().Kind == TIdent && p.toks[p.pos+1].Kind == TOp && p.toks[p.pos+1].Text == "." &&
			p.toks[p.pos+2].Kind == TOp && p.toks[p.pos+2].Text == "*":
			it.Star, it.Table = true, p.next().Text
			p.next()
			p.next()
		default:
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			it.Expr = e
			if p.acceptKw("AS") {
				if it.Alias, err = p.ident(); err != nil {
					return nil, err
				}
			} else if p.peek().Kind == TIdent {
				it.Alias = p.next().Text
			}
		}
		s.Items = append(s.Items, it)
		if !p.acceptOp(",") {
			break
		}
	}
	var err error
	if p.acceptKw("FROM") {
		from, err := p.tableRef()
		if err != nil {
			return nil, err
		}
		s.From = &from
		for {
			switch {
			case p.acceptOp(","), p.acceptKw("CROSS", "JOIN"):
				t, err := p.tableRef()
				if err != nil {
					return nil, err
				}
				s.Joins = append(s.Joins, Join{Table: t})
				continue
			case p.acceptKw("JOIN"), p.acceptKw("INNER", "JOIN"):
				t, err := p.tableRef()
				if err != nil {
					return nil, err
				}
				if err := p.expectKw("ON"); err != nil {
					return nil, err
				}
				on, err := p.expr()
				if err != nil {
					return nil, err
				}
				s.Joins = append(s.Joins, Join{Table: t, On: on})
				continue
			case p.isKw("LEFT"), p.isKw("RIGHT"):
				return nil, p.errorf("outer joins are not supported")
			}
			break
		}
	}
	if p.acceptKw("WHERE") {
		if s.Where, err = p.expr(); err != nil {
			return nil, err
		}
	}
	if p.acceptKw("GROUP", "BY") {
		if s.GroupBy, err = p.exprList(); err != nil {
			return nil, err
		}
	}
	if p.acceptKw("HAVING") {
		if s.Having, err = p.expr(); err != nil {
			return nil, err
		}
	}
	if p.acceptKw("ORDER", "BY") {
		for {
			var o OrderItem
			if o.Expr, err = p.expr(); err != nil {
				return nil, err
			}
			if p.acceptKw("DESC") {
				o.Desc = true
			} else {
				p.acceptKw("ASC")
			}
			s.OrderBy = append(s.OrderBy, o)
			if !p.acceptOp(",") {
				break
			}
		}
	}
	if p.acceptKw("LIMIT") {
		if s.Limit, err = p.expr(); err != nil {
			return nil, err
		}
	}
	if p.acceptKw("OFFSET") {
		if s.Offset, err = p.expr(); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (p *parser) exprList() ([]Expr, error) {
	var out []Expr
	for {
		e, err := p.expr()
		if err != nil {
			return nil, err
		}
		out = append(out, e)
		if !p.acceptOp(",") {
			return out, nil
		}
	}
}

// ---- expressions, lowest to highest precedence ----

func (p *parser) expr() (Expr, error) {
	p.depth++
	defer func() { p.depth-- }()
	if p.depth > maxDepth {
		return nil, p.errorf("expression nested too deeply")
	}
	return p.or()
}

func (p *parser) or() (Expr, error) {
	l, err := p.and()
	for err == nil && p.acceptKw("OR") {
		var r Expr
		if r, err = p.and(); err == nil {
			l = &Binary{"OR", l, r}
		}
	}
	return l, err
}

func (p *parser) and() (Expr, error) {
	l, err := p.not()
	for err == nil && p.acceptKw("AND") {
		var r Expr
		if r, err = p.not(); err == nil {
			l = &Binary{"AND", l, r}
		}
	}
	return l, err
}

func (p *parser) not() (Expr, error) {
	if p.acceptKw("NOT") {
		p.depth++
		defer func() { p.depth-- }()
		if p.depth > maxDepth {
			return nil, p.errorf("expression nested too deeply")
		}
		x, err := p.not()
		if err != nil {
			return nil, err
		}
		return &Unary{"NOT", x}, nil
	}
	return p.comparison()
}

func (p *parser) comparison() (Expr, error) {
	l, err := p.additive()
	if err != nil {
		return nil, err
	}
	t := p.peek()
	if t.Kind == TOp {
		switch t.Text {
		case "=", "<>", "!=", "<", "<=", ">", ">=":
			p.next()
			r, err := p.additive()
			if err != nil {
				return nil, err
			}
			op := t.Text
			if op == "!=" {
				op = "<>"
			}
			return &Binary{op, l, r}, nil
		}
	}
	if p.acceptKw("IS") {
		not := p.acceptKw("NOT")
		if err := p.expectKw("NULL"); err != nil {
			return nil, err
		}
		return &IsNull{l, not}, nil
	}
	not := false
	if p.isKw("NOT") {
		nt := p.toks[p.pos+1]
		if nt.Kind == TKeyword && (nt.Text == "IN" || nt.Text == "BETWEEN" || nt.Text == "LIKE") {
			p.next()
			not = true
		}
	}
	switch {
	case p.acceptKw("IN"):
		if err := p.expectOp("("); err != nil {
			return nil, err
		}
		list, err := p.exprList()
		if err != nil {
			return nil, err
		}
		return &InList{l, list, not}, p.expectOp(")")
	case p.acceptKw("BETWEEN"):
		lo, err := p.additive()
		if err != nil {
			return nil, err
		}
		if err := p.expectKw("AND"); err != nil {
			return nil, err
		}
		hi, err := p.additive()
		if err != nil {
			return nil, err
		}
		return &Between{l, lo, hi, not}, nil
	case p.acceptKw("LIKE"):
		pat, err := p.additive()
		if err != nil {
			return nil, err
		}
		return &Like{l, pat, not}, nil
	}
	return l, nil
}

func (p *parser) additive() (Expr, error) {
	l, err := p.multiplicative()
	for err == nil && (p.isOp("+") || p.isOp("-") || p.isOp("||")) {
		op := p.next().Text
		var r Expr
		if r, err = p.multiplicative(); err == nil {
			l = &Binary{op, l, r}
		}
	}
	return l, err
}

func (p *parser) multiplicative() (Expr, error) {
	l, err := p.unary()
	for err == nil && (p.isOp("*") || p.isOp("/") || p.isOp("%")) {
		op := p.next().Text
		var r Expr
		if r, err = p.unary(); err == nil {
			l = &Binary{op, l, r}
		}
	}
	return l, err
}

func (p *parser) unary() (Expr, error) {
	if p.isOp("-") || p.isOp("+") {
		op := p.next().Text
		p.depth++
		defer func() { p.depth-- }()
		if p.depth > maxDepth {
			return nil, p.errorf("expression nested too deeply")
		}
		// -9223372036854775808 is a valid INTEGER although its magnitude
		// is not, so fold the sign into the literal for exactly that case.
		if t := p.peek(); op == "-" && t.Kind == TNumber && t.Text == "9223372036854775808" {
			p.next()
			return &Literal{types.NewInt(math.MinInt64)}, nil
		}
		x, err := p.unary()
		if err != nil {
			return nil, err
		}
		if op == "+" {
			return x, nil
		}
		return &Unary{"-", x}, nil
	}
	return p.primary()
}

func (p *parser) primary() (Expr, error) {
	t := p.peek()
	switch t.Kind {
	case TNumber:
		p.next()
		if !strings.ContainsAny(t.Text, ".eE") {
			if i, err := strconv.ParseInt(t.Text, 10, 64); err == nil {
				return &Literal{types.NewInt(i)}, nil
			}
		}
		f, err := strconv.ParseFloat(t.Text, 64)
		if err != nil {
			return nil, &SyntaxError{t.Pos, "invalid number " + t.Text}
		}
		return &Literal{types.NewFloat(f)}, nil
	case TString:
		p.next()
		return &Literal{types.NewText(t.Text)}, nil
	case TKeyword:
		switch t.Text {
		case "TRUE", "FALSE":
			p.next()
			return &Literal{types.NewBool(t.Text == "TRUE")}, nil
		case "NULL":
			p.next()
			return &Literal{}, nil
		}
	case TOp:
		if t.Text == "(" {
			p.next()
			e, err := p.expr()
			if err != nil {
				return nil, err
			}
			return e, p.expectOp(")")
		}
	case TIdent:
		p.next()
		if p.acceptOp("(") {
			f := &FuncCall{Name: strings.ToUpper(t.Text)}
			if p.acceptOp("*") {
				f.Star = true
				return f, p.expectOp(")")
			}
			f.Distinct = p.acceptKw("DISTINCT")
			if !p.isOp(")") {
				args, err := p.exprList()
				if err != nil {
					return nil, err
				}
				f.Args = args
			}
			if f.Distinct && len(f.Args) == 0 {
				return nil, p.errorf("DISTINCT requires an argument")
			}
			return f, p.expectOp(")")
		}
		if p.acceptOp(".") {
			col, err := p.ident()
			if err != nil {
				return nil, err
			}
			return &ColumnRef{Table: t.Text, Column: col}, nil
		}
		return &ColumnRef{Column: t.Text}, nil
	}
	return nil, p.errorf("unexpected %v", t)
}
