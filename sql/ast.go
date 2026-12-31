package sql

import (
	"fmt"
	"strings"

	"github.com/kishorep26/brickdb/types"
)

// Statement is a parsed SQL statement. String renders canonical SQL that
// parses back to an identical tree.
type Statement interface {
	stmt()
	String() string
}

// Expr is a parsed scalar expression.
type Expr interface {
	expr()
	String() string
}

// ---- expressions ----

// Literal is a constant.
type Literal struct{ Value types.Value }

// ColumnRef names a column, optionally qualified by a table or alias.
type ColumnRef struct{ Table, Column string }

// Unary is "-x" or "NOT x".
type Unary struct {
	Op string
	X  Expr
}

// Binary is a binary operator: OR AND = <> < <= > >= + - * / % ||.
type Binary struct {
	Op   string
	L, R Expr
}

// IsNull is "x IS [NOT] NULL".
type IsNull struct {
	X   Expr
	Not bool
}

// InList is "x [NOT] IN (a, b, ...)".
type InList struct {
	X    Expr
	List []Expr
	Not  bool
}

// Between is "x [NOT] BETWEEN lo AND hi".
type Between struct {
	X, Lo, Hi Expr
	Not       bool
}

// Like is "x [NOT] LIKE pattern".
type Like struct {
	X, Pattern Expr
	Not        bool
}

// FuncCall is a function or aggregate call such as COUNT(*) or SUM(x).
type FuncCall struct {
	Name     string // upper case
	Args     []Expr
	Star     bool
	Distinct bool
}

func (*Literal) expr()   {}
func (*ColumnRef) expr() {}
func (*Unary) expr()     {}
func (*Binary) expr()    {}
func (*IsNull) expr()    {}
func (*InList) expr()    {}
func (*Between) expr()   {}
func (*Like) expr()      {}
func (*FuncCall) expr()  {}

func (e *Literal) String() string {
	if (e.Value.T == types.Int && e.Value.I < 0) || (e.Value.T == types.Float && e.Value.F < 0) {
		return "(" + e.Value.SQL() + ")" // never print "--", which would start a comment
	}
	return e.Value.SQL()
}

func (e *ColumnRef) String() string {
	if e.Table != "" {
		return quoteIdent(e.Table) + "." + quoteIdent(e.Column)
	}
	return quoteIdent(e.Column)
}

func (e *Unary) String() string {
	if e.Op == "NOT" {
		return "(NOT " + e.X.String() + ")"
	}
	return "(" + e.Op + e.X.String() + ")"
}

func (e *Binary) String() string { return "(" + e.L.String() + " " + e.Op + " " + e.R.String() + ")" }

func (e *IsNull) String() string {
	if e.Not {
		return "(" + e.X.String() + " IS NOT NULL)"
	}
	return "(" + e.X.String() + " IS NULL)"
}

func (e *InList) String() string {
	not := ""
	if e.Not {
		not = "NOT "
	}
	return "(" + e.X.String() + " " + not + "IN (" + joinExprs(e.List) + "))"
}

func (e *Between) String() string {
	not := ""
	if e.Not {
		not = "NOT "
	}
	return "(" + e.X.String() + " " + not + "BETWEEN " + e.Lo.String() + " AND " + e.Hi.String() + ")"
}

func (e *Like) String() string {
	not := ""
	if e.Not {
		not = "NOT "
	}
	return "(" + e.X.String() + " " + not + "LIKE " + e.Pattern.String() + ")"
}

func (e *FuncCall) String() string {
	if e.Star {
		return e.Name + "(*)"
	}
	d := ""
	if e.Distinct {
		d = "DISTINCT "
	}
	return e.Name + "(" + d + joinExprs(e.Args) + ")"
}

func joinExprs(es []Expr) string {
	s := make([]string, len(es))
	for i, e := range es {
		s[i] = e.String()
	}
	return strings.Join(s, ", ")
}

func quoteIdent(s string) string {
	plain := s != "" && !keywords[strings.ToUpper(s)]
	for i := 0; i < len(s) && plain; i++ {
		c := s[i]
		plain = c == '_' || (c >= 'a' && c <= 'z') || (i > 0 && c >= '0' && c <= '9')
	}
	if plain {
		return s
	}
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

// ---- statements ----

// ColumnDef is a column in CREATE TABLE.
type ColumnDef struct {
	Name       string
	Type       types.Type
	PrimaryKey bool
	NotNull    bool
	Unique     bool
}

// CreateTable is CREATE TABLE.
type CreateTable struct {
	Name        string
	IfNotExists bool
	Columns     []ColumnDef
}

// CreateIndex is CREATE [UNIQUE] INDEX name ON table (column).
type CreateIndex struct {
	Name   string
	Table  string
	Column string
	Unique bool
}

// DropTable is DROP TABLE [IF EXISTS] name.
type DropTable struct {
	Name     string
	IfExists bool
}

// Insert is INSERT INTO t [(cols)] VALUES (...), ...
type Insert struct {
	Table   string
	Columns []string
	Rows    [][]Expr
}

// SelectItem is one output column of a SELECT.
type SelectItem struct {
	Expr  Expr   // nil for * or t.*
	Star  bool   // * or t.*
	Table string // qualifier for t.*
	Alias string
}

// TableRef is a table in FROM, with an optional alias.
type TableRef struct{ Name, Alias string }

// Ref returns the name rows from this table are qualified by.
func (t TableRef) Ref() string {
	if t.Alias != "" {
		return t.Alias
	}
	return t.Name
}

// Join is an inner join; On is nil for a cross join (FROM a, b).
type Join struct {
	Table TableRef
	On    Expr
}

// OrderItem is one ORDER BY key.
type OrderItem struct {
	Expr Expr
	Desc bool
}

// Select is a SELECT query.
type Select struct {
	Distinct bool
	Items    []SelectItem
	From     *TableRef
	Joins    []Join
	Where    Expr
	GroupBy  []Expr
	Having   Expr
	OrderBy  []OrderItem
	Limit    Expr
	Offset   Expr
}

// Assignment is "col = expr" in UPDATE.
type Assignment struct {
	Column string
	Value  Expr
}

// Update is UPDATE t SET ... [WHERE ...].
type Update struct {
	Table string
	Sets  []Assignment
	Where Expr
}

// Delete is DELETE FROM t [WHERE ...].
type Delete struct {
	Table string
	Where Expr
}

// Begin starts an explicit transaction.
type Begin struct{}

// Commit commits the current transaction.
type Commit struct{}

// Rollback aborts the current transaction.
type Rollback struct{}

// Explain shows the plan of a statement instead of running it.
type Explain struct{ Stmt Statement }

// Checkpoint forces a checkpoint.
type Checkpoint struct{}

// ShowTables lists tables.
type ShowTables struct{}

// ShowCluster reports this node's view of the replication cluster.
type ShowCluster struct{}

func (*CreateTable) stmt() {}
func (*CreateIndex) stmt() {}
func (*DropTable) stmt()   {}
func (*Insert) stmt()      {}
func (*Select) stmt()      {}
func (*Update) stmt()      {}
func (*Delete) stmt()      {}
func (*Begin) stmt()       {}
func (*Commit) stmt()      {}
func (*Rollback) stmt()    {}
func (*Explain) stmt()     {}
func (*Checkpoint) stmt()  {}
func (*ShowTables) stmt()  {}
func (*ShowCluster) stmt() {}

func (s *CreateTable) String() string {
	var cols []string
	for _, c := range s.Columns {
		d := quoteIdent(c.Name) + " " + c.Type.String()
		if c.PrimaryKey {
			d += " PRIMARY KEY"
		}
		if c.NotNull {
			d += " NOT NULL"
		}
		if c.Unique {
			d += " UNIQUE"
		}
		cols = append(cols, d)
	}
	ine := ""
	if s.IfNotExists {
		ine = "IF NOT EXISTS "
	}
	return fmt.Sprintf("CREATE TABLE %s%s (%s)", ine, quoteIdent(s.Name), strings.Join(cols, ", "))
}

func (s *CreateIndex) String() string {
	u := ""
	if s.Unique {
		u = "UNIQUE "
	}
	return fmt.Sprintf("CREATE %sINDEX %s ON %s (%s)", u, quoteIdent(s.Name), quoteIdent(s.Table), quoteIdent(s.Column))
}

func (s *DropTable) String() string {
	if s.IfExists {
		return "DROP TABLE IF EXISTS " + quoteIdent(s.Name)
	}
	return "DROP TABLE " + quoteIdent(s.Name)
}

func (s *Insert) String() string {
	var b strings.Builder
	b.WriteString("INSERT INTO " + quoteIdent(s.Table))
	if len(s.Columns) > 0 {
		cols := make([]string, len(s.Columns))
		for i, c := range s.Columns {
			cols[i] = quoteIdent(c)
		}
		b.WriteString(" (" + strings.Join(cols, ", ") + ")")
	}
	b.WriteString(" VALUES ")
	for i, r := range s.Rows {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString("(" + joinExprs(r) + ")")
	}
	return b.String()
}

func (t TableRef) String() string {
	if t.Alias != "" {
		return quoteIdent(t.Name) + " AS " + quoteIdent(t.Alias)
	}
	return quoteIdent(t.Name)
}

func (s *Select) String() string {
	var b strings.Builder
	b.WriteString("SELECT ")
	if s.Distinct {
		b.WriteString("DISTINCT ")
	}
	for i, it := range s.Items {
		if i > 0 {
			b.WriteString(", ")
		}
		switch {
		case it.Star && it.Table != "":
			b.WriteString(quoteIdent(it.Table) + ".*")
		case it.Star:
			b.WriteString("*")
		default:
			b.WriteString(it.Expr.String())
			if it.Alias != "" {
				b.WriteString(" AS " + quoteIdent(it.Alias))
			}
		}
	}
	if s.From != nil {
		b.WriteString(" FROM " + s.From.String())
		for _, j := range s.Joins {
			if j.On == nil {
				b.WriteString(" CROSS JOIN " + j.Table.String())
			} else {
				b.WriteString(" JOIN " + j.Table.String() + " ON " + j.On.String())
			}
		}
	}
	if s.Where != nil {
		b.WriteString(" WHERE " + s.Where.String())
	}
	if len(s.GroupBy) > 0 {
		b.WriteString(" GROUP BY " + joinExprs(s.GroupBy))
	}
	if s.Having != nil {
		b.WriteString(" HAVING " + s.Having.String())
	}
	if len(s.OrderBy) > 0 {
		b.WriteString(" ORDER BY ")
		for i, o := range s.OrderBy {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(o.Expr.String())
			if o.Desc {
				b.WriteString(" DESC")
			}
		}
	}
	if s.Limit != nil {
		b.WriteString(" LIMIT " + s.Limit.String())
	}
	if s.Offset != nil {
		b.WriteString(" OFFSET " + s.Offset.String())
	}
	return b.String()
}

func (s *Update) String() string {
	sets := make([]string, len(s.Sets))
	for i, a := range s.Sets {
		sets[i] = quoteIdent(a.Column) + " = " + a.Value.String()
	}
	out := "UPDATE " + quoteIdent(s.Table) + " SET " + strings.Join(sets, ", ")
	if s.Where != nil {
		out += " WHERE " + s.Where.String()
	}
	return out
}

func (s *Delete) String() string {
	out := "DELETE FROM " + quoteIdent(s.Table)
	if s.Where != nil {
		out += " WHERE " + s.Where.String()
	}
	return out
}

func (*Begin) String() string      { return "BEGIN" }
func (*Commit) String() string     { return "COMMIT" }
func (*Rollback) String() string   { return "ROLLBACK" }
func (s *Explain) String() string  { return "EXPLAIN " + s.Stmt.String() }
func (*Checkpoint) String() string { return "CHECKPOINT" }
func (*ShowTables) String() string { return "SHOW TABLES" }

func (*ShowCluster) String() string { return "SHOW CLUSTER" }
