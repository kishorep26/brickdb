// Package exec plans and executes queries with Volcano-style iterators:
// every operator implements Open/Next/Close and pulls rows from its
// children one at a time.
package exec

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/kishorep26/brickdb/dberr"

	"github.com/kishorep26/brickdb/btree"
	"github.com/kishorep26/brickdb/buffer"
	"github.com/kishorep26/brickdb/catalog"
	"github.com/kishorep26/brickdb/heap"
	"github.com/kishorep26/brickdb/storage"
	"github.com/kishorep26/brickdb/types"
)

// Operator is a node of a physical plan.
type Operator interface {
	Columns() []Column
	Open() error
	// Next returns the next row; ok is false when the input is exhausted.
	Next() (row Row, ok bool, err error)
	Close()
	// Describe returns a one-line description used by EXPLAIN.
	Describe() string
	Children() []Operator
}

// RIDSource is implemented by table access operators so UPDATE and DELETE
// can find the physical location of the row just returned.
type RIDSource interface {
	Operator
	CurrentRID() heap.RID
}

// predicate wraps a compiled boolean expression.
type predicate struct {
	fn   evalFn
	text string
}

func (p *predicate) eval(r Row) (bool, error) {
	if p == nil {
		return true, nil
	}
	v, err := p.fn(r)
	if err != nil {
		return false, err
	}
	if !v.IsNull() && v.T != types.Bool {
		return false, dberr.New(dberr.DatatypeMismatch, "predicate %s must be boolean, not %v", p.text, v.T)
	}
	return truthy(v), nil
}

func tableColumns(ref string, t *catalog.Table) []Column {
	cols := make([]Column, len(t.Columns))
	for i, c := range t.Columns {
		cols[i] = Column{Table: ref, Name: c.Name, Type: c.Type}
	}
	return cols
}

// IndexKey builds the B+tree key of a row's indexed value: the
// order-preserving encoding of the value followed by the RID, which makes
// keys unique even for duplicate values.
func IndexKey(v types.Value, rid heap.RID) []byte {
	k := types.EncodeKey(v)
	k = binary.BigEndian.AppendUint32(k, uint32(rid.Page))
	return binary.BigEndian.AppendUint16(k, rid.Slot)
}

const ridSuffix = 6

func ridFromKey(k []byte) heap.RID {
	n := len(k)
	return heap.RID{
		Page: storage.PageID(binary.BigEndian.Uint32(k[n-6:])),
		Slot: binary.BigEndian.Uint16(k[n-2:]),
	}
}

// ---- SeqScan ----

// SeqScan reads every row of a heap file.
type SeqScan struct {
	pool   *buffer.Pool
	table  *catalog.Table
	ref    string
	filter *predicate
	sc     *heap.Scanner
	rid    heap.RID
}

// Columns implements Operator.
func (s *SeqScan) Columns() []Column { return tableColumns(s.ref, s.table) }

// Open implements Operator.
func (s *SeqScan) Open() error {
	s.sc = heap.Open(s.pool, s.table.Heap).Scan()
	return nil
}

// Next implements Operator.
func (s *SeqScan) Next() (Row, bool, error) {
	for {
		rid, tup, ok, err := s.sc.Next()
		if err != nil || !ok {
			return nil, false, err
		}
		row, err := types.DecodeRow(tup)
		if err != nil {
			return nil, false, err
		}
		if ok, err := s.filter.eval(row); err != nil || !ok {
			if err != nil {
				return nil, false, err
			}
			continue
		}
		s.rid = rid
		return row, true, nil
	}
}

// CurrentRID implements RIDSource.
func (s *SeqScan) CurrentRID() heap.RID { return s.rid }

// Close implements Operator.
func (s *SeqScan) Close() {}

// Describe implements Operator.
func (s *SeqScan) Describe() string {
	d := "SeqScan " + s.table.Name
	if s.ref != s.table.Name {
		d += " AS " + s.ref
	}
	if s.filter != nil {
		d += " filter=" + s.filter.text
	}
	return d
}

// Children implements Operator.
func (s *SeqScan) Children() []Operator { return nil }

// ---- IndexScan ----

// bound is one end of an index range on encoded values.
type bound struct {
	key       []byte // EncodeKey(value); nil = unbounded
	inclusive bool
	text      string
}

// IndexScan reads rows whose indexed value lies in [lo, hi] via the B+tree,
// then fetches each row from the heap.
type IndexScan struct {
	pool   *buffer.Pool
	table  *catalog.Table
	index  *catalog.Index
	ref    string
	lo, hi bound
	filter *predicate
	it     *btree.Iterator
	rid    heap.RID
	done   bool
}

// Columns implements Operator.
func (s *IndexScan) Columns() []Column { return tableColumns(s.ref, s.table) }

// Open implements Operator.
func (s *IndexScan) Open() error {
	start := s.lo.key
	if start == nil {
		start = []byte{0x01} // skip NULLs, which encode as 0x00
	}
	var err error
	s.it, err = btree.Open(s.pool, s.index.Root).Seek(start)
	s.done = false
	return err
}

// Next implements Operator.
func (s *IndexScan) Next() (Row, bool, error) {
	h := heap.Open(s.pool, s.table.Heap)
	for !s.done {
		k, _, ok, err := s.it.Next()
		if err != nil || !ok {
			return nil, false, err
		}
		val := k[:len(k)-ridSuffix]
		if s.lo.key != nil && !s.lo.inclusive && bytes.Equal(val, s.lo.key) {
			continue
		}
		if s.hi.key != nil {
			c := bytes.Compare(val, s.hi.key)
			if c > 0 || (c == 0 && !s.hi.inclusive) {
				s.done = true
				break
			}
		}
		rid := ridFromKey(k)
		tup, err := h.Get(rid)
		if err != nil {
			return nil, false, fmt.Errorf("index %s points to missing row %v: %w", s.index.Name, rid, err)
		}
		row, err := types.DecodeRow(tup)
		if err != nil {
			return nil, false, err
		}
		if ok, err := s.filter.eval(row); err != nil || !ok {
			if err != nil {
				return nil, false, err
			}
			continue
		}
		s.rid = rid
		return row, true, nil
	}
	return nil, false, nil
}

// CurrentRID implements RIDSource.
func (s *IndexScan) CurrentRID() heap.RID { return s.rid }

// Close implements Operator.
func (s *IndexScan) Close() {}

// Describe implements Operator.
func (s *IndexScan) Describe() string {
	d := fmt.Sprintf("IndexScan %s", s.table.Name)
	if s.ref != s.table.Name {
		d += " AS " + s.ref
	}
	d += " USING " + s.index.Name
	col := s.index.Column
	switch {
	case s.lo.key != nil && s.hi.key != nil && bytes.Equal(s.lo.key, s.hi.key):
		d += fmt.Sprintf(" (%s = %s)", col, s.lo.text)
	default:
		var parts []string
		if s.lo.key != nil {
			op := ">"
			if s.lo.inclusive {
				op = ">="
			}
			parts = append(parts, fmt.Sprintf("%s %s %s", col, op, s.lo.text))
		}
		if s.hi.key != nil {
			op := "<"
			if s.hi.inclusive {
				op = "<="
			}
			parts = append(parts, fmt.Sprintf("%s %s %s", col, op, s.hi.text))
		}
		if len(parts) > 0 {
			d += " (" + strings.Join(parts, " AND ") + ")"
		} else {
			d += " (full index order)"
		}
	}
	if s.filter != nil {
		d += " filter=" + s.filter.text
	}
	return d
}

// Children implements Operator.
func (s *IndexScan) Children() []Operator { return nil }

// ---- Values (SELECT without FROM) ----

// Values produces one empty row.
type Values struct{ done bool }

// Columns implements Operator.
func (v *Values) Columns() []Column { return nil }

// Open implements Operator.
func (v *Values) Open() error { v.done = false; return nil }

// Next implements Operator.
func (v *Values) Next() (Row, bool, error) {
	if v.done {
		return nil, false, nil
	}
	v.done = true
	return Row{}, true, nil
}

// Close implements Operator.
func (v *Values) Close() {}

// Describe implements Operator.
func (v *Values) Describe() string { return "Result (one row)" }

// Children implements Operator.
func (v *Values) Children() []Operator { return nil }

// ---- Filter ----

// Filter passes rows satisfying a predicate.
type Filter struct {
	child Operator
	pred  *predicate
}

// Columns implements Operator.
func (f *Filter) Columns() []Column { return f.child.Columns() }

// Open implements Operator.
func (f *Filter) Open() error { return f.child.Open() }

// Next implements Operator.
func (f *Filter) Next() (Row, bool, error) {
	for {
		r, ok, err := f.child.Next()
		if err != nil || !ok {
			return nil, false, err
		}
		if pass, err := f.pred.eval(r); err != nil || pass {
			return r, err == nil, err
		}
	}
}

// Close implements Operator.
func (f *Filter) Close() { f.child.Close() }

// Describe implements Operator.
func (f *Filter) Describe() string { return "Filter " + f.pred.text }

// Children implements Operator.
func (f *Filter) Children() []Operator { return []Operator{f.child} }

// ---- Project ----

// Project computes output expressions.
type Project struct {
	child Operator
	exprs []evalFn
	cols  []Column
	texts []string
}

// Columns implements Operator.
func (p *Project) Columns() []Column { return p.cols }

// Open implements Operator.
func (p *Project) Open() error { return p.child.Open() }

// Next implements Operator.
func (p *Project) Next() (Row, bool, error) {
	r, ok, err := p.child.Next()
	if err != nil || !ok {
		return nil, false, err
	}
	out := make(Row, len(p.exprs))
	for i, e := range p.exprs {
		if out[i], err = e(r); err != nil {
			return nil, false, err
		}
	}
	return out, true, nil
}

// Close implements Operator.
func (p *Project) Close() { p.child.Close() }

// Describe implements Operator.
func (p *Project) Describe() string { return "Project " + strings.Join(p.texts, ", ") }

// Children implements Operator.
func (p *Project) Children() []Operator { return []Operator{p.child} }

// ---- NestedLoopJoin ----

// NestedLoopJoin joins every left row with every (materialized) right row.
type NestedLoopJoin struct {
	left, right Operator
	pred        *predicate
	rightRows   []Row
	cur         Row
	pos         int
}

// Columns implements Operator.
func (j *NestedLoopJoin) Columns() []Column {
	return append(append([]Column(nil), j.left.Columns()...), j.right.Columns()...)
}

// Open implements Operator.
func (j *NestedLoopJoin) Open() error {
	rows, err := drain(j.right)
	if err != nil {
		return err
	}
	j.rightRows, j.cur, j.pos = rows, nil, 0
	return j.left.Open()
}

// Next implements Operator.
func (j *NestedLoopJoin) Next() (Row, bool, error) {
	for {
		if j.cur == nil || j.pos >= len(j.rightRows) {
			l, ok, err := j.left.Next()
			if err != nil || !ok {
				return nil, false, err
			}
			j.cur, j.pos = l, 0
			continue
		}
		r := j.rightRows[j.pos]
		j.pos++
		out := concat(j.cur, r)
		if ok, err := j.pred.eval(out); err != nil || ok {
			return out, err == nil, err
		}
	}
}

// Close implements Operator.
func (j *NestedLoopJoin) Close() { j.left.Close(); j.rightRows = nil }

// Describe implements Operator.
func (j *NestedLoopJoin) Describe() string {
	if j.pred == nil {
		return "NestedLoopJoin (cross)"
	}
	return "NestedLoopJoin on " + j.pred.text
}

// Children implements Operator.
func (j *NestedLoopJoin) Children() []Operator { return []Operator{j.left, j.right} }

// ---- HashJoin ----

// HashJoin builds a hash table on the right input's join key and probes it
// with each left row.
type HashJoin struct {
	left, right       Operator
	leftKey, rightKey evalFn
	keyText           string
	extra             *predicate
	table             map[string][]Row
	cur               Row
	matches           []Row
	pos               int
}

// hashKey normalizes numerics so 1 and 1.0 hash equally, and prefixes a
// type class so values of different types can never collide (EncodeKey
// itself is only order-preserving within one type).
func hashKey(v types.Value) (string, bool) {
	if v.IsNull() {
		return "", false
	}
	class := byte('n')
	switch v.T {
	case types.Text:
		class = 't'
	case types.Bool:
		class = 'b'
	}
	if v.T == types.Float && v.F == math.Trunc(v.F) && math.Abs(v.F) < 1<<62 {
		v = types.NewInt(int64(v.F))
	}
	return string(class) + string(types.EncodeKey(v)), true
}

// Columns implements Operator.
func (j *HashJoin) Columns() []Column {
	return append(append([]Column(nil), j.left.Columns()...), j.right.Columns()...)
}

// Open implements Operator.
func (j *HashJoin) Open() error {
	rows, err := drain(j.right)
	if err != nil {
		return err
	}
	j.table = map[string][]Row{}
	for _, r := range rows {
		v, err := j.rightKey(r)
		if err != nil {
			return err
		}
		if k, ok := hashKey(v); ok {
			j.table[k] = append(j.table[k], r)
		}
	}
	j.cur, j.matches, j.pos = nil, nil, 0
	return j.left.Open()
}

// Next implements Operator.
func (j *HashJoin) Next() (Row, bool, error) {
	for {
		if j.pos >= len(j.matches) {
			l, ok, err := j.left.Next()
			if err != nil || !ok {
				return nil, false, err
			}
			v, err := j.leftKey(l)
			if err != nil {
				return nil, false, err
			}
			k, ok := hashKey(v)
			if !ok {
				continue
			}
			j.cur, j.matches, j.pos = l, j.table[k], 0
			continue
		}
		out := concat(j.cur, j.matches[j.pos])
		j.pos++
		if ok, err := j.extra.eval(out); err != nil || ok {
			return out, err == nil, err
		}
	}
}

// Close implements Operator.
func (j *HashJoin) Close() { j.left.Close(); j.table = nil }

// Describe implements Operator.
func (j *HashJoin) Describe() string {
	d := "HashJoin on " + j.keyText
	if j.extra != nil {
		d += " filter=" + j.extra.text
	}
	return d
}

// Children implements Operator.
func (j *HashJoin) Children() []Operator { return []Operator{j.left, j.right} }

// ---- IndexNestedLoopJoin ----

// IndexNestedLoopJoin looks up each left row's key in an index of the
// inner table.
type IndexNestedLoopJoin struct {
	pool    *buffer.Pool
	left    Operator
	table   *catalog.Table
	index   *catalog.Index
	ref     string
	leftKey evalFn
	keyText string
	extra   *predicate // evaluated on the joined row
	cur     Row
	it      *btree.Iterator
	prefix  []byte
}

// Columns implements Operator.
func (j *IndexNestedLoopJoin) Columns() []Column {
	return append(append([]Column(nil), j.left.Columns()...), tableColumns(j.ref, j.table)...)
}

// Open implements Operator.
func (j *IndexNestedLoopJoin) Open() error { j.cur, j.it = nil, nil; return j.left.Open() }

// Next implements Operator.
func (j *IndexNestedLoopJoin) Next() (Row, bool, error) {
	h := heap.Open(j.pool, j.table.Heap)
	tree := btree.Open(j.pool, j.index.Root)
	colType := j.table.Columns[j.index.Col].Type
	for {
		if j.it == nil {
			l, ok, err := j.left.Next()
			if err != nil || !ok {
				return nil, false, err
			}
			v, err := j.leftKey(l)
			if err != nil {
				return nil, false, err
			}
			if v.IsNull() {
				continue
			}
			cv, err := types.Coerce(v, colType)
			if err != nil {
				if _, cmpErr := types.Compare(v, types.Value{T: colType}); cmpErr != nil &&
					!(v.T == types.Float && colType == types.Int) {
					return nil, false, cmpErr // e.g. TEXT = INTEGER: an error, like the other operators
				}
				continue // comparable but unrepresentable (2.5 vs INTEGER): no match
			}
			j.prefix = types.EncodeKey(cv)
			if j.it, err = tree.Seek(j.prefix); err != nil {
				return nil, false, err
			}
			j.cur = l
		}
		k, _, ok, err := j.it.Next()
		if err != nil {
			return nil, false, err
		}
		if !ok || !bytes.Equal(k[:len(k)-ridSuffix], j.prefix) {
			j.it = nil
			continue
		}
		tup, err := h.Get(ridFromKey(k))
		if err != nil {
			return nil, false, err
		}
		inner, err := types.DecodeRow(tup)
		if err != nil {
			return nil, false, err
		}
		out := concat(j.cur, inner)
		if ok, err := j.extra.eval(out); err != nil || ok {
			return out, err == nil, err
		}
	}
}

// Close implements Operator.
func (j *IndexNestedLoopJoin) Close() { j.left.Close() }

// Describe implements Operator.
func (j *IndexNestedLoopJoin) Describe() string {
	d := fmt.Sprintf("IndexNestedLoopJoin %s", j.table.Name)
	if j.ref != j.table.Name {
		d += " AS " + j.ref
	}
	d += fmt.Sprintf(" USING %s on %s", j.index.Name, j.keyText)
	if j.extra != nil {
		d += " filter=" + j.extra.text
	}
	return d
}

// Children implements Operator.
func (j *IndexNestedLoopJoin) Children() []Operator { return []Operator{j.left} }

// ---- HashAggregate ----

type aggSpec struct {
	name     string // COUNT SUM AVG MIN MAX
	arg      evalFn // nil for COUNT(*)
	distinct bool
	text     string
}

type aggState struct {
	count   int64
	sumI    int64
	sumF    float64
	isFloat bool
	minmax  types.Value
	seen    map[string]bool
}

func (a *aggSpec) update(st *aggState, r Row) error {
	if a.arg == nil {
		st.count++
		return nil
	}
	v, err := a.arg(r)
	if err != nil || v.IsNull() {
		return err
	}
	if a.distinct {
		k := string(types.EncodeKey(v))
		if st.seen[k] {
			return nil
		}
		if st.seen == nil {
			st.seen = map[string]bool{}
		}
		st.seen[k] = true
	}
	st.count++
	switch a.name {
	case "SUM", "AVG":
		switch v.T {
		case types.Int:
			if a.name == "SUM" && !st.isFloat {
				s, err := types.AddInt(st.sumI, v.I)
				if err != nil {
					return err
				}
				st.sumI = s
			}
			st.sumF += float64(v.I)
		case types.Float:
			st.isFloat = true
			st.sumF += v.F
		default:
			return dberr.New(dberr.DatatypeMismatch, "%s requires a numeric argument, got %v", a.name, v.T)
		}
	case "MIN", "MAX":
		if st.count == 1 {
			st.minmax = v
			return nil
		}
		c, err := types.Compare(v, st.minmax)
		if err != nil {
			return err
		}
		if (a.name == "MIN" && c < 0) || (a.name == "MAX" && c > 0) {
			st.minmax = v
		}
	}
	return nil
}

func (a *aggSpec) result(st *aggState) types.Value {
	switch a.name {
	case "COUNT":
		return types.NewInt(st.count)
	case "SUM":
		if st.count == 0 {
			return types.Value{}
		}
		if st.isFloat {
			return types.NewFloat(st.sumF)
		}
		return types.NewInt(st.sumI)
	case "AVG":
		if st.count == 0 {
			return types.Value{}
		}
		return types.NewFloat(st.sumF / float64(st.count))
	default:
		return st.minmax
	}
}

// HashAggregate groups its input and computes aggregates. Output columns are
// the group keys followed by the aggregate results.
type HashAggregate struct {
	child     Operator
	groups    []evalFn
	groupText []string
	aggs      []*aggSpec
	cols      []Column
	out       []Row
	pos       int
}

// Columns implements Operator.
func (h *HashAggregate) Columns() []Column { return h.cols }

// Open implements Operator.
func (h *HashAggregate) Open() error {
	if err := h.child.Open(); err != nil {
		return err
	}
	defer h.child.Close()
	type group struct {
		keys   Row
		states []aggState
	}
	index := map[string]*group{}
	var order []*group
	for {
		r, ok, err := h.child.Next()
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		keys := make(Row, len(h.groups))
		for i, g := range h.groups {
			if keys[i], err = g(r); err != nil {
				return err
			}
		}
		k := string(types.EncodeRow(keys))
		g := index[k]
		if g == nil {
			g = &group{keys: keys, states: make([]aggState, len(h.aggs))}
			index[k] = g
			order = append(order, g)
		}
		for i, a := range h.aggs {
			if err := a.update(&g.states[i], r); err != nil {
				return err
			}
		}
	}
	if len(order) == 0 && len(h.groups) == 0 {
		order = append(order, &group{states: make([]aggState, len(h.aggs))})
	}
	h.out, h.pos = nil, 0
	for _, g := range order {
		row := append(Row(nil), g.keys...)
		for i, a := range h.aggs {
			row = append(row, a.result(&g.states[i]))
		}
		h.out = append(h.out, row)
	}
	return nil
}

// Next implements Operator.
func (h *HashAggregate) Next() (Row, bool, error) {
	if h.pos >= len(h.out) {
		return nil, false, nil
	}
	h.pos++
	return h.out[h.pos-1], true, nil
}

// Close implements Operator.
func (h *HashAggregate) Close() { h.out = nil }

// Describe implements Operator.
func (h *HashAggregate) Describe() string {
	var aggs []string
	for _, a := range h.aggs {
		aggs = append(aggs, a.text)
	}
	d := "HashAggregate"
	if len(h.groupText) > 0 {
		d += " group=[" + strings.Join(h.groupText, ", ") + "]"
	}
	if len(aggs) > 0 {
		d += " aggs=[" + strings.Join(aggs, ", ") + "]"
	}
	return d
}

// Children implements Operator.
func (h *HashAggregate) Children() []Operator { return []Operator{h.child} }

// ---- Sort ----

type sortKey struct {
	col  int
	desc bool
	text string
}

// Sort materializes its input and sorts it (NULLs first ascending).
type Sort struct {
	child Operator
	keys  []sortKey
	rows  []Row
	pos   int
}

// Columns implements Operator.
func (s *Sort) Columns() []Column { return s.child.Columns() }

// Open implements Operator.
func (s *Sort) Open() error {
	rows, err := drain(s.child)
	if err != nil {
		return err
	}
	sort.SliceStable(rows, func(a, b int) bool {
		for _, k := range s.keys {
			c := types.CompareNullsFirst(rows[a][k.col], rows[b][k.col])
			if c != 0 {
				if k.desc {
					return c > 0
				}
				return c < 0
			}
		}
		return false
	})
	s.rows, s.pos = rows, 0
	return nil
}

// Next implements Operator.
func (s *Sort) Next() (Row, bool, error) {
	if s.pos >= len(s.rows) {
		return nil, false, nil
	}
	s.pos++
	return s.rows[s.pos-1], true, nil
}

// Close implements Operator.
func (s *Sort) Close() { s.rows = nil }

// Describe implements Operator.
func (s *Sort) Describe() string {
	var parts []string
	for _, k := range s.keys {
		p := k.text
		if k.desc {
			p += " DESC"
		}
		parts = append(parts, p)
	}
	return "Sort " + strings.Join(parts, ", ")
}

// Children implements Operator.
func (s *Sort) Children() []Operator { return []Operator{s.child} }

// ---- Limit ----

// Limit skips offset rows and then returns at most limit rows (-1 = all).
type Limit struct {
	child         Operator
	limit, offset int64
	seen          int64
}

// Columns implements Operator.
func (l *Limit) Columns() []Column { return l.child.Columns() }

// Open implements Operator.
func (l *Limit) Open() error { l.seen = 0; return l.child.Open() }

// Next implements Operator.
func (l *Limit) Next() (Row, bool, error) {
	for l.seen < l.offset {
		_, ok, err := l.child.Next()
		if err != nil || !ok {
			return nil, false, err
		}
		l.seen++
	}
	if l.limit >= 0 && l.seen-l.offset >= l.limit {
		return nil, false, nil
	}
	r, ok, err := l.child.Next()
	if ok {
		l.seen++
	}
	return r, ok, err
}

// Close implements Operator.
func (l *Limit) Close() { l.child.Close() }

// Describe implements Operator.
func (l *Limit) Describe() string {
	d := "Limit"
	if l.limit >= 0 {
		d += fmt.Sprintf(" %d", l.limit)
	}
	if l.offset > 0 {
		d += fmt.Sprintf(" offset %d", l.offset)
	}
	return d
}

// Children implements Operator.
func (l *Limit) Children() []Operator { return []Operator{l.child} }

// ---- Distinct ----

// Distinct removes duplicate rows.
type Distinct struct {
	child Operator
	seen  map[string]bool
}

// Columns implements Operator.
func (d *Distinct) Columns() []Column { return d.child.Columns() }

// Open implements Operator.
func (d *Distinct) Open() error { d.seen = map[string]bool{}; return d.child.Open() }

// Next implements Operator.
func (d *Distinct) Next() (Row, bool, error) {
	for {
		r, ok, err := d.child.Next()
		if err != nil || !ok {
			return nil, false, err
		}
		k := string(types.EncodeRow(r))
		if !d.seen[k] {
			d.seen[k] = true
			return r, true, nil
		}
	}
}

// Close implements Operator.
func (d *Distinct) Close() { d.child.Close(); d.seen = nil }

// Describe implements Operator.
func (d *Distinct) Describe() string { return "Distinct" }

// Children implements Operator.
func (d *Distinct) Children() []Operator { return []Operator{d.child} }

// ---- helpers ----

func concat(a, b Row) Row {
	out := make(Row, 0, len(a)+len(b))
	return append(append(out, a...), b...)
}

func drain(op Operator) ([]Row, error) {
	if err := op.Open(); err != nil {
		return nil, err
	}
	defer op.Close()
	var rows []Row
	for {
		r, ok, err := op.Next()
		if err != nil {
			return nil, err
		}
		if !ok {
			return rows, nil
		}
		rows = append(rows, r)
	}
}

// Run executes op to completion and returns all rows.
func Run(op Operator) ([]Row, error) { return drain(op) }

// Explain renders a plan tree, one operator per line.
func Explain(op Operator) []string {
	var lines []string
	var walk func(op Operator, depth int)
	walk = func(op Operator, depth int) {
		prefix := ""
		if depth > 0 {
			prefix = strings.Repeat("  ", depth-1) + "-> "
		}
		lines = append(lines, prefix+op.Describe())
		for _, c := range op.Children() {
			walk(c, depth+1)
		}
	}
	walk(op, 0)
	return lines
}
