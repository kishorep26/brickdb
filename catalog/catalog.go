// Package catalog stores table and index definitions. The catalog is itself
// a heap file (starting at page 1) holding one JSON record per table, so
// catalog changes are WAL-logged and transactional like any other write.
package catalog

import (
	"encoding/json"
	"fmt"
	"sort"

	"github.com/kishorep26/brickdb/dberr"

	"github.com/kishorep26/brickdb/btree"
	"github.com/kishorep26/brickdb/buffer"
	"github.com/kishorep26/brickdb/heap"
	"github.com/kishorep26/brickdb/storage"
	"github.com/kishorep26/brickdb/types"
)

// Fixed page ids.
const (
	MetaPage                   = storage.MetaPage
	CatalogPage storage.PageID = 1
)

// Column is a table column.
type Column struct {
	Name    string     `json:"name"`
	Type    types.Type `json:"type"`
	NotNull bool       `json:"not_null,omitempty"`
}

// Index is a single-column B+tree index. Index keys are the encoded column
// value followed by the row's RID, so duplicate values are allowed unless
// Unique is set.
type Index struct {
	Name    string         `json:"name"`
	Column  string         `json:"column"`
	Col     int            `json:"col"`
	Unique  bool           `json:"unique,omitempty"`
	Primary bool           `json:"primary,omitempty"`
	Root    storage.PageID `json:"root"`
}

// Table is a table definition.
type Table struct {
	Name    string         `json:"name"`
	Columns []Column       `json:"columns"`
	Heap    storage.PageID `json:"heap"`
	Indexes []*Index       `json:"indexes,omitempty"`

	rid heap.RID
}

// ColumnIndex returns the position of column name, or -1.
func (t *Table) ColumnIndex(name string) int {
	for i, c := range t.Columns {
		if c.Name == name {
			return i
		}
	}
	return -1
}

// Catalog is an in-memory cache of the catalog heap. Reload must be called
// after a rollback so the cache matches the (restored) pages.
type Catalog struct {
	pool   *buffer.Pool
	heap   *heap.File
	tables map[string]*Table
}

// Bootstrap formats a brand-new database (the meta page and an empty
// catalog heap) and flushes it. It runs before the WAL exists. The engine
// bootstraps into a temporary file and renames it into place, so a crash
// can never leave a half-initialized data file under the real name.
func Bootstrap(pool *buffer.Pool, uuid [16]byte) error {
	meta, err := pool.NewPage()
	if err != nil {
		return err
	}
	if meta.ID() != MetaPage {
		return fmt.Errorf("catalog: bootstrap on non-empty file")
	}
	storage.InitMeta(meta.Data(), uuid)
	pool.Unpin(meta, true)
	h, err := heap.Create(pool, buffer.Unlogged{})
	if err != nil {
		return err
	}
	if h.FirstPage() != CatalogPage {
		return fmt.Errorf("catalog: heap at page %d", h.FirstPage())
	}
	return pool.FlushAll()
}

// ReadMeta validates the meta page and returns the database UUID and the
// LSN recorded by the last checkpoint.
func ReadMeta(pool *buffer.Pool) (uuid [16]byte, checkpointLSN uint64, err error) {
	f, err := pool.Fetch(MetaPage)
	if err != nil {
		return uuid, 0, err
	}
	defer pool.Unpin(f, false)
	if !storage.IsMeta(f.Data()) {
		return uuid, 0, fmt.Errorf("catalog: not a BrickDB data file (or written by an incompatible version)")
	}
	return storage.MetaUUID(f.Data()), storage.MetaCheckpointLSN(f.Data()), nil
}

// Load reads the catalog from disk.
func Load(pool *buffer.Pool) (*Catalog, error) {
	c := &Catalog{pool: pool, heap: heap.Open(pool, CatalogPage)}
	return c, c.Reload()
}

// Reload re-reads every catalog record.
func (c *Catalog) Reload() error {
	tables := map[string]*Table{}
	sc := c.heap.Scan()
	for {
		rid, tup, ok, err := sc.Next()
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		row, err := types.DecodeRow(tup)
		if err != nil || len(row) != 1 || row[0].T != types.Text {
			return fmt.Errorf("catalog: bad record at %v", rid)
		}
		t := &Table{}
		if err := json.Unmarshal([]byte(row[0].S), t); err != nil {
			return fmt.Errorf("catalog: record at %v: %w", rid, err)
		}
		t.rid = rid
		tables[t.Name] = t
	}
	c.tables = tables
	return nil
}

// Table returns a table by name.
func (c *Catalog) Table(name string) (*Table, bool) {
	t, ok := c.tables[name]
	return t, ok
}

// Tables returns all tables sorted by name.
func (c *Catalog) Tables() []*Table {
	out := make([]*Table, 0, len(c.tables))
	for _, t := range c.tables {
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// IndexByName finds an index anywhere in the catalog.
func (c *Catalog) IndexByName(name string) (*Table, *Index) {
	for _, t := range c.tables {
		for _, ix := range t.Indexes {
			if ix.Name == name {
				return t, ix
			}
		}
	}
	return nil, nil
}

func encodeTable(t *Table) ([]byte, error) {
	js, err := json.Marshal(t)
	if err != nil {
		return nil, err
	}
	return types.EncodeRow([]types.Value{types.NewText(string(js))}), nil
}

// CreateTable creates a table's heap file and catalog record.
func (c *Catalog) CreateTable(m buffer.Mutator, name string, cols []Column) (*Table, error) {
	if _, exists := c.tables[name]; exists {
		return nil, dberr.New(dberr.DuplicateObject, "table %q already exists", name)
	}
	h, err := heap.Create(c.pool, m)
	if err != nil {
		return nil, err
	}
	t := &Table{Name: name, Columns: cols, Heap: h.FirstPage()}
	rec, err := encodeTable(t)
	if err != nil {
		return nil, err
	}
	if t.rid, err = c.heap.Insert(m, rec); err != nil {
		return nil, err
	}
	c.tables[name] = t
	return t, nil
}

// AddIndex creates an empty B+tree for ix and records it on table t. The
// caller is responsible for populating it from existing rows.
func (c *Catalog) AddIndex(m buffer.Mutator, t *Table, ix *Index) (*btree.Tree, error) {
	if tt, _ := c.IndexByName(ix.Name); tt != nil {
		return nil, dberr.New(dberr.DuplicateObject, "index %q already exists", ix.Name)
	}
	tree, err := btree.Create(c.pool, m)
	if err != nil {
		return nil, err
	}
	ix.Root = tree.Root()
	t.Indexes = append(t.Indexes, ix)
	rec, err := encodeTable(t)
	if err != nil {
		return nil, err
	}
	if t.rid, err = c.heap.Update(m, t.rid, rec); err != nil {
		return nil, err
	}
	return tree, nil
}

// DropTable removes a table's catalog record. Its pages are not reclaimed.
func (c *Catalog) DropTable(m buffer.Mutator, name string) error {
	t, ok := c.tables[name]
	if !ok {
		return dberr.New(dberr.UndefinedTable, "table %q does not exist", name)
	}
	if err := c.heap.Delete(m, t.rid); err != nil {
		return err
	}
	delete(c.tables, name)
	return nil
}
