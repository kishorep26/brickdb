package catalog

import (
	"testing"

	"github.com/kishorep26/brickdb/buffer"
	"github.com/kishorep26/brickdb/storage"
	"github.com/kishorep26/brickdb/types"
	"github.com/kishorep26/brickdb/vfs"
)

func newCatalog(t *testing.T) (*Catalog, *buffer.Pool) {
	t.Helper()
	f, _ := vfs.NewMem().OpenFile("db")
	d, _ := storage.NewDiskManager(f)
	pool := buffer.New(d, 16)
	if err := Bootstrap(pool, [16]byte{4, 2}); err != nil {
		t.Fatal(err)
	}
	c, err := Load(pool)
	if err != nil {
		t.Fatal(err)
	}
	return c, pool
}

func TestCatalogLifecycle(t *testing.T) {
	c, pool := newCatalog(t)
	m := buffer.Unlogged{}
	uuid, lsn, err := ReadMeta(pool)
	if err != nil || uuid != [16]byte{4, 2} || lsn != 0 {
		t.Fatalf("meta: %v %d %v", uuid, lsn, err)
	}
	cols := []Column{{Name: "id", Type: types.Int, NotNull: true}, {Name: "name", Type: types.Text}}
	tb, err := c.CreateTable(m, "users", cols)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.CreateTable(m, "users", cols); err == nil {
		t.Fatal("duplicate table accepted")
	}
	if tb.ColumnIndex("name") != 1 || tb.ColumnIndex("nope") != -1 {
		t.Fatal("ColumnIndex")
	}
	if _, err := c.AddIndex(m, tb, &Index{Name: "users_pkey", Column: "id", Col: 0, Unique: true, Primary: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.AddIndex(m, tb, &Index{Name: "users_pkey", Column: "name", Col: 1}); err == nil {
		t.Fatal("duplicate index name accepted")
	}
	if _, err := c.CreateTable(m, "accounts", cols[:1]); err != nil {
		t.Fatal(err)
	}

	// Everything survives a reload from pages.
	if err := c.Reload(); err != nil {
		t.Fatal(err)
	}
	names := []string{}
	for _, tt := range c.Tables() {
		names = append(names, tt.Name)
	}
	if len(names) != 2 || names[0] != "accounts" || names[1] != "users" {
		t.Fatalf("tables %v", names)
	}
	got, ok := c.Table("users")
	if !ok || len(got.Indexes) != 1 || !got.Indexes[0].Primary || got.Indexes[0].Root == 0 {
		t.Fatalf("reloaded table %+v", got)
	}
	if tt, ix := c.IndexByName("users_pkey"); tt == nil || ix.Column != "id" {
		t.Fatal("IndexByName")
	}

	if err := c.DropTable(m, "accounts"); err != nil {
		t.Fatal(err)
	}
	if err := c.DropTable(m, "accounts"); err == nil {
		t.Fatal("dropping a missing table should fail")
	}
	if err := c.Reload(); err != nil {
		t.Fatal(err)
	}
	if _, ok := c.Table("accounts"); ok {
		t.Fatal("dropped table reappeared after reload")
	}
}

func TestReadMetaRejectsForeignFiles(t *testing.T) {
	f, _ := vfs.NewMem().OpenFile("x")
	_, _ = f.WriteAt(make([]byte, storage.PageSize), 0)
	d, _ := storage.NewDiskManager(f)
	if _, _, err := ReadMeta(buffer.New(d, 8)); err == nil {
		t.Fatal("a zero page was accepted as a meta page")
	}
}
