package heap

import (
	"bytes"
	"fmt"
	"math/rand"
	"testing"

	"github.com/kishorep26/brickdb/buffer"
	"github.com/kishorep26/brickdb/storage"
	"github.com/kishorep26/brickdb/vfs"
)

func newHeap(t *testing.T) (*File, *buffer.Pool) {
	t.Helper()
	f, _ := vfs.NewMem().OpenFile("data")
	d, _ := storage.NewDiskManager(f)
	d.AllocatePage() // page 0 is reserved for the meta page
	pool := buffer.New(d, 16)
	h, err := Create(pool, buffer.Unlogged{})
	if err != nil {
		t.Fatal(err)
	}
	return h, pool
}

func TestHeapInsertScanDelete(t *testing.T) {
	h, pool := newHeap(t)
	m := buffer.Unlogged{}
	rng := rand.New(rand.NewSource(7))
	model := map[RID][]byte{}
	for i := 0; i < 5000; i++ {
		v := []byte(fmt.Sprintf("row-%d-%s", i, bytes.Repeat([]byte("x"), rng.Intn(300))))
		rid, err := h.Insert(m, v)
		if err != nil {
			t.Fatal(err)
		}
		if _, dup := model[rid]; dup {
			t.Fatalf("duplicate rid %v", rid)
		}
		model[rid] = v
	}
	// delete a third, update a third (some growing so they move)
	i := 0
	for rid, v := range model {
		switch i % 3 {
		case 0:
			if err := h.Delete(m, rid); err != nil {
				t.Fatal(err)
			}
			delete(model, rid)
		case 1:
			nv := append(append([]byte(nil), v...), bytes.Repeat([]byte("y"), rng.Intn(500))...)
			nrid, err := h.Update(m, rid, nv)
			if err != nil {
				t.Fatal(err)
			}
			delete(model, rid)
			model[nrid] = nv
		}
		i++
	}
	seen := 0
	sc := h.Scan()
	for {
		rid, tup, ok, err := sc.Next()
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		want, exists := model[rid]
		if !exists || !bytes.Equal(want, tup) {
			t.Fatalf("scan returned unexpected tuple at %v", rid)
		}
		seen++
	}
	if seen != len(model) {
		t.Fatalf("scan saw %d tuples, want %d", seen, len(model))
	}
	for rid, v := range model {
		got, err := h.Get(rid)
		if err != nil || !bytes.Equal(got, v) {
			t.Fatalf("get %v: %v", rid, err)
		}
	}
	if _, err := h.Get(RID{h.FirstPage(), 9999}); err == nil {
		t.Fatal("expected not found")
	}
	if pool.PinnedCount() != 0 {
		t.Fatal("pin leak")
	}
	if _, err := h.Insert(m, make([]byte, storage.MaxTupleSize+1)); err == nil {
		t.Fatal("oversized tuple accepted")
	}
}
