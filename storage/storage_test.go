package storage

import (
	"bytes"
	"fmt"
	"math/rand"
	"testing"

	"github.com/kishorep26/brickdb/vfs"
)

func TestDiskManagerReadWrite(t *testing.T) {
	f, _ := vfs.NewMem().OpenFile("data")
	d, err := NewDiskManager(f)
	if err != nil {
		t.Fatal(err)
	}
	a, b := d.AllocatePage(), d.AllocatePage()
	if a != 0 || b != 1 {
		t.Fatalf("got ids %d,%d", a, b)
	}
	buf := make([]byte, PageSize)
	buf[100] = 42
	if err := d.WritePage(b, buf); err != nil {
		t.Fatal(err)
	}
	out := make([]byte, PageSize)
	if err := d.ReadPage(b, out); err != nil || out[100] != 42 {
		t.Fatalf("read back: %v %d", err, out[100])
	}
	// page a was allocated but never written: reads as zeros.
	out[0] = 9
	if err := d.ReadPage(a, out); err != nil || !bytes.Equal(out, make([]byte, PageSize)) {
		t.Fatalf("unwritten page not zero: %v", err)
	}
	if err := d.ReadPage(5, out); err == nil {
		t.Fatal("expected out of range error")
	}
	// Reopen: page count comes from the file size.
	d2, _ := NewDiskManager(f)
	if d2.NumPages() != 2 {
		t.Fatalf("numPages after reopen = %d", d2.NumPages())
	}
}

func TestHeapPageOps(t *testing.T) {
	tests := []struct {
		name string
		run  func(t *testing.T, h HeapPage)
	}{
		{"insert-get", func(t *testing.T, h HeapPage) {
			s, ok := h.Insert([]byte("hello"))
			if !ok || s != 0 {
				t.Fatal("insert failed")
			}
			got, ok := h.Get(s)
			if !ok || string(got) != "hello" {
				t.Fatalf("got %q", got)
			}
		}},
		{"delete-reuses-slot", func(t *testing.T, h HeapPage) {
			h.Insert([]byte("a"))
			h.Insert([]byte("b"))
			h.Insert([]byte("c"))
			if !h.Delete(1) || h.Delete(1) {
				t.Fatal("delete semantics")
			}
			if _, ok := h.Get(1); ok {
				t.Fatal("deleted slot visible")
			}
			s, _ := h.Insert([]byte("d"))
			if s != 1 {
				t.Fatalf("slot not reused: %d", s)
			}
		}},
		{"trailing-slots-trimmed", func(t *testing.T, h HeapPage) {
			h.Insert([]byte("a"))
			h.Insert([]byte("b"))
			h.Delete(1)
			if h.NumSlots() != 1 {
				t.Fatalf("numSlots=%d", h.NumSlots())
			}
		}},
		{"fill-then-compact", func(t *testing.T, h HeapPage) {
			tup := bytes.Repeat([]byte{7}, 100)
			n := 0
			for {
				if _, ok := h.Insert(tup); !ok {
					break
				}
				n++
			}
			if n != (PageSize-heapHeaderSize)/(100+slotSize) {
				t.Fatalf("fit %d tuples", n)
			}
			// delete every other tuple, then a 150-byte tuple must fit by compaction.
			for i := 0; i < n; i += 2 {
				h.Delete(i)
			}
			big := bytes.Repeat([]byte{9}, 150)
			s, ok := h.Insert(big)
			if !ok {
				t.Fatal("compaction insert failed")
			}
			got, _ := h.Get(s)
			if !bytes.Equal(got, big) {
				t.Fatal("corrupt after compaction")
			}
			for i := 1; i < n; i += 2 {
				got, ok := h.Get(i)
				if !ok || !bytes.Equal(got, tup) {
					t.Fatalf("slot %d corrupt", i)
				}
			}
		}},
		{"update-grow-shrink", func(t *testing.T, h HeapPage) {
			s, _ := h.Insert([]byte("short"))
			h.Insert([]byte("other"))
			if !h.Update(s, []byte("a much longer value")) {
				t.Fatal("grow failed")
			}
			if g, _ := h.Get(s); string(g) != "a much longer value" {
				t.Fatalf("got %q", g)
			}
			if !h.Update(s, []byte("x")) {
				t.Fatal("shrink failed")
			}
			if g, _ := h.Get(s); string(g) != "x" {
				t.Fatalf("got %q", g)
			}
			if h.Update(s, make([]byte, PageSize)) {
				t.Fatal("oversized update succeeded")
			}
		}},
		{"too-big", func(t *testing.T, h HeapPage) {
			if _, ok := h.Insert(make([]byte, MaxTupleSize+1)); ok {
				t.Fatal("oversized insert succeeded")
			}
			if _, ok := h.Insert(make([]byte, MaxTupleSize)); !ok {
				t.Fatal("max-size insert failed")
			}
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			p := make([]byte, PageSize)
			InitHeapPage(p)
			tc.run(t, HeapPage(p))
		})
	}
}

// TestHeapPageRandom checks the slotted page against a map model.
func TestHeapPageRandom(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	p := make([]byte, PageSize)
	InitHeapPage(p)
	h := HeapPage(p)
	model := map[int][]byte{}
	for i := 0; i < 20000; i++ {
		switch rng.Intn(3) {
		case 0:
			v := []byte(fmt.Sprintf("%0*d", 1+rng.Intn(200), i))
			if s, ok := h.Insert(v); ok {
				if _, dup := model[s]; dup {
					t.Fatalf("slot %d handed out twice", s)
				}
				model[s] = v
			}
		case 1:
			for s := range model {
				h.Delete(s)
				delete(model, s)
				break
			}
		case 2:
			for s := range model {
				v := []byte(fmt.Sprintf("u%0*d", rng.Intn(300), i))
				if h.Update(s, v) {
					model[s] = v
				}
				break
			}
		}
		if i%500 == 0 {
			for s, v := range model {
				got, ok := h.Get(s)
				if !ok || !bytes.Equal(got, v) {
					t.Fatalf("op %d slot %d mismatch", i, s)
				}
			}
		}
	}
}
