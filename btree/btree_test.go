package btree

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/kishorep26/brickdb/buffer"
	"github.com/kishorep26/brickdb/storage"
	"github.com/kishorep26/brickdb/vfs"
)

func newTree(tb testing.TB, frames int) (*Tree, *buffer.Pool) {
	tb.Helper()
	f, _ := vfs.NewMem().OpenFile("data")
	d, _ := storage.NewDiskManager(f)
	d.AllocatePage() // meta page
	pool := buffer.New(d, frames)
	tr, err := Create(pool, buffer.Unlogged{})
	if err != nil {
		tb.Fatal(err)
	}
	return tr, pool
}

func ikey(i int) []byte {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], uint64(i))
	return b[:]
}

var m = buffer.Unlogged{}

func TestInsertGetSequentialAndReverse(t *testing.T) {
	tests := []struct {
		name  string
		order func(n int) []int
	}{
		{"ascending", func(n int) []int {
			s := make([]int, n)
			for i := range s {
				s[i] = i
			}
			return s
		}},
		{"descending", func(n int) []int {
			s := make([]int, n)
			for i := range s {
				s[i] = n - 1 - i
			}
			return s
		}},
		{"random", func(n int) []int { return rand.New(rand.NewSource(3)).Perm(n) }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tr, pool := newTree(t, 64)
			const n = 20000
			for _, i := range tc.order(n) {
				if err := tr.Insert(m, ikey(i), []byte(fmt.Sprint(i))); err != nil {
					t.Fatal(err)
				}
			}
			cnt, err := tr.Check()
			if err != nil || cnt != n {
				t.Fatalf("check: %d %v", cnt, err)
			}
			for i := 0; i < n; i += 97 {
				v, ok, err := tr.Get(ikey(i))
				if err != nil || !ok || string(v) != fmt.Sprint(i) {
					t.Fatalf("get %d: %q %v %v", i, v, ok, err)
				}
			}
			if _, ok, _ := tr.Get(ikey(n + 5)); ok {
				t.Fatal("found missing key")
			}
			if err := tr.Insert(m, ikey(5), nil); !errors.Is(err, ErrDuplicateKey) {
				t.Fatalf("want duplicate error, got %v", err)
			}
			if pool.PinnedCount() != 0 {
				t.Fatal("pin leak")
			}
		})
	}
}

func TestRangeScan(t *testing.T) {
	tr, _ := newTree(t, 32)
	for i := 0; i < 5000; i += 2 { // even keys only
		if err := tr.Insert(m, ikey(i), nil); err != nil {
			t.Fatal(err)
		}
	}
	it, err := tr.Seek(ikey(1001)) // not present: should start at 1002
	if err != nil {
		t.Fatal(err)
	}
	want := 1002
	for {
		k, _, ok, err := it.Next()
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		if got := int(binary.BigEndian.Uint64(k)); got != want {
			t.Fatalf("got %d want %d", got, want)
		}
		want += 2
	}
	if want != 5000 {
		t.Fatalf("scan stopped at %d", want)
	}
}

func TestDeleteAllShrinksTree(t *testing.T) {
	tr, pool := newTree(t, 64)
	const n = 15000
	val := bytes.Repeat([]byte("v"), 40)
	for i := 0; i < n; i++ {
		if err := tr.Insert(m, ikey(i), val); err != nil {
			t.Fatal(err)
		}
	}
	perm := rand.New(rand.NewSource(9)).Perm(n)
	for j, i := range perm {
		ok, err := tr.Delete(m, ikey(i))
		if err != nil || !ok {
			t.Fatalf("delete %d: %v %v", i, ok, err)
		}
		if j%5000 == 0 {
			if c, err := tr.Check(); err != nil || c != n-j-1 {
				t.Fatalf("after %d deletes: %d %v", j+1, c, err)
			}
		}
	}
	if ok, _ := tr.Delete(m, ikey(1)); ok {
		t.Fatal("deleted missing key")
	}
	f, _ := pool.Fetch(tr.Root())
	if !isLeaf(f.Data()) || numKeys(f.Data()) != 0 {
		t.Fatal("root should be an empty leaf after deleting everything")
	}
	pool.Unpin(f, false)
}

func TestPutOverwrites(t *testing.T) {
	tr, _ := newTree(t, 16)
	_ = tr.Put(m, []byte("k"), []byte("1"))
	_ = tr.Put(m, []byte("k"), []byte("2"))
	v, ok, _ := tr.Get([]byte("k"))
	if !ok || string(v) != "2" {
		t.Fatalf("got %q", v)
	}
	if err := tr.Put(m, make([]byte, MaxKeySize+1), nil); !errors.Is(err, ErrKeyTooLarge) {
		t.Fatal("oversized key accepted")
	}
}

// runModelOps applies a byte-coded operation stream to the tree and a sorted
// map model and checks they agree. It is shared by a randomized test and the
// fuzz target.
func runModelOps(t *testing.T, ops []byte) {
	tr, pool := newTree(t, 32)
	model := map[string][]byte{}
	for len(ops) >= 3 {
		op, a, b := ops[0], ops[1], ops[2]
		ops = ops[3:]
		// variable-length keys stress separator handling in internal nodes
		key := bytes.Repeat([]byte{a}, 1+int(b)%MaxKeySize/2)
		key = append(key, b)
		switch op % 4 {
		case 0, 1:
			val := bytes.Repeat([]byte{b}, int(a)%MaxValueSize)
			err := tr.Insert(m, key, val)
			if _, exists := model[string(key)]; exists {
				if !errors.Is(err, ErrDuplicateKey) {
					t.Fatalf("expected duplicate, got %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			} else {
				model[string(key)] = val
			}
		case 2:
			ok, err := tr.Delete(m, key)
			if err != nil {
				t.Fatal(err)
			}
			if _, exists := model[string(key)]; exists != ok {
				t.Fatalf("delete reported %v, model %v", ok, exists)
			}
			delete(model, string(key))
		case 3:
			v, ok, err := tr.Get(key)
			mv, exists := model[string(key)]
			if err != nil || ok != exists || !bytes.Equal(v, mv) {
				t.Fatalf("get mismatch")
			}
		}
	}
	cnt, err := tr.Check()
	if err != nil {
		t.Fatal(err)
	}
	if cnt != len(model) {
		t.Fatalf("tree has %d keys, model %d", cnt, len(model))
	}
	keys := make([]string, 0, len(model))
	for k := range model {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	it, err := tr.Seek(nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range keys {
		gk, gv, ok, err := it.Next()
		if err != nil || !ok || string(gk) != k || !bytes.Equal(gv, model[k]) {
			t.Fatalf("scan mismatch at %q", k)
		}
	}
	if _, _, ok, _ := it.Next(); ok {
		t.Fatal("scan returned extra keys")
	}
	if pool.PinnedCount() != 0 {
		t.Fatal("pin leak")
	}
}

func TestRandomOpsAgainstModel(t *testing.T) {
	for seed := int64(0); seed < 2; seed++ {
		rng := rand.New(rand.NewSource(seed))
		ops := make([]byte, 3*15000)
		rng.Read(ops)
		runModelOps(t, ops)
	}
}

func FuzzBTree(f *testing.F) {
	f.Add([]byte{0, 1, 2, 0, 3, 4, 2, 1, 2, 3, 1, 2})
	seed := make([]byte, 3000)
	rand.New(rand.NewSource(1)).Read(seed)
	f.Add(seed)
	f.Fuzz(func(t *testing.T, ops []byte) {
		if len(ops) > 30000 {
			ops = ops[:30000]
		}
		runModelOps(t, ops)
	})
}

func BenchmarkInsertSequential(b *testing.B) {
	tr, _ := newTree(b, 1024)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := tr.Insert(m, ikey(i), nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkInsertRandom(b *testing.B) {
	tr, _ := newTree(b, 1024)
	rng := rand.New(rand.NewSource(1))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := tr.Insert(m, ikey(int(rng.Int63())), nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkGet(b *testing.B) {
	tr, _ := newTree(b, 1024)
	const n = 100000
	for i := 0; i < n; i++ {
		_ = tr.Insert(m, ikey(i), nil)
	}
	rng := rand.New(rand.NewSource(1))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok, _ := tr.Get(ikey(rng.Intn(n))); !ok {
			b.Fatal("missing")
		}
	}
}

func BenchmarkRangeScan100(b *testing.B) {
	tr, _ := newTree(b, 1024)
	const n = 100000
	for i := 0; i < n; i++ {
		_ = tr.Insert(m, ikey(i), nil)
	}
	rng := rand.New(rand.NewSource(1))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		it, _ := tr.Seek(ikey(rng.Intn(n - 100)))
		for j := 0; j < 100; j++ {
			if _, _, ok, _ := it.Next(); !ok {
				b.Fatal("short scan")
			}
		}
	}
}

// TestIteratorSurvivesConcurrentModification modifies the tree between Next
// calls -- deleting keys ahead of the cursor (forcing merges and freed
// leaves) and inserting keys that split leaves -- and checks the iterator
// still returns strictly increasing keys that really were inserted (entries
// are copied one leaf at a time, so a key deleted after its leaf was copied
// may still be returned), and never skips a key that was live for the whole
// scan.
func TestIteratorSurvivesConcurrentModification(t *testing.T) {
	tr, _ := newTree(t, 32)
	val := bytes.Repeat([]byte("v"), 60)
	live := map[int]bool{}
	ever := map[int]bool{}
	deletedEver := map[int]bool{}
	for i := 0; i < 6000; i += 2 {
		ever[i] = true
		if err := tr.Insert(m, ikey(i), val); err != nil {
			t.Fatal(err)
		}
		live[i] = true
	}
	it, err := tr.Seek(nil)
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(5))
	prev := -1
	seen := map[int]bool{}
	for {
		k, _, ok, err := it.Next()
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		cur := int(binary.BigEndian.Uint64(k))
		if cur <= prev {
			t.Fatalf("keys not increasing: %d after %d", cur, prev)
		}
		if !ever[cur] {
			t.Fatalf("iterator returned a key that was never inserted: %d", cur)
		}
		seen[cur] = true
		prev = cur
		for j := 0; j < 3; j++ { // delete ahead of the cursor
			d := cur + 2 + 2*rng.Intn(200)
			if live[d] {
				if _, err := tr.Delete(m, ikey(d)); err != nil {
					t.Fatal(err)
				}
				delete(live, d)
				deletedEver[d] = true
			}
		}
		if rng.Intn(3) == 0 { // insert odd keys ahead of the cursor (splits)
			a := cur + 1 + 2*rng.Intn(300)
			if !live[a] {
				if err := tr.Insert(m, ikey(a), val); err != nil {
					t.Fatal(err)
				}
				live[a] = true
				ever[a] = true
			}
		}
	}
	for k := range live {
		// Keys present from the start and never deleted must be returned;
		// keys inserted during the scan may or may not be (per-leaf snapshot).
		if k < 6000 && k%2 == 0 && !deletedEver[k] && !seen[k] {
			t.Fatalf("iterator skipped live key %d", k)
		}
	}
	if _, err := tr.Check(); err != nil {
		t.Fatal(err)
	}
}
