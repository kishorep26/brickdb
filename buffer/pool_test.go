package buffer

import (
	"errors"
	"sync"
	"testing"

	"github.com/kishorep26/brickdb/storage"
	"github.com/kishorep26/brickdb/vfs"
)

func newPool(t *testing.T, size int) *Pool {
	t.Helper()
	f, _ := vfs.NewMem().OpenFile("data")
	d, err := storage.NewDiskManager(f)
	if err != nil {
		t.Fatal(err)
	}
	return New(d, size)
}

type recLog struct{ flushed uint64 }

func (r *recLog) FlushTo(lsn uint64) error {
	if lsn > r.flushed {
		r.flushed = lsn
	}
	return nil
}

func TestPoolEvictionAndPersistence(t *testing.T) {
	p := newPool(t, 8)
	var ids []storage.PageID
	for i := 0; i < 50; i++ {
		f, err := p.NewPage()
		if err != nil {
			t.Fatal(err)
		}
		f.Data()[100] = byte(i)
		ids = append(ids, f.ID())
		p.Unpin(f, true)
	}
	for i, id := range ids {
		f, err := p.Fetch(id)
		if err != nil {
			t.Fatal(err)
		}
		if f.Data()[100] != byte(i) {
			t.Fatalf("page %d: got %d", id, f.Data()[100])
		}
		p.Unpin(f, false)
	}
	st := p.Stats()
	if st.Evictions == 0 || st.Misses == 0 {
		t.Fatalf("expected evictions/misses: %+v", st)
	}
	if p.PinnedCount() != 0 {
		t.Fatal("pin leak")
	}
}

func TestPoolAllPinned(t *testing.T) {
	p := newPool(t, 8)
	var frames []*Frame
	for i := 0; i < 8; i++ {
		f, err := p.NewPage()
		if err != nil {
			t.Fatal(err)
		}
		frames = append(frames, f)
	}
	if _, err := p.NewPage(); !errors.Is(err, ErrNoFreeFrames) {
		t.Fatalf("want ErrNoFreeFrames, got %v", err)
	}
	p.Unpin(frames[3], false)
	if _, err := p.NewPage(); err != nil {
		t.Fatalf("after unpin: %v", err)
	}
}

func TestPoolWALRule(t *testing.T) {
	p := newPool(t, 8)
	l := &recLog{}
	p.SetLogFlusher(l)
	f, _ := p.NewPage()
	storage.SetPageLSN(f.Data(), 777)
	p.Unpin(f, true)
	if err := p.FlushAll(); err != nil {
		t.Fatal(err)
	}
	if l.flushed != 777 {
		t.Fatalf("log not flushed to page LSN before write: %d", l.flushed)
	}
}

func TestPoolPinnedPageNotEvicted(t *testing.T) {
	p := newPool(t, 8)
	keep, _ := p.NewPage()
	keep.Data()[0] = 0xAB
	for i := 0; i < 40; i++ {
		f, err := p.NewPage()
		if err != nil {
			t.Fatal(err)
		}
		p.Unpin(f, true)
	}
	if keep.Data()[0] != 0xAB {
		t.Fatal("pinned frame was reused")
	}
	p.Unpin(keep, true)
}

func TestPoolConcurrentReaders(t *testing.T) {
	p := newPool(t, 16)
	var ids []storage.PageID
	for i := 0; i < 64; i++ {
		f, _ := p.NewPage()
		f.Data()[10] = byte(i)
		ids = append(ids, f.ID())
		p.Unpin(f, true)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				idx := (i*7 + g) % len(ids)
				f, err := p.Fetch(ids[idx])
				if err != nil {
					errs <- err
					return
				}
				if f.Data()[10] != byte(idx) {
					errs <- errors.New("wrong data")
				}
				p.Unpin(f, false)
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}
