// Package buffer implements the buffer pool: a fixed number of in-memory
// frames caching disk pages, with pin counts and CLOCK eviction.
//
// The pool enforces the write-ahead-log rule: before a dirty page is written
// back to disk, the log is flushed up to that page's LSN.
package buffer

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/kishorep26/brickdb/storage"
)

// ErrNoFreeFrames is returned when every frame is pinned.
var ErrNoFreeFrames = errors.New("buffer: all frames are pinned")

// LogFlusher is implemented by the WAL; the pool calls FlushTo before writing
// a dirty page whose LSN may not yet be durable.
type LogFlusher interface {
	FlushTo(lsn uint64) error
}

// Frame holds one cached page. Data may be read or written only while the
// frame is pinned.
type Frame struct {
	id    storage.PageID
	data  []byte
	pin   int
	ref   bool // CLOCK reference bit
	valid bool
	dirty atomic.Bool
}

// ID returns the id of the cached page.
func (f *Frame) ID() storage.PageID { return f.id }

// Data returns the page bytes (len storage.PageSize).
func (f *Frame) Data() []byte { return f.data }

// MarkDirty records that the page was modified and must be written back.
func (f *Frame) MarkDirty() { f.dirty.Store(true) }

// Stats are cumulative buffer pool counters.
type Stats struct {
	Hits, Misses, Evictions, Flushes uint64
}

// Pool is a fixed-size page cache. It is safe for concurrent use; callers are
// responsible for not modifying the same page concurrently (BrickDB's
// transaction layer guarantees a single writer).
//
// A single mutex protects the pool and is held across disk reads and
// write-backs on a miss or eviction. That keeps the code simple but means a
// slow I/O stalls every other Fetch; a production pool would drop the lock
// around I/O and use per-frame latches.
type Pool struct {
	mu     sync.Mutex
	disk   *storage.DiskManager
	frames []*Frame
	table  map[storage.PageID]int
	hand   int
	log    LogFlusher
	stats  Stats
}

// New creates a pool with size frames over disk.
func New(disk *storage.DiskManager, size int) *Pool {
	if size < 8 {
		size = 8
	}
	p := &Pool{disk: disk, table: make(map[storage.PageID]int, size)}
	buf := make([]byte, size*storage.PageSize)
	for i := 0; i < size; i++ {
		p.frames = append(p.frames, &Frame{data: buf[i*storage.PageSize : (i+1)*storage.PageSize : (i+1)*storage.PageSize]})
	}
	return p
}

// SetLogFlusher installs the WAL used to honour the WAL rule.
func (p *Pool) SetLogFlusher(l LogFlusher) {
	p.mu.Lock()
	p.log = l
	p.mu.Unlock()
}

// Disk returns the underlying disk manager.
func (p *Pool) Disk() *storage.DiskManager { return p.disk }

// Size returns the number of frames.
func (p *Pool) Size() int { return len(p.frames) }

// Fetch pins page id, reading it from disk if it is not cached.
func (p *Pool) Fetch(id storage.PageID) (*Frame, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if i, ok := p.table[id]; ok {
		f := p.frames[i]
		f.pin++
		f.ref = true
		p.stats.Hits++
		return f, nil
	}
	p.stats.Misses++
	i, err := p.victim()
	if err != nil {
		return nil, err
	}
	f := p.frames[i]
	if err := p.disk.ReadPage(id, f.data); err != nil {
		return nil, err
	}
	p.install(i, id)
	return f, nil
}

// FetchForRedo is like Fetch but first extends the allocation so that pages
// referenced by the log but never written to the data file can be read.
func (p *Pool) FetchForRedo(id storage.PageID) (*Frame, error) {
	p.disk.EnsureAllocated(id)
	return p.Fetch(id)
}

// NewPage allocates a fresh zeroed page and returns it pinned and dirty.
func (p *Pool) NewPage() (*Frame, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	i, err := p.victim()
	if err != nil {
		return nil, err
	}
	id := p.disk.AllocatePage()
	f := p.frames[i]
	clear(f.data)
	p.install(i, id)
	f.dirty.Store(true)
	return f, nil
}

func (p *Pool) install(i int, id storage.PageID) {
	f := p.frames[i]
	f.id = id
	f.pin = 1
	f.ref = true
	f.valid = true
	f.dirty.Store(false)
	p.table[id] = i
}

// Unpin releases one pin. If dirty is true the page is marked dirty.
func (p *Pool) Unpin(f *Frame, dirty bool) {
	if dirty {
		f.dirty.Store(true)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if f.pin <= 0 {
		panic(fmt.Sprintf("buffer: unpin of unpinned page %d", f.id))
	}
	f.pin--
}

// victim finds a frame to reuse with the CLOCK algorithm, writing it back if
// dirty. p.mu must be held.
func (p *Pool) victim() (int, error) {
	n := len(p.frames)
	for sweep := 0; sweep < 2*n+1; sweep++ {
		i := p.hand
		p.hand = (p.hand + 1) % n
		f := p.frames[i]
		if !f.valid {
			return i, nil
		}
		if f.pin > 0 {
			continue
		}
		if f.ref {
			f.ref = false
			continue
		}
		if err := p.flushFrame(f); err != nil {
			return 0, err
		}
		delete(p.table, f.id)
		f.valid = false
		p.stats.Evictions++
		return i, nil
	}
	return 0, ErrNoFreeFrames
}

// flushFrame writes f to disk if dirty, honouring the WAL rule. p.mu held.
func (p *Pool) flushFrame(f *Frame) error {
	if !f.dirty.Load() {
		return nil
	}
	if p.log != nil && enforceWALRule {
		if err := p.log.FlushTo(storage.PageLSN(f.data)); err != nil {
			return err
		}
	}
	if err := p.disk.WritePage(f.id, f.data); err != nil {
		return err
	}
	f.dirty.Store(false)
	p.stats.Flushes++
	return nil
}

// FlushAll writes every dirty page to disk and syncs the data file.
func (p *Pool) FlushAll() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, f := range p.frames {
		if f.valid {
			if err := p.flushFrame(f); err != nil {
				return err
			}
		}
	}
	return p.disk.Sync()
}

// DiscardAll drops every cached page without writing it. Used by tests that
// simulate a crash.
func (p *Pool) DiscardAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, f := range p.frames {
		f.valid = false
		f.pin = 0
		f.dirty.Store(false)
	}
	p.table = map[storage.PageID]int{}
}

// PinnedCount returns how many frames are currently pinned (for leak tests).
func (p *Pool) PinnedCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, f := range p.frames {
		if f.valid && f.pin > 0 {
			n++
		}
	}
	return n
}

// Stats returns a snapshot of the pool counters.
func (p *Pool) Stats() Stats {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stats
}

// Mutator applies a modification to a pinned page. The transaction layer
// implements it by logging the change to the WAL; Unlogged is used by tests
// and bootstrap code that does not need durability.
type Mutator interface {
	Modify(f *Frame, fn func(page []byte) error) error
}

// Unlogged is a Mutator that modifies pages without writing any log.
type Unlogged struct{}

// Modify implements Mutator.
func (Unlogged) Modify(f *Frame, fn func([]byte) error) error {
	if err := fn(f.Data()); err != nil {
		return err
	}
	f.MarkDirty()
	return nil
}
