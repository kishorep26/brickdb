package storage

import (
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/kishorep26/brickdb/vfs"
)

// DiskManager reads and writes fixed-size pages of a single data file.
//
// Page allocation is purely in-memory: AllocatePage hands out the next page
// number and the file grows when that page is first written. Reading a page
// that was allocated but never written (for example after a crash) returns a
// zero-filled page, which is exactly what WAL redo expects.
type DiskManager struct {
	mu       sync.Mutex
	f        vfs.File
	numPages uint32

	reads, writes uint64
}

// ErrPageOutOfRange is returned when reading a page beyond any allocated page.
var ErrPageOutOfRange = errors.New("storage: page id out of range")

// NewDiskManager wraps an open data file.
func NewDiskManager(f vfs.File) (*DiskManager, error) {
	sz, err := f.Size()
	if err != nil {
		return nil, err
	}
	n := uint32((sz + PageSize - 1) / PageSize)
	return &DiskManager{f: f, numPages: n}, nil
}

// NumPages returns the number of allocated pages.
func (d *DiskManager) NumPages() uint32 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.numPages
}

// AllocatePage reserves a new page id.
func (d *DiskManager) AllocatePage() PageID {
	d.mu.Lock()
	defer d.mu.Unlock()
	id := PageID(d.numPages)
	d.numPages++
	return id
}

// EnsureAllocated marks every page up to and including id as allocated. Crash
// recovery uses it when a log record references a page the file never saw.
func (d *DiskManager) EnsureAllocated(id PageID) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if uint32(id) >= d.numPages {
		d.numPages = uint32(id) + 1
	}
}

// ReadPage fills buf (len PageSize) with the contents of page id.
func (d *DiskManager) ReadPage(id PageID, buf []byte) error {
	if len(buf) != PageSize {
		return fmt.Errorf("storage: buffer has %d bytes, want %d", len(buf), PageSize)
	}
	d.mu.Lock()
	if uint32(id) >= d.numPages {
		d.mu.Unlock()
		return fmt.Errorf("%w: %d", ErrPageOutOfRange, id)
	}
	d.reads++
	d.mu.Unlock()
	n, err := d.f.ReadAt(buf, int64(id)*PageSize)
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}
	clear(buf[n:]) // allocated-but-never-written pages read as zeros
	return nil
}

// WritePage writes buf (len PageSize) as page id.
func (d *DiskManager) WritePage(id PageID, buf []byte) error {
	if len(buf) != PageSize {
		return fmt.Errorf("storage: buffer has %d bytes, want %d", len(buf), PageSize)
	}
	d.mu.Lock()
	if uint32(id) >= d.numPages {
		d.numPages = uint32(id) + 1
	}
	d.writes++
	d.mu.Unlock()
	_, err := d.f.WriteAt(buf, int64(id)*PageSize)
	return err
}

// Sync flushes the data file to stable storage.
func (d *DiskManager) Sync() error { return d.f.Sync() }

// Close closes the data file.
func (d *DiskManager) Close() error { return d.f.Close() }

// Stats returns the number of page reads and writes performed.
func (d *DiskManager) Stats() (reads, writes uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.reads, d.writes
}
