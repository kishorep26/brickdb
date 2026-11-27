// Package heap implements heap files: an unordered collection of tuples
// stored in a linked chain of slotted pages.
package heap

import (
	"errors"
	"fmt"

	"github.com/kishorep26/brickdb/buffer"
	"github.com/kishorep26/brickdb/storage"
)

// RID identifies a tuple by page and slot.
type RID struct {
	Page storage.PageID
	Slot uint16
}

func (r RID) String() string { return fmt.Sprintf("(%d,%d)", r.Page, r.Slot) }

// ErrNotFound is returned when a RID does not refer to a live tuple.
var ErrNotFound = errors.New("heap: tuple not found")

// ErrTupleTooLarge is returned for tuples that cannot fit in a page.
var ErrTupleTooLarge = fmt.Errorf("heap: tuple larger than %d bytes", storage.MaxTupleSize)

// File is a heap file identified by its first page. All state lives in pages
// (including the last-page hint on the first page), so transaction rollback
// and crash recovery restore it without any in-memory cache to invalidate.
type File struct {
	pool  *buffer.Pool
	first storage.PageID
}

// Create allocates the first page of a new heap file.
func Create(pool *buffer.Pool, m buffer.Mutator) (*File, error) {
	f, err := pool.NewPage()
	if err != nil {
		return nil, err
	}
	defer pool.Unpin(f, true)
	id := f.ID()
	err = m.Modify(f, func(p []byte) error {
		storage.InitHeapPage(p)
		storage.HeapPage(p).SetLast(id)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &File{pool: pool, first: id}, nil
}

// Open returns a handle for an existing heap file.
func Open(pool *buffer.Pool, first storage.PageID) *File {
	return &File{pool: pool, first: first}
}

// FirstPage returns the id of the first page.
func (h *File) FirstPage() storage.PageID { return h.first }

// Insert stores tuple and returns its RID.
func (h *File) Insert(m buffer.Mutator, tuple []byte) (RID, error) {
	if len(tuple) > storage.MaxTupleSize {
		return RID{}, ErrTupleTooLarge
	}
	first, err := h.pool.Fetch(h.first)
	if err != nil {
		return RID{}, err
	}
	defer h.pool.Unpin(first, false)
	lastID := storage.HeapPage(first.Data()).Last()
	if lastID == storage.InvalidPageID {
		lastID = h.first
	}
	last := first
	if lastID != h.first {
		if last, err = h.pool.Fetch(lastID); err != nil {
			return RID{}, err
		}
		defer h.pool.Unpin(last, false)
	}
	var slot int
	ok := false
	if err := m.Modify(last, func(p []byte) error {
		slot, ok = storage.HeapPage(p).Insert(tuple)
		return nil
	}); err != nil {
		return RID{}, err
	}
	if ok {
		return RID{last.ID(), uint16(slot)}, nil
	}
	// Last page is full: append a new page to the chain.
	np, err := h.pool.NewPage()
	if err != nil {
		return RID{}, err
	}
	defer h.pool.Unpin(np, true)
	if err := m.Modify(np, func(p []byte) error {
		storage.InitHeapPage(p)
		slot, ok = storage.HeapPage(p).Insert(tuple)
		return nil
	}); err != nil {
		return RID{}, err
	}
	if !ok {
		return RID{}, ErrTupleTooLarge
	}
	if err := m.Modify(last, func(p []byte) error {
		storage.HeapPage(p).SetNext(np.ID())
		return nil
	}); err != nil {
		return RID{}, err
	}
	if err := m.Modify(first, func(p []byte) error {
		storage.HeapPage(p).SetLast(np.ID())
		return nil
	}); err != nil {
		return RID{}, err
	}
	return RID{np.ID(), uint16(slot)}, nil
}

// Get returns a copy of the tuple at rid.
func (h *File) Get(rid RID) ([]byte, error) {
	f, err := h.pool.Fetch(rid.Page)
	if err != nil {
		return nil, err
	}
	defer h.pool.Unpin(f, false)
	if storage.PageType(f.Data()) != storage.TypeHeap {
		return nil, ErrNotFound
	}
	t, ok := storage.HeapPage(f.Data()).Get(int(rid.Slot))
	if !ok {
		return nil, ErrNotFound
	}
	return append([]byte(nil), t...), nil
}

// Delete removes the tuple at rid.
func (h *File) Delete(m buffer.Mutator, rid RID) error {
	f, err := h.pool.Fetch(rid.Page)
	if err != nil {
		return err
	}
	defer h.pool.Unpin(f, false)
	return m.Modify(f, func(p []byte) error {
		if !storage.HeapPage(p).Delete(int(rid.Slot)) {
			return ErrNotFound
		}
		return nil
	})
}

// Update replaces the tuple at rid. If it no longer fits in its page it is
// moved, and the new RID is returned.
func (h *File) Update(m buffer.Mutator, rid RID, tuple []byte) (RID, error) {
	if len(tuple) > storage.MaxTupleSize {
		return RID{}, ErrTupleTooLarge
	}
	f, err := h.pool.Fetch(rid.Page)
	if err != nil {
		return RID{}, err
	}
	fits := false
	err = m.Modify(f, func(p []byte) error {
		hp := storage.HeapPage(p)
		if _, ok := hp.Get(int(rid.Slot)); !ok {
			return ErrNotFound
		}
		fits = hp.Update(int(rid.Slot), tuple)
		return nil
	})
	h.pool.Unpin(f, false)
	if err != nil || fits {
		return rid, err
	}
	if err := h.Delete(m, rid); err != nil {
		return RID{}, err
	}
	return h.Insert(m, tuple)
}

// Scanner iterates over every live tuple of a heap file. It copies one page
// of tuples at a time so no page stays pinned between calls.
type Scanner struct {
	h     *File
	next  storage.PageID
	rids  []RID
	tups  [][]byte
	pos   int
	start bool
}

// Scan returns an iterator positioned before the first tuple.
func (h *File) Scan() *Scanner {
	return &Scanner{h: h, next: h.first, start: true}
}

// Next returns the next tuple. ok is false at the end of the file.
func (s *Scanner) Next() (rid RID, tuple []byte, ok bool, err error) {
	for s.pos >= len(s.rids) {
		if s.next == storage.InvalidPageID || (!s.start && s.next == s.h.first) {
			return RID{}, nil, false, nil
		}
		s.start = false
		if err := s.loadPage(s.next); err != nil {
			return RID{}, nil, false, err
		}
	}
	i := s.pos
	s.pos++
	return s.rids[i], s.tups[i], true, nil
}

func (s *Scanner) loadPage(id storage.PageID) error {
	f, err := s.h.pool.Fetch(id)
	if err != nil {
		return err
	}
	defer s.h.pool.Unpin(f, false)
	hp := storage.HeapPage(f.Data())
	s.rids, s.tups, s.pos = s.rids[:0], s.tups[:0], 0
	for i := 0; i < hp.NumSlots(); i++ {
		if t, ok := hp.Get(i); ok {
			s.rids = append(s.rids, RID{id, uint16(i)})
			s.tups = append(s.tups, append([]byte(nil), t...))
		}
	}
	s.next = hp.Next()
	return nil
}
