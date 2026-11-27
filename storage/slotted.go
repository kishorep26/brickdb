package storage

import "encoding/binary"

// Slotted heap page layout:
//
//	[0:8]   page LSN
//	[8]     page type (TypeHeap)
//	[9:12]  unused
//	[12:16] next page id in the heap chain (0 = end)
//	[16:18] number of slots
//	[18:20] free-space end: tuple data occupies [freeEnd, PageSize)
//	[20:24] last page of the chain (only maintained on the first page)
//	[24:]   slot array, 4 bytes per slot: offset u16, length u16
//
// Tuples grow downward from the end of the page; the slot array grows upward.
// A slot with offset 0 is empty (deleted) and may be reused by a later insert.
const (
	heapOffNext     = 12
	heapOffNumSlots = 16
	heapOffFreeEnd  = 18
	heapOffLast     = 20
	heapHeaderSize  = 24
	slotSize        = 4

	// MaxTupleSize is the largest tuple that fits in an empty heap page.
	MaxTupleSize = PageSize - heapHeaderSize - slotSize
)

// HeapPage is a view over a page buffer laid out as a slotted heap page.
type HeapPage []byte

// InitHeapPage formats p as an empty heap page.
func InitHeapPage(p []byte) {
	clear(p[CommonHeaderSize:])
	SetPageType(p, TypeHeap)
	h := HeapPage(p)
	h.setFreeEnd(PageSize)
}

func (h HeapPage) u16(off int) int       { return int(binary.LittleEndian.Uint16(h[off:])) }
func (h HeapPage) putU16(off int, v int) { binary.LittleEndian.PutUint16(h[off:], uint16(v)) }
func (h HeapPage) freeEnd() int {
	v := h.u16(heapOffFreeEnd)
	if v == 0 { // PageSize does not fit in u16 if PageSize == 65536; 0 encodes "empty"
		return PageSize
	}
	return v
}
func (h HeapPage) setFreeEnd(v int) {
	if v == PageSize {
		v = 0
	}
	h.putU16(heapOffFreeEnd, v)
}

// Next returns the next page in the heap chain.
func (h HeapPage) Next() PageID { return PageID(binary.LittleEndian.Uint32(h[heapOffNext:])) }

// SetNext sets the next page in the heap chain.
func (h HeapPage) SetNext(id PageID) { binary.LittleEndian.PutUint32(h[heapOffNext:], uint32(id)) }

// Last returns the last-page hint (first page of a chain only).
func (h HeapPage) Last() PageID { return PageID(binary.LittleEndian.Uint32(h[heapOffLast:])) }

// SetLast sets the last-page hint.
func (h HeapPage) SetLast(id PageID) { binary.LittleEndian.PutUint32(h[heapOffLast:], uint32(id)) }

// NumSlots returns the size of the slot array (including empty slots).
func (h HeapPage) NumSlots() int { return h.u16(heapOffNumSlots) }

func (h HeapPage) slot(i int) (off, length int) {
	base := heapHeaderSize + i*slotSize
	return h.u16(base), h.u16(base + 2)
}

func (h HeapPage) setSlot(i, off, length int) {
	base := heapHeaderSize + i*slotSize
	h.putU16(base, off)
	h.putU16(base+2, length)
}

// contiguousFree is the gap between the slot array and the tuple data.
func (h HeapPage) contiguousFree() int {
	return h.freeEnd() - (heapHeaderSize + h.NumSlots()*slotSize)
}

// totalFree is the free space available after compaction.
func (h HeapPage) totalFree() int {
	used := 0
	for i := 0; i < h.NumSlots(); i++ {
		if off, l := h.slot(i); off != 0 {
			used += l
		}
	}
	return PageSize - heapHeaderSize - h.NumSlots()*slotSize - used
}

// Get returns the tuple stored in slot i. The returned slice aliases the page.
func (h HeapPage) Get(i int) ([]byte, bool) {
	if i < 0 || i >= h.NumSlots() {
		return nil, false
	}
	off, l := h.slot(i)
	if off == 0 {
		return nil, false
	}
	return h[off : off+l], true
}

// Insert stores tuple in the page and returns its slot, or false if it does
// not fit even after compaction.
func (h HeapPage) Insert(tuple []byte) (int, bool) {
	if len(tuple) == 0 || len(tuple) > MaxTupleSize {
		return 0, false
	}
	slot := -1
	for i := 0; i < h.NumSlots(); i++ {
		if off, _ := h.slot(i); off == 0 {
			slot = i
			break
		}
	}
	need := len(tuple)
	if slot < 0 {
		need += slotSize
	}
	if h.contiguousFree() < need {
		if h.totalFree() < need {
			return 0, false
		}
		h.compact()
	}
	if slot < 0 {
		slot = h.NumSlots()
		h.putU16(heapOffNumSlots, slot+1)
	}
	off := h.freeEnd() - len(tuple)
	copy(h[off:], tuple)
	h.setFreeEnd(off)
	h.setSlot(slot, off, len(tuple))
	return slot, true
}

// Delete empties slot i. It reports false if the slot was already empty.
func (h HeapPage) Delete(i int) bool {
	if i < 0 || i >= h.NumSlots() {
		return false
	}
	off, _ := h.slot(i)
	if off == 0 {
		return false
	}
	h.setSlot(i, 0, 0)
	// Trim trailing empty slots so the slot array can shrink.
	n := h.NumSlots()
	for n > 0 {
		if o, _ := h.slot(n - 1); o != 0 {
			break
		}
		n--
	}
	h.putU16(heapOffNumSlots, n)
	return true
}

// Update replaces the tuple in slot i in place, compacting if necessary. It
// reports false if the new tuple does not fit in this page.
func (h HeapPage) Update(i int, tuple []byte) bool {
	if i < 0 || i >= h.NumSlots() || len(tuple) == 0 {
		return false
	}
	off, l := h.slot(i)
	if off == 0 {
		return false
	}
	if len(tuple) <= l {
		copy(h[off:], tuple)
		h.setSlot(i, off, len(tuple))
		return true
	}
	if h.totalFree()+l < len(tuple) {
		return false
	}
	// Free the old copy, compact, then place the new one under the same slot.
	h.setSlot(i, 0, 0)
	if h.contiguousFree() < len(tuple) {
		h.compact()
	}
	newOff := h.freeEnd() - len(tuple)
	copy(h[newOff:], tuple)
	h.setFreeEnd(newOff)
	h.setSlot(i, newOff, len(tuple))
	return true
}

// compact moves all live tuples to the end of the page, removing holes.
func (h HeapPage) compact() {
	var buf [PageSize]byte
	end := PageSize
	type mv struct{ slot, off, l int }
	var moves []mv
	for i := 0; i < h.NumSlots(); i++ {
		off, l := h.slot(i)
		if off == 0 {
			continue
		}
		end -= l
		copy(buf[end:], h[off:off+l])
		moves = append(moves, mv{i, end, l})
	}
	copy(h[end:], buf[end:])
	for _, m := range moves {
		h.setSlot(m.slot, m.off, m.l)
	}
	h.setFreeEnd(end)
}
