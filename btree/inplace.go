package btree

import (
	"encoding/binary"
	"errors"
)

// In-place leaf operations.
//
// Re-encoding a whole node for every change moves most cells, so the WAL
// page diff covers most of the page (about 3.4 KB per inserted row was
// measured). The common leaf operations instead edit the raw page: a new
// cell goes into the free gap and only the slot entries after the insertion
// point shift, so the diff is the cell plus a few slot bytes. Deleted cells
// leave garbage that is reclaimed when the node is next re-encoded (by a
// split, merge, redistribution, or an insert that needs compaction).

var errNoRoom = errors.New("btree: no contiguous room in leaf")

func cellStart(p []byte) int { return int(binary.LittleEndian.Uint16(p[offCellStart:])) }

func leafCellSize(p []byte, i int) int {
	o := cellOff(p, i)
	return 4 + int(binary.LittleEndian.Uint16(p[o:])) + int(binary.LittleEndian.Uint16(p[o+2:]))
}

// leafLiveSize returns the encoded size of the live entries (what
// node.size would report), without decoding.
func leafLiveSize(p []byte) int {
	s := headerSize
	for i, n := 0, numKeys(p); i < n; i++ {
		s += 2 + leafCellSize(p, i)
	}
	return s
}

// leafInsertAt inserts key/val as entry i if the free gap has room.
func leafInsertAt(p []byte, i int, key, val []byte) error {
	n := numKeys(p)
	start := cellStart(p)
	need := 4 + len(key) + len(val)
	if start == 0 || start-(headerSize+2*n) < need+2 {
		return errNoRoom
	}
	off := start - need
	binary.LittleEndian.PutUint16(p[off:], uint16(len(key)))
	binary.LittleEndian.PutUint16(p[off+2:], uint16(len(val)))
	copy(p[off+4:], key)
	copy(p[off+4+len(key):], val)
	slots := p[headerSize : headerSize+2*(n+1)]
	copy(slots[2*(i+1):], slots[2*i:2*n])
	binary.LittleEndian.PutUint16(slots[2*i:], uint16(off))
	binary.LittleEndian.PutUint16(p[offNumKeys:], uint16(n+1))
	binary.LittleEndian.PutUint16(p[offCellStart:], uint16(off))
	return nil
}

// leafRemoveAt removes entry i, leaving its cell bytes as garbage.
func leafRemoveAt(p []byte, i int) {
	n := numKeys(p)
	slots := p[headerSize : headerSize+2*n]
	copy(slots[2*i:], slots[2*(i+1):])
	binary.LittleEndian.PutUint16(p[offNumKeys:], uint16(n-1))
}

// leafSetValue overwrites entry i's value if the new value has the same
// length.
func leafSetValue(p []byte, i int, val []byte) bool {
	o := cellOff(p, i)
	kl := int(binary.LittleEndian.Uint16(p[o:]))
	if int(binary.LittleEndian.Uint16(p[o+2:])) != len(val) {
		return false
	}
	copy(p[o+4+kl:], val)
	return true
}
