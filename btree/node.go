package btree

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sort"

	"github.com/kishorep26/brickdb/storage"
)

// Node page layout (leaf and internal):
//
//	[0:8]   page LSN
//	[8]     page type (TypeBTreeLeaf or TypeBTreeInternal)
//	[9:12]  unused
//	[12:16] leaf: next leaf page id; internal: leftmost child page id
//	[16:18] number of keys
//	[18:20] cell-area start: cells occupy [start, PageSize); free space lies
//	        between the slot array and start (deleted cells leave garbage)
//	[20:]   slot array: one u16 cell offset per key, in key order
//
// Cells are packed at the end of the page:
//
//	leaf cell:     klen u16 | vlen u16 | key | value
//	internal cell: klen u16 | child u32 | key   (child holds keys >= key)
const (
	offLink      = 12
	offNumKeys   = 16
	offCellStart = 18
	headerSize   = 20

	// MaxKeySize and MaxValueSize bound entries so that a page always holds
	// at least 7 of them, which keeps split/merge arithmetic simple.
	MaxKeySize   = 256
	MaxValueSize = 256

	minFill = storage.PageSize / 4
)

// node is the decoded, in-memory form of a B+tree page used on the write
// path. Reads binary-search the raw page instead (see search*).
type node struct {
	leaf     bool
	next     storage.PageID // leaf only
	keys     [][]byte
	vals     [][]byte         // leaf only
	children []storage.PageID // internal only; len(keys)+1
}

func isLeaf(p []byte) bool { return storage.PageType(p) == storage.TypeBTreeLeaf }

func numKeys(p []byte) int { return int(binary.LittleEndian.Uint16(p[offNumKeys:])) }

func cellOff(p []byte, i int) int {
	return int(binary.LittleEndian.Uint16(p[headerSize+2*i:]))
}

func link(p []byte) storage.PageID {
	return storage.PageID(binary.LittleEndian.Uint32(p[offLink:]))
}

// leafCell returns key and value of leaf cell i (aliasing p).
func leafCell(p []byte, i int) (k, v []byte) {
	o := cellOff(p, i)
	kl := int(binary.LittleEndian.Uint16(p[o:]))
	vl := int(binary.LittleEndian.Uint16(p[o+2:]))
	return p[o+4 : o+4+kl], p[o+4+kl : o+4+kl+vl]
}

// internalCell returns key i and the child to its right.
func internalCell(p []byte, i int) (k []byte, child storage.PageID) {
	o := cellOff(p, i)
	kl := int(binary.LittleEndian.Uint16(p[o:]))
	c := storage.PageID(binary.LittleEndian.Uint32(p[o+2:]))
	return p[o+6 : o+6+kl], c
}

// searchChild returns the index (0..n) of the child to descend into for key.
func searchChild(p []byte, key []byte) int {
	n := numKeys(p)
	// first key strictly greater than key
	return sort.Search(n, func(i int) bool {
		k, _ := internalCell(p, i)
		return bytes.Compare(k, key) > 0
	})
}

func childAt(p []byte, idx int) storage.PageID {
	if idx == 0 {
		return link(p)
	}
	_, c := internalCell(p, idx-1)
	return c
}

// searchLeaf returns the first index with key >= key and whether it matches.
func searchLeaf(p []byte, key []byte) (int, bool) {
	n := numKeys(p)
	i := sort.Search(n, func(i int) bool {
		k, _ := leafCell(p, i)
		return bytes.Compare(k, key) >= 0
	})
	if i < n {
		k, _ := leafCell(p, i)
		return i, bytes.Equal(k, key)
	}
	return i, false
}

func decode(p []byte) *node {
	n := &node{leaf: isLeaf(p)}
	cnt := numKeys(p)
	n.keys = make([][]byte, cnt)
	if n.leaf {
		n.next = link(p)
		n.vals = make([][]byte, cnt)
		for i := 0; i < cnt; i++ {
			k, v := leafCell(p, i)
			n.keys[i] = append([]byte(nil), k...)
			n.vals[i] = append([]byte(nil), v...)
		}
		return n
	}
	n.children = make([]storage.PageID, cnt+1)
	n.children[0] = link(p)
	for i := 0; i < cnt; i++ {
		k, c := internalCell(p, i)
		n.keys[i] = append([]byte(nil), k...)
		n.children[i+1] = c
	}
	return n
}

func (n *node) entrySize(i int) int {
	if n.leaf {
		return 2 + 4 + len(n.keys[i]) + len(n.vals[i])
	}
	return 2 + 6 + len(n.keys[i])
}

func (n *node) size() int {
	s := headerSize
	for i := range n.keys {
		s += n.entrySize(i)
	}
	return s
}

func (n *node) fits() bool { return n.size() <= storage.PageSize }

// encode writes n into page p, preserving the page LSN.
func (n *node) encode(p []byte) {
	if !n.fits() {
		panic(fmt.Sprintf("btree: encoding node of %d bytes", n.size()))
	}
	// Only the header is cleared: bytes outside the slot array and cells are
	// garbage either way, and leaving them alone keeps WAL diffs smaller.
	clear(p[storage.CommonHeaderSize:headerSize])
	if n.leaf {
		storage.SetPageType(p, storage.TypeBTreeLeaf)
		binary.LittleEndian.PutUint32(p[offLink:], uint32(n.next))
	} else {
		storage.SetPageType(p, storage.TypeBTreeInternal)
		binary.LittleEndian.PutUint32(p[offLink:], uint32(n.children[0]))
	}
	binary.LittleEndian.PutUint16(p[offNumKeys:], uint16(len(n.keys)))
	end := storage.PageSize
	for i, k := range n.keys {
		var cell int
		if n.leaf {
			cell = 4 + len(k) + len(n.vals[i])
			end -= cell
			binary.LittleEndian.PutUint16(p[end:], uint16(len(k)))
			binary.LittleEndian.PutUint16(p[end+2:], uint16(len(n.vals[i])))
			copy(p[end+4:], k)
			copy(p[end+4+len(k):], n.vals[i])
		} else {
			cell = 6 + len(k)
			end -= cell
			binary.LittleEndian.PutUint16(p[end:], uint16(len(k)))
			binary.LittleEndian.PutUint32(p[end+2:], uint32(n.children[i+1]))
			copy(p[end+6:], k)
		}
		binary.LittleEndian.PutUint16(p[headerSize+2*i:], uint16(end))
	}
	binary.LittleEndian.PutUint16(p[offCellStart:], uint16(end))
}

// splitPoint returns the index at which to split entries so the byte sizes of
// both halves are as balanced as possible. For internal nodes the entry at the
// returned index moves up to the parent.
func (n *node) splitPoint() int {
	total := n.size() - headerSize
	acc := 0
	for i := range n.keys {
		acc += n.entrySize(i)
		if acc >= total/2 {
			if n.leaf {
				// leaf: entries [0,i] stay left; keep at least one on each side
				if i+1 >= len(n.keys) {
					return len(n.keys) - 1
				}
				return i + 1
			}
			if i == 0 {
				return 1
			}
			if i >= len(n.keys)-1 {
				return len(n.keys) - 2
			}
			return i
		}
	}
	return len(n.keys) / 2
}

// split divides an overflowing node into n (left) and a new right node and
// returns the separator key to insert into the parent.
func (n *node) split() (right *node, sep []byte) {
	m := n.splitPoint()
	if n.leaf {
		right = &node{leaf: true, next: n.next,
			keys: append([][]byte(nil), n.keys[m:]...),
			vals: append([][]byte(nil), n.vals[m:]...)}
		n.keys, n.vals = n.keys[:m:m], n.vals[:m:m]
		return right, right.keys[0]
	}
	sep = n.keys[m]
	right = &node{
		keys:     append([][]byte(nil), n.keys[m+1:]...),
		children: append([]storage.PageID(nil), n.children[m+1:]...),
	}
	n.keys, n.children = n.keys[:m:m], n.children[:m+1:m+1]
	return right, sep
}

func insertAt[T any](s []T, i int, v T) []T {
	s = append(s, v)
	copy(s[i+1:], s[i:])
	s[i] = v
	return s
}

func removeAt[T any](s []T, i int) []T {
	return append(s[:i], s[i+1:]...)
}
