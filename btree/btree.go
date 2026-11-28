// Package btree implements a disk-based B+tree over buffer-pool pages.
//
// Keys and values are arbitrary byte strings compared with bytes.Compare.
// The tree supports point lookups, inserts, deletes with merge/redistribute,
// and ordered range scans along the linked leaf level.
//
// The root page id never changes: when the root splits, its contents move to
// two new children and the root becomes their parent; when an internal root
// is left with a single child, the child is copied up into the root. This
// lets the catalog store a fixed root id per index.
//
// Every page modification goes through a buffer.Mutator, so with the
// transaction layer each change is WAL-logged and can be undone or redone.
package btree

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/kishorep26/brickdb/buffer"
	"github.com/kishorep26/brickdb/storage"
)

// Errors returned by tree operations.
var (
	ErrDuplicateKey  = errors.New("btree: duplicate key")
	ErrKeyTooLarge   = fmt.Errorf("btree: key larger than %d bytes", MaxKeySize)
	ErrValueTooLarge = fmt.Errorf("btree: value larger than %d bytes", MaxValueSize)
)

// Tree is a handle on a B+tree identified by its root page.
type Tree struct {
	pool *buffer.Pool
	root storage.PageID
}

// Create allocates an empty tree (a single empty leaf).
func Create(pool *buffer.Pool, m buffer.Mutator) (*Tree, error) {
	f, err := pool.NewPage()
	if err != nil {
		return nil, err
	}
	defer pool.Unpin(f, true)
	if err := m.Modify(f, func(p []byte) error {
		(&node{leaf: true}).encode(p)
		return nil
	}); err != nil {
		return nil, err
	}
	return &Tree{pool: pool, root: f.ID()}, nil
}

// Open returns a handle on an existing tree.
func Open(pool *buffer.Pool, root storage.PageID) *Tree { return &Tree{pool: pool, root: root} }

// Root returns the (stable) root page id.
func (t *Tree) Root() storage.PageID { return t.root }

// Get returns a copy of the value stored under key.
func (t *Tree) Get(key []byte) ([]byte, bool, error) {
	id := t.root
	for {
		f, err := t.pool.Fetch(id)
		if err != nil {
			return nil, false, err
		}
		p := f.Data()
		if isLeaf(p) {
			i, ok := searchLeaf(p, key)
			var v []byte
			if ok {
				_, val := leafCell(p, i)
				v = append([]byte{}, val...)
			}
			t.pool.Unpin(f, false)
			return v, ok, nil
		}
		next := childAt(p, searchChild(p, key))
		t.pool.Unpin(f, false)
		id = next
	}
}

// pathEntry records one step of a root-to-leaf descent.
type pathEntry struct {
	page storage.PageID
	idx  int // index of the child taken (internal nodes only)
}

// descend returns the path from the root to the leaf that should hold key.
func (t *Tree) descend(key []byte) ([]pathEntry, error) {
	var path []pathEntry
	id := t.root
	for {
		f, err := t.pool.Fetch(id)
		if err != nil {
			return nil, err
		}
		p := f.Data()
		if isLeaf(p) {
			t.pool.Unpin(f, false)
			return append(path, pathEntry{page: id}), nil
		}
		idx := searchChild(p, key)
		next := childAt(p, idx)
		t.pool.Unpin(f, false)
		path = append(path, pathEntry{page: id, idx: idx})
		id = next
	}
}

func (t *Tree) load(id storage.PageID) (*node, error) {
	f, err := t.pool.Fetch(id)
	if err != nil {
		return nil, err
	}
	defer t.pool.Unpin(f, false)
	return decode(f.Data()), nil
}

func (t *Tree) store(m buffer.Mutator, id storage.PageID, n *node) error {
	f, err := t.pool.Fetch(id)
	if err != nil {
		return err
	}
	defer t.pool.Unpin(f, false)
	return m.Modify(f, func(p []byte) error { n.encode(p); return nil })
}

func (t *Tree) storeNew(m buffer.Mutator, n *node) (storage.PageID, error) {
	f, err := t.pool.NewPage()
	if err != nil {
		return 0, err
	}
	defer t.pool.Unpin(f, true)
	return f.ID(), m.Modify(f, func(p []byte) error { n.encode(p); return nil })
}

// Insert adds key → val. It fails with ErrDuplicateKey if key exists.
func (t *Tree) Insert(m buffer.Mutator, key, val []byte) error {
	if len(key) > MaxKeySize {
		return ErrKeyTooLarge
	}
	if len(val) > MaxValueSize {
		return ErrValueTooLarge
	}
	path, err := t.descend(key)
	if err != nil {
		return err
	}
	return t.insertLeaf(m, path, key, val, false)
}

// insertLeaf inserts (or, if replace, overwrites) key in the leaf at the end
// of path: in place when possible, otherwise via decode/split/encode.
func (t *Tree) insertLeaf(m buffer.Mutator, path []pathEntry, key, val []byte, replace bool) error {
	leafID := path[len(path)-1].page
	f, err := t.pool.Fetch(leafID)
	if err != nil {
		return err
	}
	i, found := searchLeaf(f.Data(), key)
	if found && !replace {
		t.pool.Unpin(f, false)
		return ErrDuplicateKey
	}
	err = m.Modify(f, func(p []byte) error {
		if found {
			if leafSetValue(p, i, val) {
				return nil
			}
			if cellStart(p)-(headerSize+2*numKeys(p)) < 4+len(key)+len(val) {
				return errNoRoom // check before removing so nothing is half-done
			}
			leafRemoveAt(p, i)
		}
		return leafInsertAt(p, i, key, val)
	})
	t.pool.Unpin(f, false)
	if !errors.Is(err, errNoRoom) {
		return err
	}
	// Slow path: decode, insert, re-encode (compacting) and split if needed.
	n, err := t.load(leafID)
	if err != nil {
		return err
	}
	if found {
		n.vals[i] = append([]byte{}, val...)
	} else {
		n.keys = insertAt(n.keys, i, append([]byte(nil), key...))
		n.vals = insertAt(n.vals, i, append([]byte{}, val...))
	}
	return t.writeMaybeSplit(m, path, len(path)-1, n)
}

// Put inserts or replaces the value stored under key.
func (t *Tree) Put(m buffer.Mutator, key, val []byte) error {
	if len(key) > MaxKeySize {
		return ErrKeyTooLarge
	}
	if len(val) > MaxValueSize {
		return ErrValueTooLarge
	}
	path, err := t.descend(key)
	if err != nil {
		return err
	}
	return t.insertLeaf(m, path, key, val, true)
}

func (n *node) searchKeys(key []byte) (int, bool) {
	lo, hi := 0, len(n.keys)
	for lo < hi {
		mid := (lo + hi) / 2
		if bytes.Compare(n.keys[mid], key) < 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, lo < len(n.keys) && bytes.Equal(n.keys[lo], key)
}

// writeMaybeSplit stores node n (which lives at path[level]) and splits it,
// recursively up the tree, if it no longer fits in a page.
func (t *Tree) writeMaybeSplit(m buffer.Mutator, path []pathEntry, level int, n *node) error {
	id := path[level].page
	if n.fits() {
		return t.store(m, id, n)
	}
	if level == 0 {
		return t.splitRoot(m, n)
	}
	right, sep := n.split()
	rightID, err := t.storeNew(m, right)
	if err != nil {
		return err
	}
	if n.leaf {
		n.next = rightID
	}
	if err := t.store(m, id, n); err != nil {
		return err
	}
	parent, err := t.load(path[level-1].page)
	if err != nil {
		return err
	}
	idx := path[level-1].idx
	parent.keys = insertAt(parent.keys, idx, append([]byte(nil), sep...))
	parent.children = insertAt(parent.children, idx+1, rightID)
	return t.writeMaybeSplit(m, path, level-1, parent)
}

// splitRoot splits an overflowing root while keeping the root page id.
func (t *Tree) splitRoot(m buffer.Mutator, n *node) error {
	right, sep := n.split()
	rightID, err := t.storeNew(m, right)
	if err != nil {
		return err
	}
	if n.leaf {
		n.next = rightID
	}
	leftID, err := t.storeNew(m, n)
	if err != nil {
		return err
	}
	root := &node{keys: [][]byte{append([]byte(nil), sep...)}, children: []storage.PageID{leftID, rightID}}
	return t.store(m, t.root, root)
}

// Delete removes key. It reports whether the key was present.
func (t *Tree) Delete(m buffer.Mutator, key []byte) (bool, error) {
	path, err := t.descend(key)
	if err != nil {
		return false, err
	}
	level := len(path) - 1
	f, err := t.pool.Fetch(path[level].page)
	if err != nil {
		return false, err
	}
	i, found := searchLeaf(f.Data(), key)
	if !found {
		t.pool.Unpin(f, false)
		return false, nil
	}
	err = m.Modify(f, func(p []byte) error { leafRemoveAt(p, i); return nil })
	underfull := level > 0 && leafLiveSize(f.Data()) < minFill
	t.pool.Unpin(f, false)
	if err != nil || !underfull {
		return true, err
	}
	n, err := t.load(path[level].page)
	if err != nil {
		return true, err
	}
	return true, t.rebalance(m, path, level, n)
}

// free marks a page that is no longer part of the tree. BrickDB does not
// reuse freed pages, but marking them means a stale reference can never be
// mistaken for a live node.
func (t *Tree) free(m buffer.Mutator, id storage.PageID) error {
	f, err := t.pool.Fetch(id)
	if err != nil {
		return err
	}
	defer t.pool.Unpin(f, false)
	return m.Modify(f, func(p []byte) error {
		clear(p[storage.CommonHeaderSize:headerSize])
		storage.SetPageType(p, storage.TypeFree)
		return nil
	})
}

// rebalance fixes an underflowing node at path[level] by merging it with or
// borrowing from an adjacent sibling, then recurses into the parent.
func (t *Tree) rebalance(m buffer.Mutator, path []pathEntry, level int, n *node) error {
	if level == 0 {
		// Collapse an internal root that has a single child.
		for !n.leaf && len(n.keys) == 0 {
			child, err := t.load(n.children[0])
			if err != nil {
				return err
			}
			if err := t.store(m, t.root, child); err != nil {
				return err
			}
			if err := t.free(m, n.children[0]); err != nil {
				return err
			}
			n = child
		}
		return nil
	}
	if n.size() >= minFill {
		return nil
	}
	parentID := path[level-1].page
	parent, err := t.load(parentID)
	if err != nil {
		return err
	}
	if len(parent.children) < 2 {
		return nil
	}
	idx := path[level-1].idx
	// s is the separator index between left and right.
	var left, right *node
	var leftID, rightID storage.PageID
	var s int
	if idx > 0 {
		s = idx - 1
		leftID, rightID = parent.children[idx-1], parent.children[idx]
		if left, err = t.load(leftID); err != nil {
			return err
		}
		right = n
	} else {
		s = idx
		leftID, rightID = parent.children[idx], parent.children[idx+1]
		left = n
		if right, err = t.load(rightID); err != nil {
			return err
		}
	}
	sep := parent.keys[s]

	merged := &node{leaf: left.leaf}
	if left.leaf {
		merged.keys = append(append([][]byte(nil), left.keys...), right.keys...)
		merged.vals = append(append([][]byte(nil), left.vals...), right.vals...)
		merged.next = right.next
	} else {
		merged.keys = append(append(append([][]byte(nil), left.keys...), sep), right.keys...)
		merged.children = append(append([]storage.PageID(nil), left.children...), right.children...)
	}

	if merged.fits() {
		// Merge right into left and drop the separator from the parent. The
		// right page becomes unreachable (BrickDB does not reuse freed pages).
		if err := t.store(m, leftID, merged); err != nil {
			return err
		}
		if err := t.free(m, rightID); err != nil {
			return err
		}
		parent.keys = removeAt(parent.keys, s)
		parent.children = removeAt(parent.children, s+1)
		if err := t.store(m, parentID, parent); err != nil {
			return err
		}
		return t.rebalance(m, path, level-1, parent)
	}

	// Redistribute: split the combined entries evenly between the two pages.
	newRight, newSep := merged.split()
	if merged.leaf {
		merged.next = rightID
	}
	if err := t.store(m, leftID, merged); err != nil {
		return err
	}
	if err := t.store(m, rightID, newRight); err != nil {
		return err
	}
	parent.keys[s] = append([]byte(nil), newSep...)
	// A longer separator can overflow the parent; split it if so.
	return t.writeMaybeSplit(m, path, level-1, parent)
}

// Iterator walks leaf entries in key order. It copies one leaf at a time, so
// no page stays pinned between calls; changes made to a leaf after it was
// copied are not reflected until the iterator moves past it. When it runs out of copied entries it
// re-descends from the root using the last key it returned instead of
// following a remembered next-leaf pointer, so it stays correct even if the
// tree was modified (leaves split, merged or freed) between calls.
type Iterator struct {
	t       *Tree
	keys    [][]byte
	vals    [][]byte
	pos     int
	from    []byte // inclusive start (before the first entry is returned)
	lastKey []byte // last key returned
	done    bool
}

// Seek returns an iterator positioned at the first key >= start (or the first
// key overall if start is nil).
func (t *Tree) Seek(start []byte) (*Iterator, error) {
	it := &Iterator{t: t, from: append([]byte(nil), start...)}
	if start == nil {
		it.from = nil
	}
	return it, it.fill()
}

// fill loads the entries after the current position from the first leaf
// that has any.
func (it *Iterator) fill() error {
	lo, strict := it.from, false
	if it.lastKey != nil {
		lo, strict = it.lastKey, true
	}
	path, err := it.t.descend(lo)
	if err != nil {
		return err
	}
	id := path[len(path)-1].page
	it.keys, it.vals, it.pos = it.keys[:0], it.vals[:0], 0
	for {
		f, err := it.t.pool.Fetch(id)
		if err != nil {
			return err
		}
		p := f.Data()
		i := 0
		if lo != nil {
			var found bool
			i, found = searchLeaf(p, lo)
			if found && strict {
				i++
			}
		}
		for n := numKeys(p); i < n; i++ {
			k, v := leafCell(p, i)
			it.keys = append(it.keys, append([]byte(nil), k...))
			it.vals = append(it.vals, append([]byte{}, v...))
		}
		next := link(p)
		it.t.pool.Unpin(f, false)
		if len(it.keys) > 0 {
			return nil
		}
		if next == storage.InvalidPageID {
			it.done = true
			return nil
		}
		id = next
	}
}

// Next returns the next entry; ok is false when the scan is exhausted.
func (it *Iterator) Next() (key, val []byte, ok bool, err error) {
	if it.pos >= len(it.keys) {
		if it.done {
			return nil, nil, false, nil
		}
		if err := it.fill(); err != nil {
			return nil, nil, false, err
		}
		if len(it.keys) == 0 {
			return nil, nil, false, nil
		}
	}
	i := it.pos
	it.pos++
	it.lastKey = it.keys[i]
	return it.keys[i], it.vals[i], true, nil
}
