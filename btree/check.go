package btree

import (
	"bytes"
	"fmt"

	"github.com/kishorep26/brickdb/storage"
)

// Check verifies the structural invariants of the tree and returns the number
// of keys. It is used by tests, fuzzers and the crash-recovery harness:
//
//   - keys in every node are strictly increasing;
//   - every key lies within the bounds implied by its ancestors' separators;
//   - all leaves are at the same depth;
//   - non-root nodes are at least minFill bytes full;
//   - the leaf chain visits exactly the leaves, in key order.
func (t *Tree) Check() (int, error) {
	var leaves []storage.PageID
	leafDepth := -1
	count := 0
	var walk func(id storage.PageID, lo, hi []byte, depth int) error
	walk = func(id storage.PageID, lo, hi []byte, depth int) error {
		n, err := t.load(id)
		if err != nil {
			return err
		}
		if id != t.root && n.size() < minFill {
			return fmt.Errorf("page %d underfull: %d bytes", id, n.size())
		}
		for i, k := range n.keys {
			if i > 0 && bytes.Compare(n.keys[i-1], k) >= 0 {
				return fmt.Errorf("page %d: keys out of order at %d", id, i)
			}
			if lo != nil && bytes.Compare(k, lo) < 0 {
				return fmt.Errorf("page %d: key below lower bound", id)
			}
			if hi != nil && bytes.Compare(k, hi) >= 0 {
				return fmt.Errorf("page %d: key above upper bound", id)
			}
		}
		if n.leaf {
			if leafDepth == -1 {
				leafDepth = depth
			} else if leafDepth != depth {
				return fmt.Errorf("leaf %d at depth %d, want %d", id, depth, leafDepth)
			}
			leaves = append(leaves, id)
			count += len(n.keys)
			return nil
		}
		if len(n.children) != len(n.keys)+1 {
			return fmt.Errorf("page %d: %d children for %d keys", id, len(n.children), len(n.keys))
		}
		if id != t.root && len(n.keys) == 0 {
			return fmt.Errorf("page %d: internal node without keys", id)
		}
		for i, c := range n.children {
			clo, chi := lo, hi
			if i > 0 {
				clo = n.keys[i-1]
			}
			if i < len(n.keys) {
				chi = n.keys[i]
			}
			if err := walk(c, clo, chi, depth+1); err != nil {
				return err
			}
		}
		return nil
	}
	if err := walk(t.root, nil, nil, 0); err != nil {
		return 0, err
	}
	// The leaf chain must match the in-order leaf sequence.
	for i, id := range leaves {
		n, err := t.load(id)
		if err != nil {
			return 0, err
		}
		want := storage.InvalidPageID
		if i+1 < len(leaves) {
			want = leaves[i+1]
		}
		if n.next != want {
			return 0, fmt.Errorf("leaf %d links to %d, want %d", id, n.next, want)
		}
	}
	return count, nil
}
