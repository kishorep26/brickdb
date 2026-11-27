# B+tree

`btree.Tree` maps byte-string keys to byte-string values, ordered by
`bytes.Compare`. Indexes use it with key = `EncodeKey(value) || RID` and an
empty value.

## Node layout

```
[0:8] LSN  [8] type (leaf/internal)  [12:16] next leaf | leftmost child  [16:18] key count
[20: ...] slot array: u16 offset per key, in key order    ...cells packed at the end of the page
leaf cell:      klen u16 | vlen u16 | key | value
internal cell:  klen u16 | child u32 | key        (child holds keys >= key)
```

Keys are variable length, up to 256 bytes, and values up to 256 bytes, so a
page always holds at least 7 entries.

## Read path vs write path

- **Reads** (`Get`, descent for `Seek`) binary-search the raw page bytes with
  no allocation: about 290 ns per lookup over 100k keys.
- **Writes** decode the affected node into a Go struct, modify it, and
  encode it back through `Mutator.Modify`. That keeps split, merge and
  redistribute logic simple and obviously correct, at the cost of about
  7 µs per insert. Byte-level WAL diffing happens around the encode, so
  this layer contains no logging code at all.

## Insert

Descend while recording the path (page id and child index at each level).
Insert into the leaf. If the node no longer fits in a page, split it at the
point that balances **bytes** rather than key count. Variable-length keys
make byte-balancing necessary to guarantee both halves fit. The separator
then goes into the parent, recursively.

The root page id never changes. To split the root, its contents move into
two newly allocated children and the root becomes an internal node with one
separator.

## Delete

Remove the key from its leaf. A non-root node whose used bytes fall below
1/4 of a page is rebalanced with an adjacent sibling under the same parent:

- **merge** if both nodes (plus the separator, for internal nodes) fit in one
  page: the right node is folded into the left, and the separator and right
  child are removed from the parent, which may underflow in turn.
- **redistribute** otherwise: the combined entries are re-split by bytes and
  the parent's separator is replaced. A longer separator can overflow the
  parent, in which case the normal split path handles it.

An internal root left with zero keys absorbs its only child, so the tree
shrinks in height while the root id stays the same. Pages emptied by merges
are not reused (there is no free list).

## Scans

Leaves form a singly linked list. `Seek(k)` descends to the leaf containing
`k`, and the iterator copies one leaf's entries at a time so no page stays
pinned between `Next` calls.

## Verification

`Tree.Check` verifies strict key order, separator bounds, uniform leaf
depth, minimum fill of non-root nodes, and that the leaf chain visits exactly
the in-order leaves. It runs in:

- sequential, reverse and random insert tests (20k keys);
- a delete-everything test that checks the root ends as an empty leaf;
- model-based tests and the `FuzzBTree` fuzzer, which interpret arbitrary
  bytes as insert, delete and get operations on variable-length keys and
  compare against a map;
- the crash harness, via `engine.CheckIntegrity`.
