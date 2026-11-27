// Package storage implements the lowest layer of BrickDB: fixed-size pages,
// the disk manager that reads and writes them, and the slotted-page layout
// used by heap files.
package storage

import "encoding/binary"

// PageSize is the size of every page on disk and in the buffer pool.
const PageSize = 4096

// PageID identifies a page by its index in the data file.
type PageID uint32

// InvalidPageID is used as a nil pointer between pages. Page 0 is always the
// meta page, so it can never be the target of a link.
const InvalidPageID PageID = 0

// Page types stored in byte 8 of every page.
const (
	TypeFree          byte = 0
	TypeMeta          byte = 1
	TypeHeap          byte = 2
	TypeBTreeLeaf     byte = 3
	TypeBTreeInternal byte = 4
)

// Every page starts with a common 9-byte header:
//
//	[0:8]  page LSN: LSN of the last WAL record that modified the page
//	[8]    page type
const (
	offLSN  = 0
	offType = 8
	// CommonHeaderSize is the number of bytes of the shared header.
	CommonHeaderSize = 9
)

// PageLSN returns the LSN stored in a page.
func PageLSN(p []byte) uint64 { return binary.LittleEndian.Uint64(p[offLSN:]) }

// SetPageLSN stores lsn in a page.
func SetPageLSN(p []byte, lsn uint64) { binary.LittleEndian.PutUint64(p[offLSN:], lsn) }

// PageType returns the type byte of a page.
func PageType(p []byte) byte { return p[offType] }

// SetPageType sets the type byte of a page.
func SetPageType(p []byte, t byte) { p[offType] = t }
