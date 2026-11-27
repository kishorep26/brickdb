package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"sync"

	"github.com/kishorep26/brickdb/vfs"
)

// Log file layout:
//
//	header (32 bytes): magic "BRKWAL01" | base LSN u64 | next txid u64 | crc u32 | pad
//	records...
//
// The LSN of a record is base + (file offset - header size), so LSNs keep
// increasing across log truncations: a truncated log starts at the LSN where
// the previous one ended. Page LSNs on disk therefore stay comparable.
const (
	logMagic      = "BRKWAL01"
	logHeaderSize = 32
)

// Log is the write-ahead log. Appends go to an in-memory tail buffer which is
// written and fsynced by FlushTo. It is safe for concurrent use.
type Log struct {
	mu      sync.Mutex
	fs      vfs.FS
	name    string
	f       vfs.File
	base    uint64 // LSN of the first record in the file
	flushed uint64 // every record with LSN < flushed is durable
	end     uint64 // LSN the next record will get
	buf     []byte // encoded records in [flushed, end)
	nextTx  uint64 // transaction id hint stored in the header
	syncs   uint64

	// NoSync disables fsync (used only by benchmarks that measure CPU cost).
	NoSync bool
}

// Open opens or creates the log file. A torn or corrupt tail (from a crash
// in the middle of a write) is truncated away.
func Open(fs vfs.FS, name string) (*Log, error) {
	f, err := fs.OpenFile(name)
	if err != nil {
		return nil, err
	}
	l := &Log{fs: fs, name: name, f: f}
	size, err := f.Size()
	if err != nil {
		return nil, err
	}
	if size < logHeaderSize {
		if err := l.writeHeader(f, 1, 1); err != nil {
			return nil, err
		}
		l.base, l.nextTx = 1, 1
		l.flushed, l.end = 1, 1
		return l, nil
	}
	hdr := make([]byte, logHeaderSize)
	if _, err := f.ReadAt(hdr, 0); err != nil {
		return nil, err
	}
	if string(hdr[:8]) != logMagic || crc32.Checksum(hdr[:24], crcTable) != binary.LittleEndian.Uint32(hdr[24:]) {
		return nil, fmt.Errorf("wal: %s: bad header", name)
	}
	l.base = binary.LittleEndian.Uint64(hdr[8:])
	l.nextTx = binary.LittleEndian.Uint64(hdr[16:])
	// Find the end of the valid prefix of records.
	data := make([]byte, size-logHeaderSize)
	if len(data) > 0 {
		if _, err := f.ReadAt(data, logHeaderSize); err != nil {
			return nil, err
		}
	}
	off := 0
	for off < len(data) {
		_, n, err := decodeRecord(data[off:], l.base+uint64(off))
		if err != nil {
			break
		}
		off += n
	}
	if int64(off)+logHeaderSize < size {
		if err := f.Truncate(int64(off) + logHeaderSize); err != nil {
			return nil, err
		}
		if err := f.Sync(); err != nil {
			return nil, err
		}
	}
	l.flushed = l.base + uint64(off)
	l.end = l.flushed
	return l, nil
}

func (l *Log) writeHeader(f vfs.File, base, nextTx uint64) error {
	hdr := make([]byte, logHeaderSize)
	copy(hdr, logMagic)
	binary.LittleEndian.PutUint64(hdr[8:], base)
	binary.LittleEndian.PutUint64(hdr[16:], nextTx)
	binary.LittleEndian.PutUint32(hdr[24:], crc32.Checksum(hdr[:24], crcTable))
	if _, err := f.WriteAt(hdr, 0); err != nil {
		return err
	}
	return f.Sync()
}

// Append adds a record to the log tail and returns its LSN. The record is not
// durable until FlushTo is called with an LSN >= the returned one.
func (l *Log) Append(r *Record) uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	lsn := l.end
	r.LSN = lsn
	before := len(l.buf)
	l.buf = r.encode(l.buf)
	l.end += uint64(len(l.buf) - before)
	return lsn
}

// FlushTo makes every record with LSN <= lsn durable. (It flushes the whole
// tail, which also gives group commit for free.)
func (l *Log) FlushTo(lsn uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if lsn < l.flushed {
		return nil
	}
	return l.flushLocked()
}

// Flush makes every appended record durable.
func (l *Log) Flush() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.flushLocked()
}

func (l *Log) flushLocked() error {
	if len(l.buf) == 0 {
		return nil
	}
	off := int64(l.flushed-l.base) + logHeaderSize
	if _, err := l.f.WriteAt(l.buf, off); err != nil {
		return err
	}
	if !l.NoSync {
		if err := l.f.Sync(); err != nil {
			return err
		}
		l.syncs++
	}
	l.flushed = l.end
	l.buf = l.buf[:0]
	return nil
}

// Read returns the record at lsn.
func (l *Log) Read(lsn uint64) (*Record, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if lsn < l.base || lsn >= l.end {
		return nil, fmt.Errorf("wal: lsn %d out of range [%d,%d)", lsn, l.base, l.end)
	}
	if lsn >= l.flushed {
		r, _, err := decodeRecord(l.buf[lsn-l.flushed:], lsn)
		return r, err
	}
	off := int64(lsn-l.base) + logHeaderSize
	var lenBuf [4]byte
	if _, err := l.f.ReadAt(lenBuf[:], off); err != nil {
		return nil, err
	}
	n := binary.LittleEndian.Uint32(lenBuf[:])
	if n < recHeaderSize || uint64(n) > l.flushed-lsn {
		return nil, ErrCorrupt
	}
	b := make([]byte, n)
	if _, err := l.f.ReadAt(b, off); err != nil {
		return nil, err
	}
	r, _, err := decodeRecord(b, lsn)
	return r, err
}

// ReadAll returns every record in the log, oldest first. Unflushed records
// are included.
func (l *Log) ReadAll() ([]*Record, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	data := make([]byte, l.flushed-l.base)
	if len(data) > 0 {
		if _, err := l.f.ReadAt(data, logHeaderSize); err != nil {
			return nil, err
		}
	}
	data = append(data, l.buf...)
	var out []*Record
	for off := 0; off < len(data); {
		r, n, err := decodeRecord(data[off:], l.base+uint64(off))
		if err != nil {
			return nil, fmt.Errorf("wal: record at lsn %d: %w", l.base+uint64(off), err)
		}
		out = append(out, r)
		off += n
	}
	return out, nil
}

// Truncate discards every record by starting a fresh log file whose base LSN
// is the current end of the log. The caller must guarantee that no record is
// still needed: all dirty pages are on disk and no transaction is active.
// nextTx is stored in the header so transaction ids keep increasing.
func (l *Log) Truncate(nextTx uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.flushLocked(); err != nil {
		return err
	}
	tmp := l.name + ".tmp"
	_ = l.fs.Remove(tmp)
	nf, err := l.fs.OpenFile(tmp)
	if err != nil {
		return err
	}
	if err := nf.Truncate(0); err != nil {
		return err
	}
	if err := l.writeHeader(nf, l.end, nextTx); err != nil {
		return err
	}
	if err := l.fs.Rename(tmp, l.name); err != nil {
		return err
	}
	_ = l.f.Close()
	l.f = nf
	l.base, l.flushed, l.nextTx = l.end, l.end, nextTx
	return nil
}

// NextTxHint returns the transaction-id hint stored in the header.
func (l *Log) NextTxHint() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.nextTx
}

// Size returns the number of bytes of records in the log.
func (l *Log) Size() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.end - l.base
}

// End returns the LSN the next record will receive.
func (l *Log) End() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.end
}

// Syncs returns how many fsyncs the log has performed.
func (l *Log) Syncs() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.syncs
}

// Close flushes and closes the log file.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	err := l.flushLocked()
	return errors.Join(err, l.f.Close())
}
