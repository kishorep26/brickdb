package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"sync"

	"github.com/kishorep26/brickdb/vfs"
)

// Log file layout:
//
//	header (48 bytes): magic "BRKWAL02" | base LSN u64 | next txid u64 | database UUID [16] | crc u32 | pad
//	records...
//
// The LSN of a record is base + (file offset - header size), so LSNs keep
// increasing across log truncations: a truncated log starts at the LSN where
// the previous one ended. Page LSNs on disk therefore stay comparable.
//
// The UUID ties the log to one data file. The data file's meta page records
// the same UUID and the LSN at which the last checkpoint truncated the log;
// Open refuses a log from another database and never starts a new log below
// that LSN (otherwise redo would skip changes to pages whose LSNs are higher).
const (
	logMagic      = "BRKWAL02"
	logHeaderSize = 48
	// tailProbe bounds how far past an invalid record Open looks for valid
	// ones when diagnosing the end of the log.
	tailProbe = 1 << 20
)

// Errors returned by Open.
var (
	ErrWrongDatabase = errors.New("wal: log file belongs to a different database")
	ErrStaleLog      = errors.New("wal: log file is older than the data file's last checkpoint")
)

// Log is the write-ahead log. Appends go to an in-memory tail buffer which is
// written and fsynced by FlushTo. It is safe for concurrent use.
//
// Failures are sticky: once a write or fsync of the log fails, every later
// flush returns the same error. Retrying fsync after a failure can report
// success without the data being durable (the "fsyncgate" problem), so the
// engine must stop instead.
type Log struct {
	mu       sync.Mutex
	fs       vfs.FS
	name     string
	f        vfs.File
	uuid     [16]byte
	base     uint64 // LSN of the first record in the file
	flushed  uint64 // every record with LSN < flushed is durable
	end      uint64 // LSN the next record will get
	buf      []byte // encoded records in [flushed, end)
	nextTx   uint64 // transaction id hint stored in the header
	syncs    uint64
	appended uint64 // bytes appended since Open (survives truncation)
	err      error  // sticky failure
	warning  string // diagnostic about the end of the log found by Open
}

// Open opens or creates the log for the database identified by uuid. minBase
// is the LSN recorded by the data file's last checkpoint: a missing or empty
// log starts there, and a log that ends before it is rejected. A torn tail
// (from a crash in the middle of a write) is truncated away.
func Open(fs vfs.FS, name string, uuid [16]byte, minBase uint64) (*Log, error) {
	existed := fs.Exists(name)
	f, err := fs.OpenFile(name)
	if err != nil {
		return nil, err
	}
	l := &Log{fs: fs, name: name, f: f, uuid: uuid}
	size, err := f.Size()
	if err != nil {
		return nil, err
	}
	start := max(minBase, 1)
	if size < logHeaderSize {
		// New (or never fully created) log.
		if err := f.Truncate(0); err != nil {
			return nil, err
		}
		if err := writeHeader(f, start, 1, uuid); err != nil {
			return nil, err
		}
		if !existed {
			if err := fs.SyncDir(name); err != nil {
				return nil, err
			}
		}
		l.base, l.flushed, l.end, l.nextTx = start, start, start, 1
		return l, nil
	}
	hdr := make([]byte, logHeaderSize)
	if _, err := f.ReadAt(hdr, 0); err != nil {
		return nil, err
	}
	if string(hdr[:8]) != logMagic || crc32.Checksum(hdr[:40], crcTable) != binary.LittleEndian.Uint32(hdr[40:]) {
		return nil, fmt.Errorf("wal: %s: bad header", name)
	}
	var fileUUID [16]byte
	copy(fileUUID[:], hdr[24:40])
	if fileUUID != uuid {
		return nil, fmt.Errorf("%w: %s", ErrWrongDatabase, name)
	}
	l.base = binary.LittleEndian.Uint64(hdr[8:])
	l.nextTx = binary.LittleEndian.Uint64(hdr[16:])
	validEnd, err := l.scanFile(f, size, nil)
	if err != nil {
		return nil, err
	}
	if validEnd+logHeaderSize < size {
		l.diagnoseTail(f, validEnd, size)
		if err := f.Truncate(validEnd + logHeaderSize); err != nil {
			return nil, err
		}
		if err := f.Sync(); err != nil {
			return nil, err
		}
	}
	l.flushed = l.base + uint64(validEnd)
	l.end = l.flushed
	if l.end < start {
		if l.end != l.base {
			return nil, fmt.Errorf("%w: log ends at LSN %d, checkpoint was at %d", ErrStaleLog, l.end, start)
		}
		// An empty log (e.g. recreated after the old one was deleted) must not
		// reuse LSNs already stamped on data pages.
		if err := writeHeader(f, start, l.nextTx, uuid); err != nil {
			return nil, err
		}
		l.base, l.flushed, l.end = start, start, start
	}
	return l, nil
}

func writeHeader(f vfs.File, base, nextTx uint64, uuid [16]byte) error {
	hdr := make([]byte, logHeaderSize)
	copy(hdr, logMagic)
	binary.LittleEndian.PutUint64(hdr[8:], base)
	binary.LittleEndian.PutUint64(hdr[16:], nextTx)
	copy(hdr[24:40], uuid[:])
	binary.LittleEndian.PutUint32(hdr[40:], crc32.Checksum(hdr[:40], crcTable))
	if _, err := f.WriteAt(hdr, 0); err != nil {
		return err
	}
	return f.Sync()
}

// scanFile streams the records of the file (without loading it whole),
// calling fn for each, and returns the byte length of the valid prefix.
func (l *Log) scanFile(f vfs.File, size int64, fn func(*Record) error) (int64, error) {
	r := bufio.NewReaderSize(io.NewSectionReader(f, logHeaderSize, size-logHeaderSize), 64<<10)
	var off int64
	var buf []byte
	remaining := size - logHeaderSize
	for {
		lenBuf, err := r.Peek(4)
		if err != nil {
			return off, nil // clean end, or a tail shorter than a length field
		}
		n := int64(binary.LittleEndian.Uint32(lenBuf))
		if n < recHeaderSize || n > remaining-off {
			return off, nil
		}
		if int64(cap(buf)) < n {
			buf = make([]byte, n)
		}
		buf = buf[:n]
		if _, err := io.ReadFull(r, buf); err != nil {
			return off, nil
		}
		rec, _, err := decodeRecord(buf, l.base+uint64(off))
		if err != nil {
			return off, nil
		}
		if fn != nil {
			if err := fn(rec); err != nil {
				return off, err
			}
		}
		off += n
	}
}

// diagnoseTail looks past the first invalid record for records that decode
// cleanly. After a power loss that can legitimately happen (unsynced writes
// may reach disk out of order), so the log is still cut at the first invalid
// record -- but it is reported, because it can also mean mid-log corruption.
func (l *Log) diagnoseTail(f vfs.File, validEnd, size int64) {
	probe := min(size-logHeaderSize-validEnd, tailProbe)
	buf := make([]byte, probe)
	n, _ := f.ReadAt(buf, logHeaderSize+validEnd)
	buf = buf[:n]
	for i := 1; i+recHeaderSize <= len(buf); i++ {
		if _, _, err := decodeRecord(buf[i:], 0); err == nil {
			l.warning = fmt.Sprintf("wal: invalid record at LSN %d is followed by a valid-looking record at LSN %d; "+
				"treating LSN %d as the end of the log (%d bytes discarded). This is expected only after a power "+
				"loss reordered unsynced writes; otherwise the log may be corrupt",
				l.base+uint64(validEnd), l.base+uint64(validEnd)+uint64(i), l.base+uint64(validEnd), size-logHeaderSize-validEnd)
			return
		}
	}
}

// Warning returns a diagnostic about the end of the log found by Open, or "".
func (l *Log) Warning() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.warning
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
	n := uint64(len(l.buf) - before)
	l.end += n
	l.appended += n
	return lsn
}

// FlushTo makes every record with LSN <= lsn durable. It writes the whole
// in-memory tail, so records other transactions appended before the call
// become durable too; there is no deliberate batching (group commit).
func (l *Log) FlushTo(lsn uint64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err != nil {
		return l.err
	}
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
	if l.err != nil {
		return l.err
	}
	if len(l.buf) == 0 {
		return nil
	}
	off := int64(l.flushed-l.base) + logHeaderSize
	if _, err := l.f.WriteAt(l.buf, off); err != nil {
		l.err = fmt.Errorf("wal: write failed, log is unusable: %w", err)
		return l.err
	}
	if err := l.f.Sync(); err != nil {
		l.err = fmt.Errorf("wal: fsync failed, log is unusable: %w", err)
		return l.err
	}
	l.syncs++
	l.flushed = l.end
	l.buf = l.buf[:0]
	return nil
}

// Err returns the sticky failure, if any.
func (l *Log) Err() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.err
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

// Scan calls fn for every record in the log, oldest first, streaming from
// the file and then the unflushed tail. The log must not be appended to
// concurrently (recovery runs before the database accepts work).
func (l *Log) Scan(fn func(*Record) error) error {
	l.mu.Lock()
	f, base, flushed := l.f, l.base, l.flushed
	tail := append([]byte(nil), l.buf...)
	l.mu.Unlock()
	size := int64(flushed-base) + logHeaderSize
	n, err := l.scanFile(f, size, fn)
	if err != nil {
		return err
	}
	if n != size-logHeaderSize {
		return fmt.Errorf("wal: unreadable record at lsn %d", base+uint64(n))
	}
	for off := 0; off < len(tail); {
		r, k, err := decodeRecord(tail[off:], flushed+uint64(off))
		if err != nil {
			return fmt.Errorf("wal: record at lsn %d: %w", flushed+uint64(off), err)
		}
		if err := fn(r); err != nil {
			return err
		}
		off += k
	}
	return nil
}

// ReadAll returns every record in the log, oldest first. It holds the whole
// log in memory and is meant for tests; recovery uses Scan.
func (l *Log) ReadAll() ([]*Record, error) {
	var out []*Record
	err := l.Scan(func(r *Record) error { out = append(out, r); return nil })
	return out, err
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
	if l.fs.Exists(tmp) {
		if err := l.fs.Remove(tmp); err != nil {
			return err
		}
	}
	nf, err := l.fs.OpenFile(tmp)
	if err != nil {
		return err
	}
	if err := nf.Truncate(0); err != nil {
		return err
	}
	if err := writeHeader(nf, l.end, nextTx, l.uuid); err != nil {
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

// Size returns the number of bytes of records currently in the log.
func (l *Log) Size() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.end - l.base
}

// Appended returns the total bytes of records appended since Open, across
// truncations (a measure of write amplification).
func (l *Log) Appended() uint64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.appended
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

// Close flushes (unless the log has failed) and closes the log file.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	err := l.flushLocked()
	return errors.Join(err, l.f.Close())
}
