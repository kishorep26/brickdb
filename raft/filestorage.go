package raft

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"sync"

	"github.com/kishorep26/brickdb/vfs"
)

// FileStorage is a durable Storage: one append-only file of checksummed
// frames.
//
//	file   = magic(8) frame*
//	frame  = payloadLen(u32) crc32c(payload)(u32) payload
//	payload = 'E' entry*              entries appended to the log
//	        | 'T' index(u64)          entries with Index >= index removed
//	        | 'H' term(u64) vote(u64) the term and vote
//	entry  = index(u64) term(u64) kind(u8: 0 no-op, 1 data) dataLen(u32) data
//
// Every operation writes exactly one frame with one WriteAt and then syncs
// the file, and returns only after the sync. Nothing is ever rewritten in
// place: removing a conflicting tail and changing the vote are appends too.
// So after a power failure the only frame that can be damaged is the last
// one, which nobody was told about. Opening the file replays the frames and
// cuts off a damaged last frame. A damaged frame that is followed by a valid
// one cannot be a torn write; that is corruption of acknowledged data, and
// Open refuses the file instead of silently forgetting entries the node has
// already promised to keep.
//
// If a write or sync fails, the storage stops accepting writes: after a
// failed fsync the kernel may have dropped the dirty pages, so retrying
// could report success for data that is not on disk.
//
// Methods may be called concurrently. Entry data is read from the file on
// demand; memory use is 24 bytes per entry.
type FileStorage struct {
	mu     sync.RWMutex
	f      vfs.File
	end    int64 // offset at which the next frame is written
	term   uint64
	vote   NodeID
	refs   []entryRef // refs[i] describes the entry with Index i+1
	broken error
}

type entryRef struct {
	term uint64
	off  int64 // offset of the entry's data in the file
	n    uint32
	noop bool
}

const (
	fileMagic      = "BRKRAFT\x01"
	frameHeader    = 8
	entryHeader    = 8 + 8 + 1 + 4
	maxFrame       = 1 << 30
	frameEntries   = 'E'
	frameTruncate  = 'T'
	frameHardState = 'H'
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// ErrCorrupt reports damage to data that was already durable.
var ErrCorrupt = errors.New("raft: log file is corrupt")

// OpenFileStorage opens the Raft state stored in the file name, creating it
// if it does not exist.
func OpenFileStorage(fs vfs.FS, name string) (*FileStorage, error) {
	created := !fs.Exists(name)
	f, err := fs.OpenFile(name)
	if err != nil {
		return nil, fmt.Errorf("raft: open %s: %w", name, err)
	}
	s := &FileStorage{f: f}
	if err := s.load(); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("raft: %s: %w", name, err)
	}
	if created {
		if err := fs.SyncDir(name); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("raft: sync directory of %s: %w", name, err)
		}
	}
	return s, nil
}

// load replays the file into memory.
func (s *FileStorage) load() error {
	size, err := s.f.Size()
	if err != nil {
		return err
	}
	if size < int64(len(fileMagic)) {
		// A new file, or one whose creation was interrupted before anything
		// could have been stored in it.
		if err := s.f.Truncate(0); err != nil {
			return err
		}
		if _, err := s.f.WriteAt([]byte(fileMagic), 0); err != nil {
			return err
		}
		if err := s.f.Sync(); err != nil {
			return err
		}
		s.end = int64(len(fileMagic))
		return nil
	}
	magic := make([]byte, len(fileMagic))
	if _, err := s.f.ReadAt(magic, 0); err != nil {
		return err
	}
	if string(magic) != fileMagic {
		return fmt.Errorf("%w: not a BrickDB Raft log (bad magic)", ErrCorrupt)
	}
	off := int64(len(fileMagic))
	for off < size {
		payload, next, ok, err := s.readFrame(off, size)
		if err != nil {
			return err
		}
		if !ok {
			// A damaged frame. If a valid frame follows it, this is not the
			// tail of an interrupted write.
			if next > off && next < size {
				if _, _, valid, err := s.readFrame(next, size); err != nil {
					return err
				} else if valid {
					return fmt.Errorf("%w: damaged frame at offset %d is followed by a valid frame", ErrCorrupt, off)
				}
			}
			if err := s.f.Truncate(off); err != nil {
				return err
			}
			if err := s.f.Sync(); err != nil {
				return err
			}
			break
		}
		if err := s.replay(payload, off+frameHeader); err != nil {
			return fmt.Errorf("%w: frame at offset %d: %w", ErrCorrupt, off, err)
		}
		off = next
	}
	s.end = off
	return nil
}

// readFrame reads the frame at off. ok is false if the frame is damaged or
// incomplete; next is then the offset after it if its header is believable,
// or off if it is not.
func (s *FileStorage) readFrame(off, size int64) (payload []byte, next int64, ok bool, err error) {
	if size-off < frameHeader {
		return nil, off, false, nil
	}
	var hdr [frameHeader]byte
	if _, err := s.f.ReadAt(hdr[:], off); err != nil {
		return nil, 0, false, err
	}
	n := int64(binary.LittleEndian.Uint32(hdr[0:4]))
	if n == 0 || n > maxFrame || off+frameHeader+n > size {
		return nil, off, false, nil
	}
	payload = make([]byte, n)
	if _, err := s.f.ReadAt(payload, off+frameHeader); err != nil {
		return nil, 0, false, err
	}
	next = off + frameHeader + n
	if crc32.Checksum(payload, crcTable) != binary.LittleEndian.Uint32(hdr[4:8]) {
		return nil, next, false, nil
	}
	return payload, next, true, nil
}

// replay applies one valid frame to the in-memory state. base is the file
// offset of the payload.
func (s *FileStorage) replay(payload []byte, base int64) error {
	body := payload[1:]
	switch payload[0] {
	case frameHardState:
		if len(body) != 16 {
			return errors.New("bad hard-state frame")
		}
		s.term = binary.LittleEndian.Uint64(body[0:8])
		s.vote = NodeID(binary.LittleEndian.Uint64(body[8:16]))
	case frameTruncate:
		if len(body) != 8 {
			return errors.New("bad truncate frame")
		}
		index := binary.LittleEndian.Uint64(body)
		if index < 1 || index > uint64(len(s.refs))+1 {
			return fmt.Errorf("truncate from %d with %d entries", index, len(s.refs))
		}
		s.refs = s.refs[:index-1]
	case frameEntries:
		pos := 0
		for pos < len(body) {
			if len(body)-pos < entryHeader {
				return errors.New("short entry header")
			}
			index := binary.LittleEndian.Uint64(body[pos:])
			term := binary.LittleEndian.Uint64(body[pos+8:])
			kind := body[pos+16]
			n := binary.LittleEndian.Uint32(body[pos+17:])
			pos += entryHeader
			if kind > 1 || int64(n) > int64(len(body)-pos) || (kind == 0 && n != 0) {
				return errors.New("bad entry")
			}
			if index != uint64(len(s.refs))+1 {
				return fmt.Errorf("entry %d follows entry %d", index, len(s.refs))
			}
			s.refs = append(s.refs, entryRef{term: term, off: base + 1 + int64(pos), n: n, noop: kind == 0})
			pos += int(n)
		}
	default:
		return fmt.Errorf("unknown frame type %q", payload[0])
	}
	return nil
}

// write appends one frame and syncs it.
func (s *FileStorage) write(payload []byte) error {
	if s.broken != nil {
		return s.broken
	}
	if len(payload) > maxFrame {
		return fmt.Errorf("raft: frame of %d bytes is too large", len(payload))
	}
	frame := make([]byte, frameHeader+len(payload))
	binary.LittleEndian.PutUint32(frame[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(frame[4:8], crc32.Checksum(payload, crcTable))
	copy(frame[frameHeader:], payload)
	if _, err := s.f.WriteAt(frame, s.end); err != nil {
		s.broken = fmt.Errorf("raft: log write failed, storage stopped: %w", err)
		return s.broken
	}
	if err := s.f.Sync(); err != nil {
		s.broken = fmt.Errorf("raft: log sync failed, storage stopped: %w", err)
		return s.broken
	}
	s.end += int64(len(frame))
	return nil
}

// HardState implements Storage.
func (s *FileStorage) HardState() (uint64, NodeID) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.term, s.vote
}

// SetHardState implements Storage.
func (s *FileStorage) SetHardState(term uint64, vote NodeID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := make([]byte, 17)
	p[0] = frameHardState
	binary.LittleEndian.PutUint64(p[1:], term)
	binary.LittleEndian.PutUint64(p[9:], uint64(vote))
	if err := s.write(p); err != nil {
		return err
	}
	s.term, s.vote = term, vote
	return nil
}

// LastIndex implements Storage.
func (s *FileStorage) LastIndex() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return uint64(len(s.refs))
}

// Term implements Storage.
func (s *FileStorage) Term(index uint64) (uint64, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if index == 0 {
		return 0, true
	}
	if index > uint64(len(s.refs)) {
		return 0, false
	}
	return s.refs[index-1].term, true
}

// Entries implements Storage.
func (s *FileStorage) Entries(lo, hi uint64) ([]Entry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if lo < 1 || hi < lo || hi > uint64(len(s.refs))+1 {
		return nil, fmt.Errorf("raft: entries [%d, %d) out of range (last index %d)", lo, hi, len(s.refs))
	}
	out := make([]Entry, 0, hi-lo)
	for i := lo; i < hi; i++ {
		r := s.refs[i-1]
		e := Entry{Index: i, Term: r.term}
		if !r.noop {
			e.Data = make([]byte, r.n)
			if r.n > 0 {
				if _, err := s.f.ReadAt(e.Data, r.off); err != nil {
					return nil, fmt.Errorf("raft: read entry %d: %w", i, err)
				}
			}
		}
		out = append(out, e)
	}
	return out, nil
}

// Append implements Storage.
func (s *FileStorage) Append(entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	size := 1
	for i, e := range entries {
		if e.Index != uint64(len(s.refs)+i)+1 {
			return fmt.Errorf("raft: append of index %d does not follow last index %d", e.Index, len(s.refs)+i)
		}
		size += entryHeader + len(e.Data)
	}
	p := make([]byte, 0, size)
	p = append(p, frameEntries)
	refs := make([]entryRef, 0, len(entries))
	base := s.end + frameHeader
	for _, e := range entries {
		p = binary.LittleEndian.AppendUint64(p, e.Index)
		p = binary.LittleEndian.AppendUint64(p, e.Term)
		kind := byte(1)
		if e.Data == nil {
			kind = 0
		}
		p = append(p, kind)
		p = binary.LittleEndian.AppendUint32(p, uint32(len(e.Data)))
		refs = append(refs, entryRef{term: e.Term, off: base + int64(len(p)), n: uint32(len(e.Data)), noop: kind == 0})
		p = append(p, e.Data...)
	}
	if err := s.write(p); err != nil {
		return err
	}
	s.refs = append(s.refs, refs...)
	return nil
}

// TruncateFrom implements Storage.
func (s *FileStorage) TruncateFrom(index uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if index < 1 {
		return fmt.Errorf("raft: cannot truncate from index %d", index)
	}
	if index > uint64(len(s.refs)) {
		return nil
	}
	p := make([]byte, 9)
	p[0] = frameTruncate
	binary.LittleEndian.PutUint64(p[1:], index)
	if err := s.write(p); err != nil {
		return err
	}
	s.refs = s.refs[:index-1]
	return nil
}

// Close closes the file.
func (s *FileStorage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.broken == nil {
		s.broken = errors.New("raft: storage is closed")
	}
	return s.f.Close()
}
