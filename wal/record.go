// Package wal implements BrickDB's write-ahead log: physiological page-diff
// records, an append-only log file with CRC-protected records, and helpers
// to compute and apply page diffs.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"

	"github.com/kishorep26/brickdb/storage"
)

// RecType identifies a log record kind.
type RecType uint8

// Log record types.
const (
	RecBegin RecType = iota + 1
	RecUpdate
	RecCLR
	RecCommit
	RecAbort
	RecCheckpoint
)

func (t RecType) String() string {
	switch t {
	case RecBegin:
		return "BEGIN"
	case RecUpdate:
		return "UPDATE"
	case RecCLR:
		return "CLR"
	case RecCommit:
		return "COMMIT"
	case RecAbort:
		return "ABORT"
	case RecCheckpoint:
		return "CHECKPOINT"
	}
	return fmt.Sprintf("RecType(%d)", uint8(t))
}

// Segment is one changed byte range of a page. Update records carry both
// images; CLRs carry only After (the bytes restored by the undo).
type Segment struct {
	Off    uint16
	Before []byte
	After  []byte
}

// Record is a decoded log record.
type Record struct {
	LSN      uint64
	Type     RecType
	TxID     uint64
	PrevLSN  uint64 // previous record of the same transaction (0 = none)
	Page     storage.PageID
	UndoNext uint64 // CLR only: next record of the transaction to undo
	Segs     []Segment
}

const recHeaderSize = 4 + 4 + 1 + 8 + 8 // len, crc, type, txid, prev

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// ErrCorrupt is returned for a record that fails validation.
var ErrCorrupt = errors.New("wal: corrupt record")

func (r *Record) encode(buf []byte) []byte {
	start := len(buf)
	buf = append(buf, make([]byte, recHeaderSize)...)
	h := buf[start:]
	h[8] = byte(r.Type)
	binary.LittleEndian.PutUint64(h[9:], r.TxID)
	binary.LittleEndian.PutUint64(h[17:], r.PrevLSN)
	switch r.Type {
	case RecUpdate, RecCLR:
		buf = binary.LittleEndian.AppendUint32(buf, uint32(r.Page))
		if r.Type == RecCLR {
			buf = binary.LittleEndian.AppendUint64(buf, r.UndoNext)
		}
		buf = binary.LittleEndian.AppendUint16(buf, uint16(len(r.Segs)))
		for _, s := range r.Segs {
			buf = binary.LittleEndian.AppendUint16(buf, s.Off)
			buf = binary.LittleEndian.AppendUint16(buf, uint16(len(s.After)))
			if r.Type == RecUpdate {
				buf = append(buf, s.Before...)
			}
			buf = append(buf, s.After...)
		}
	}
	rec := buf[start:]
	binary.LittleEndian.PutUint32(rec[0:], uint32(len(rec)))
	binary.LittleEndian.PutUint32(rec[4:], crc32.Checksum(rec[8:], crcTable))
	return buf
}

// decodeRecord decodes one record from b (which must start at a record
// boundary) and returns the record length.
func decodeRecord(b []byte, lsn uint64) (*Record, int, error) {
	if len(b) < recHeaderSize {
		return nil, 0, ErrCorrupt
	}
	n := int(binary.LittleEndian.Uint32(b[0:]))
	if n < recHeaderSize || n > len(b) {
		return nil, 0, ErrCorrupt
	}
	if crc32.Checksum(b[8:n], crcTable) != binary.LittleEndian.Uint32(b[4:]) {
		return nil, 0, ErrCorrupt
	}
	r := &Record{
		LSN:     lsn,
		Type:    RecType(b[8]),
		TxID:    binary.LittleEndian.Uint64(b[9:]),
		PrevLSN: binary.LittleEndian.Uint64(b[17:]),
	}
	body := b[recHeaderSize:n]
	need := func(k int) error {
		if len(body) < k {
			return ErrCorrupt
		}
		return nil
	}
	switch r.Type {
	case RecBegin, RecCommit, RecAbort, RecCheckpoint:
	case RecUpdate, RecCLR:
		if err := need(4); err != nil {
			return nil, 0, err
		}
		r.Page = storage.PageID(binary.LittleEndian.Uint32(body))
		body = body[4:]
		if r.Type == RecCLR {
			if err := need(8); err != nil {
				return nil, 0, err
			}
			r.UndoNext = binary.LittleEndian.Uint64(body)
			body = body[8:]
		}
		if err := need(2); err != nil {
			return nil, 0, err
		}
		cnt := int(binary.LittleEndian.Uint16(body))
		body = body[2:]
		for i := 0; i < cnt; i++ {
			if err := need(4); err != nil {
				return nil, 0, err
			}
			s := Segment{Off: binary.LittleEndian.Uint16(body)}
			l := int(binary.LittleEndian.Uint16(body[2:]))
			body = body[4:]
			if int(s.Off)+l > storage.PageSize {
				return nil, 0, ErrCorrupt
			}
			if r.Type == RecUpdate {
				if err := need(l); err != nil {
					return nil, 0, err
				}
				s.Before = append([]byte(nil), body[:l]...)
				body = body[l:]
			}
			if err := need(l); err != nil {
				return nil, 0, err
			}
			s.After = append([]byte(nil), body[:l]...)
			body = body[l:]
			r.Segs = append(r.Segs, s)
		}
	default:
		return nil, 0, ErrCorrupt
	}
	return r, n, nil
}

// diffGap is the largest run of unchanged bytes merged into a segment;
// merging avoids the 4-byte per-segment overhead for nearby changes.
const diffGap = 8

// Diff returns the byte ranges in which after differs from before.
func Diff(before, after []byte) []Segment {
	var segs []Segment
	n := len(before)
	i := 0
	for i < n {
		if before[i] == after[i] {
			i++
			continue
		}
		start, end := i, i+1
		for j := i + 1; j < n; j++ {
			if before[j] != after[j] {
				end = j + 1
			} else if j-end >= diffGap {
				break
			}
		}
		segs = append(segs, Segment{
			Off:    uint16(start),
			Before: append([]byte(nil), before[start:end]...),
			After:  append([]byte(nil), after[start:end]...),
		})
		i = end
	}
	return segs
}

// ApplyAfter writes the after-images of segs into page.
func ApplyAfter(page []byte, segs []Segment) {
	for _, s := range segs {
		copy(page[s.Off:], s.After)
	}
}

// ApplyBefore writes the before-images of segs into page.
func ApplyBefore(page []byte, segs []Segment) {
	for _, s := range segs {
		copy(page[s.Off:], s.Before)
	}
}
