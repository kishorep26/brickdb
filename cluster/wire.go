package cluster

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/kishorep26/brickdb/raft"
)

// This file holds the two byte formats of the replication layer: the
// transaction stored in a log entry, and the Raft message sent between nodes.
// Both decoders treat their input as untrusted: every length is checked
// against what is left, and nothing is allocated from a length alone.

// statement is one write statement of a replicated transaction, with the
// command tag the leader got for it (for example "UPDATE 3"). Replicas compare
// tags to detect a statement that did not have the same effect everywhere.
type statement struct {
	sql string
	tag string
}

const txnVersion = 1

// statementOverhead is more than encodeTxn adds to a statement's text: two
// length prefixes and the command tag. Sessions use it to bound the size of
// the entry they will propose.
const statementOverhead = 64

func encodeTxn(stmts []statement) []byte {
	b := []byte{txnVersion}
	b = binary.AppendUvarint(b, uint64(len(stmts)))
	for _, s := range stmts {
		b = binary.AppendUvarint(b, uint64(len(s.sql)))
		b = append(b, s.sql...)
		b = binary.AppendUvarint(b, uint64(len(s.tag)))
		b = append(b, s.tag...)
	}
	return b
}

var errShort = errors.New("truncated")

type reader struct {
	b   []byte
	err error
}

func (r *reader) uvarint() uint64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Uvarint(r.b)
	if n <= 0 {
		r.err = errShort
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *reader) byte() byte {
	if r.err != nil {
		return 0
	}
	if len(r.b) < 1 {
		r.err = errShort
		return 0
	}
	v := r.b[0]
	r.b = r.b[1:]
	return v
}

func (r *reader) bytes() []byte {
	n := r.uvarint()
	if r.err != nil {
		return nil
	}
	if n > uint64(len(r.b)) {
		r.err = errShort
		return nil
	}
	v := r.b[:n:n]
	r.b = r.b[n:]
	return v
}

func decodeTxn(b []byte) ([]statement, error) {
	r := &reader{b: b}
	if v := r.byte(); r.err == nil && v != txnVersion {
		return nil, fmt.Errorf("cluster: unknown transaction format %d", v)
	}
	n := r.uvarint()
	if r.err == nil && n > uint64(len(r.b)) { // each statement takes at least two bytes
		r.err = errShort
	}
	var out []statement
	for i := uint64(0); i < n && r.err == nil; i++ {
		out = append(out, statement{sql: string(r.bytes()), tag: string(r.bytes())})
	}
	if r.err != nil {
		return nil, fmt.Errorf("cluster: malformed transaction: %w", r.err)
	}
	if len(r.b) != 0 {
		return nil, errors.New("cluster: malformed transaction: trailing bytes")
	}
	return out, nil
}

const (
	flagGranted = 1 << iota
	flagSuccess
)

// appendMessage appends m in wire format.
func appendMessage(b []byte, m raft.Message) []byte {
	var flags byte
	if m.Granted {
		flags |= flagGranted
	}
	if m.Success {
		flags |= flagSuccess
	}
	b = append(b, byte(m.Type), flags)
	for _, v := range [...]uint64{uint64(m.From), uint64(m.To), m.Term, m.LastLogIndex, m.LastLogTerm,
		m.PrevIndex, m.PrevTerm, m.Commit, m.ReadSeq, m.MatchIndex, m.RejectedPrev, m.ConflictIndex,
		m.ConflictTerm, uint64(len(m.Entries))} {
		b = binary.AppendUvarint(b, v)
	}
	for _, e := range m.Entries {
		b = binary.AppendUvarint(b, e.Index)
		b = binary.AppendUvarint(b, e.Term)
		if e.Data == nil {
			b = append(b, 0)
			continue
		}
		b = append(b, 1)
		b = binary.AppendUvarint(b, uint64(len(e.Data)))
		b = append(b, e.Data...)
	}
	return b
}

// decodeMessage parses one message. Entry data aliases b.
func decodeMessage(b []byte) (raft.Message, error) {
	r := &reader{b: b}
	var m raft.Message
	m.Type = raft.MsgType(r.byte())
	flags := r.byte()
	m.Granted, m.Success = flags&flagGranted != 0, flags&flagSuccess != 0
	m.From, m.To = raft.NodeID(r.uvarint()), raft.NodeID(r.uvarint())
	m.Term, m.LastLogIndex, m.LastLogTerm = r.uvarint(), r.uvarint(), r.uvarint()
	m.PrevIndex, m.PrevTerm, m.Commit, m.ReadSeq = r.uvarint(), r.uvarint(), r.uvarint(), r.uvarint()
	m.MatchIndex, m.RejectedPrev, m.ConflictIndex, m.ConflictTerm = r.uvarint(), r.uvarint(), r.uvarint(), r.uvarint()
	n := r.uvarint()
	if r.err == nil && n > uint64(len(r.b))/3 { // an entry takes at least three bytes
		r.err = errShort
	}
	for i := uint64(0); i < n && r.err == nil; i++ {
		e := raft.Entry{Index: r.uvarint(), Term: r.uvarint()}
		switch r.byte() {
		case 0:
		case 1:
			e.Data = r.bytes()
			if e.Data == nil {
				e.Data = []byte{}
			}
		default:
			if r.err == nil {
				r.err = errors.New("bad entry kind")
			}
		}
		m.Entries = append(m.Entries, e)
	}
	switch {
	case r.err != nil:
		return raft.Message{}, fmt.Errorf("cluster: malformed message: %w", r.err)
	case len(r.b) != 0:
		return raft.Message{}, errors.New("cluster: malformed message: trailing bytes")
	case m.Type < raft.MsgPreVote || m.Type > raft.MsgAppResp:
		return raft.Message{}, fmt.Errorf("cluster: unknown message type %d", m.Type)
	}
	return m, nil
}
