package raft

import "fmt"

// MemStorage is a Storage that lives in memory. It is "durable" only in the
// sense that it outlives a Node: tests and simulations keep the MemStorage and
// create a new Node from it to model a restart. FileStorage is the real thing.
type MemStorage struct {
	term    uint64
	vote    NodeID
	entries []Entry // entries[i] has Index i+1
}

// NewMemStorage returns an empty storage.
func NewMemStorage() *MemStorage { return &MemStorage{} }

// HardState implements Storage.
func (m *MemStorage) HardState() (uint64, NodeID) { return m.term, m.vote }

// SetHardState implements Storage.
func (m *MemStorage) SetHardState(term uint64, vote NodeID) error {
	m.term, m.vote = term, vote
	return nil
}

// LastIndex implements Storage.
func (m *MemStorage) LastIndex() uint64 { return uint64(len(m.entries)) }

// Term implements Storage.
func (m *MemStorage) Term(index uint64) (uint64, bool) {
	if index == 0 {
		return 0, true
	}
	if index > uint64(len(m.entries)) {
		return 0, false
	}
	return m.entries[index-1].Term, true
}

// Entries implements Storage.
func (m *MemStorage) Entries(lo, hi uint64) ([]Entry, error) {
	if lo < 1 || hi < lo || hi > uint64(len(m.entries))+1 {
		return nil, fmt.Errorf("raft: entries [%d, %d) out of range (last index %d)", lo, hi, len(m.entries))
	}
	return append([]Entry(nil), m.entries[lo-1:hi-1]...), nil
}

// Append implements Storage.
func (m *MemStorage) Append(entries []Entry) error {
	for _, e := range entries {
		if e.Index != uint64(len(m.entries))+1 {
			return fmt.Errorf("raft: append of index %d does not follow last index %d", e.Index, len(m.entries))
		}
		m.entries = append(m.entries, e)
	}
	return nil
}

// TruncateFrom implements Storage.
func (m *MemStorage) TruncateFrom(index uint64) error {
	if index < 1 {
		return fmt.Errorf("raft: cannot truncate from index %d", index)
	}
	if index <= uint64(len(m.entries)) {
		m.entries = m.entries[:index-1]
	}
	return nil
}
