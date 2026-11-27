package wal

import (
	"bytes"
	"math/rand"
	"testing"

	"github.com/kishorep26/brickdb/storage"
	"github.com/kishorep26/brickdb/vfs"
)

func TestDiffApply(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for iter := 0; iter < 200; iter++ {
		before := make([]byte, storage.PageSize)
		rng.Read(before)
		after := append([]byte(nil), before...)
		for k := 0; k < rng.Intn(20); k++ {
			off := rng.Intn(storage.PageSize - 50)
			rng.Read(after[off : off+rng.Intn(50)])
		}
		segs := Diff(before, after)
		got := append([]byte(nil), before...)
		ApplyAfter(got, segs)
		if !bytes.Equal(got, after) {
			t.Fatal("redo image mismatch")
		}
		ApplyBefore(got, segs)
		if !bytes.Equal(got, before) {
			t.Fatal("undo image mismatch")
		}
	}
	if len(Diff(make([]byte, 10), make([]byte, 10))) != 0 {
		t.Fatal("diff of equal pages not empty")
	}
}

func TestLogAppendReadReopen(t *testing.T) {
	fs := vfs.NewMem()
	l, err := Open(fs, "wal")
	if err != nil {
		t.Fatal(err)
	}
	recs := []*Record{
		{Type: RecBegin, TxID: 1},
		{Type: RecUpdate, TxID: 1, Page: 7, Segs: []Segment{{Off: 10, Before: []byte("ab"), After: []byte("cd")}}},
		{Type: RecCLR, TxID: 1, Page: 7, UndoNext: 3, Segs: []Segment{{Off: 10, After: []byte("ab")}}},
		{Type: RecCommit, TxID: 1},
	}
	var lsns []uint64
	for _, r := range recs {
		lsns = append(lsns, l.Append(r))
	}
	// readable before flush
	r, err := l.Read(lsns[1])
	if err != nil || r.Page != 7 || string(r.Segs[0].After) != "cd" {
		t.Fatalf("read unflushed: %+v %v", r, err)
	}
	if err := l.FlushTo(lsns[3]); err != nil {
		t.Fatal(err)
	}
	r, err = l.Read(lsns[2])
	if err != nil || r.Type != RecCLR || r.UndoNext != 3 || string(r.Segs[0].After) != "ab" {
		t.Fatalf("read flushed CLR: %+v %v", r, err)
	}
	// unflushed record is lost on "crash"
	l.Append(&Record{Type: RecBegin, TxID: 2})
	l2, err := Open(fs, "wal")
	if err != nil {
		t.Fatal(err)
	}
	all, err := l2.ReadAll()
	if err != nil || len(all) != 4 {
		t.Fatalf("reopen: %d records %v", len(all), err)
	}
	for i, r := range all {
		if r.LSN != lsns[i] || r.Type != recs[i].Type {
			t.Fatalf("record %d mismatch", i)
		}
	}
}

func TestLogTornTailTruncated(t *testing.T) {
	fs := vfs.NewMem()
	l, _ := Open(fs, "wal")
	l.Append(&Record{Type: RecBegin, TxID: 1})
	lsn := l.Append(&Record{Type: RecCommit, TxID: 1})
	_ = l.FlushTo(lsn)
	// Simulate a torn write: garbage bytes after the last record.
	f, _ := fs.OpenFile("wal")
	sz, _ := f.Size()
	_, _ = f.WriteAt([]byte{50, 0, 0, 0, 1, 2, 3}, sz)
	l2, err := Open(fs, "wal")
	if err != nil {
		t.Fatal(err)
	}
	all, _ := l2.ReadAll()
	if len(all) != 2 {
		t.Fatalf("got %d records", len(all))
	}
	// New appends go right after the valid prefix.
	l2.Append(&Record{Type: RecBegin, TxID: 2})
	_ = l2.Flush()
	l3, _ := Open(fs, "wal")
	all, _ = l3.ReadAll()
	if len(all) != 3 {
		t.Fatalf("after append: %d records", len(all))
	}
}

func TestLogTruncateKeepsLSNsMonotonic(t *testing.T) {
	fs := vfs.NewMem()
	l, _ := Open(fs, "wal")
	for i := 0; i < 10; i++ {
		l.Append(&Record{Type: RecBegin, TxID: uint64(i)})
	}
	end := l.End()
	if err := l.Truncate(42); err != nil {
		t.Fatal(err)
	}
	if l.Size() != 0 || l.End() != end {
		t.Fatalf("size %d end %d want end %d", l.Size(), l.End(), end)
	}
	lsn := l.Append(&Record{Type: RecCommit, TxID: 42})
	_ = l.Flush()
	if lsn != end {
		t.Fatalf("lsn %d want %d", lsn, end)
	}
	l2, _ := Open(fs, "wal")
	if l2.NextTxHint() != 42 {
		t.Fatal("next tx hint lost")
	}
	all, _ := l2.ReadAll()
	if len(all) != 1 || all[0].LSN != end {
		t.Fatalf("after reopen: %+v", all)
	}
}
