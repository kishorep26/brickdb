package raft

import (
	"bytes"
	"math/rand"
	"testing"
)

// TestAppendBatchesAreBoundedInBytes lets a follower fall behind by more data
// than fits in one message and checks how the leader catches it up: no
// message carries more than MaxBatchBytes of entry data unless it carries a
// single entry, and the follower still ends up with the whole log.
func TestAppendBatchesAreBoundedInBytes(t *testing.T) {
	const limit = 250
	stores := map[NodeID]*MemStorage{1: NewMemStorage(), 2: NewMemStorage()}
	nodes := map[NodeID]*Node{}
	for id, st := range stores {
		n, err := New(Config{ID: id, Peers: []NodeID{1, 2}, ElectionTicks: 10, HeartbeatTicks: 1,
			Rand: rand.New(rand.NewSource(int64(id))).Int, MaxBatchBytes: limit}, st)
		if err != nil {
			t.Fatal(err)
		}
		nodes[id] = n
	}
	var appends, largest int
	// pump delivers messages until both nodes are quiet.
	pump := func(msgs []Message) {
		for len(msgs) > 0 {
			m := msgs[0]
			msgs = msgs[1:]
			if m.Type == MsgApp && len(m.Entries) > 0 {
				size := 0
				for _, e := range m.Entries {
					size += len(e.Data)
				}
				if size > limit && len(m.Entries) > 1 {
					t.Fatalf("an append message carries %d entries with %d bytes of data; the limit is %d", len(m.Entries), size, limit)
				}
				appends++
				largest = max(largest, size)
			}
			msgs = append(msgs, nodes[m.To].Step(m)...)
		}
	}
	for i := 0; nodes[1].State() != Leader || !nodes[1].Ready(); i++ {
		if i > 1000 {
			t.Fatal("node 1 was not elected")
		}
		pump(nodes[1].Tick())
	}

	// Node 2 hears nothing while the leader takes ten 100-byte entries and
	// one that is larger than the limit on its own.
	var want [][]byte
	for i := 0; i < 11; i++ {
		data := bytes.Repeat([]byte{byte('a' + i)}, 100)
		if i == 5 {
			data = bytes.Repeat([]byte{'X'}, 4*limit)
		}
		want = append(want, data)
		if _, _, _, err := nodes[1].Propose(data); err != nil {
			t.Fatal(err)
		}
	}
	appends, largest = 0, 0
	for i := 0; stores[2].LastIndex() != stores[1].LastIndex() || nodes[2].CommitIndex() != stores[1].LastIndex(); i++ {
		if i > 1000 {
			t.Fatalf("node 2 did not catch up: it has %d of %d entries", stores[2].LastIndex(), stores[1].LastIndex())
		}
		pump(nodes[1].Tick())
	}
	if appends < 6 {
		t.Fatalf("%d append messages carried 2000 bytes under a %d-byte limit", appends, limit)
	}
	if largest != 4*limit {
		t.Fatalf("the entry larger than the limit was not sent on its own: largest message %d bytes", largest)
	}
	last := stores[2].LastIndex()
	got, err := stores[2].Entries(last-uint64(len(want))+1, last+1)
	if err != nil {
		t.Fatal(err)
	}
	for i, e := range got {
		if !bytes.Equal(e.Data, want[i]) {
			t.Fatalf("entry %d differs on the follower", e.Index)
		}
	}
}
