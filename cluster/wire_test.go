package cluster

import (
	"bytes"
	"math/rand"
	"reflect"
	"testing"

	"github.com/kishorep26/brickdb/raft"
)

func randomMessage(r *rand.Rand) raft.Message {
	m := raft.Message{
		Type: raft.MsgType(1 + r.Intn(6)), From: raft.NodeID(1 + r.Intn(5)), To: raft.NodeID(1 + r.Intn(5)),
		Term: r.Uint64() >> uint(r.Intn(64)), LastLogIndex: uint64(r.Intn(1000)), LastLogTerm: uint64(r.Intn(50)),
		Granted: r.Intn(2) == 0, PrevIndex: uint64(r.Intn(1000)), PrevTerm: uint64(r.Intn(50)),
		Commit: r.Uint64() >> uint(r.Intn(64)), ReadSeq: uint64(r.Intn(9)), Success: r.Intn(2) == 0,
		MatchIndex: uint64(r.Intn(1000)), RejectedPrev: uint64(r.Intn(1000)),
		ConflictIndex: uint64(r.Intn(1000)), ConflictTerm: uint64(r.Intn(50)),
	}
	for i, n := 0, r.Intn(4); i < n; i++ {
		e := raft.Entry{Index: uint64(r.Intn(1000)), Term: uint64(r.Intn(50))}
		switch r.Intn(3) {
		case 0: // a no-op keeps nil data
		case 1:
			e.Data = []byte{}
		default:
			e.Data = make([]byte, r.Intn(200))
			r.Read(e.Data)
		}
		m.Entries = append(m.Entries, e)
	}
	return m
}

func TestMessageRoundTrip(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	for i := 0; i < 2000; i++ {
		m := randomMessage(r)
		got, err := decodeMessage(appendMessage(nil, m))
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, m) {
			t.Fatalf("round trip changed the message:\n got %+v\nwant %+v", got, m)
		}
	}
}

func TestTxnRoundTrip(t *testing.T) {
	for _, stmts := range [][]statement{
		nil,
		{{"INSERT INTO t VALUES (1, 'a;b')", "INSERT 0 1"}},
		{{"UPDATE t SET v = 'ünïcödé'", "UPDATE 3"}, {"", ""}, {"DELETE FROM t", "DELETE 0"}},
	} {
		got, err := decodeTxn(encodeTxn(stmts))
		if err != nil || !reflect.DeepEqual(got, stmts) {
			t.Fatalf("got %+v, %v; want %+v", got, err, stmts)
		}
	}
	for _, bad := range [][]byte{nil, {9}, {txnVersion}, {txnVersion, 200}, {txnVersion, 1, 5, 'a'}, append(encodeTxn(nil), 0)} {
		if _, err := decodeTxn(bad); err == nil {
			t.Fatalf("decodeTxn(%v) succeeded", bad)
		}
	}
}

// The decoders read bytes that came off the network or the disk. Whatever
// they are given, they must return an error or a value, never panic or
// allocate without bound; and whatever they accept must encode back to the
// same bytes' meaning.
func FuzzDecodeMessage(f *testing.F) {
	r := rand.New(rand.NewSource(2))
	for i := 0; i < 20; i++ {
		f.Add(appendMessage(nil, randomMessage(r)))
	}
	f.Add([]byte{5, 0, 1, 2, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff, 0x0f})
	f.Fuzz(func(t *testing.T, data []byte) {
		m, err := decodeMessage(data)
		if err != nil {
			return
		}
		again, err := decodeMessage(appendMessage(nil, m))
		if err != nil || !reflect.DeepEqual(again, m) {
			t.Fatalf("accepted message does not round-trip: %+v / %+v (%v)", m, again, err)
		}
	})
}

func FuzzDecodeTxn(f *testing.F) {
	f.Add(encodeTxn([]statement{{"INSERT INTO t VALUES (1)", "INSERT 0 1"}}))
	f.Add([]byte{txnVersion, 0xff, 0xff, 0xff, 0xff, 0x0f})
	f.Fuzz(func(t *testing.T, data []byte) {
		stmts, err := decodeTxn(data)
		if err != nil {
			return
		}
		if again := encodeTxn(stmts); !bytes.Equal(again, data) {
			// Varints have more than one encoding, so compare meaning.
			back, err := decodeTxn(again)
			if err != nil || !reflect.DeepEqual(back, stmts) {
				t.Fatalf("accepted transaction does not round-trip")
			}
		}
	})
}
