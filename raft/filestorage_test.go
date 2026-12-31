package raft

import (
	"errors"
	"fmt"
	"math/rand"
	"reflect"
	"testing"

	"github.com/kishorep26/brickdb/vfs"
)

const testLog = "t.raft.wal" // the ".wal" suffix lets vfs.PowerLoss tear writes

// snapshot is everything a Storage holds, for comparing two of them.
type snapshot struct {
	Term    uint64
	Vote    NodeID
	Entries []Entry
}

func snap(t *testing.T, st Storage) snapshot {
	t.Helper()
	term, vote := st.HardState()
	es, err := st.Entries(1, st.LastIndex()+1)
	if err != nil {
		t.Fatal(err)
	}
	for i, e := range es {
		got, ok := st.Term(e.Index)
		if !ok || got != e.Term || e.Index != uint64(i)+1 {
			t.Fatalf("entry %d: Term() = %d, %v; entry says index %d term %d", i+1, got, ok, e.Index, e.Term)
		}
	}
	if _, ok := st.Term(st.LastIndex() + 1); ok {
		t.Fatal("Term past the end reported ok")
	}
	if len(es) == 0 {
		es = nil
	}
	return snapshot{term, vote, es}
}

// randomOp applies one random storage operation to every given storage.
func randomOp(r *rand.Rand, serial int, sts ...Storage) error {
	last := sts[0].LastIndex()
	term, _ := sts[0].HardState()
	var op func(Storage) error
	switch k := r.Intn(10); {
	case k < 6: // append one to four entries
		var es []Entry
		for i, n := 0, 1+r.Intn(4); i < n; i++ {
			e := Entry{Index: last + 1 + uint64(i), Term: term}
			switch r.Intn(6) {
			case 0: // a no-op keeps Data nil
			case 1:
				e.Data = []byte{}
			default:
				e.Data = []byte(fmt.Sprintf("op%d.%d-%s", serial, i, string(make([]byte, r.Intn(300)))))
			}
			es = append(es, e)
		}
		op = func(s Storage) error { return s.Append(es) }
	case k < 8:
		vote := NodeID(r.Intn(4))
		term += uint64(r.Intn(2))
		op = func(s Storage) error { return s.SetHardState(term, vote) }
	default:
		index := 1 + uint64(r.Intn(int(last)+2))
		op = func(s Storage) error { return s.TruncateFrom(index) }
	}
	for _, s := range sts {
		if err := op(s); err != nil {
			return err
		}
	}
	return nil
}

func TestFileStorageMatchesModelAcrossReopens(t *testing.T) {
	for seed := int64(1); seed <= 20; seed++ {
		r := rand.New(rand.NewSource(seed))
		fs := vfs.NewMem()
		model := NewMemStorage()
		st, err := OpenFileStorage(fs, testLog)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 300; i++ {
			if err := randomOp(r, i, model, st); err != nil {
				t.Fatalf("seed %d op %d: %v", seed, i, err)
			}
			if r.Intn(25) == 0 {
				if err := st.Close(); err != nil {
					t.Fatal(err)
				}
				if st, err = OpenFileStorage(fs, testLog); err != nil {
					t.Fatalf("seed %d op %d: reopen: %v", seed, i, err)
				}
			}
			if got, want := snap(t, st), snap(t, model); !reflect.DeepEqual(got, want) {
				t.Fatalf("seed %d op %d: file storage differs from the model\n got %+v\nwant %+v", seed, i, got, want)
			}
		}
	}
}

// TestFileStoragePowerLossAtEveryPoint cuts power before every single disk
// operation of a workload, in every crash mode, and checks that what comes
// back is exactly the state after the last completed operation or after the
// one that was in flight: nothing acknowledged is lost, nothing half-applied
// appears, and the storage keeps working afterwards.
func TestFileStoragePowerLossAtEveryPoint(t *testing.T) {
	const ops = 40
	modes := []vfs.CrashMode{vfs.CrashSyncedOnly, vfs.CrashAllWrites, vfs.CrashRandom}
	points, recovered := 0, [2]int{}
	for seed := int64(1); seed <= 6; seed++ {
		for cut := 0; ; cut++ {
			finished := false
			for _, mode := range modes {
				r := rand.New(rand.NewSource(seed))
				fs := vfs.NewPowerLoss(seed*1000 + int64(cut))
				model := NewMemStorage()
				states := []snapshot{snap(t, model)}
				fs.Freeze(cut)
				st, err := OpenFileStorage(fs, testLog)
				if err != nil {
					t.Fatal(err)
				}
				completed := 0
				for i := 0; i < ops && !fs.Frozen(); i++ {
					if err := randomOp(r, i, model, st); err != nil {
						t.Fatal(err)
					}
					states = append(states, snap(t, model))
					if !fs.Frozen() {
						completed++
					}
				}
				if !fs.Frozen() {
					finished = true // the cut point is beyond the workload
				}
				fs.Crash(mode)
				st, err = OpenFileStorage(fs, testLog)
				if err != nil {
					t.Fatalf("seed %d cut %d mode %d: reopen: %v", seed, cut, mode, err)
				}
				got := snap(t, st)
				switch {
				case reflect.DeepEqual(got, states[completed]):
					recovered[0]++
				case completed+1 < len(states) && reflect.DeepEqual(got, states[completed+1]):
					recovered[1]++
				default:
					t.Fatalf("seed %d cut %d mode %d: after %d completed operations the log came back as neither that state nor the next one\n got %+v\nwant %+v",
						seed, cut, mode, completed, got, states[completed])
				}
				// The recovered storage must keep working and stay durable.
				before := snap(t, st)
				if err := st.Append([]Entry{{Index: st.LastIndex() + 1, Term: before.Term, Data: []byte("after")}}); err != nil {
					t.Fatal(err)
				}
				after := snap(t, st)
				fs.Crash(vfs.CrashSyncedOnly)
				if st, err = OpenFileStorage(fs, testLog); err != nil {
					t.Fatal(err)
				}
				if got := snap(t, st); !reflect.DeepEqual(got, after) {
					t.Fatalf("seed %d cut %d mode %d: an append after recovery was lost", seed, cut, mode)
				}
				points++
			}
			if finished {
				break
			}
		}
	}
	t.Logf("%d power cuts: %d recovered to the last completed operation, %d kept the one in flight", points, recovered[0], recovered[1])
	if recovered[0] == 0 || recovered[1] == 0 {
		t.Fatal("expected both outcomes to occur")
	}
}

// build writes a small log and returns the file system and the offsets at
// which each frame starts.
func buildLog(t *testing.T) (*vfs.Mem, []int64) {
	t.Helper()
	fs := vfs.NewMem()
	st, err := OpenFileStorage(fs, testLog)
	if err != nil {
		t.Fatal(err)
	}
	offsets := []int64{st.end}
	for i := uint64(1); i <= 5; i++ {
		if err := st.Append([]Entry{{Index: i, Term: 1, Data: []byte(fmt.Sprintf("entry-%d", i))}}); err != nil {
			t.Fatal(err)
		}
		offsets = append(offsets, st.end)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	return fs, offsets
}

func flipByte(t *testing.T, fs vfs.FS, off int64) {
	t.Helper()
	f, err := fs.OpenFile(testLog)
	if err != nil {
		t.Fatal(err)
	}
	b := make([]byte, 1)
	if _, err := f.ReadAt(b, off); err != nil {
		t.Fatal(err)
	}
	b[0] ^= 0x40
	if _, err := f.WriteAt(b, off); err != nil {
		t.Fatal(err)
	}
}

func TestFileStorageRefusesCorruptionOfAcknowledgedData(t *testing.T) {
	// Damage in the middle of the log is not a torn write: entries after it
	// are intact, so the node must not start with a shorter log.
	for frame := 0; frame < 4; frame++ {
		fs, offsets := buildLog(t)
		flipByte(t, fs, offsets[frame]+frameHeader+3)
		if _, err := OpenFileStorage(fs, testLog); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("damage in frame %d: got %v, want ErrCorrupt", frame, err)
		}
	}
	// Damage in the very last frame is indistinguishable from an interrupted
	// write, and is cut off.
	fs, offsets := buildLog(t)
	flipByte(t, fs, offsets[4]+frameHeader+3)
	st, err := OpenFileStorage(fs, testLog)
	if err != nil {
		t.Fatal(err)
	}
	if st.LastIndex() != 4 {
		t.Fatalf("last index %d, want 4", st.LastIndex())
	}
	// A file that is not a Raft log.
	fs = vfs.NewMem()
	f, _ := fs.OpenFile(testLog)
	if _, err := f.WriteAt([]byte("definitely not a raft log"), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenFileStorage(fs, testLog); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("bad magic: got %v, want ErrCorrupt", err)
	}
}

func TestFileStorageStopsAfterFailedSync(t *testing.T) {
	fs := vfs.NewPowerLoss(1)
	st, err := OpenFileStorage(fs, testLog)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Append([]Entry{{Index: 1, Term: 1, Data: []byte("a")}}); err != nil {
		t.Fatal(err)
	}
	boom := errors.New("disk on fire")
	fs.FailSync(func(string) error { return boom })
	if err := st.Append([]Entry{{Index: 2, Term: 1, Data: []byte("b")}}); !errors.Is(err, boom) {
		t.Fatalf("got %v, want the sync error", err)
	}
	fs.FailSync(nil)
	// The disk "works" again, but the storage must not: the failed write may
	// or may not be on disk.
	if err := st.SetHardState(2, 1); !errors.Is(err, boom) {
		t.Fatalf("write after a failed sync: got %v, want the original error", err)
	}
	if err := st.TruncateFrom(1); !errors.Is(err, boom) {
		t.Fatalf("truncate after a failed sync: got %v", err)
	}
	if st.LastIndex() != 1 {
		t.Fatalf("the failed append is visible: last index %d", st.LastIndex())
	}
}

func TestFileStorageRejectsBadArguments(t *testing.T) {
	st, err := OpenFileStorage(vfs.NewMem(), testLog)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Append([]Entry{{Index: 2, Term: 1}}); err == nil {
		t.Fatal("append with a gap succeeded")
	}
	if err := st.Append(nil); err != nil {
		t.Fatal(err)
	}
	if err := st.TruncateFrom(0); err == nil {
		t.Fatal("truncate from 0 succeeded")
	}
	if err := st.TruncateFrom(5); err != nil {
		t.Fatalf("truncate past the end should be a no-op: %v", err)
	}
	if _, err := st.Entries(1, 3); err == nil {
		t.Fatal("reading past the end succeeded")
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if err := st.Append([]Entry{{Index: 1, Term: 1}}); err == nil {
		t.Fatal("append after Close succeeded")
	}
}

// A node whose storage fails must stop, not continue with state that is only
// in memory.
type failingStorage struct {
	*MemStorage
	fail bool
}

var errDisk = errors.New("disk failure")

func (f *failingStorage) SetHardState(term uint64, vote NodeID) error {
	if f.fail {
		return errDisk
	}
	return f.MemStorage.SetHardState(term, vote)
}

func (f *failingStorage) Append(es []Entry) error {
	if f.fail {
		return errDisk
	}
	return f.MemStorage.Append(es)
}

func TestNodeStopsWhenStorageFails(t *testing.T) {
	st := &failingStorage{MemStorage: NewMemStorage()}
	n, err := New(Config{ID: 1, Peers: []NodeID{1}, ElectionTicks: 4, HeartbeatTicks: 1, Rand: rand.New(rand.NewSource(1)).Int}, st)
	if err != nil {
		t.Fatal(err)
	}
	for n.State() != Leader {
		n.Tick()
	}
	if !n.Ready() {
		t.Fatal("a single node should commit its own no-op at once")
	}
	index, term, _, err := n.Propose([]byte("x"))
	if err != nil || index != 2 || term != n.Term() || n.CommitIndex() != 2 {
		t.Fatalf("propose: index %d term %d commit %d err %v", index, term, n.CommitIndex(), err)
	}
	st.fail = true
	if _, _, _, err := n.Propose([]byte("y")); !errors.Is(err, errDisk) {
		t.Fatalf("propose on a failed disk: %v", err)
	}
	st.fail = false
	if _, _, _, err := n.Propose([]byte("z")); !errors.Is(err, errDisk) {
		t.Fatalf("the node kept going after a storage failure: %v", err)
	}
	if _, _, err := n.ReadIndex(); !errors.Is(err, errDisk) {
		t.Fatalf("read after a storage failure: %v", err)
	}
	if n.Err() == nil || n.Tick() != nil || n.Step(Message{Type: MsgApp, From: 1, To: 1}) != nil {
		t.Fatal("a stopped node must stay silent")
	}
}
