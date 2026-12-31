package raft

import (
	"bytes"
	"fmt"
	"hash/fnv"
	"math/rand"
	"os"
	"strconv"
	"testing"

	"github.com/kishorep26/brickdb/vfs"
)

// This file is a deterministic simulation of a Raft cluster. One goroutine
// owns every node, the network and the clock, so a run is a pure function of
// its seed: the same seed replays the same message loss, duplication,
// reordering, partitions, crashes and restarts, and a failing seed can be
// rerun under a debugger.
//
// After every step the simulation checks the safety properties from the Raft
// paper (figure 3):
//
//   - Election safety: at most one leader per term.
//   - Log matching: if two logs hold an entry with the same index and term,
//     the logs are identical up to that index.
//   - Leader completeness: a leader's log holds every entry that was
//     committed in an earlier term than its own.
//   - State machine safety: once any node reports an index committed, no node
//     ever reports a different entry committed at that index.
//
// and one more for ReadIndex: a confirmed read never returns an index below
// the highest commit index any node had reported when the read was requested
// (so a stale leader cannot serve a stale read).
//
// At the end the faults stop and the cluster must converge: one leader,
// identical logs, and every acknowledged proposal present exactly once.

type simConfig struct {
	nodes int
	steps int
	bug   bug
	// Per-step probabilities, in 1/1000.
	pPropose, pRead, pCrash, pReboot, pRestart, pPause, pPartition, pHeal int
	// Per-message probabilities, in 1/1000.
	pDrop, pDup, pLate int
	maxDelay           int
	// maxBatch is the most entries per append message. With 1, a follower
	// often holds only part of what the leader has, which is the state the
	// subtler commit bugs need.
	maxBatch int
	// maxBatchBytes caps the data in one append message (0: the default).
	maxBatchBytes int
	// onDisk gives every node a FileStorage on a file system that models
	// power loss, and pPowerCut (per node and step, in 1/1000) cuts a node's
	// power in the middle of one of its next few disk operations. Whatever
	// the node was about to send is lost with it; unsynced writes survive,
	// vanish or are torn, at random.
	onDisk    bool
	pPowerCut int
	// noSync makes the on-disk storage skip every fsync: a deliberately
	// broken disk layer, used to prove the simulation notices one.
	noSync bool
}

// noSyncFS wraps a file system so that File.Sync does nothing.
type noSyncFS struct{ vfs.FS }

func (n noSyncFS) OpenFile(name string) (vfs.File, error) {
	f, err := n.FS.OpenFile(name)
	return noSyncFile{f}, err
}

type noSyncFile struct{ vfs.File }

func (noSyncFile) Sync() error { return nil }

func defaultSimConfig(nodes int) simConfig {
	return simConfig{
		nodes: nodes, steps: 3000,
		pPropose: 250, pRead: 60, pCrash: 4, pReboot: 4, pRestart: 25, pPause: 3, pPartition: 6, pHeal: 12,
		pDrop: 40, pDup: 30, pLate: 10, maxDelay: 4, maxBatch: 8,
	}
}

type simNode struct {
	id          NodeID
	st          Storage
	fs          *vfs.PowerLoss // nil unless simConfig.onDisk
	n           *Node          // nil while crashed
	incarnation int
	// pausedUntil models a stalled process (a long GC pause, a frozen VM):
	// until that step the node neither ticks nor reads its messages, which
	// wait for it. The classic danger is a leader that wakes up, still
	// believes it leads, and answers a client before it hears anything else.
	pausedUntil int
	lastCommit  uint64 // commit index seen at the previous check (this incarnation)
	verified    uint64 // prefix already compared with sim.committed (this incarnation)
}

type inflight struct {
	at  int
	msg Message
}

type simRead struct {
	node        int
	incarnation int
	seq         uint64
	floor       uint64 // highest commit index reported anywhere when the read began
}

type proposal struct {
	index, term uint64
	acked       bool
}

type simStats struct {
	committed  int
	acked      int
	reads      int
	elections  int
	crashes    int
	powerCuts  int
	partitions int
	delivered  int
	trace      uint64 // hash of every event, to check runs are reproducible
}

type sim struct {
	cfg   simConfig
	rng   *rand.Rand
	seed  int64
	nodes []*simNode
	queue []inflight
	now   int
	cut   [][]bool // cut[from][to]

	leaders   map[uint64]NodeID
	committed []Entry
	// commitTerm[i] is the term of the node on which committed[i] was first
	// seen committed: the term the entry was committed in, or a later one.
	commitTerm []uint64
	maxCommit  uint64
	proposals  map[string]*proposal
	order      []string // proposal payloads in the order they were made
	reads      []simRead
	stats      simStats
	chaos      bool
	failure    error // a problem found outside check, such as an unreadable log
}

func newSim(seed int64, cfg simConfig) *sim {
	s := &sim{cfg: cfg, rng: rand.New(rand.NewSource(seed)), seed: seed, chaos: true,
		leaders: map[uint64]NodeID{}, proposals: map[string]*proposal{}}
	s.cut = make([][]bool, cfg.nodes)
	for i := range s.cut {
		s.cut[i] = make([]bool, cfg.nodes)
	}
	for i := 0; i < cfg.nodes; i++ {
		sn := &simNode{id: NodeID(i + 1), st: NewMemStorage()}
		if cfg.onDisk {
			sn.fs = vfs.NewPowerLoss(seed*31 + int64(i))
			s.reopen(sn)
		}
		s.nodes = append(s.nodes, sn)
	}
	for i := range s.nodes {
		s.start(i)
	}
	return s
}

func (s *sim) peers() []NodeID {
	ids := make([]NodeID, len(s.nodes))
	for i, sn := range s.nodes {
		ids[i] = sn.id
	}
	return ids
}

// reopen loads a node's storage from what is on its disk.
func (s *sim) reopen(sn *simNode) {
	var fs vfs.FS = sn.fs
	if s.cfg.noSync {
		fs = noSyncFS{fs}
	}
	st, err := OpenFileStorage(fs, "node.raft.wal")
	if err != nil {
		// Reported by the next check; the empty log only keeps the run going
		// until then.
		s.failure = fmt.Errorf("node %d cannot reopen its log: %w", sn.id, err)
		sn.st = NewMemStorage()
		return
	}
	sn.st = st
}

// out sends what a node produced, unless the node lost power while producing
// it: then the messages never left, and the node is down with whatever its
// disk kept.
func (s *sim) out(i int, msgs []Message) {
	sn := s.nodes[i]
	if sn.fs != nil && sn.fs.Frozen() {
		sn.fs.Crash([]vfs.CrashMode{vfs.CrashSyncedOnly, vfs.CrashAllWrites, vfs.CrashRandom}[s.rng.Intn(3)])
		s.reopen(sn)
		sn.n = nil
		s.stats.powerCuts++
		s.note("power cut %d", sn.id)
		return
	}
	s.send(msgs)
}

func (s *sim) start(i int) {
	sn := s.nodes[i]
	if sn.fs != nil {
		s.reopen(sn)
	}
	sn.incarnation++
	r := rand.New(rand.NewSource(s.seed*1000 + int64(i)*100 + int64(sn.incarnation)))
	n, err := New(Config{ID: sn.id, Peers: s.peers(), ElectionTicks: 10, HeartbeatTicks: 2,
		Rand: r.Int, MaxBatch: s.cfg.maxBatch, MaxBatchBytes: s.cfg.maxBatchBytes}, sn.st)
	if err != nil {
		panic(err)
	}
	n.bug = s.cfg.bug
	sn.n, sn.lastCommit, sn.verified, sn.pausedUntil = n, 0, 0, 0
}

func (s *sim) note(format string, args ...any) {
	h := fnv.New64a()
	_, _ = fmt.Fprintf(h, "%d|%d|", s.stats.trace, s.now)
	_, _ = fmt.Fprintf(h, format, args...)
	s.stats.trace = h.Sum64()
}

func (s *sim) send(msgs []Message) {
	for _, m := range msgs {
		from, to := int(m.From)-1, int(m.To)-1
		if s.cut[from][to] {
			continue
		}
		copies := 1
		if s.chaos {
			if s.rng.Intn(1000) < s.cfg.pDrop {
				continue
			}
			if s.rng.Intn(1000) < s.cfg.pDup {
				copies = 2
			}
		}
		for ; copies > 0; copies-- {
			delay := 1
			if s.chaos {
				delay += s.rng.Intn(s.cfg.maxDelay)
				if s.rng.Intn(1000) < s.cfg.pLate {
					delay += s.rng.Intn(60) // a very late, probably stale, message
				}
			}
			s.queue = append(s.queue, inflight{at: s.now + delay, msg: m})
		}
	}
}

func (s *sim) deliver() {
	// Deliver in queue order; messages produced while delivering wait for a
	// later step because their delay is at least one.
	due := s.queue
	s.queue = nil
	for _, f := range due {
		if f.at > s.now {
			s.queue = append(s.queue, f)
			continue
		}
		sn := s.nodes[int(f.msg.To)-1]
		if sn.n == nil {
			continue
		}
		if sn.pausedUntil > s.now {
			f.at = sn.pausedUntil
			s.queue = append(s.queue, f)
			continue
		}
		s.stats.delivered++
		s.note("deliver %v %d->%d t%d", f.msg.Type, f.msg.From, f.msg.To, f.msg.Term)
		s.out(int(f.msg.To)-1, sn.n.Step(f.msg))
	}
}

func (s *sim) randomEvents() {
	c := s.cfg
	if s.rng.Intn(1000) < c.pPropose {
		// Usually ask a leader; sometimes ask anyone, which must be refused.
		i := s.rng.Intn(len(s.nodes))
		if s.rng.Intn(4) > 0 {
			for j, sn := range s.nodes {
				if sn.n != nil && sn.n.State() == Leader {
					i = j
					break
				}
			}
		}
		if sn := s.nodes[i]; sn.n != nil && sn.pausedUntil <= s.now {
			data := fmt.Sprintf("p%d", len(s.order))
			index, term, msgs, err := sn.n.Propose([]byte(data))
			if err == nil {
				s.proposals[data] = &proposal{index: index, term: term}
				s.order = append(s.order, data)
				s.note("propose %s at %d/%d on %d", data, index, term, sn.id)
				s.out(i, msgs)
			}
		}
	}
	if s.rng.Intn(1000) < c.pRead {
		if i := s.rng.Intn(len(s.nodes)); s.nodes[i].pausedUntil <= s.now {
			s.read(i)
		}
	}
	for i, sn := range s.nodes {
		if sn.n != nil && sn.fs != nil && s.rng.Intn(1000) < c.pPowerCut {
			sn.fs.Freeze(s.rng.Intn(6))
		}
		switch {
		case sn.n != nil && sn.pausedUntil <= s.now && s.rng.Intn(1000) < c.pPause:
			sn.pausedUntil = s.now + 15 + s.rng.Intn(60)
			s.note("pause %d", sn.id)
		case sn.n != nil && s.rng.Intn(1000) < c.pReboot:
			// A fast restart: the process is back before the next message.
			s.start(i)
			s.stats.crashes++
			s.note("reboot %d", sn.id)
		case sn.n != nil && s.rng.Intn(1000) < c.pCrash:
			sn.n = nil
			s.stats.crashes++
			s.note("crash %d", sn.id)
		case sn.n == nil && s.rng.Intn(1000) < c.pRestart:
			s.start(i)
			s.note("restart %d", sn.id)
		}
	}
	if s.rng.Intn(1000) < c.pPartition {
		s.stats.partitions++
		s.heal()
		switch s.rng.Intn(3) {
		case 0: // isolate one node completely
			x := s.rng.Intn(len(s.nodes))
			for j := range s.nodes {
				s.cut[x][j], s.cut[j][x] = true, true
			}
		case 1: // split into two groups
			side := make([]bool, len(s.nodes))
			for j := range side {
				side[j] = s.rng.Intn(2) == 0
			}
			for a := range s.nodes {
				for b := range s.nodes {
					s.cut[a][b] = side[a] != side[b]
				}
			}
		case 2: // one direction of one link: a can hear b, b cannot hear a
			a, b := s.rng.Intn(len(s.nodes)), s.rng.Intn(len(s.nodes))
			s.cut[a][b] = a != b
		}
		s.note("partition")
	}
	if s.rng.Intn(1000) < c.pHeal {
		s.heal()
		s.note("heal")
	}
}

func (s *sim) read(i int) {
	sn := s.nodes[i]
	if sn.n == nil {
		return
	}
	if seq, msgs, err := sn.n.ReadIndex(); err == nil {
		s.reads = append(s.reads, simRead{node: i, incarnation: sn.incarnation, seq: seq, floor: s.maxCommit})
		s.out(i, msgs)
	}
}

func (s *sim) heal() {
	for a := range s.cut {
		for b := range s.cut[a] {
			s.cut[a][b] = false
		}
	}
}

func entryEqual(a, b Entry) bool {
	return a.Index == b.Index && a.Term == b.Term && bytes.Equal(a.Data, b.Data)
}

// check verifies the safety properties. full also runs the checks that cost
// time proportional to the whole log.
func (s *sim) check(full bool) error {
	if s.failure != nil {
		return s.failure
	}
	for i, sn := range s.nodes {
		n := sn.n
		if n == nil {
			continue
		}
		if err := n.Err(); err != nil {
			return fmt.Errorf("node %d stopped: %w", sn.id, err)
		}
		if n.State() == Leader {
			prev, seen := s.leaders[n.Term()]
			if seen && prev != sn.id {
				return fmt.Errorf("election safety: nodes %d and %d both led term %d", prev, sn.id, n.Term())
			}
			if !seen {
				s.leaders[n.Term()] = sn.id
				s.stats.elections++
				// Leader completeness, checked when the leader is first
				// seen. It binds leaders of later terms only: a node may
				// still win an old term, on votes that were slow to arrive,
				// after a newer leader has committed entries it lacks. Such
				// a leader is harmless, since no majority follows it.
				for k, e := range s.committed {
					if s.commitTerm[k] >= n.Term() {
						continue
					}
					if t, ok := sn.st.Term(e.Index); !ok || t != e.Term {
						return fmt.Errorf("leader completeness: node %d leads term %d without committed entry %d (term %d)",
							sn.id, n.Term(), e.Index, e.Term)
					}
				}
			}
		}
		commit := n.CommitIndex()
		if commit < sn.lastCommit {
			return fmt.Errorf("node %d commit index went backwards: %d -> %d", sn.id, sn.lastCommit, commit)
		}
		sn.lastCommit = commit
		if commit > sn.st.LastIndex() {
			return fmt.Errorf("node %d commit index %d is beyond its log (%d)", sn.id, commit, sn.st.LastIndex())
		}
		from := sn.verified + 1
		if full {
			from = 1
		}
		if from <= commit {
			es, err := sn.st.Entries(from, commit+1)
			if err != nil {
				return err
			}
			for _, e := range es {
				if e.Index == uint64(len(s.committed))+1 {
					s.committed = append(s.committed, e)
					s.commitTerm = append(s.commitTerm, n.Term())
					continue
				}
				if !entryEqual(s.committed[e.Index-1], e) {
					return fmt.Errorf("state machine safety: index %d was committed as term %d %q, node %d has term %d %q",
						e.Index, s.committed[e.Index-1].Term, s.committed[e.Index-1].Data, sn.id, e.Term, e.Data)
				}
			}
			sn.verified = commit
		}
		if commit > s.maxCommit {
			s.maxCommit = commit
		}
		for _, r := range n.TakeReads() {
			for k, pr := range s.reads {
				if pr.node == i && pr.incarnation == sn.incarnation && pr.seq == r.Seq {
					if r.Index < pr.floor {
						return fmt.Errorf("stale read: node %d confirmed a read at index %d, but index %d was already committed when it was requested",
							sn.id, r.Index, pr.floor)
					}
					s.stats.reads++
					s.reads = append(s.reads[:k], s.reads[k+1:]...)
					break
				}
			}
		}
	}
	if !full {
		return nil
	}
	// Log matching, pairwise.
	for a := 0; a < len(s.nodes); a++ {
		for b := a + 1; b < len(s.nodes); b++ {
			la, lb := s.nodes[a].st, s.nodes[b].st
			i := min(la.LastIndex(), lb.LastIndex())
			for ; i > 0; i-- {
				ta, _ := la.Term(i)
				tb, _ := lb.Term(i)
				if ta == tb {
					break
				}
			}
			if i == 0 {
				continue
			}
			ea, _ := la.Entries(1, i+1)
			eb, _ := lb.Entries(1, i+1)
			for k := range ea {
				if !entryEqual(ea[k], eb[k]) {
					return fmt.Errorf("log matching: nodes %d and %d agree on the term of index %d but differ at index %d",
						s.nodes[a].id, s.nodes[b].id, i, ea[k].Index)
				}
			}
		}
	}
	// A proposal is acknowledged once its exact entry is committed.
	for _, p := range s.proposals {
		if !p.acked && p.index <= uint64(len(s.committed)) && s.committed[p.index-1].Term == p.term {
			p.acked = true
		}
	}
	return nil
}

func (s *sim) step() error {
	s.now++
	for i, sn := range s.nodes {
		if sn.pausedUntil > s.now {
			continue
		}
		if sn.pausedUntil == s.now {
			s.read(i) // a client request is the first thing a woken node sees
		}
		// Clocks drift: during chaos a node skips about one tick in ten.
		if sn.n != nil && (!s.chaos || s.rng.Intn(10) > 0) {
			s.out(i, sn.n.Tick())
		}
	}
	s.deliver()
	if s.chaos {
		s.randomEvents()
	}
	return s.check(s.now%64 == 0)
}

// run executes the chaos phase and then requires the cluster to converge.
func (s *sim) run() (simStats, error) {
	for s.now < s.cfg.steps {
		if err := s.step(); err != nil {
			return s.stats, fmt.Errorf("step %d: %w", s.now, err)
		}
	}
	// Recovery: no more faults; every node is up and connected.
	s.chaos = false
	s.heal()
	for i, sn := range s.nodes {
		sn.pausedUntil = 0
		if sn.fs != nil {
			// Cancel a power cut that was armed but had not fired yet, by
			// restarting the node with everything it wrote.
			sn.fs.Crash(vfs.CrashAllWrites)
			sn.n = nil
		}
		if sn.n == nil {
			s.start(i)
		}
	}
	// One last write must reach everybody. A leader elected during the chaos
	// can still be replaced in the first moments of recovery, and a write it
	// accepted can then be lost, which Raft allows; the write is retried
	// until one is committed.
	var final *proposal
	finals := 0
	deadline := s.now + 3000
	for {
		if err := s.step(); err != nil {
			return s.stats, fmt.Errorf("recovery step %d: %w", s.now, err)
		}
		if s.now > deadline {
			return s.stats, fmt.Errorf("liveness: cluster did not converge within 3000 fault-free steps")
		}
		var leader *simNode
		for _, sn := range s.nodes {
			if sn.n.State() == Leader && sn.n.Ready() {
				leader = sn
			}
		}
		if leader == nil {
			continue
		}
		if final != nil {
			// A ready leader of a later term that does not hold the entry
			// means the entry can never be committed.
			if t, ok := leader.st.Term(final.index); !ok || t != final.term {
				final = nil
			}
		}
		if final == nil {
			finals++
			data := fmt.Sprintf("final%d", finals)
			index, term, msgs, err := leader.n.Propose([]byte(data))
			if err != nil {
				return s.stats, err
			}
			final = &proposal{index: index, term: term}
			s.proposals[data] = final
			s.order = append(s.order, data)
			s.send(msgs)
			continue
		}
		done := final.index <= uint64(len(s.committed))
		for _, sn := range s.nodes {
			if sn.st.LastIndex() != leader.st.LastIndex() || sn.n.CommitIndex() != leader.st.LastIndex() {
				done = false
			}
		}
		if done {
			break
		}
	}
	if err := s.check(true); err != nil {
		return s.stats, fmt.Errorf("final check: %w", err)
	}
	// Every acknowledged proposal is in the final log exactly once, and
	// nothing appears twice.
	log, err := s.nodes[0].st.Entries(1, s.nodes[0].st.LastIndex()+1)
	if err != nil {
		return s.stats, err
	}
	count := map[string]int{}
	for _, e := range log {
		if e.Data != nil {
			count[string(e.Data)]++
		}
	}
	for _, data := range s.order {
		p := s.proposals[data]
		switch c := count[data]; {
		case c > 1:
			return s.stats, fmt.Errorf("proposal %s appears %d times in the final log", data, c)
		case p.acked && c != 1:
			return s.stats, fmt.Errorf("acknowledged proposal %s (index %d) is missing from the final log", data, p.index)
		}
		if p.acked {
			s.stats.acked++
		}
	}
	if !final.acked {
		return s.stats, fmt.Errorf("liveness: the final proposal was not committed")
	}
	s.stats.committed = len(s.committed)
	return s.stats, nil
}

func simSeeds(t *testing.T, def int) int {
	t.Helper()
	if v := os.Getenv("BRICKDB_SIM_SEEDS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			t.Fatalf("bad BRICKDB_SIM_SEEDS %q", v)
		}
		return n
	}
	if testing.Short() || raceEnabled {
		return def / 10
	}
	return def
}

// TestSimulation runs the correct implementation through many random fault
// schedules. Set BRICKDB_SIM_SEEDS for a longer run.
func TestSimulation(t *testing.T) {
	seeds := simSeeds(t, 300)
	var total simStats
	for seed := int64(1); seed <= int64(seeds); seed++ {
		nodes := []int{3, 5, 3, 5, 4, 2, 3, 5, 1, 7}[seed%10]
		cfg := defaultSimConfig(nodes)
		cfg.maxBatch = []int{8, 1, 64, 2}[seed%4]
		cfg.maxBatchBytes = []int{0, 0, 1, 24, 0, 0}[seed%6]
		stats, err := newSim(seed, cfg).run()
		if err != nil {
			t.Fatalf("seed %d (%d nodes): %v", seed, nodes, err)
		}
		total.committed += stats.committed
		total.acked += stats.acked
		total.reads += stats.reads
		total.elections += stats.elections
		total.crashes += stats.crashes
		total.partitions += stats.partitions
		total.delivered += stats.delivered
	}
	t.Logf("%d seeds: %d messages delivered, %d elections, %d crashes, %d partitions, %d entries committed, %d proposals acknowledged, %d reads confirmed",
		seeds, total.delivered, total.elections, total.crashes, total.partitions, total.committed, total.acked, total.reads)
	if total.acked == 0 || total.reads == 0 || total.crashes == 0 || total.partitions == 0 {
		t.Fatalf("the simulation did not exercise everything: %+v", total)
	}
}

// TestSimulationOnDisk runs the same simulation with every node's log in a
// FileStorage, and cuts power in the middle of disk operations.
func TestSimulationOnDisk(t *testing.T) {
	seeds := simSeeds(t, 100)
	var total simStats
	for seed := int64(1); seed <= int64(seeds); seed++ {
		cfg := defaultSimConfig([]int{3, 5}[seed%2])
		cfg.maxBatch = []int{8, 1, 64, 2}[seed%4]
		cfg.onDisk, cfg.pPowerCut = true, 3
		stats, err := newSim(seed, cfg).run()
		if err != nil {
			t.Fatalf("seed %d: %v", seed, err)
		}
		total.powerCuts += stats.powerCuts
		total.acked += stats.acked
		total.committed += stats.committed
	}
	t.Logf("%d seeds: %d power cuts, %d entries committed, %d proposals acknowledged", seeds, total.powerCuts, total.committed, total.acked)
	if total.powerCuts == 0 || total.acked == 0 {
		t.Fatalf("the simulation did not exercise power loss: %+v", total)
	}
}

// TestSimulationIsDeterministic checks that a seed fully determines a run.
func TestSimulationIsDeterministic(t *testing.T) {
	for seed := int64(1); seed <= 5; seed++ {
		a, errA := newSim(seed, defaultSimConfig(5)).run()
		b, errB := newSim(seed, defaultSimConfig(5)).run()
		if errA != nil || errB != nil {
			t.Fatalf("seed %d: %v / %v", seed, errA, errB)
		}
		if a != b {
			t.Fatalf("seed %d: two runs differ:\n%+v\n%+v", seed, a, b)
		}
	}
}

// TestSimulationCatchesBugs breaks one rule of the algorithm at a time and
// requires the simulation to notice. A checker that cannot fail proves
// nothing; this shows which mistakes it can see and how quickly.
func TestSimulationCatchesBugs(t *testing.T) {
	cases := []struct {
		name   string
		bug    bug
		noSync bool
	}{
		{"commit an old-term entry by counting replicas", bugCommitOldTerm, false},
		{"grant votes without comparing logs", bugVoteIgnoresLog, false},
		{"forget the vote across a restart", bugForgetVote, false},
		{"serve a read without confirming leadership", bugReadWithoutQuorum, false},
		{"keep a conflicting log tail on a follower", bugKeepStaleTail, false},
		{"write the log to disk without fsync", bugNone, true},
	}
	// A budget, not a workload: each case stops at the first seed that fails.
	budget := max(2000, simSeeds(t, 2000))
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for seed := int64(1); seed <= int64(budget); seed++ {
				cfg := defaultSimConfig([]int{3, 5}[seed%2])
				cfg.bug = tc.bug
				// More crashes and partitions: these bugs need them.
				cfg.pCrash, cfg.pReboot, cfg.pRestart, cfg.pPartition = 12, 12, 40, 15
				cfg.maxBatch = 1
				cfg.pPause = 10
				if tc.noSync {
					cfg.onDisk, cfg.noSync, cfg.pPowerCut = true, true, 6
				}
				if _, err := newSim(seed, cfg).run(); err != nil {
					t.Logf("caught at seed %d: %v", seed, err)
					return
				}
			}
			t.Fatalf("the simulation did not notice the bug in %d seeds", budget)
		})
	}
}
