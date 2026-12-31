// Package raft implements the Raft consensus algorithm as a deterministic state
// machine.
//
// A Node has no goroutines, timers, sockets or clocks of its own. Time advances
// when the caller invokes Tick, messages arrive through Step, and both return
// the messages to send. Persistent state goes through a Storage whose methods
// must be durable before they return, so anything a Node says in a message is
// already on disk: "persist before you reply" holds by construction.
//
// Because every input is explicit, a test can replay any schedule of message
// loss, duplication, reordering, partitions and crashes from a seed (see
// sim_test.go).
//
// Implemented: leader election with pre-vote and check-quorum, log replication
// with conflict hints, commitment of current-term entries only, a no-op entry
// at the start of each term, and ReadIndex for linearizable reads. Not
// implemented: membership changes and log compaction (snapshots).
package raft

import (
	"errors"
	"fmt"
	"sort"
)

// NodeID identifies a cluster member. Zero means "none".
type NodeID uint64

// None is the absence of a node (no vote, no known leader).
const None NodeID = 0

// Entry is one slot of the replicated log. Entries with nil Data are no-ops
// appended by a new leader.
type Entry struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// MsgType distinguishes messages.
type MsgType uint8

// Message types.
const (
	MsgPreVote MsgType = iota + 1
	MsgPreVoteResp
	MsgVote
	MsgVoteResp
	MsgApp
	MsgAppResp
)

func (t MsgType) String() string {
	return [...]string{"?", "PreVote", "PreVoteResp", "Vote", "VoteResp", "App", "AppResp"}[t]
}

// Message is everything nodes say to each other.
type Message struct {
	Type MsgType
	From NodeID
	To   NodeID
	Term uint64

	// PreVote and Vote: the candidate's last log position.
	LastLogIndex uint64
	LastLogTerm  uint64
	// PreVoteResp and VoteResp.
	Granted bool

	// App: entries follow (PrevIndex, PrevTerm); Commit is the leader's commit index.
	PrevIndex uint64
	PrevTerm  uint64
	Entries   []Entry
	Commit    uint64
	// App and AppResp: heartbeat round, echoed back so the leader can confirm
	// that a quorum still follows it (ReadIndex).
	ReadSeq uint64

	// AppResp: on success MatchIndex is the last index known to match the
	// leader. On rejection, RejectedPrev echoes PrevIndex and the Conflict
	// fields say where to retry.
	Success       bool
	MatchIndex    uint64
	RejectedPrev  uint64
	ConflictIndex uint64
	ConflictTerm  uint64
}

// Storage is a node's durable state. Every mutating method must be durable
// when it returns. Implementations may assume calls are not concurrent.
type Storage interface {
	// HardState returns the persisted term and vote.
	HardState() (term uint64, vote NodeID)
	// SetHardState persists the term and vote.
	SetHardState(term uint64, vote NodeID) error
	// LastIndex is the index of the last log entry (0 for an empty log).
	LastIndex() uint64
	// Term returns the term of the entry at index; ok is false if there is
	// no such entry. Index 0 has term 0.
	Term(index uint64) (term uint64, ok bool)
	// Entries returns entries in [lo, hi).
	Entries(lo, hi uint64) ([]Entry, error)
	// Append adds entries that directly follow LastIndex.
	Append(entries []Entry) error
	// TruncateFrom removes every entry with Index >= index.
	TruncateFrom(index uint64) error
}

// State is a node's role.
type State uint8

// Roles.
const (
	Follower State = iota
	PreCandidate
	Candidate
	Leader
)

func (s State) String() string {
	return [...]string{"follower", "pre-candidate", "candidate", "leader"}[s]
}

// Config configures a Node.
type Config struct {
	ID    NodeID
	Peers []NodeID // every member, including ID
	// ElectionTicks is the base election timeout; the actual timeout is
	// drawn from [ElectionTicks, 2*ElectionTicks). HeartbeatTicks is the
	// leader's heartbeat interval.
	ElectionTicks  int
	HeartbeatTicks int
	// Rand returns a non-negative pseudo-random int. It is the only source
	// of randomness, so a seeded Rand makes a Node reproducible.
	Rand func() int
	// MaxBatch caps the entries in one append message (default 64) and
	// MaxBatchBytes their total data size (default 1 MiB). A message always
	// carries at least one entry however large it is, so the transport must
	// accept MaxBatchBytes plus one entry of the largest size ever proposed.
	MaxBatch      int
	MaxBatchBytes int
}

// Errors returned by Propose and ReadIndex.
var (
	ErrNotLeader = errors.New("raft: not the leader")
	// ErrNotReady means the leader has not yet committed an entry in its own
	// term, so it cannot know the true commit index.
	ErrNotReady = errors.New("raft: leader has not committed an entry in its term yet")
)

// ReadResult is a finished ReadIndex request: once the state machine has
// applied Index, a read served locally is linearizable.
type ReadResult struct {
	Seq   uint64
	Index uint64
}

type pendingRead struct {
	seq   uint64
	index uint64
	acks  map[NodeID]bool
}

// Node is one Raft participant. It is not safe for concurrent use.
type Node struct {
	cfg     Config
	st      Storage
	term    uint64
	vote    NodeID
	state   State
	leader  NodeID
	commit  uint64
	elapsed int // ticks since the election timer was reset (or last heartbeat sent)
	timeout int // randomized election timeout

	votes map[NodeID]bool // PreCandidate/Candidate: responses received

	// Leader state.
	next       map[NodeID]uint64
	match      map[NodeID]uint64
	active     map[NodeID]bool // heard from since the last check-quorum
	sinceCheck int
	termStart  uint64 // index of this term's no-op
	readSeq    uint64
	reads      []*pendingRead
	readsDone  []ReadResult

	// err is sticky: after a storage failure the node refuses to do anything.
	err error

	// bug deliberately breaks one rule of the algorithm. Only the tests in
	// this package can set it; they use it to prove that the simulation
	// notices each kind of mistake (see TestSimulationCatchesBugs).
	bug bug
}

// bug is a deliberately injected protocol mistake.
type bug uint8

const (
	bugNone bug = iota
	// bugCommitOldTerm lets a leader commit an entry from an earlier term by
	// counting replicas (the mistake described in Raft §5.4.2, figure 8).
	bugCommitOldTerm
	// bugVoteIgnoresLog grants votes without checking that the candidate's
	// log is at least as up to date as the voter's.
	bugVoteIgnoresLog
	// bugForgetVote keeps the vote in memory only, so a restarted node can
	// vote twice in one term.
	bugForgetVote
	// bugReadWithoutQuorum answers a read from the leader's own commit index
	// without confirming that it is still the leader.
	bugReadWithoutQuorum
	// bugKeepStaleTail does not remove conflicting entries on a follower.
	bugKeepStaleTail
)

// New creates a node from its configuration and durable state.
func New(cfg Config, st Storage) (*Node, error) {
	if cfg.ID == None {
		return nil, errors.New("raft: node id must not be zero")
	}
	found := false
	for _, p := range cfg.Peers {
		if p == cfg.ID {
			found = true
		}
		if p == None {
			return nil, errors.New("raft: peer id must not be zero")
		}
	}
	if !found {
		return nil, fmt.Errorf("raft: node %d is not in its own peer list", cfg.ID)
	}
	if cfg.ElectionTicks <= cfg.HeartbeatTicks || cfg.HeartbeatTicks <= 0 {
		return nil, errors.New("raft: need 0 < HeartbeatTicks < ElectionTicks")
	}
	if cfg.Rand == nil {
		return nil, errors.New("raft: Config.Rand is required")
	}
	if cfg.MaxBatch <= 0 {
		cfg.MaxBatch = 64
	}
	if cfg.MaxBatchBytes <= 0 {
		cfg.MaxBatchBytes = 1 << 20
	}
	n := &Node{cfg: cfg, st: st}
	n.term, n.vote = st.HardState()
	n.resetTimer()
	return n, nil
}

// Accessors.

// ID returns the node's id.
func (n *Node) ID() NodeID { return n.cfg.ID }

// Term returns the current term.
func (n *Node) Term() uint64 { return n.term }

// State returns the current role.
func (n *Node) State() State { return n.state }

// Leader returns the leader this node currently follows (None if unknown).
func (n *Node) Leader() NodeID { return n.leader }

// CommitIndex returns the highest index known to be committed. Entries up to
// it will never change and may be applied.
func (n *Node) CommitIndex() uint64 { return n.commit }

// Err returns the storage error that stopped the node, if any.
func (n *Node) Err() error { return n.err }

// Ready reports whether a leader has committed an entry in its own term and
// can therefore serve proposals' results and reads.
func (n *Node) Ready() bool {
	return n.state == Leader && n.commit >= n.termStart
}

// TakeReads returns the ReadIndex requests that have been confirmed since the
// last call.
func (n *Node) TakeReads() []ReadResult {
	out := n.readsDone
	n.readsDone = nil
	return out
}

func (n *Node) quorum() int { return len(n.cfg.Peers)/2 + 1 }

func (n *Node) resetTimer() {
	n.elapsed = 0
	n.timeout = n.cfg.ElectionTicks + n.cfg.Rand()%n.cfg.ElectionTicks
}

func (n *Node) fail(err error) {
	if n.err == nil {
		n.err = fmt.Errorf("raft: storage failure, node stopped: %w", err)
	}
}

func (n *Node) lastIndexTerm() (uint64, uint64) {
	last := n.st.LastIndex()
	t, _ := n.st.Term(last)
	return last, t
}

// setHardState persists term and vote; it reports whether that worked.
func (n *Node) setHardState(term uint64, vote NodeID) bool {
	if term == n.term && vote == n.vote {
		return true
	}
	if n.bug == bugForgetVote && term == n.term {
		n.vote = vote
		return true
	}
	if err := n.st.SetHardState(term, vote); err != nil {
		n.fail(err)
		return false
	}
	n.term, n.vote = term, vote
	return true
}

func (n *Node) becomeFollower(term uint64, leader NodeID) bool {
	vote := n.vote
	if term > n.term {
		vote = None
	}
	if !n.setHardState(term, vote) {
		return false
	}
	n.state = Follower
	n.leader = leader
	n.votes = nil
	n.reads = nil // unconfirmed reads are abandoned; the caller times out or retries
	n.resetTimer()
	return true
}

// Tick advances time by one unit.
func (n *Node) Tick() []Message {
	if n.err != nil {
		return nil
	}
	n.elapsed++
	if n.state == Leader {
		n.sinceCheck++
		if n.sinceCheck >= n.cfg.ElectionTicks {
			n.sinceCheck = 0
			// Check-quorum: a leader that has not heard from a majority for a
			// whole election timeout steps down, so a partitioned leader stops
			// accepting work it can never commit.
			heard := 1
			for _, p := range n.cfg.Peers {
				if p != n.cfg.ID && n.active[p] {
					heard++
				}
				n.active[p] = false
			}
			if heard < n.quorum() {
				n.becomeFollower(n.term, None)
				return nil
			}
		}
		if n.elapsed >= n.cfg.HeartbeatTicks {
			n.elapsed = 0
			return n.broadcast()
		}
		return nil
	}
	if n.elapsed >= n.timeout {
		return n.campaign(true)
	}
	return nil
}

// campaign starts a pre-vote (pre) or a real election.
func (n *Node) campaign(pre bool) []Message {
	n.resetTimer()
	n.leader = None
	last, lastTerm := n.lastIndexTerm()
	n.votes = map[NodeID]bool{n.cfg.ID: true}
	typ, term := MsgPreVote, n.term+1
	if pre {
		n.state = PreCandidate
	} else {
		if !n.setHardState(n.term+1, n.cfg.ID) {
			return nil
		}
		n.state = Candidate
		typ, term = MsgVote, n.term
	}
	if n.tally() >= n.quorum() { // single-node cluster
		if pre {
			return n.campaign(false)
		}
		return n.becomeLeader()
	}
	var out []Message
	for _, p := range n.cfg.Peers {
		if p != n.cfg.ID {
			out = append(out, Message{Type: typ, From: n.cfg.ID, To: p, Term: term,
				LastLogIndex: last, LastLogTerm: lastTerm})
		}
	}
	return out
}

func (n *Node) tally() (granted int) {
	for _, g := range n.votes {
		if g {
			granted++
		}
	}
	return granted
}

func (n *Node) becomeLeader() []Message {
	n.state = Leader
	n.leader = n.cfg.ID
	n.votes = nil
	n.elapsed, n.sinceCheck = 0, 0
	n.next = map[NodeID]uint64{}
	n.match = map[NodeID]uint64{}
	n.active = map[NodeID]bool{}
	n.reads, n.readsDone = nil, nil
	last := n.st.LastIndex()
	for _, p := range n.cfg.Peers {
		n.next[p] = last + 1
	}
	// A new leader cannot commit entries from earlier terms by counting
	// replicas (Raft §5.4.2). It appends a no-op in its own term; committing
	// that commits everything before it.
	n.termStart = last + 1
	if err := n.st.Append([]Entry{{Index: last + 1, Term: n.term}}); err != nil {
		n.fail(err)
		return nil
	}
	n.match[n.cfg.ID] = last + 1
	n.maybeCommit()
	return n.broadcast()
}

// Propose appends data to the leader's log and returns its index and term.
// The entry is committed once CommitIndex reaches the index while the entry at
// that index still has that term; if another entry takes the index, the
// proposal was lost.
func (n *Node) Propose(data []byte) (index, term uint64, msgs []Message, err error) {
	if n.err != nil {
		return 0, 0, nil, n.err
	}
	if n.state != Leader {
		return 0, 0, nil, ErrNotLeader
	}
	if data == nil {
		data = []byte{}
	}
	index = n.st.LastIndex() + 1
	if err := n.st.Append([]Entry{{Index: index, Term: n.term, Data: data}}); err != nil {
		n.fail(err)
		return 0, 0, nil, n.err
	}
	n.match[n.cfg.ID] = index
	n.maybeCommit()
	return index, n.term, n.broadcast(), nil
}

// ReadIndex starts a linearizable read. When a ReadResult with the returned
// seq comes out of TakeReads, the caller waits until it has applied
// ReadResult.Index and then reads locally.
func (n *Node) ReadIndex() (seq uint64, msgs []Message, err error) {
	if n.err != nil {
		return 0, nil, n.err
	}
	if n.state != Leader {
		return 0, nil, ErrNotLeader
	}
	if !n.Ready() {
		return 0, nil, ErrNotReady
	}
	n.readSeq++
	r := &pendingRead{seq: n.readSeq, index: n.commit, acks: map[NodeID]bool{n.cfg.ID: true}}
	if len(r.acks) >= n.quorum() || n.bug == bugReadWithoutQuorum {
		n.readsDone = append(n.readsDone, ReadResult{Seq: r.seq, Index: r.index})
		return r.seq, nil, nil
	}
	n.reads = append(n.reads, r)
	return r.seq, n.broadcast(), nil
}

func (n *Node) broadcast() []Message {
	var out []Message
	for _, p := range n.cfg.Peers {
		if p != n.cfg.ID {
			out = n.sendAppend(out, p)
		}
	}
	return out
}

func (n *Node) sendAppend(out []Message, to NodeID) []Message {
	next := n.next[to]
	prev := next - 1
	prevTerm, ok := n.st.Term(prev)
	if !ok {
		n.fail(fmt.Errorf("log has no entry %d to anchor an append to node %d", prev, to))
		return out
	}
	hi := n.st.LastIndex() + 1
	if hi > next+uint64(n.cfg.MaxBatch) {
		hi = next + uint64(n.cfg.MaxBatch)
	}
	// Entries are read one at a time so a follower that is far behind does
	// not make the leader load more than one batch of data.
	var entries []Entry
	size := 0
	for i := next; i < hi; i++ {
		es, err := n.st.Entries(i, i+1)
		if err != nil {
			n.fail(err)
			return out
		}
		size += len(es[0].Data)
		if len(entries) > 0 && size > n.cfg.MaxBatchBytes {
			break
		}
		entries = append(entries, es[0])
	}
	return append(out, Message{Type: MsgApp, From: n.cfg.ID, To: to, Term: n.term,
		PrevIndex: prev, PrevTerm: prevTerm, Entries: entries, Commit: n.commit, ReadSeq: n.readSeq})
}

// maybeCommit advances the commit index to the highest index stored on a
// majority, provided that entry is from the current term.
func (n *Node) maybeCommit() {
	matches := make([]uint64, 0, len(n.cfg.Peers))
	for _, p := range n.cfg.Peers {
		matches = append(matches, n.match[p])
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i] > matches[j] })
	candidate := matches[n.quorum()-1]
	if candidate <= n.commit {
		return
	}
	if t, _ := n.st.Term(candidate); t == n.term || n.bug == bugCommitOldTerm {
		n.commit = candidate
	}
}

func (n *Node) upToDate(lastIndex, lastTerm uint64) bool {
	if n.bug == bugVoteIgnoresLog {
		return true
	}
	myLast, myTerm := n.lastIndexTerm()
	return lastTerm > myTerm || (lastTerm == myTerm && lastIndex >= myLast)
}

// inLease reports whether this node has heard from a live leader recently
// enough that it should not help anyone depose it.
func (n *Node) inLease() bool {
	return n.leader != None && n.elapsed < n.cfg.ElectionTicks
}

// Step processes one incoming message.
func (n *Node) Step(m Message) []Message {
	if n.err != nil || m.To != n.cfg.ID || !n.isPeer(m.From) {
		return nil
	}
	reply := func(r Message) []Message {
		r.From, r.To = n.cfg.ID, m.From
		return []Message{r}
	}

	// Pre-votes never change anyone's term.
	switch m.Type {
	case MsgPreVote:
		grant := m.Term > n.term && n.upToDate(m.LastLogIndex, m.LastLogTerm) &&
			n.state != Leader && !n.inLease()
		if grant {
			return reply(Message{Type: MsgPreVoteResp, Term: m.Term, Granted: true})
		}
		return reply(Message{Type: MsgPreVoteResp, Term: n.term})
	case MsgPreVoteResp:
		if m.Term > n.term && !m.Granted {
			n.becomeFollower(m.Term, None)
			return nil
		}
		if n.state != PreCandidate {
			return nil
		}
		if m.Granted && m.Term != n.term+1 {
			return nil // answer to an older pre-vote round
		}
		n.votes[m.From] = m.Granted
		if n.tally() >= n.quorum() {
			return n.campaign(false)
		}
		if len(n.votes)-n.tally() >= n.quorum() {
			n.becomeFollower(n.term, None)
		}
		return nil
	}

	switch {
	case m.Term > n.term:
		// A node that still hears its leader ignores vote requests from a
		// higher term: with pre-vote these only come from a node that could
		// not have won a pre-vote here, i.e. one that was cut off.
		if m.Type == MsgVote && n.inLease() {
			return nil
		}
		leader := None
		if m.Type == MsgApp {
			leader = m.From
		}
		if !n.becomeFollower(m.Term, leader) {
			return nil
		}
	case m.Term < n.term:
		// Tell a stale sender about the newer term so it stops.
		switch m.Type {
		case MsgApp:
			return reply(Message{Type: MsgAppResp, Term: n.term, RejectedPrev: m.PrevIndex,
				ConflictIndex: n.st.LastIndex() + 1})
		case MsgVote:
			return reply(Message{Type: MsgVoteResp, Term: n.term})
		}
		return nil
	}

	switch m.Type {
	case MsgVote:
		grant := (n.vote == None || n.vote == m.From) && n.state != Leader &&
			n.upToDate(m.LastLogIndex, m.LastLogTerm)
		if grant {
			if !n.setHardState(n.term, m.From) {
				return nil
			}
			n.resetTimer()
		}
		return reply(Message{Type: MsgVoteResp, Term: n.term, Granted: grant})
	case MsgVoteResp:
		if n.state != Candidate {
			return nil
		}
		n.votes[m.From] = m.Granted
		if n.tally() >= n.quorum() {
			return n.becomeLeader()
		}
		if len(n.votes)-n.tally() >= n.quorum() {
			n.becomeFollower(n.term, None)
		}
		return nil
	case MsgApp:
		if n.state == Leader {
			// Two leaders in one term would break election safety.
			n.fail(fmt.Errorf("leader %d received an append from %d in its own term %d", n.cfg.ID, m.From, n.term))
			return nil
		}
		if n.state != Follower || n.leader != m.From {
			if !n.becomeFollower(n.term, m.From) {
				return nil
			}
		}
		n.resetTimer()
		return reply(n.handleAppend(m))
	case MsgAppResp:
		if n.state != Leader {
			return nil
		}
		n.active[m.From] = true
		return n.handleAppendResp(m)
	}
	return nil
}

func (n *Node) isPeer(id NodeID) bool {
	for _, p := range n.cfg.Peers {
		if p == id {
			return true
		}
	}
	return false
}

func (n *Node) handleAppend(m Message) Message {
	resp := Message{Type: MsgAppResp, Term: n.term, ReadSeq: m.ReadSeq}
	last := n.st.LastIndex()
	if m.PrevIndex > last {
		resp.RejectedPrev, resp.ConflictIndex = m.PrevIndex, last+1
		return resp
	}
	if t, _ := n.st.Term(m.PrevIndex); t != m.PrevTerm {
		// Hint: the first index of the conflicting term, so the leader can
		// skip the whole term in one round trip.
		first := m.PrevIndex
		for first > n.commit+1 {
			if pt, _ := n.st.Term(first - 1); pt != t {
				break
			}
			first--
		}
		resp.RejectedPrev, resp.ConflictIndex, resp.ConflictTerm = m.PrevIndex, first, t
		return resp
	}
	// Skip entries already present; cut the log at the first conflict.
	for i, e := range m.Entries {
		t, ok := n.st.Term(e.Index)
		if ok && t == e.Term {
			continue
		}
		if ok && n.bug == bugKeepStaleTail {
			continue
		}
		if ok {
			if e.Index <= n.commit {
				n.fail(fmt.Errorf("append from %d would overwrite committed entry %d", m.From, e.Index))
				return resp
			}
			if err := n.st.TruncateFrom(e.Index); err != nil {
				n.fail(err)
				return resp
			}
		}
		if err := n.st.Append(m.Entries[i:]); err != nil {
			n.fail(err)
			return resp
		}
		break
	}
	matched := m.PrevIndex + uint64(len(m.Entries))
	// Only entries verified against this message count: a stale tail beyond
	// them may still be removed by a later append.
	if c := min(m.Commit, matched); c > n.commit {
		n.commit = c
	}
	resp.Success, resp.MatchIndex = true, matched
	return resp
}

func (n *Node) handleAppendResp(m Message) []Message {
	if !m.Success {
		if m.RejectedPrev != n.next[m.From]-1 || m.RejectedPrev <= n.match[m.From] {
			return nil // answer to an older append
		}
		next := m.ConflictIndex
		if m.ConflictTerm != 0 {
			// If the leader has entries of the conflicting term, retry right
			// after its last one; otherwise skip the follower's whole term.
			for i := min(m.RejectedPrev, n.st.LastIndex()); i > 0; i-- {
				t, _ := n.st.Term(i)
				if t == m.ConflictTerm {
					next = i + 1
					break
				}
				if t < m.ConflictTerm {
					break
				}
			}
		}
		// Never below what is known to match, and always at least one step back.
		next = min(next, m.RejectedPrev)
		n.next[m.From] = max(next, n.match[m.From]+1)
		return n.sendAppend(nil, m.From)
	}
	if m.MatchIndex > n.match[m.From] {
		n.match[m.From] = m.MatchIndex
	}
	if m.MatchIndex+1 > n.next[m.From] {
		n.next[m.From] = m.MatchIndex + 1
	}
	old := n.commit
	n.maybeCommit()
	// A response in the current term to a heartbeat round at or after a
	// read's round proves the sender still followed this leader after the
	// read was requested.
	if len(n.reads) > 0 {
		rest := n.reads[:0]
		for _, r := range n.reads {
			if m.ReadSeq >= r.seq {
				r.acks[m.From] = true
			}
			if len(r.acks) >= n.quorum() {
				n.readsDone = append(n.readsDone, ReadResult{Seq: r.seq, Index: r.index})
			} else {
				rest = append(rest, r)
			}
		}
		n.reads = rest
	}
	if n.commit > old {
		return n.broadcast() // let followers learn the new commit index promptly
	}
	if n.next[m.From] <= n.st.LastIndex() {
		return n.sendAppend(nil, m.From) // still behind: keep streaming
	}
	return nil
}
