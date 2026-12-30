package raft

// Replication core: a Raft-family replicated log with freshness leases (ADR 0001). Port of src/p18/core/raft.py, line by line.
//
// It is portable: it does not read a clock, draw random numbers, touch a disk or send a message by itself. The runtime calls Tick,
// Receive and Propose with the node's own monotonic time in milliseconds, and sends the messages they return. Storage, randomness and
// the state machine are ports.
//
// What it adds to the classic algorithm, all from ADR 0001:
//   - a no-op entry at the start of each term (section 4.3);
//   - the vote rule that ignores a candidate while a leader was heard within the minimum election timeout (section 4.4), plus Pre-Vote;
//   - a leader that stops claiming to be current when a majority has not acknowledged it for stepdown_ms, and gives up the role when
//     that lasts quorum_ms;
//   - a freshness lease and the three regimes Fresh, Stale and Expired (section 4.5, DS-02).
//
// Errors. Python raises when the disk fails or an invariant breaks, and the node stops. Here a failed write of the storage port or a
// broken invariant makes the call return an error, and the node must stop: no message of that call may be sent, because what it
// depends on may not be durable. After an error every later call returns the same error.

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"

	"p18/internal/ports"
)

type Role string
type Regime string

const (
	Follower  Role = "follower"
	Candidate Role = "candidate"
	Leader    Role = "leader"

	Fresh   Regime = "fresh"
	Stale   Regime = "stale"
	Expired Regime = "expired"

	// Heartbeats to wait for the reply to a snapshot chunk before sending it again: about a round trip, so a chunk in flight is not sent
	// twice.
	SnapshotRetryHeartbeats = 1
	// Heartbeats to wait before sending a snapshot again to a follower that refused it; doubles with each refusal, up to 32 times this.
	SnapshotRefusedHeartbeats = 10
)

// Config holds the timers in milliseconds. DefaultConfig gives the proposals of DS-02 section 3.
type Config struct {
	HeartbeatMs     int64
	ElectionMinMs   int64
	ElectionMaxMs   int64
	LeaseMs         int64
	StepdownMs      int64 // S: how old the acknowledgement of a majority may be for the leader to count as current
	StaleWindowMs   int64
	MaxBatch        int64
	SnapshotChunk   int64  // octets of a snapshot in one InstallSnapshot (AR-01 4.2)
	QuorumTimeoutMs *int64 // Q; nil: four fifths of ElectionMinMs, never below StepdownMs
}

func DefaultConfig() Config {
	return Config{HeartbeatMs: 100, ElectionMinMs: 1000, ElectionMaxMs: 2000, LeaseMs: 300, StepdownMs: 300, StaleWindowMs: 30000,
		MaxBatch: 64, SnapshotChunk: 256 * 1024}
}

// QuorumMs is how long a leader goes without the acknowledgement of a majority before it gives up the role.
func (c Config) QuorumMs() int64 {
	if c.QuorumTimeoutMs != nil {
		return *c.QuorumTimeoutMs
	}
	return max(c.StepdownMs, c.ElectionMinMs*4/5)
}

// Problems lists what makes the configuration impossible to run: a node with any of these does not start.
func (c Config) Problems() []string {
	var found []string
	for _, f := range []struct {
		name  string
		value int64
	}{{"heartbeat_ms", c.HeartbeatMs}, {"election_min_ms", c.ElectionMinMs}, {"election_max_ms", c.ElectionMaxMs}, {"lease_ms", c.LeaseMs},
		{"stepdown_ms", c.StepdownMs}, {"stale_window_ms", c.StaleWindowMs}, {"max_batch", c.MaxBatch}, {"snapshot_chunk", c.SnapshotChunk}} {
		if f.value < 1 {
			found = append(found, f.name+" must be a whole number above zero")
		}
	}
	if c.QuorumTimeoutMs != nil && *c.QuorumTimeoutMs < 1 {
		found = append(found, "quorum_timeout_ms must be a whole number above zero, or none")
	}
	if len(found) > 0 {
		return found
	}
	if c.ElectionMaxMs < c.ElectionMinMs {
		found = append(found, fmt.Sprintf("election_max_ms (%d) is below election_min_ms (%d)", c.ElectionMaxMs, c.ElectionMinMs))
	}
	if c.StepdownMs+c.LeaseMs >= c.ElectionMinMs {
		found = append(found, fmt.Sprintf("stepdown_ms + lease_ms (%d) must be below election_min_ms (%d)", c.StepdownMs+c.LeaseMs, c.ElectionMinMs))
	}
	if c.QuorumMs() < c.StepdownMs {
		found = append(found, fmt.Sprintf("quorum_timeout_ms (%d) must not be below stepdown_ms (%d): the leader would give up the role before it stops counting as current", c.QuorumMs(), c.StepdownMs))
	}
	if c.QuorumMs() >= c.ElectionMinMs {
		found = append(found, fmt.Sprintf("quorum_timeout_ms (%d) must be below election_min_ms (%d): a leader cut off from the group would still claim the role when another is elected", c.QuorumMs(), c.ElectionMinMs))
	}
	return found
}

// Advice lists the constraints of DS-02 section 3 that this configuration does not meet but can run with. marginMs is the allowance for
// message delay and clock drift (mu); Python's default is 200.
func (c Config) Advice(marginMs int64) []string {
	var found []string
	if c.StepdownMs+c.LeaseMs+marginMs >= c.ElectionMinMs {
		found = append(found, fmt.Sprintf("stepdown_ms + lease_ms + %d ms of margin (%d) is not below election_min_ms (%d): the lease has no room for message delay", marginMs, c.StepdownMs+c.LeaseMs+marginMs, c.ElectionMinMs))
	}
	if c.LeaseMs < 2*c.HeartbeatMs {
		found = append(found, fmt.Sprintf("lease_ms (%d) is below twice heartbeat_ms (%d): one lost heartbeat makes a node flap between fresh and stale", c.LeaseMs, c.HeartbeatMs))
	}
	if c.StaleWindowMs < 3*c.ElectionMaxMs {
		found = append(found, fmt.Sprintf("stale_window_ms (%d) is below three times election_max_ms (%d): a normal election can expire a node", c.StaleWindowMs, c.ElectionMaxMs))
	}
	return found
}

// Entry is one entry of the log. Command is the operation as a canonical JSON object, written by the node and never read by Raft
// (DS-03 4.4); nil is the no-op entry of a new leader.
type Entry struct {
	Term    uint64
	Command []byte
}

func (e Entry) Equal(o Entry) bool {
	return e.Term == o.Term && (e.Command == nil) == (o.Command == nil) && bytes.Equal(e.Command, o.Command)
}

// Restored is what a node had saved before it stopped, read back by the recovery of DS-03 6.5. The zero value is a new node. Applied is
// the index up to which the state machine already holds the entries. The log read back starts after Base: entries 1 to Base were
// compacted away, and Log[0] is entry Base + 1. BaseTerm is the term of entry Base when the recovery knows it (HasBaseTerm).
type Restored struct {
	Term        uint64
	VotedFor    string
	Log         []Entry
	Applied     uint64
	Base        uint64
	BaseTerm    uint64
	HasBaseTerm bool
}

// --- messages --------------------------------------------------------------------------------------

type PreVote struct {
	Term         uint64 // the term the sender would use
	Candidate    string
	LastLogIndex uint64
	LastLogTerm  uint64
}

type PreVoteReply struct {
	Term    uint64 // the sender's own term
	ForTerm uint64
	Granted bool
}

type RequestVote struct {
	Term         uint64
	Candidate    string
	LastLogIndex uint64
	LastLogTerm  uint64
}

type VoteReply struct {
	Term    uint64
	Granted bool
}

type AppendEntries struct {
	Term      uint64
	Leader    string
	PrevIndex uint64
	PrevTerm  uint64
	Entries   []Entry
	Commit    uint64
	// The leader can prove that it is current: it committed an entry of its own term and a majority acknowledged it within stepdown_ms.
	Ready  bool
	SentAt float64 // the leader's own time, echoed back so it can date the acknowledgement
}

type InstallSnapshot struct {
	Term     uint64
	Leader   string
	Index    uint64 // the last entry the snapshot includes
	SnapTerm uint64 // the term of that entry
	Total    uint64 // size of the whole snapshot in octets
	SHA256   string // of the whole snapshot, lowercase hexadecimal
	Offset   uint64
	Data     []byte // this chunk
	Done     bool
}

type SnapshotReply struct {
	Term       uint64
	Index      uint64
	NextOffset uint64 // where the leader should go on: the octets the follower holds in order
	OK         bool
}

type AppendReply struct {
	Term       uint64
	Success    bool
	MatchIndex uint64
	SentAt     float64
	Hint       uint64 // on failure: where the leader should retry
}

// Send is a message for one peer.
type Send struct {
	To  string
	Msg any
}

// Snapshots serves and installs snapshots (DS-03 6.4). Latest gives the newest one the node holds; Install verifies a snapshot received
// from the leader, replaces the state with it and says whether it did.
type Snapshots interface {
	Latest() (index, term uint64, data []byte, ok bool)
	Install(index, term uint64, data []byte) bool
}

// --- the node ---------------------------------------------------------------------------------------

type snapSend struct {
	index, term   uint64
	data          []byte
	offset        uint64
	sha           string
	sentOffset    uint64
	hasSentOffset bool
	sentAt        float64
	refused       int
	retryAt       float64
}

type snapIn struct {
	index  uint64
	sha    string
	total  uint64
	buffer []byte
}

// failure carries an error of the storage port or a broken invariant out of the call that met it.
type failure struct{ err error }

func (n *Node) check(ok bool, format string, args ...any) {
	if !ok {
		panic(failure{fmt.Errorf("invariant: "+format, args...)})
	}
}

func (n *Node) must(err error) {
	if err != nil {
		panic(failure{fmt.Errorf("storage: %w", err)})
	}
}

// Node is the Raft state of one node. Fields that Python exposes as attributes are exported for the node layer and the tests.
type Node struct {
	ID        string
	Peers     []string
	Cfg       Config
	storage   ports.RaftStorage[Entry]
	rand      ports.RandomMs
	apply     ports.ApplyEntry[Entry]
	snapshots Snapshots
	Joining   bool
	failed    error

	Term     uint64
	VotedFor string

	Base        uint64 // entries 1 to Base are not in Log: a snapshot holds their effect
	BaseTerm    uint64
	hasBaseTerm bool
	Log         []Entry

	snapOut     map[string]*snapSend
	snapOrder   map[string]int // when each peer entered snapOut: Python iterates a dict in that order
	orderSeq    int
	snapshotSha struct {
		index uint64
		sha   string
		set   bool
	}
	snapIn *snapIn
	Quorum int

	Role        Role
	LeaderID    string
	CommitIndex uint64
	LastApplied uint64

	electionDeadline  float64
	hasDeadline       bool
	lastLeaderContact float64
	hasLeaderContact  bool
	prevoteTerm       uint64
	hasPrevote        bool
	prevotes          map[string]bool
	votes             map[string]bool

	// Freshness, follower side.
	leaseUntil      float64
	announcedCommit uint64
	leaderReady     bool
	LastCurrent     float64
	HasLastCurrent  bool

	// Leader state.
	NextIndex      map[string]uint64
	MatchIndex     map[string]uint64
	ackSentAt      map[string]float64
	nextHeartbeat  float64
	termStartIndex uint64
}

// New makes the Raft state of a node. joining: the node was created empty in a group that already existed; it may have promised votes
// and acknowledged entries it no longer remembers, so it neither votes nor stands for election until a leader has brought it up to date.
// snapshots may be nil: the node then never compacts and cannot catch up past the log of its leader.
func New(id string, peers []string, cfg Config, storage ports.RaftStorage[Entry], rand ports.RandomMs, apply ports.ApplyEntry[Entry],
	restored Restored, snapshots Snapshots, joining bool) (*Node, error) {
	if !(restored.Base <= restored.Applied && restored.Applied <= restored.Base+uint64(len(restored.Log))) {
		return nil, fmt.Errorf("applied entries must be in the log or in the snapshot")
	}
	if !(restored.Base == 0 || len(restored.Log) > 0 || restored.HasBaseTerm) {
		return nil, fmt.Errorf("a log with nothing in it needs the term of its base")
	}
	sorted := append([]string{}, peers...)
	sort.Strings(sorted)
	n := &Node{
		ID: id, Peers: sorted, Cfg: cfg, storage: storage, rand: rand, apply: apply, snapshots: snapshots, Joining: joining,
		Term: restored.Term, VotedFor: restored.VotedFor, Base: restored.Base, Log: append([]Entry{}, restored.Log...),
		snapOut: map[string]*snapSend{}, snapOrder: map[string]int{}, Quorum: (len(sorted)+1)/2 + 1, Role: Follower,
		CommitIndex: restored.Applied, LastApplied: restored.Applied,
		prevotes: map[string]bool{}, votes: map[string]bool{}, leaseUntil: -1,
		NextIndex: map[string]uint64{}, MatchIndex: map[string]uint64{}, ackSentAt: map[string]float64{},
	}
	if restored.Base > 0 {
		n.BaseTerm, n.hasBaseTerm = restored.BaseTerm, restored.HasBaseTerm
	} else {
		n.BaseTerm, n.hasBaseTerm = 0, true
	}
	return n, nil
}

// Err is the error that stopped the node, or nil.
func (n *Node) Err() error { return n.failed }

// guard runs one event: a failure of the storage or of an invariant becomes the error of the call, and of every later one.
func (n *Node) guard(event func() []Send) (out []Send, err error) {
	if n.failed != nil {
		return nil, n.failed
	}
	defer func() {
		if r := recover(); r != nil {
			f, ok := r.(failure)
			if !ok {
				panic(r)
			}
			n.failed, out, err = f.err, nil, f.err
		}
	}()
	return event(), nil
}

// --- helpers ----------------------------------------------------------------------------------------

// EntriesAfter returns the entries that follow entry index, in order.
func (n *Node) EntriesAfter(index uint64) []Entry {
	if index <= n.Base {
		return n.Log
	}
	return n.Log[min(uint64(len(n.Log)), index-n.Base):]
}

// LastIndex is the index of the last entry in the log.
func (n *Node) LastIndex() uint64 { return n.Base + uint64(len(n.Log)) }

func (n *Node) entry(index uint64) Entry {
	n.check(index > n.Base && index <= n.LastIndex(), "entry %d is not in the log", index)
	return n.Log[index-n.Base-1]
}

// termAt is the term of an entry, 0 before the first; known is false for Base when its term is not known.
func (n *Node) termAt(index uint64) (term uint64, known bool) {
	if index == 0 {
		return 0, true
	}
	if index == n.Base {
		return n.BaseTerm, n.hasBaseTerm
	}
	n.check(index > n.Base, "entry %d was compacted", index)
	return n.Log[index-n.Base-1].Term, true
}

// TermAt is termAt for the tests and the node layer.
func (n *Node) TermAt(index uint64) (uint64, bool) { return n.termAt(index) }

// Compact drops the entries up to upto from memory, once a snapshot holds their effect. Only applied entries go (DS-03 6.4).
func (n *Node) Compact(upto uint64) {
	upto = min(upto, n.LastApplied)
	if upto <= n.Base {
		return
	}
	n.BaseTerm, n.hasBaseTerm = n.termAt(upto)
	n.Log = append([]Entry{}, n.Log[upto-n.Base:]...)
	n.Base = upto
}

func (n *Node) resetElection(now float64) {
	n.electionDeadline, n.hasDeadline = now+float64(n.rand(n.Cfg.ElectionMinMs, n.Cfg.ElectionMaxMs)), true
}

func (n *Node) heardLeader(now float64) bool {
	if n.Role == Leader {
		return true
	}
	return n.hasLeaderContact && now-n.lastLeaderContact < float64(n.Cfg.ElectionMinMs)
}

func (n *Node) logOK(lastTerm, lastIndex uint64) bool {
	mine, _ := n.termAt(n.LastIndex())
	return lastTerm > mine || (lastTerm == mine && lastIndex >= n.LastIndex())
}

func (n *Node) becomeFollower(term uint64) {
	if term > n.Term {
		n.Term, n.VotedFor = term, ""
		n.must(n.storage.SaveHardState(n.Term, n.VotedFor))
	}
	n.Role, n.LeaderID, n.hasPrevote = Follower, "", false
}

func (n *Node) applyCommitted() {
	for n.LastApplied < n.CommitIndex {
		n.LastApplied++
		n.apply(n.LastApplied, n.entry(n.LastApplied))
	}
}

// --- freshness --------------------------------------------------------------------------------------

func (n *Node) ackOf(peer string) float64 {
	if t, ok := n.ackSentAt[peer]; ok {
		return t
	}
	return -1e18
}

// majorityAcked: a majority (this node counts) acknowledged a message sent within the last window ms.
func (n *Node) majorityAcked(now float64, window int64) bool {
	recent := 0
	for _, p := range n.Peers {
		if n.ackOf(p) >= now-float64(window) {
			recent++
		}
	}
	return recent+1 >= n.Quorum
}

// --- what the node layer reads (node.py reads these attributes of RaftNode) ---------------------------

// TermStartIndex is the index of the no-op entry of this leader's term: the leader is ready once it is committed.
func (n *Node) TermStartIndex() uint64 { return n.termStartIndex }

// LeaseUntil is the end of the lease a follower holds, and LeaderReady whether the leader that gave it said it was ready.
func (n *Node) LeaseUntil() float64 { return n.leaseUntil }
func (n *Node) LeaderReady() bool   { return n.leaderReady }

// RestoreLease puts back the lease and readiness a node had before a frame that was no news (a repeated or late heartbeat).
func (n *Node) RestoreLease(until float64, ready bool) { n.leaseUntil, n.leaderReady = until, ready }

// AnnouncedCommit is the commit index the leader announced with its lease.
func (n *Node) AnnouncedCommit() uint64 { return n.announcedCommit }

// AckSentAt is when the message a peer last acknowledged was sent; ok is false if it has acknowledged nothing in this term.
func (n *Node) AckSentAt(peer string) (float64, bool) {
	t, ok := n.ackSentAt[peer]
	return t, ok
}

// IsFresh: this node can prove it is current (DS-02 4.4).
func (n *Node) IsFresh(now float64) bool {
	if n.Role == Leader {
		return n.CommitIndex >= n.termStartIndex && n.majorityAcked(now, n.Cfg.StepdownMs)
	}
	return n.leaseUntil > now && n.leaderReady && n.LastApplied >= n.announcedCommit
}

func (n *Node) Regime(now float64) Regime {
	if n.IsFresh(now) {
		return Fresh
	}
	if n.HasLastCurrent && now-n.LastCurrent <= float64(n.Cfg.StaleWindowMs) {
		return Stale
	}
	return Expired
}

// --- events -----------------------------------------------------------------------------------------

func (n *Node) Tick(now float64) ([]Send, error) {
	return n.guard(func() []Send {
		var out []Send
		if !n.hasDeadline {
			n.resetElection(now)
		}
		if n.Role == Leader {
			if !n.majorityAcked(now, n.Cfg.QuorumMs()) {
				n.Role, n.LeaderID, n.hasLeaderContact = Follower, "", false
				n.resetElection(now)
			} else {
				if now >= n.nextHeartbeat {
					out = append(out, n.broadcast(now)...)
				}
				for _, peer := range n.snapOutPeers() {
					if m, ok := n.snapshotMessage(peer, now); ok {
						out = append(out, m)
					}
				}
			}
		} else if now >= n.electionDeadline {
			if n.Joining {
				n.resetElection(now) // it does not stand: its log may lack entries a majority acknowledged
			} else {
				out = append(out, n.startPrevote(now)...)
			}
		}
		if n.Role == Follower && n.LeaderID != "" && !n.heardLeader(now) {
			n.LeaderID = "" // nothing from it for the minimum election timeout: it says it does not know (DS-02 5.2)
		}
		if n.IsFresh(now) {
			n.LastCurrent, n.HasLastCurrent = now, true
			if n.Joining {
				n.finishJoining()
			}
		}
		return out
	})
}

// snapOutPeers lists the peers a snapshot is being sent to, in the order Python's dict keeps them: the order they were added.
func (n *Node) snapOutPeers() []string {
	peers := make([]string, 0, len(n.snapOut))
	for p := range n.snapOut {
		peers = append(peers, p)
	}
	sort.Slice(peers, func(i, j int) bool { return n.snapOrder[peers[i]] < n.snapOrder[peers[j]] })
	return peers
}

// Propose appends a command if this node is the leader. index is 0 when it is not.
func (n *Node) Propose(now float64, command []byte) (index uint64, out []Send, err error) {
	return n.ProposeMany(now, [][]byte{command})
}

// ProposeMany appends several commands in one write of the log and sends one message to each peer (group commit). index is the index of
// the first, 0 if this node is not the leader.
func (n *Node) ProposeMany(now float64, commands [][]byte) (index uint64, out []Send, err error) {
	out, err = n.guard(func() []Send {
		if n.Role != Leader || len(commands) == 0 {
			return nil
		}
		index = n.LastIndex() + 1
		entries := make([]Entry, len(commands))
		for i, c := range commands {
			entries[i] = Entry{n.Term, c}
		}
		n.appendEntries(entries)
		var sends []Send
		for _, p := range n.Peers {
			if m, ok := n.appendMessage(p, now); ok {
				sends = append(sends, m)
			}
		}
		n.advanceCommit()
		return sends
	})
	if err != nil {
		return 0, nil, err
	}
	return index, out, nil
}

func (n *Node) Receive(now float64, src string, msg any) ([]Send, error) {
	return n.guard(func() []Send {
		switch m := msg.(type) {
		case AppendEntries:
			return n.onAppend(now, src, m)
		case AppendReply:
			return n.onAppendReply(now, src, m)
		case InstallSnapshot:
			return n.onInstallSnapshot(now, src, m)
		case SnapshotReply:
			return n.onSnapshotReply(now, src, m)
		case PreVote:
			return n.onPrevote(now, src, m)
		case PreVoteReply:
			return n.onPrevoteReply(now, src, m)
		case RequestVote:
			return n.onRequestVote(now, src, m)
		case VoteReply:
			return n.onVoteReply(now, src, m)
		}
		return nil
	})
}

// --- elections --------------------------------------------------------------------------------------

func (n *Node) lastTerm() uint64 {
	t, _ := n.termAt(n.LastIndex())
	return t
}

func (n *Node) startPrevote(now float64) []Send {
	n.prevoteTerm, n.hasPrevote = n.Term+1, true
	n.prevotes = map[string]bool{n.ID: true}
	n.resetElection(now)
	if len(n.prevotes) >= n.Quorum {
		return n.startElection(now)
	}
	m := PreVote{n.prevoteTerm, n.ID, n.LastIndex(), n.lastTerm()}
	out := make([]Send, 0, len(n.Peers))
	for _, p := range n.Peers {
		out = append(out, Send{p, m})
	}
	return out
}

// finishJoining: a joining node that is fresh holds every entry the leader had committed. It may still have promised, before it lost its
// memory, a vote in the term it now sees: it takes that vote to be for the leader it follows.
func (n *Node) finishJoining() {
	n.Joining = false
	if n.VotedFor == "" && n.LeaderID != "" {
		n.VotedFor = n.LeaderID
		n.must(n.storage.SaveHardState(n.Term, n.VotedFor))
	}
}

func (n *Node) onPrevote(now float64, src string, m PreVote) []Send {
	if n.Joining || n.heardLeader(now) {
		return nil
	}
	granted := m.Term > n.Term && n.logOK(m.LastLogTerm, m.LastLogIndex)
	return []Send{{src, PreVoteReply{n.Term, m.Term, granted}}}
}

func (n *Node) onPrevoteReply(now float64, src string, m PreVoteReply) []Send {
	if m.Term > n.Term {
		n.becomeFollower(m.Term)
		return nil
	}
	if n.Role == Leader || !n.hasPrevote || m.ForTerm != n.prevoteTerm {
		return nil
	}
	if m.Granted {
		n.prevotes[src] = true
		if len(n.prevotes) >= n.Quorum {
			return n.startElection(now)
		}
	}
	return nil
}

func (n *Node) startElection(now float64) []Send {
	n.hasPrevote = false
	n.Term++
	n.VotedFor = n.ID
	n.must(n.storage.SaveHardState(n.Term, n.VotedFor))
	n.Role, n.LeaderID = Candidate, ""
	n.votes = map[string]bool{n.ID: true}
	n.resetElection(now)
	if len(n.votes) >= n.Quorum {
		return n.becomeLeader(now)
	}
	m := RequestVote{n.Term, n.ID, n.LastIndex(), n.lastTerm()}
	out := make([]Send, 0, len(n.Peers))
	for _, p := range n.Peers {
		out = append(out, Send{p, m})
	}
	return out
}

func (n *Node) onRequestVote(now float64, src string, m RequestVote) []Send {
	if n.Joining {
		return nil // it may have voted in this term before it lost its memory
	}
	if n.heardLeader(now) {
		return nil // ADR 0001 4.4: a healthy leader is not deposed by a vote request
	}
	if m.Term < n.Term {
		return []Send{{src, VoteReply{n.Term, false}}}
	}
	if m.Term > n.Term {
		n.becomeFollower(m.Term)
	}
	granted := (n.VotedFor == "" || n.VotedFor == m.Candidate) && n.logOK(m.LastLogTerm, m.LastLogIndex)
	if granted {
		n.VotedFor = m.Candidate
		n.must(n.storage.SaveHardState(n.Term, n.VotedFor)) // durable before the reply
		n.resetElection(now)
	}
	return []Send{{src, VoteReply{n.Term, granted}}}
}

func (n *Node) onVoteReply(now float64, src string, m VoteReply) []Send {
	if m.Term > n.Term {
		n.becomeFollower(m.Term)
		return nil
	}
	if n.Role == Candidate && m.Term == n.Term && m.Granted {
		n.votes[src] = true
		if len(n.votes) >= n.Quorum {
			return n.becomeLeader(now)
		}
	}
	return nil
}

func (n *Node) becomeLeader(now float64) []Send {
	n.Role, n.LeaderID = Leader, n.ID
	n.NextIndex, n.MatchIndex, n.ackSentAt = map[string]uint64{}, map[string]uint64{}, map[string]float64{}
	for _, p := range n.Peers {
		n.NextIndex[p], n.MatchIndex[p], n.ackSentAt[p] = n.LastIndex()+1, 0, now
	}
	n.termStartIndex = n.appendEntries([]Entry{{n.Term, nil}})
	n.advanceCommit()
	return n.broadcast(now)
}

// --- replication ------------------------------------------------------------------------------------

func (n *Node) appendEntries(entries []Entry) uint64 {
	first := n.LastIndex() + 1
	n.Log = append(n.Log, entries...)
	n.must(n.storage.ReplaceLogSuffix(first, entries)) // durable before anything is sent
	return n.LastIndex()
}

// appendMessage is what to send a peer: the entries after its NextIndex, or the snapshot if the leader no longer holds the entry it
// needs. ok is false if neither can be sent.
func (n *Node) appendMessage(peer string, now float64) (Send, bool) {
	prev := n.NextIndex[peer] - 1
	if prev == n.Base && !n.hasBaseTerm && n.snapshots != nil {
		if index, term, _, ok := n.snapshots.Latest(); ok && index == n.Base {
			n.BaseTerm, n.hasBaseTerm = term, true // a node restarted from disk learns the term of its base here
		}
	}
	if prev < n.Base || (prev == n.Base && !n.hasBaseTerm) {
		return n.snapshotMessage(peer, now)
	}
	n.dropSnapOut(peer)
	end := min(prev-n.Base+uint64(n.Cfg.MaxBatch), uint64(len(n.Log)))
	entries := append([]Entry{}, n.Log[prev-n.Base:end]...)
	ready := n.IsFresh(now)
	prevTerm, _ := n.termAt(prev)
	return Send{peer, AppendEntries{n.Term, n.ID, prev, prevTerm, entries, n.CommitIndex, ready, now}}, true
}

func (n *Node) broadcast(now float64) []Send {
	n.nextHeartbeat = now + float64(n.Cfg.HeartbeatMs)
	var out []Send
	for _, p := range n.Peers {
		if m, ok := n.appendMessage(p, now); ok {
			out = append(out, m)
		}
	}
	return out
}

// --- snapshots (DS-03 6.4) --------------------------------------------------------------------------

func (n *Node) dropSnapOut(peer string) {
	delete(n.snapOut, peer)
	delete(n.snapOrder, peer)
}

func (n *Node) snapshotMessage(peer string, now float64) (Send, bool) {
	if n.snapshots == nil {
		return Send{}, false
	}
	index, term, data, ok := n.snapshots.Latest()
	if !ok || index < n.Base {
		return Send{}, false // nothing to send: the peer waits
	}
	sending := n.snapOut[peer]
	if sending == nil || sending.index != index {
		if !n.snapshotSha.set || n.snapshotSha.index != index {
			sum := sha256.Sum256(data)
			n.snapshotSha.index, n.snapshotSha.sha, n.snapshotSha.set = index, hex.EncodeToString(sum[:]), true
		}
		sending = &snapSend{index: index, term: term, data: data, sha: n.snapshotSha.sha}
		if _, present := n.snapOut[peer]; !present {
			n.orderSeq++
			n.snapOrder[peer] = n.orderSeq
		}
		n.snapOut[peer] = sending
	}
	if now < sending.retryAt {
		return Send{}, false // it refused the last one: not again at once
	}
	offset := sending.offset
	if sending.hasSentOffset && sending.sentOffset == offset && now-sending.sentAt < float64(SnapshotRetryHeartbeats*n.Cfg.HeartbeatMs) {
		return Send{}, false // the chunk is on its way and its reply has not come
	}
	sending.sentOffset, sending.hasSentOffset, sending.sentAt = offset, true, now
	end := min(offset+uint64(n.Cfg.SnapshotChunk), uint64(len(data)))
	if offset > end {
		offset = end
	}
	chunk := data[offset:end]
	return Send{peer, InstallSnapshot{n.Term, n.ID, index, term, uint64(len(data)), sending.sha, sending.offset, chunk,
		sending.offset+uint64(len(chunk)) >= uint64(len(data))}}, true
}

func (n *Node) onSnapshotReply(now float64, src string, m SnapshotReply) []Send {
	if m.Term > n.Term {
		n.becomeFollower(m.Term)
		return nil
	}
	sending := n.snapOut[src]
	if n.Role != Leader || m.Term < n.Term || sending == nil || sending.index != m.Index {
		return nil
	}
	sending.hasSentOffset = false // an answer came: the next chunk may go at once
	if !m.OK {
		sending.offset = 0
		sending.refused++
		wait := float64(SnapshotRefusedHeartbeats*n.Cfg.HeartbeatMs) * float64(int64(1)<<min(sending.refused-1, 5))
		sending.retryAt = now + wait
		return nil
	}
	sending.refused = 0
	sending.offset = min(m.NextOffset, uint64(len(sending.data)))
	if sending.offset >= uint64(len(sending.data)) { // all of it arrived and was installed
		n.MatchIndex[src] = max(n.MatchIndex[src], m.Index)
		n.NextIndex[src] = max(n.NextIndex[src], m.Index+1)
		n.dropSnapOut(src)
	}
	if reply, ok := n.appendMessage(src, now); ok {
		return []Send{reply}
	}
	return nil
}

func (n *Node) onInstallSnapshot(now float64, src string, m InstallSnapshot) []Send {
	if m.Term < n.Term {
		return []Send{{src, SnapshotReply{n.Term, m.Index, 0, false}}}
	}
	if m.Term > n.Term || n.Role != Follower {
		n.becomeFollower(m.Term)
	}
	n.LeaderID = m.Leader
	n.lastLeaderContact, n.hasLeaderContact = now, true
	n.resetElection(now)
	n.hasPrevote = false
	// A log that already holds the entry the snapshot ends with, in the same term, holds everything before it (log matching).
	if m.Index <= n.LastApplied || (m.Index > n.Base && m.Index <= n.LastIndex() && n.mustTermAt(m.Index) == m.SnapTerm) {
		n.snapIn = nil
		if m.Index > n.CommitIndex {
			n.CommitIndex = m.Index
			n.applyCommitted()
		}
		return []Send{{src, SnapshotReply{n.Term, m.Index, m.Total, true}}}
	}
	incoming := n.snapIn
	if incoming == nil || incoming.index != m.Index || incoming.sha != m.SHA256 {
		if m.Offset != 0 {
			return []Send{{src, SnapshotReply{n.Term, m.Index, 0, true}}} // a chunk of one I do not hold: from the start
		}
		incoming = &snapIn{index: m.Index, sha: m.SHA256, total: m.Total}
		n.snapIn = incoming
	}
	if m.Offset != uint64(len(incoming.buffer)) {
		return []Send{{src, SnapshotReply{n.Term, m.Index, uint64(len(incoming.buffer)), true}}} // not the chunk I wait for
	}
	if uint64(len(incoming.buffer))+uint64(len(m.Data)) > incoming.total { // more than the leader said it would send: start again
		n.snapIn = nil
		return []Send{{src, SnapshotReply{n.Term, m.Index, 0, false}}}
	}
	incoming.buffer = append(incoming.buffer, m.Data...)
	if !m.Done {
		return []Send{{src, SnapshotReply{n.Term, m.Index, uint64(len(incoming.buffer)), true}}}
	}
	data := incoming.buffer
	n.snapIn = nil
	sum := sha256.Sum256(data)
	if uint64(len(data)) != incoming.total || hex.EncodeToString(sum[:]) != incoming.sha {
		return []Send{{src, SnapshotReply{n.Term, m.Index, 0, false}}}
	}
	if n.snapshots == nil || !n.snapshots.Install(m.Index, m.SnapTerm, data) {
		return []Send{{src, SnapshotReply{n.Term, m.Index, 0, false}}}
	}
	n.Log = nil // the snapshot replaces the log
	n.Base, n.BaseTerm, n.hasBaseTerm = m.Index, m.SnapTerm, true
	n.CommitIndex, n.LastApplied = m.Index, m.Index
	n.announcedCommit = max(n.announcedCommit, m.Index)
	return []Send{{src, SnapshotReply{n.Term, m.Index, m.Total, true}}}
}

func (n *Node) mustTermAt(index uint64) uint64 {
	t, _ := n.termAt(index)
	return t
}

func (n *Node) onAppend(now float64, src string, m AppendEntries) []Send {
	if m.Term < n.Term {
		return []Send{{src, AppendReply{n.Term, false, 0, m.SentAt, 0}}}
	}
	if m.Term > n.Term || n.Role != Follower {
		n.becomeFollower(m.Term)
	}
	n.LeaderID = m.Leader
	n.lastLeaderContact, n.hasLeaderContact = now, true
	n.resetElection(now)
	n.hasPrevote = false

	last := n.LastIndex()
	if m.PrevIndex > last {
		return []Send{{src, AppendReply{n.Term, false, 0, m.SentAt, last + 1}}}
	}
	// Below Base the entries are committed and compacted: they agree with the leader's (log matching).
	if m.PrevIndex >= n.Base {
		known, isKnown := n.termAt(m.PrevIndex)
		if m.PrevIndex > 0 && isKnown && known != m.PrevTerm {
			first := m.PrevIndex
			for first > n.Base+1 && n.mustTermAt(first-1) == known {
				first--
			}
			return []Send{{src, AppendReply{n.Term, false, 0, m.SentAt, first}}}
		}
	}

	for k, e := range m.Entries {
		index := m.PrevIndex + 1 + uint64(k)
		if index <= n.Base {
			continue // compacted, so committed and the same
		}
		if index <= n.LastIndex() {
			if n.mustTermAt(index) == e.Term {
				continue
			}
			n.check(index > n.CommitIndex, "a committed entry would be overwritten")
			n.Log = n.Log[:index-n.Base-1]
		}
		n.appendEntries(append([]Entry{}, m.Entries[k:]...))
		break
	}

	verified := m.PrevIndex + uint64(len(m.Entries))
	n.announcedCommit = max(n.announcedCommit, m.Commit)
	n.leaderReady = m.Ready
	n.leaseUntil = max(n.leaseUntil, now+float64(n.Cfg.LeaseMs))
	if newCommit := min(m.Commit, verified); newCommit > n.CommitIndex {
		n.CommitIndex = newCommit
		n.applyCommitted()
	}
	return []Send{{src, AppendReply{n.Term, true, verified, m.SentAt, 0}}}
}

func (n *Node) onAppendReply(now float64, src string, m AppendReply) []Send {
	if m.Term > n.Term {
		n.becomeFollower(m.Term)
		return nil
	}
	if n.Role != Leader || m.Term < n.Term {
		return nil
	}
	n.ackSentAt[src] = max(n.ackOf(src), m.SentAt)
	if m.Success {
		n.MatchIndex[src] = max(n.MatchIndex[src], m.MatchIndex)
		n.NextIndex[src] = max(n.NextIndex[src], n.MatchIndex[src]+1)
		n.advanceCommit()
		if n.NextIndex[src] <= n.LastIndex() {
			if more, ok := n.appendMessage(src, now); ok {
				return []Send{more}
			}
		}
		return nil
	}
	next := n.NextIndex[src]
	if next > 0 {
		next--
	}
	n.NextIndex[src] = max(1, min(m.Hint, next))
	if retry, ok := n.appendMessage(src, now); ok {
		return []Send{retry}
	}
	return nil
}

func (n *Node) advanceCommit() {
	for index := n.LastIndex(); index > n.CommitIndex; index-- {
		if n.entry(index).Term != n.Term {
			break // only entries of the current term are counted (Raft 5.4.2)
		}
		replicas := 1
		for _, p := range n.Peers {
			if n.MatchIndex[p] >= index {
				replicas++
			}
		}
		if replicas >= n.Quorum {
			n.CommitIndex = index
			n.applyCommitted()
			break
		}
	}
}
