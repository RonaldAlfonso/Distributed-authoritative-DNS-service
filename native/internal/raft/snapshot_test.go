package raft

// The tests of tests/test_raft_snapshot.py: compaction and InstallSnapshot (DS-03 6.4), with the nodes driven by hand.

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"reflect"
	"testing"
)

func snapCfg() Config {
	return Config{HeartbeatMs: 10, ElectionMinMs: 100, ElectionMaxMs: 200, LeaseMs: 30, StepdownMs: 30, StaleWindowMs: 30000, MaxBatch: 64,
		SnapshotChunk: 8}
}

// memStore keeps what a node stores in memory.
type memStore struct {
	term uint64
	vote string
	log  []Entry
}

func (s *memStore) SaveHardState(term uint64, votedFor string) error {
	s.term, s.vote = term, votedFor
	return nil
}

func (s *memStore) ReplaceLogSuffix(from uint64, entries []Entry) error {
	s.log = append(s.log[:min(from-1, uint64(len(s.log)))], entries...) // like del log[from-1:] in Python: a short log is kept whole
	return nil
}

type installed struct {
	index, term uint64
	data        []byte
}

// fakeSnapshots is the port of a node: the newest snapshot it holds, and what installing one does.
type fakeSnapshots struct {
	held      *installed
	accept    bool
	installed []installed
}

func (f *fakeSnapshots) Latest() (uint64, uint64, []byte, bool) {
	if f.held == nil {
		return 0, 0, nil, false
	}
	return f.held.index, f.held.term, f.held.data, true
}

func (f *fakeSnapshots) Install(index, term uint64, data []byte) bool {
	f.installed = append(f.installed, installed{index, term, append([]byte{}, data...)})
	if f.accept {
		f.held = &installed{index, term, data}
	}
	return f.accept
}

func lowest(lo, _ int64) int64 { return lo }

func ignore(uint64, Entry) {}

func entries(term uint64, count int) []Entry {
	out := make([]Entry, count)
	for i := range out {
		out[i] = Entry{term, []byte("x")}
	}
	return out
}

func mustNew(t *testing.T, id, peer string, store *memStore, apply func(uint64, Entry), restored Restored, snaps Snapshots) *Node {
	t.Helper()
	n, err := New(id, []string{peer}, snapCfg(), store, lowest, apply, restored, snaps, false)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// leaderWith is a leader whose log holds count entries after base, with the snapshot held (nil for none).
func leaderWith(t *testing.T, base uint64, count int, held *installed) *Node {
	const term = 1
	log := make([]Entry, count)
	for i := range log {
		log[i] = Entry{term, []byte(fmt.Sprintf("e%d", base+1+uint64(i)))}
	}
	restored := Restored{Term: term, Log: log, Applied: base + uint64(count), Base: base, BaseTerm: term, HasBaseTerm: count == 0}
	n := mustNew(t, "L", "F", &memStore{}, ignore, restored, &fakeSnapshots{held: held, accept: true})
	n.Role, n.LeaderID, n.Term = Leader, "L", term
	n.NextIndex, n.MatchIndex, n.ackSentAt, n.termStartIndex = map[string]uint64{"F": 1}, map[string]uint64{"F": 0}, map[string]float64{"F": 0}, 0
	return n
}

func follower(t *testing.T, log []Entry, applied uint64, accept bool) (*Node, *[]uint64) {
	var got []uint64
	n := mustNew(t, "F", "L", &memStore{}, func(i uint64, _ Entry) { got = append(got, i) }, Restored{Term: 1, Log: log, Applied: applied},
		&fakeSnapshots{accept: accept})
	return n, &got
}

func receive(t *testing.T, n *Node, now float64, src string, msg any) []Send {
	t.Helper()
	out, err := n.Receive(now, src, msg)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func tick(t *testing.T, n *Node, now float64) []Send {
	t.Helper()
	out, err := n.Tick(now)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// exchange passes messages between the two until nothing is left to send, and returns every message sent.
func exchange(t *testing.T, leader, node *Node, first Send, limit int) []any {
	var sent []any
	type hop struct {
		src string
		msg Send
	}
	queue := []hop{{"L", first}}
	for step := 0; len(queue) > 0 && step < limit; step++ {
		h := queue[0]
		queue = queue[1:]
		sent = append(sent, h.msg.Msg)
		receiver := node
		if h.msg.To == "L" {
			receiver = leader
		}
		for _, reply := range receive(t, receiver, 0, h.src, h.msg.Msg) {
			queue = append(queue, hop{receiver.ID, reply})
		}
	}
	return sent
}

func typeNames(msgs []any) []string {
	out := make([]string, len(msgs))
	for i, m := range msgs {
		out[i] = reflect.TypeOf(m).Name()
	}
	return out
}

func sha(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// panicsWithFailure says whether fn stopped on a broken invariant.
func panicsWithFailure(fn func()) (failed bool) {
	defer func() {
		_, failed = recover().(failure)
	}()
	fn()
	return false
}

func equal(t *testing.T, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

// --- compaction -------------------------------------------------------------------------------------

func compactable(t *testing.T) *Node {
	log := append(entries(1, 6), entries(2, 4)...)
	return mustNew(t, "L", "F", &memStore{}, ignore, Restored{Term: 1, Log: log, Applied: 8}, nil)
}

func TestOnlyAppliedEntriesAreDroppedAndTheTermOfTheLastOneIsKept(t *testing.T) {
	n := compactable(t)
	n.Compact(20) // asked for more than is applied: it stops at the applied entry
	equal(t, []uint64{n.Base, n.BaseTerm, uint64(len(n.Log)), n.LastIndex()}, []uint64{8, 2, 2, 10})
	n.Compact(4) // already past it: nothing
	equal(t, n.Base, uint64(8))
}

func TestTheLogIsReadByAbsoluteIndexAfterACompaction(t *testing.T) {
	n := compactable(t)
	n.Compact(5)
	equal(t, []uint64{n.Base, n.BaseTerm, n.mustTermAt(5), n.mustTermAt(6), n.mustTermAt(7), n.LastIndex()}, []uint64{5, 1, 1, 1, 2, 10})
	if !panicsWithFailure(func() { n.TermAt(3) }) {
		t.Fatal("the term of a compacted entry was read")
	}
}

func TestAnElectionAfterEverythingWasCompactedUsesTheTermOfTheSnapshot(t *testing.T) {
	n := mustNew(t, "F", "L", &memStore{}, ignore, Restored{Term: 3, Applied: 7, Base: 7, BaseTerm: 2, HasBaseTerm: true}, nil)
	equal(t, []uint64{n.LastIndex(), n.mustTermAt(7)}, []uint64{7, 2})
	if !n.logOK(2, 7) || n.logOK(2, 6) {
		t.Fatal("the log of a candidate is judged against the term of the snapshot")
	}
}

func TestALogWithNothingAndNoTermForItsBaseIsRefused(t *testing.T) {
	if _, err := New("F", []string{"L"}, snapCfg(), &memStore{}, lowest, ignore, Restored{Term: 1, Applied: 7, Base: 7}, nil, false); err == nil {
		t.Fatal("accepted")
	}
}

// --- appending after a compaction -------------------------------------------------------------------

func TestAFollowerWithACompactedLogTakesEntriesAndSkipsTheOnesItHasDropped(t *testing.T) {
	n, applied := follower(t, entries(1, 6), 6, true)
	n.Compact(4)
	// entries 3 to 8, of which 3 and 4 are dropped here
	reply := receive(t, n, 0, "L", AppendEntries{1, "L", 2, 1, entries(1, 6), 8, true, 0})[0].Msg.(AppendReply)
	equal(t, []any{reply.Success, reply.MatchIndex, n.LastIndex(), n.CommitIndex}, []any{true, uint64(8), uint64(8), uint64(8)})
	equal(t, (*applied)[len(*applied)-2:], []uint64{7, 8})
}

func TestAConflictIsSearchedOnlyDownToTheFirstEntryHeld(t *testing.T) {
	n, _ := follower(t, append(entries(1, 4), entries(2, 4)...), 2, true)
	n.Compact(2)
	// entry 7 has term 2 here, the leader says 3
	reply := receive(t, n, 0, "L", AppendEntries{3, "L", 7, 3, nil, 2, true, 0})[0].Msg.(AppendReply)
	equal(t, []any{reply.Success, reply.Hint}, []any{false, uint64(5)}) // entries 5 to 8 are term 2: the hint is where that run starts
}

func TestAConflictRunThatReachesTheBaseStopsAtTheFirstEntryHeld(t *testing.T) {
	// every entry held is term 2 and so is the base: the search for where the run starts must not read below the log
	n, _ := follower(t, entries(2, 8), 4, true)
	n.Compact(4)
	reply := receive(t, n, 0, "L", AppendEntries{3, "L", 7, 3, nil, 4, true, 0})[0].Msg.(AppendReply)
	equal(t, []any{reply.Success, reply.Hint}, []any{false, uint64(5)})
	if n.Err() != nil {
		t.Fatal(n.Err())
	}
}

// --- sending a snapshot -----------------------------------------------------------------------------

var snapData = []byte("0123456789abcdefghij") // three chunks of 8, 8 and 4

func message(t *testing.T, n *Node, now float64) any {
	t.Helper()
	m, ok := n.appendMessage("F", now)
	if !ok {
		t.Fatal("nothing to send")
	}
	return m.Msg
}

func TestAFollowerThatNeedsADroppedEntryIsSentTheSnapshotInChunks(t *testing.T) {
	n := leaderWith(t, 10, 5, &installed{10, 1, snapData})
	sent := message(t, n, 0).(InstallSnapshot)
	equal(t, sent, InstallSnapshot{1, "L", 10, 1, 20, sha(snapData), 0, snapData[:8], false})
}

func TestAFollowerThatNeedsNothingDroppedIsSentEntries(t *testing.T) {
	n := leaderWith(t, 10, 5, &installed{10, 1, []byte("s")})
	n.NextIndex["F"] = 12
	m := message(t, n, 0).(AppendEntries)
	equal(t, []uint64{m.PrevIndex, m.PrevTerm, uint64(len(m.Entries))}, []uint64{11, 1, 4})
}

func TestTheEntryRightAfterTheBaseNeedsTheTermOfTheBase(t *testing.T) {
	known := leaderWith(t, 0, 15, &installed{10, 1, []byte("s")})
	known.LastApplied = 15
	known.Compact(10) // it dropped them itself and knows the term of entry 10
	known.NextIndex["F"] = 11
	if _, ok := message(t, known, 0).(AppendEntries); !ok {
		t.Fatal("a leader that knows the term of its base sends entries")
	}
	snaps := &fakeSnapshots{held: &installed{12, 1, []byte("s")}, accept: true}
	lost := mustNew(t, "L", "F", &memStore{}, ignore, Restored{Term: 1, Log: entries(1, 3), Applied: 13, Base: 10}, snaps)
	lost.Role, lost.NextIndex = Leader, map[string]uint64{"F": 11}
	if _, ok := message(t, lost, 0).(InstallSnapshot); !ok {
		t.Fatal("restarted from disk, the term of entry 10 is not known: the snapshot goes")
	}
	snaps.held = &installed{10, 4, []byte("s")} // a snapshot that ends at the base says it
	if _, ok := message(t, lost, 0).(AppendEntries); !ok {
		t.Fatal("the snapshot at the base gives its term")
	}
	equal(t, lost.BaseTerm, uint64(4))
}

func TestWithNoSnapshotToSendNothingIsSent(t *testing.T) {
	n := leaderWith(t, 10, 5, nil)
	if _, ok := n.appendMessage("F", 0); ok {
		t.Fatal("something was sent")
	}
	_, out, err := n.Propose(0, []byte("x")) // and a proposal does not fail for it
	if err != nil || len(out) != 0 {
		t.Fatal(out, err)
	}
}

// --- installing a snapshot --------------------------------------------------------------------------

func pair(t *testing.T, accept bool, followerLog []Entry) (*Node, *Node, *[]uint64) {
	leader := leaderWith(t, 10, 5, &installed{10, 1, snapData})
	node, applied := follower(t, followerLog, 0, accept)
	return leader, node, applied
}

func first(t *testing.T, leader *Node) Send {
	m, ok := leader.appendMessage("F", 0)
	if !ok {
		t.Fatal("nothing to send")
	}
	return m
}

func TestTheWholeSnapshotIsInstalledAndTheLeaderGoesOnWithEntries(t *testing.T) {
	leader, node, _ := pair(t, true, nil)
	sent := exchange(t, leader, node, first(t, leader), 50)
	equal(t, typeNames(sent), []string{"InstallSnapshot", "SnapshotReply", "InstallSnapshot", "SnapshotReply", "InstallSnapshot", "SnapshotReply",
		"AppendEntries", "AppendReply"})
	equal(t, node.snapshots.(*fakeSnapshots).installed, []installed{{10, 1, snapData}})
	// then the five entries after it
	equal(t, []uint64{node.Base, node.BaseTerm, node.CommitIndex, node.LastApplied, uint64(len(node.Log)), node.LastIndex()},
		[]uint64{10, 1, 15, 15, 5, 15})
	equal(t, []uint64{leader.MatchIndex["F"], leader.NextIndex["F"], uint64(len(leader.snapOut))}, []uint64{15, 16, 0})
}

func TestAChunkThatIsLostIsSentAgainFromWhereTheFollowerIs(t *testing.T) {
	leader, node, _ := pair(t, true, nil)
	replies := receive(t, node, 0, "L", first(t, leader).Msg)
	lost := receive(t, leader, 0, "F", replies[0].Msg) // the answer to the first chunk reaches the leader, which sends the second
	equal(t, lost[0].Msg.(InstallSnapshot).Offset, uint64(8))
	// the second chunk never arrives. Within the wait for its reply (a heartbeat) the leader does not send it again
	if out := leader.broadcast(1); len(out) != 0 {
		t.Fatal(out)
	}
	// when the reply is late enough to be lost, the current chunk is sent again, from the tick at which it falls due
	again := tick(t, leader, 10)[0].Msg.(InstallSnapshot)
	equal(t, []any{again.Offset, again.Data}, []any{uint64(8), snapData[8:16]})
}

func TestAChunkWhoseReplyIsAwaitedIsNotSentAgainByTheHeartbeat(t *testing.T) {
	leader, _, _ := pair(t, true, nil)
	first(t, leader)
	if out := leader.broadcast(5); len(out) != 0 {
		t.Fatal("the first chunk is on its way and its reply has not come", out)
	}
	equal(t, tick(t, leader, 10)[0].Msg.(InstallSnapshot).Offset, uint64(0)) // a heartbeat later it is repeated
}

func TestARepeatedChunkChangesNothingAndOneThatSkipsAheadAsksForTheRightOne(t *testing.T) {
	leader, node, _ := pair(t, true, nil)
	m := first(t, leader).Msg.(InstallSnapshot)
	receive(t, node, 0, "L", m)
	again := receive(t, node, 0, "L", m)[0].Msg.(SnapshotReply)
	equal(t, []any{again.NextOffset, again.OK}, []any{uint64(8), true})
	ahead := InstallSnapshot{1, "L", 10, 1, 20, m.SHA256, 16, snapData[16:], true}
	reply := receive(t, node, 0, "L", ahead)[0].Msg.(SnapshotReply)
	equal(t, []any{reply.NextOffset, reply.OK, len(node.snapshots.(*fakeSnapshots).installed)}, []any{uint64(8), true, 0})
}

func TestAChunkOfASnapshotItNeverBeganAsksForTheStart(t *testing.T) {
	_, node, _ := pair(t, true, nil)
	stray := InstallSnapshot{1, "L", 10, 1, 20, sha(snapData), 8, snapData[8:16], false}
	reply := receive(t, node, 0, "L", stray)[0].Msg.(SnapshotReply)
	equal(t, []any{reply.NextOffset, reply.OK}, []any{uint64(0), true})
}

func TestChunksBeyondTheTotalTheLeaderAnnouncedAreRefusedAndTheBufferIsDropped(t *testing.T) {
	// The buffer of a snapshot being received never grows past the size the leader announced: chunks that never say Done cannot make it
	// grow without limit.
	_, node, _ := pair(t, true, nil)
	receive(t, node, 0, "L", InstallSnapshot{1, "L", 10, 1, 20, sha(snapData), 0, snapData[:16], false})
	reply := receive(t, node, 0, "L", InstallSnapshot{1, "L", 10, 1, 20, sha(snapData), 16, snapData[:16], false})[0].Msg.(SnapshotReply)
	equal(t, []any{reply.OK, reply.NextOffset, node.snapIn == nil}, []any{false, uint64(0), true})
}

func TestBytesThatDoNotHashToTheDigestAreRefusedAndNothingIsInstalled(t *testing.T) {
	_, node, _ := pair(t, true, nil)
	broken := []byte("0123456789abcdefghiX")
	var replies []Send
	for _, offset := range []uint64{0, 8, 16} {
		chunk := broken[offset:min(offset+8, 20)]
		replies = receive(t, node, 0, "L", InstallSnapshot{1, "L", 10, 1, 20, sha(snapData), offset, chunk, offset+uint64(len(chunk)) >= 20})
	}
	r := replies[0].Msg.(SnapshotReply)
	equal(t, []any{r.OK, r.NextOffset, len(node.snapshots.(*fakeSnapshots).installed), node.Base}, []any{false, uint64(0), 0, uint64(0)})
}

func TestASnapshotTheNodeWillNotInstallIsAnsweredNotOKAndTheLeaderStartsAgain(t *testing.T) {
	leader, node, _ := pair(t, false, nil)
	sent := exchange(t, leader, node, first(t, leader), 12)
	// it keeps trying from the start, not forever in one exchange
	equal(t, []any{node.Base, leader.snapOut["F"].offset <= 8}, []any{uint64(0), true})
	refused := false
	for _, m := range sent {
		if r, ok := m.(SnapshotReply); ok && !r.OK {
			refused = true
		}
	}
	if !refused {
		t.Fatal("no refusal was sent")
	}
}

// A follower that cannot install a snapshot refuses it again every time it is sent: sent at once, each refusal brought the next copy at the
// speed of the network, for ever.
func TestARefusalIsNotAnsweredWithTheSameSnapshotAtOnceAndTheWaitDoubles(t *testing.T) {
	leader, _, _ := pair(t, false, nil)
	m := first(t, leader).Msg.(InstallSnapshot)
	refusal := SnapshotReply{1, 10, 0, false}
	if out := receive(t, leader, 1, "F", refusal); len(out) != 0 {
		t.Fatal("nothing goes back at once", out)
	}
	if out := tick(t, leader, 50); len(out) != 0 {
		t.Fatal("nor at the heartbeat", out)
	}
	wait := float64(SnapshotRefusedHeartbeats * snapCfg().HeartbeatMs)
	if _, ok := leader.appendMessage("F", 1+wait-1); ok {
		t.Fatal("sent before the wait")
	}
	again, ok := leader.appendMessage("F", 1+wait)
	if !ok {
		t.Fatal("after the wait it is sent again, from the start")
	}
	equal(t, []uint64{again.Msg.(InstallSnapshot).Index, again.Msg.(InstallSnapshot).Offset}, []uint64{m.Index, 0})
	later := 1 + wait
	if out := receive(t, leader, later, "F", refusal); len(out) != 0 {
		t.Fatal(out)
	}
	if _, ok := leader.appendMessage("F", later+2*wait-1); ok {
		t.Fatal("the second wait is twice the first")
	}
	if _, ok := leader.appendMessage("F", later+2*wait); !ok {
		t.Fatal("not sent after the second wait")
	}
	for k := 0; k < 10; k++ { // the wait stops growing
		receive(t, leader, later, "F", refusal)
	}
	equal(t, leader.snapOut["F"].retryAt-later, 32*wait)
}

func TestASnapshotThatGoesWellAfterARefusalStartsTheCountAgain(t *testing.T) {
	leader, _, _ := pair(t, true, nil)
	leader.appendMessage("F", 0)
	receive(t, leader, 1, "F", SnapshotReply{1, 10, 0, false})
	equal(t, leader.snapOut["F"].refused, 1)
	leader.appendMessage("F", 1000)
	receive(t, leader, 1001, "F", SnapshotReply{1, 10, 8, true})
	equal(t, leader.snapOut["F"].refused, 0)
}

func TestANodeThatHoldsTheLastEntryInTheSameTermNeedsNoInstall(t *testing.T) {
	leader, node, applied := pair(t, true, entries(1, 12))
	exchange(t, leader, node, first(t, leader), 50)
	has10 := false
	for _, i := range *applied {
		has10 = has10 || i == 10
	}
	// the entries up to 10 are committed: it applies them from its own log
	equal(t, []any{len(node.snapshots.(*fakeSnapshots).installed), node.Base, has10}, []any{0, uint64(0), true})
}

func TestAnOlderLeaderIsRefusedAndANewerTermIsFollowed(t *testing.T) {
	leader, node, _ := pair(t, true, nil)
	node.Term = 5
	reply := receive(t, node, 0, "L", first(t, leader).Msg)[0].Msg.(SnapshotReply)
	equal(t, []any{reply.OK, reply.Term}, []any{false, uint64(5)})
	node.Role = Leader
	receive(t, node, 0, "L", InstallSnapshot{7, "L", 10, 1, 20, sha(snapData), 0, snapData[:8], false})
	equal(t, []any{node.Role, node.Term, node.LeaderID}, []any{Follower, uint64(7), "L"})
}

func TestAReplyForASnapshotTheLeaderIsNotSendingIsIgnored(t *testing.T) {
	leader := leaderWith(t, 10, 5, &installed{10, 1, snapData})
	if out := receive(t, leader, 0, "F", SnapshotReply{1, 10, 8, true}); len(out) != 0 {
		t.Fatal(out)
	}
	leader.appendMessage("F", 0)
	if out := receive(t, leader, 0, "F", SnapshotReply{1, 99, 8, true}); len(out) != 0 { // another index
		t.Fatal(out)
	}
	if out := receive(t, leader, 0, "F", SnapshotReply{0, 10, 8, true}); len(out) != 0 { // an old term
		t.Fatal(out)
	}
	if !bytes.Equal(leader.snapOut["F"].data, snapData) {
		t.Fatal("the snapshot being sent changed")
	}
}
