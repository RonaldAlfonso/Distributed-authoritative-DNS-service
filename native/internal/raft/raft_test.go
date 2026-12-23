package raft

// The tests of tests/test_raft.py, on the Go core.

import (
	"errors"
	"os"
	"strconv"
	"strings"
	"testing"
)

func seeds() int {
	if n, err := strconv.Atoi(os.Getenv("P18_SEEDS")); err == nil && n > 0 {
		return n
	}
	return 20
}

func settle(t *testing.T, sim *Sim, ms float64) string {
	t.Helper()
	sim.runFor(ms, nil)
	leaders := sim.leaders()
	if len(leaders) != 1 {
		t.Fatalf("expected one leader, got %v", leaders)
	}
	return leaders[0]
}

func noViolations(t *testing.T, sim *Sim) {
	t.Helper()
	if len(sim.violations) > 0 {
		t.Fatal(sim.violations)
	}
}

// --- scenarios --------------------------------------------------------------------------------------

func TestALeaderIsElectedAndWritesCommitEverywhere(t *testing.T) {
	sim := NewSim(3, 7, defaultSimOptions())
	leader := settle(t, sim, 3000)
	for i := 0; i < 5; i++ {
		sim.propose(leader)
		sim.runFor(150, nil)
	}
	sim.runFor(500, nil)
	noViolations(t, sim)
	for _, id := range sim.ids {
		if sim.nodes[id].LastApplied != 6 { // the no-op of the term and five commands
			t.Fatalf("%s applied %d", id, sim.nodes[id].LastApplied)
		}
		if sim.nodes[id].Regime(sim.local(id)) != Fresh {
			t.Fatalf("%s is not fresh", id)
		}
	}
}

func TestCommittedEntriesSurviveALeaderCrash(t *testing.T) {
	sim := NewSim(3, 11, defaultSimOptions())
	leader := settle(t, sim, 3000)
	for i := 0; i < 4; i++ {
		sim.propose(leader)
		sim.runFor(100, nil)
	}
	sim.runFor(300, nil)
	before := map[uint64]Entry{}
	for k, v := range sim.committed {
		before[k] = v
	}
	sim.crash(leader)
	sim.runFor(6000, nil)
	leaders := sim.leaders()
	if len(leaders) != 1 || leaders[0] == leader {
		t.Fatalf("leaders %v after the crash of %s", leaders, leader)
	}
	for index, e := range before {
		if !sim.nodes[leaders[0]].Log[index-1].Equal(e) {
			t.Fatalf("committed entry %d lost", index)
		}
	}
	sim.propose(leaders[0])
	sim.runFor(500, nil)
	sim.restart(leader)
	sim.runFor(3000, nil)
	for _, id := range sim.ids {
		if sim.nodes[id].LastApplied != sim.maxCommit {
			t.Fatalf("%s applied %d of %d", id, sim.nodes[id].LastApplied, sim.maxCommit)
		}
	}
	noViolations(t, sim)
}

func TestACutOffFollowerGoesStaleThenExpiredAndDoesNotDisturbTheLeader(t *testing.T) {
	o := defaultSimOptions()
	o.cfg.StaleWindowMs = 3000
	sim := NewSim(3, 5, o)
	leader := settle(t, sim, 3000)
	term := sim.nodes[leader].Term
	var lonely string
	var rest []string
	for _, id := range sim.ids {
		if id != leader && lonely == "" {
			lonely = id
		} else {
			rest = append(rest, id)
		}
	}
	sim.partition([][]string{{lonely}, rest})
	sim.runFor(800, nil)
	node := sim.nodes[lonely]
	if r := node.Regime(sim.local(lonely)); r != Stale {
		t.Fatal(r)
	}
	sim.runFor(4000, nil)
	if r := node.Regime(sim.local(lonely)); r != Expired {
		t.Fatal(r)
	}
	if node.Term != term {
		t.Fatal("Pre-Vote: a cut-off node must not raise the term")
	}
	sim.partition(nil)
	sim.runFor(3000, nil)
	if l := sim.leaders(); len(l) != 1 || l[0] != leader || sim.nodes[leader].Term != term {
		t.Fatal("the leader was deposed on the return:", l)
	}
	if r := node.Regime(sim.local(lonely)); r != Fresh {
		t.Fatal(r)
	}
	noViolations(t, sim)
}

func TestADeposedLeaderStopsBeingFreshAndLosesItsUncommittedEntries(t *testing.T) {
	sim := NewSim(5, 3, defaultSimOptions())
	leader := settle(t, sim, 3000)
	sim.propose(leader)
	sim.runFor(300, nil)
	var follower string
	var others []string
	for _, id := range sim.ids {
		if id == leader {
			continue
		}
		if follower == "" {
			follower = id
		} else {
			others = append(others, id)
		}
	}
	sim.partition([][]string{{leader, follower}, others})
	if sim.propose(leader) == 0 {
		t.Fatal("the leader takes an entry it can never commit")
	}
	sim.runFor(600, nil)
	if sim.nodes[leader].Regime(sim.local(leader)) == Fresh || sim.nodes[follower].Regime(sim.local(follower)) == Fresh {
		t.Fatal("the minority side is fresh")
	}
	sim.runFor(4000, nil)
	var majority []string
	for _, id := range sim.leaders() {
		if id != leader && id != follower {
			majority = append(majority, id)
		}
	}
	if len(majority) != 1 {
		t.Fatal(majority)
	}
	sim.propose(majority[0])
	sim.runFor(500, nil)
	sim.partition(nil)
	sim.runFor(4000, nil)
	for _, id := range sim.ids {
		if sim.nodes[id].LastApplied != sim.maxCommit {
			t.Fatalf("%s applied %d of %d", id, sim.nodes[id].LastApplied, sim.maxCommit)
		}
	}
	if !sameLog(sim.logOf(leader), sim.logOf(majority[0])) {
		t.Fatal("the stranded entry was not replaced")
	}
	noViolations(t, sim)
}

// --- the restored state -----------------------------------------------------------------------------

type nullStorage struct{}

func (nullStorage) SaveHardState(uint64, string) error     { return nil }
func (nullStorage) ReplaceLogSuffix(uint64, []Entry) error { return nil }

func low(lo, hi int64) int64  { return lo }
func high(lo, hi int64) int64 { return hi }

var restoredLog = []Entry{{1, nil}, {1, []byte(`{"c":1}`)}, {2, nil}, {2, []byte(`{"c":2}`)}}

func restoredNode(t *testing.T, r Restored, applied *[]uint64) *Node {
	t.Helper()
	n, err := New("a", []string{"b", "c"}, DefaultConfig(), nullStorage{}, low, func(i uint64, e Entry) { *applied = append(*applied, i) }, r, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestTheRestoredState(t *testing.T) {
	var applied []uint64
	n := restoredNode(t, Restored{}, &applied)
	if n.Term != 0 || n.VotedFor != "" || len(n.Log) != 0 || n.CommitIndex != 0 || n.LastApplied != 0 {
		t.Fatal("a new node starts empty")
	}
	n = restoredNode(t, Restored{Term: 2, VotedFor: "b", Log: restoredLog}, &applied)
	if n.Term != 2 || n.VotedFor != "b" || !sameLog(n.Log, restoredLog) || n.CommitIndex != 0 {
		t.Fatal("term, vote and log come from the restored state")
	}
	n = restoredNode(t, Restored{Term: 2, VotedFor: "b", Log: restoredLog, Applied: 2}, &applied)
	if n.CommitIndex != 2 || n.LastApplied != 2 {
		t.Fatal(n.CommitIndex)
	}
	n.Receive(0, "b", AppendEntries{Term: 2, Leader: "b", PrevIndex: 4, PrevTerm: 2, Commit: 4, Ready: true})
	if len(applied) != 2 || applied[0] != 3 || applied[1] != 4 {
		t.Fatal("entries already applied are not applied again:", applied)
	}
	if _, err := New("a", []string{"b", "c"}, DefaultConfig(), nullStorage{}, low, func(uint64, Entry) {}, Restored{Term: 2, Log: restoredLog[:1], Applied: 2}, nil, false); err == nil {
		t.Fatal("applied entries must be in the log")
	}
}

// --- the two timers of the leader -------------------------------------------------------------------

func timedLeader(t *testing.T) *Node {
	t.Helper()
	n, _ := New("a", []string{"b", "c"}, DefaultConfig(), nullStorage{}, low, func(uint64, Entry) {}, Restored{}, nil, false)
	n.Tick(0)
	out, _ := n.Tick(float64(n.Cfg.ElectionMinMs))
	if out[0].Msg.(PreVote).Term != 1 {
		t.Fatal(out)
	}
	n.Receive(1000, "b", PreVoteReply{0, 1, true})
	n.Receive(1000, "b", VoteReply{1, true})
	if n.Role != Leader {
		t.Fatal(n.Role)
	}
	n.Receive(1005, "b", AppendReply{1, true, 1, 1000, 0})
	if !n.IsFresh(1005) {
		t.Fatal("not fresh")
	}
	return n
}

func q(v int64) *int64 { return &v }

func TestTheLeaderTimers(t *testing.T) {
	c := DefaultConfig()
	if c.QuorumMs() != 800 {
		t.Fatal(c.QuorumMs())
	}
	c2 := DefaultConfig()
	c2.ElectionMinMs, c2.ElectionMaxMs, c2.StepdownMs, c2.LeaseMs = 250, 500, 60, 60
	c3 := DefaultConfig()
	c3.StepdownMs, c3.ElectionMinMs, c3.LeaseMs = 300, 360, 30
	c4 := DefaultConfig()
	c4.QuorumTimeoutMs = q(450)
	if c2.QuorumMs() != 200 || c3.QuorumMs() != 300 || c4.QuorumMs() != 450 {
		t.Fatal(c2.QuorumMs(), c3.QuorumMs(), c4.QuorumMs())
	}

	n := timedLeader(t)
	n.Tick(1450) // the loop was away for 450 ms
	if n.Role != Leader || n.IsFresh(1450) {
		t.Fatal("a pause does not cost the role, but the leader is not current")
	}
	n.Tick(1460)
	n.Receive(1470, "b", AppendReply{1, true, 1, 1450, 0})
	if !n.IsFresh(1470) || n.Role != Leader {
		t.Fatal("current again")
	}

	n = timedLeader(t)
	n.Tick(1000 + float64(n.Cfg.QuorumMs()) - 1)
	if n.Role != Leader {
		t.Fatal(n.Role)
	}
	n.Tick(1000 + float64(n.Cfg.QuorumMs()) + 1)
	if n.Role != Follower || n.LeaderID != "" {
		t.Fatal("a leader with no majority for quorum_ms gives up the role")
	}
}

func TestALeaderThatIsNotCurrentSendsHeartbeatsThatDoNotMakeAFollowerFresh(t *testing.T) {
	n := timedLeader(t)
	pick := func(out []Send) AppendEntries {
		for _, s := range out {
			if s.To == "c" {
				return s.Msg.(AppendEntries)
			}
		}
		t.Fatal("nothing for c")
		return AppendEntries{}
	}
	out, _ := n.Tick(1100)
	heartbeat := pick(out)
	out, _ = n.Tick(1000 + float64(n.Cfg.StepdownMs) + 150)
	late := pick(out)
	if !heartbeat.Ready || late.Ready || n.Role != Leader {
		t.Fatal(heartbeat.Ready, late.Ready, n.Role)
	}
	f, _ := New("c", []string{"a", "b"}, DefaultConfig(), nullStorage{}, low, func(uint64, Entry) {}, Restored{}, nil, false)
	f.Receive(1100, "a", heartbeat)
	if f.Regime(1100) != Fresh {
		t.Fatal(f.Regime(1100))
	}
	f.Receive(1200, "a", late)
	if f.Regime(1200) == Fresh {
		t.Fatal("the lease it holds is not enough: the leader says it cannot prove it is current")
	}
}

func TestAConfigurationThatCannotWorkIsRefused(t *testing.T) {
	with := func(f func(*Config)) Config {
		c := DefaultConfig()
		f(&c)
		return c
	}
	if p := with(func(c *Config) { c.QuorumTimeoutMs = q(0) }).Problems(); len(p) != 1 || p[0] != "quorum_timeout_ms must be a whole number above zero, or none" {
		t.Fatal(p)
	}
	for _, v := range []int64{100, 1200, 1000} {
		p := with(func(c *Config) { c.QuorumTimeoutMs = q(v) }).Problems()
		if len(p) == 0 || !strings.Contains(strings.Join(p, ";"), "quorum_timeout_ms") {
			t.Fatal(v, p)
		}
	}
	for _, v := range []int64{300, 999} {
		if p := with(func(c *Config) { c.QuorumTimeoutMs = q(v) }).Problems(); len(p) != 0 {
			t.Fatal(v, p)
		}
	}
	if len(DefaultConfig().Problems()) != 0 || len(DefaultConfig().Advice(200)) != 0 {
		t.Fatal("the defaults are fine")
	}
	if p := with(func(c *Config) { c.StepdownMs, c.LeaseMs = 500, 500 }).Problems(); len(p) == 0 {
		t.Fatal("S + L not below the election timeout")
	}
}

// --- who leads --------------------------------------------------------------------------------------

func TestTheLeaderIsNamedWhileItIsHeard(t *testing.T) {
	f, _ := New("c", []string{"a", "b"}, DefaultConfig(), nullStorage{}, high, func(uint64, Entry) {}, Restored{}, nil, false)
	f.Receive(100, "a", AppendEntries{Term: 1, Leader: "a", Entries: []Entry{{1, nil}}, Commit: 1, Ready: true, SentAt: 90})
	if f.LeaderID != "a" {
		t.Fatal(f.LeaderID)
	}
	min := float64(DefaultConfig().ElectionMinMs)
	f.Tick(100 + min - 1)
	if f.LeaderID != "a" {
		t.Fatal("still heard")
	}
	f.Tick(100 + min)
	if f.LeaderID != "" || f.Role != Follower {
		t.Fatal("forgotten after the minimum election timeout, without an election")
	}
	f.Receive(1200, "a", AppendEntries{Term: 1, Leader: "a", PrevIndex: 1, PrevTerm: 1, Commit: 1, Ready: true, SentAt: 1190})
	if f.LeaderID != "a" {
		t.Fatal("named again when it comes back")
	}
}

// --- errors are values ------------------------------------------------------------------------------

type brokenStorage struct{ nullStorage }

func (brokenStorage) SaveHardState(uint64, string) error { return errors.New("the disk is gone") }

func TestAFailedWriteStopsTheNodeAndNothingIsSent(t *testing.T) {
	n, _ := New("a", []string{"b", "c"}, DefaultConfig(), brokenStorage{}, low, func(uint64, Entry) {}, Restored{}, nil, false)
	n.Tick(0)
	out, err := n.Tick(1000) // a Pre-Vote: nothing is written
	if err != nil || len(out) != 2 {
		t.Fatal(out, err)
	}
	out, err = n.Receive(1000, "b", PreVoteReply{0, 1, true}) // the election writes the term and the vote
	if err == nil || out != nil || !strings.Contains(err.Error(), "the disk is gone") {
		t.Fatal("no RequestVote may leave before the vote is durable:", out, err)
	}
	if _, err := n.Tick(1010); err == nil || n.Err() == nil {
		t.Fatal("a stopped node stays stopped")
	}
}

// --- the sweeps of ADR 0001, section 8.1 ------------------------------------------------------------

func checkSweep(t *testing.T, from, to int, c chaosOptions) {
	t.Helper()
	for seed := from; seed < to; seed++ {
		r := runChaos(int64(seed), c)
		if len(r.violations) > 0 {
			t.Fatalf("seed %d: %v", seed, r.violations)
		}
		if !r.live {
			t.Fatalf("seed %d: no leader or no commit after the faults stopped", seed)
		}
		if r.recoveryMs >= 10*2000 {
			t.Fatalf("seed %d: liveness took %.0f ms", seed, r.recoveryMs)
		}
		if r.committed == 0 {
			t.Fatalf("seed %d: nothing committed", seed)
		}
	}
}

func TestSweepThreeNodes(t *testing.T) { checkSweep(t, 1, 1+seeds(), defaultChaos()) }

func TestSweepFiveNodes(t *testing.T) {
	c := defaultChaos()
	c.n = 5
	checkSweep(t, 1, 1+max(5, seeds()/2), c)
}

func TestSweepClockDriftOfTwoPercent(t *testing.T) {
	c := defaultChaos()
	c.drift = 0.02
	checkSweep(t, 1, 1+max(5, seeds()/2), c)
}

// --- the checker has teeth --------------------------------------------------------------------------

func TestADiskThatIgnoresFlushIsCaught(t *testing.T) {
	var found []string
	for seed := int64(1); seed < 6; seed++ {
		c := defaultChaos()
		c.chaosMs, c.healMs, c.lyingDisk = 20000, 5000, true
		found = append(found, runChaos(seed, c).violations...)
	}
	if !strings.Contains(strings.Join(found, "\n"), "durability") {
		t.Fatal("no lost write found with a lying disk")
	}
}

func TestALeaderThatNeverStepsDownIsCaught(t *testing.T) {
	for seed := int64(1); seed < 9; seed++ {
		c := defaultChaos()
		c.n, c.chaosMs, c.healMs = 5, 20000, 5000
		c.cfg.StepdownMs = 1_000_000_000
		if len(runChaos(seed, c).violations) > 0 {
			return
		}
	}
	t.Fatal("no violation found with step-down disabled")
}

func TestALeaseLongerThanTheElectionTimeoutIsCaught(t *testing.T) {
	for seed := int64(1); seed < 15; seed++ {
		c := defaultChaos()
		c.n, c.chaosMs, c.healMs = 5, 20000, 5000
		c.cfg.LeaseMs = 1500
		if len(runChaos(seed, c).violations) > 0 {
			return
		}
	}
	t.Fatal("no violation found with a 1500 ms lease")
}
