package raft

// A deterministic cluster simulator for the replication core: the port of src/p18/adapters/simcluster.py (the validation spike of
// ADR 0001, section 8.1). One seed gives one run, always the same. Time is simulated. Faults: message loss, duplication and reordering,
// partitions, crashes with restarts, and clock drift. The invariants are checked after every event.
//
// The storage of each node is durable when the port returns, as the port promises; a crash loses only the node's memory. The store
// itself (C6) is tested on its own; here a lying disk, whose writes never become durable, shows that the durability check has teeth.

import (
	"bytes"
	"container/heap"
	"fmt"
	"math/rand"
	"sort"
)

const simTick = 10.0

func simCommand(n int) []byte { return []byte(fmt.Sprintf(`{"c":%d}`, n)) }

// simDisk is the durable state of one node.
type simDisk struct {
	term     uint64
	vote     string
	log      []Entry
	lying    bool // a disk whose flush returns without making anything durable
	volatile *simDisk
}

func (d *simDisk) target() *simDisk {
	if d.lying {
		if d.volatile == nil {
			d.volatile = &simDisk{term: d.term, vote: d.vote, log: append([]Entry{}, d.log...)}
		}
		return d.volatile
	}
	return d
}

func (d *simDisk) SaveHardState(term uint64, vote string) error {
	t := d.target()
	t.term, t.vote = term, vote
	return nil
}

func (d *simDisk) ReplaceLogSuffix(from uint64, entries []Entry) error {
	t := d.target()
	t.log = append(append([]Entry{}, t.log[:from-1]...), entries...)
	return nil
}

func (d *simDisk) crash() { d.volatile = nil }

type simEvent struct {
	at   float64
	seq  int
	kind string
	node string
	src  string
	msg  any
	inc  int
	call func()
}

type simQueue []*simEvent

func (q simQueue) Len() int { return len(q) }
func (q simQueue) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].seq < q[j].seq
}
func (q simQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *simQueue) Push(x any)   { *q = append(*q, x.(*simEvent)) }
func (q *simQueue) Pop() any {
	old := *q
	e := old[len(old)-1]
	*q = old[:len(old)-1]
	return e
}

type saved struct {
	term uint64
	vote string
	log  []Entry
}

type Sim struct {
	cfg          Config
	rng          *rand.Rand
	seed         int64
	ids          []string
	loss, dup    float64
	delayLo      float64
	delayHi      float64
	leaseSlackMs float64
	t            float64
	queue        simQueue
	counter      int
	disks        map[string]*simDisk
	saved        map[string]saved
	rate         map[string]float64
	nodes        map[string]*Node
	boot         map[string]float64
	incarnation  map[string]int
	groups       []map[string]bool
	violations   []string

	leaderOfTerm      map[uint64]string
	seenLeader        map[string]bool
	committed         map[uint64]Entry
	applied           map[uint64]Entry
	commitTimes       []float64
	commitMax         []uint64
	commitTerm        []uint64
	maxCommit         uint64
	nextCommand       int
	proposalsAccepted int
}

type simOptions struct {
	cfg          Config
	loss, dup    float64
	delayLo      float64
	delayHi      float64
	drift        float64
	leaseSlackMs float64
	lyingDisk    bool
}

func defaultSimOptions() simOptions {
	return simOptions{cfg: DefaultConfig(), delayLo: 1, delayHi: 30, drift: 0.01, leaseSlackMs: 500}
}

func NewSim(n int, seed int64, o simOptions) *Sim {
	s := &Sim{cfg: o.cfg, rng: rand.New(rand.NewSource(seed)), seed: seed, loss: o.loss, dup: o.dup, delayLo: o.delayLo, delayHi: o.delayHi,
		leaseSlackMs: o.leaseSlackMs, disks: map[string]*simDisk{}, saved: map[string]saved{}, rate: map[string]float64{},
		nodes: map[string]*Node{}, boot: map[string]float64{}, incarnation: map[string]int{}, leaderOfTerm: map[uint64]string{},
		seenLeader: map[string]bool{}, committed: map[uint64]Entry{}, applied: map[uint64]Entry{}}
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("n%d", i)
		s.ids = append(s.ids, id)
		s.disks[id] = &simDisk{lying: o.lyingDisk}
		s.rate[id] = 1.0 + s.uniform(-o.drift, o.drift)
	}
	for _, id := range s.ids {
		s.start(id)
	}
	return s
}

func (s *Sim) uniform(lo, hi float64) float64 { return lo + s.rng.Float64()*(hi-lo) }

func (s *Sim) schedule(delay float64, e *simEvent) {
	s.counter++
	e.at, e.seq = s.t+delay, s.counter
	heap.Push(&s.queue, e)
}

func (s *Sim) local(id string) float64 { return (s.t - s.boot[id]) * s.rate[id] }

func (s *Sim) start(id string) {
	disk := s.disks[id]
	restored := Restored{Term: disk.term, VotedFor: disk.vote, Log: append([]Entry{}, disk.log...)}
	want := s.saved[id]
	if restored.Term != want.term || restored.VotedFor != want.vote || !sameLog(restored.Log, want.log) {
		s.violate(fmt.Sprintf("durability: %s read back term %d, vote %q and %d entries, but had %d, %q and %d", id, restored.Term,
			restored.VotedFor, len(restored.Log), want.term, want.vote, len(want.log)))
	}
	s.incarnation[id]++
	s.boot[id] = s.t
	var peers []string
	for _, p := range s.ids {
		if p != id {
			peers = append(peers, p)
		}
	}
	nid := id
	node, err := New(id, peers, s.cfg, disk, func(lo, hi int64) int64 { return lo + s.rng.Int63n(hi-lo+1) },
		func(index uint64, e Entry) { s.onApply(nid, index, e) }, restored, nil, false)
	if err != nil {
		s.violate("cannot start: " + err.Error())
		return
	}
	s.nodes[id] = node
	s.schedule(s.uniform(0, simTick), &simEvent{kind: "tick", node: id, inc: s.incarnation[id]})
}

func sameLog(a, b []Entry) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !a[i].Equal(b[i]) {
			return false
		}
	}
	return true
}

func (s *Sim) isUp(id string) bool { return s.nodes[id] != nil }

// crash is a power cut: the node loses its memory and every write that was not durable.
func (s *Sim) crash(id string) {
	node := s.nodes[id]
	if node == nil {
		return
	}
	s.saved[id] = saved{node.Term, node.VotedFor, append([]Entry{}, node.Log...)}
	s.nodes[id] = nil
	s.disks[id].crash()
}

func (s *Sim) logOf(id string) []Entry {
	if node := s.nodes[id]; node != nil {
		return node.Log
	}
	return s.saved[id].log
}

func (s *Sim) restart(id string) {
	if !s.isUp(id) {
		s.start(id)
	}
}

func (s *Sim) connected(a, b string) bool {
	if s.groups == nil {
		return true
	}
	for _, g := range s.groups {
		if g[a] && g[b] {
			return true
		}
	}
	return false
}

func (s *Sim) partition(groups [][]string) {
	if groups == nil {
		s.groups = nil
		return
	}
	s.groups = nil
	for _, g := range groups {
		set := map[string]bool{}
		for _, id := range g {
			set[id] = true
		}
		s.groups = append(s.groups, set)
	}
}

func (s *Sim) send(src string, out []Send) {
	for _, m := range out {
		if !s.connected(src, m.To) || s.rng.Float64() < s.loss {
			continue
		}
		s.schedule(s.uniform(s.delayLo, s.delayHi), &simEvent{kind: "msg", node: m.To, src: src, msg: m.Msg})
		if s.rng.Float64() < s.dup {
			s.schedule(s.uniform(s.delayLo, s.delayHi), &simEvent{kind: "msg", node: m.To, src: src, msg: m.Msg})
		}
	}
}

func (s *Sim) leaders() []string {
	var out []string
	for _, id := range s.ids {
		if s.isUp(id) && s.nodes[id].Role == Leader {
			out = append(out, id)
		}
	}
	return out
}

// propose offers a new command to a node ("" for a random up node). It returns the index, 0 if the node did not take it.
func (s *Sim) propose(id string) uint64 {
	if id == "" {
		var up []string
		for _, i := range s.ids {
			if s.isUp(i) {
				up = append(up, i)
			}
		}
		if len(up) == 0 {
			return 0
		}
		id = up[s.rng.Intn(len(up))]
	}
	if !s.isUp(id) {
		return 0
	}
	s.nextCommand++
	index, out, err := s.nodes[id].Propose(s.local(id), simCommand(s.nextCommand))
	if err != nil {
		s.violate(err.Error())
	}
	if index != 0 {
		s.proposalsAccepted++
		s.send(id, out)
	}
	s.afterEvent(id)
	return index
}

func (s *Sim) violate(text string) {
	if len(s.violations) < 5 {
		s.violations = append(s.violations, fmt.Sprintf("t=%.0f seed=%d: %s", s.t, s.seed, text))
	}
}

func (s *Sim) onApply(id string, index uint64, e Entry) {
	if previous, ok := s.applied[index]; ok && !previous.Equal(e) {
		s.violate(fmt.Sprintf("state machine safety: index %d applied as %v and as %v", index, previous, e))
	}
	s.applied[index] = e
}

func (s *Sim) afterEvent(id string) {
	node := s.nodes[id]
	if node != nil && node.Role == Leader {
		s.checkLeader(id, node)
	}
	s.scanCommits()
	if node != nil {
		s.checkLease(id, node)
	}
}

func (s *Sim) checkLeader(id string, node *Node) {
	owner, ok := s.leaderOfTerm[node.Term]
	if !ok {
		s.leaderOfTerm[node.Term], owner = id, id
	}
	if owner != id {
		s.violate(fmt.Sprintf("election safety: %s and %s are both leaders of term %d", owner, id, node.Term))
	}
	key := fmt.Sprintf("%s/%d/%d", id, node.Term, s.incarnation[id])
	if s.seenLeader[key] {
		return
	}
	s.seenLeader[key] = true
	for index, e := range s.committed {
		if index > uint64(len(node.Log)) || !node.Log[index-1].Equal(e) {
			s.violate(fmt.Sprintf("leader completeness: %s leader of term %d lacks committed entry %d", id, node.Term, index))
			break
		}
	}
}

func (s *Sim) scanCommits() {
	for _, id := range s.leaders() {
		node := s.nodes[id]
		if node.CommitIndex <= s.maxCommit {
			continue
		}
		for index := s.maxCommit + 1; index <= node.CommitIndex; index++ {
			e := node.Log[index-1]
			if old, ok := s.committed[index]; ok && !old.Equal(e) {
				s.violate(fmt.Sprintf("committed entry %d changed", index))
			}
			s.committed[index] = e
		}
		s.maxCommit = node.CommitIndex
		s.commitTimes = append(s.commitTimes, s.t)
		s.commitMax = append(s.commitMax, s.maxCommit)
		last := uint64(0)
		if len(s.commitTerm) > 0 {
			last = s.commitTerm[len(s.commitTerm)-1]
		}
		s.commitTerm = append(s.commitTerm, max(node.Term, last))
	}
}

func (s *Sim) committedBefore(when float64) uint64 {
	pos := sort.Search(len(s.commitTimes), func(i int) bool { return s.commitTimes[i] > when })
	if pos == 0 {
		return 0
	}
	return s.commitMax[pos-1]
}

func (s *Sim) newestCommittingTerm() uint64 {
	pos := sort.Search(len(s.commitTimes), func(i int) bool { return s.commitTimes[i] >= s.t })
	if pos == 0 {
		return 0
	}
	return s.commitTerm[pos-1]
}

// checkLease is criterion 3: a Fresh node is not on the side of a deposed leader, and has applied everything committed more than the
// slack ago.
func (s *Sim) checkLease(id string, node *Node) {
	if !node.IsFresh(s.local(id)) {
		return
	}
	if newest := s.newestCommittingTerm(); node.Term < newest {
		s.violate(fmt.Sprintf("lease: %s is fresh in term %d, but a leader of term %d already committed", id, node.Term, newest))
	}
	if needed := s.committedBefore(s.t - s.leaseSlackMs); node.LastApplied < needed {
		s.violate(fmt.Sprintf("lease: %s is fresh at applied %d, but %d was committed more than %.0f ms ago", id, node.LastApplied, needed, s.leaseSlackMs))
	}
}

// checkLogs is log matching: the same term at an index means the same log up to that index.
func (s *Sim) checkLogs() {
	for _, a := range s.ids {
		for _, b := range s.ids {
			if a >= b {
				continue
			}
			la, lb := s.logOf(a), s.logOf(b)
			for i := min(len(la), len(lb)); i > 0; i-- {
				if la[i-1].Term == lb[i-1].Term {
					if !sameLog(la[:i], lb[:i]) {
						s.violate(fmt.Sprintf("log matching: %s and %s differ before index %d", a, b, i))
					}
					break
				}
			}
		}
	}
}

func (s *Sim) runFor(duration float64, hook func()) {
	end := s.t + duration
	nextCheck := s.t
	for len(s.queue) > 0 && s.queue[0].at <= end {
		e := heap.Pop(&s.queue).(*simEvent)
		s.t = e.at
		switch e.kind {
		case "tick":
			if node := s.nodes[e.node]; node != nil && s.incarnation[e.node] == e.inc {
				out, err := node.Tick(s.local(e.node))
				if err != nil {
					s.violate(err.Error())
				}
				s.send(e.node, out)
				s.schedule(simTick, &simEvent{kind: "tick", node: e.node, inc: e.inc})
				s.afterEvent(e.node)
			}
		case "msg":
			if node := s.nodes[e.node]; node != nil {
				out, err := node.Receive(s.local(e.node), e.src, e.msg)
				if err != nil {
					s.violate(err.Error())
				}
				s.send(e.node, out)
				s.afterEvent(e.node)
			}
		case "call":
			e.call()
		}
		if s.t >= nextCheck {
			s.checkLogs()
			nextCheck = s.t + 100
		}
		if hook != nil {
			hook()
		}
	}
	s.t = end
}

func (s *Sim) at(delay float64, fn func()) { s.schedule(delay, &simEvent{kind: "call", call: fn}) }

// --- the chaos scenario of the spike -----------------------------------------------------------------

type chaosResult struct {
	violations []string
	elections  int
	committed  uint64
	live       bool
	recoveryMs float64
}

type chaosOptions struct {
	n           int
	chaosMs     float64
	healMs      float64
	cfg         Config
	drift       float64
	lossChoices []float64
	lyingDisk   bool
}

func defaultChaos() chaosOptions {
	return chaosOptions{n: 3, chaosMs: 30000, healMs: 25000, cfg: DefaultConfig(), drift: 0.01, lossChoices: []float64{0, 0.05, 0.2, 0.4}}
}

// runChaos makes random faults for chaosMs, then none. Safety is checked all the time, liveness at the end.
func runChaos(seed int64, c chaosOptions) chaosResult {
	o := defaultSimOptions()
	o.cfg, o.dup, o.drift, o.lyingDisk = c.cfg, 0.05, c.drift, c.lyingDisk
	sim := NewSim(c.n, seed, o)
	rng := sim.rng
	var chaos func()
	chaos = func() {
		switch action := rng.Float64(); {
		case action < 0.25:
			ids := append([]string{}, sim.ids...)
			rng.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
			cut := 1 + rng.Intn(c.n-1)
			sim.partition([][]string{ids[:cut], ids[cut:]})
		case action < 0.40:
			if leaders := sim.leaders(); len(leaders) > 0 {
				alone := leaders[rng.Intn(len(leaders))]
				var rest []string
				for _, id := range sim.ids {
					if id != alone {
						rest = append(rest, id)
					}
				}
				sim.partition([][]string{{alone}, rest})
			}
		case action < 0.60:
			sim.partition(nil)
		case action < 0.85:
			var up []string
			for _, id := range sim.ids {
				if sim.isUp(id) {
					up = append(up, id)
				}
			}
			if len(up) > 0 {
				victim := up[rng.Intn(len(up))]
				sim.crash(victim)
				sim.at(sim.uniform(300, 6000), func() { sim.restart(victim) })
			}
		default:
			sim.loss = c.lossChoices[rng.Intn(len(c.lossChoices))]
		}
		sim.at(sim.uniform(200, 2000), chaos)
	}
	var writer func()
	writer = func() {
		sim.propose("")
		sim.at(sim.uniform(50, 300), writer)
	}
	sim.at(500, chaos)
	sim.at(100, writer)
	sim.runFor(c.chaosMs, nil)

	// Stop the faults: heal the network, bring every node back, keep only the writer off.
	stop := sim.t
	kept := simQueue{}
	for _, e := range sim.queue {
		if e.kind == "tick" || e.kind == "msg" {
			kept = append(kept, e)
		}
	}
	sim.queue = kept
	heap.Init(&sim.queue)
	sim.partition(nil)
	sim.loss, sim.dup = 0, 0
	for _, id := range sim.ids {
		sim.restart(id)
	}
	var probeIndex uint64
	var probeCommand []byte
	probeSent, done, fresh := -1.0, -1.0, -1.0
	watch := func() {
		if done < 0 {
			lost := probeSent >= 0 && sim.t-probeSent > 1500
			if probeIndex == 0 || lost {
				if leaders := sim.leaders(); len(leaders) > 0 {
					probeIndex = sim.propose(leaders[0])
					probeCommand = simCommand(sim.nextCommand)
					probeSent = sim.t
				}
			} else {
				all := true
				for _, id := range sim.ids {
					all = all && sim.isUp(id) && sim.nodes[id].LastApplied >= probeIndex
				}
				if all {
					if e, ok := sim.applied[probeIndex]; ok && bytes.Equal(e.Command, probeCommand) {
						done = sim.t - stop
					}
				}
			}
		}
		if fresh < 0 {
			all := true
			for _, id := range sim.ids {
				all = all && sim.isUp(id) && sim.nodes[id].IsFresh(sim.local(id))
			}
			if all {
				fresh = sim.t - stop
			}
		}
	}
	sim.runFor(c.healMs, watch)
	sim.checkLogs()
	return chaosResult{violations: sim.violations, elections: len(sim.leaderOfTerm), committed: sim.maxCommit, live: done >= 0 && fresh >= 0, recoveryMs: done}
}
