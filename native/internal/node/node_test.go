package node

// A group of Go nodes in one test process, on a network in memory and disks in memory: the checkpoint of Dec 24 of docs/phase2-plan.md
// (three nodes elect a leader and accept a write), the crash of the leader, and what the traces from Python cannot reach.

import (
	"math/rand"
	"sort"
	"testing"

	"p18/internal/dns"
	"p18/internal/memfs"
	"p18/internal/ops"
	"p18/internal/raft"
	"p18/internal/state"
	"p18/internal/store"
)

type delivery struct {
	at       float64
	seq      int
	dst, src string
	frame    []byte
}

type group struct {
	t        *testing.T
	rng      *rand.Rand
	now      float64
	seq      int
	ids      []string
	nodes    map[string]*Core
	files    map[string]*memfs.Files
	starts   map[string]int
	queue    []delivery
	nextTick map[string]float64
	views    map[string]*View
	replies  map[any][]AdminOutcome
	down     map[string]bool
}

func newGroup(t *testing.T, n int, seed int64) *group {
	g := &group{t: t, rng: rand.New(rand.NewSource(seed)), nodes: map[string]*Core{}, files: map[string]*memfs.Files{}, starts: map[string]int{},
		nextTick: map[string]float64{}, views: map[string]*View{}, replies: map[any][]AdminOutcome{}, down: map[string]bool{}}
	for i := 0; i < n; i++ {
		id := string(rune('a'+i)) + "1"
		g.ids = append(g.ids, id)
		g.files[id] = memfs.New()
	}
	for _, id := range g.ids {
		g.start(id)
	}
	return g
}

func (g *group) start(id string) {
	founder := g.starts[id] == 0
	g.starts[id]++
	var peers []string
	for _, p := range g.ids {
		if p != id {
			peers = append(peers, p)
		}
	}
	cfg := DefaultConfig("test", id, peers, uint64(g.now)+uint64(g.starts[id]))
	cfg.Bootstrap = founder
	rec, err := store.Recover(g.files[id], store.Meta{Node: id, Group: "test"}, store.SegmentSize, !founder)
	if err != nil {
		g.t.Fatal(err)
	}
	restored, st, err := RebuildState(rec.Restored, rec.Snapshot)
	if err != nil {
		g.t.Fatal(err)
	}
	core, err := New(cfg, rec.Store, func(lo, hi int64) int64 { return lo + g.rng.Int63n(hi-lo+1) }, nil, restored, st, rec.LastCurrentMs,
		rec.HasLastCurrentMs)
	if err != nil {
		g.t.Fatal(err)
	}
	g.nodes[id] = core
	delete(g.down, id)
	g.do(id, core.Start(g.now, 1_700_000_000_000+g.now))
	g.nextTick[id] = g.now + 10
}

func (g *group) crash(id string) {
	g.nodes[id] = nil
	g.down[id] = true
	g.files[id].Crash(nil)
}

func (g *group) do(id string, actions []Action) {
	for _, a := range actions {
		switch v := a.(type) {
		case Send:
			if !g.down[v.Dst] {
				g.seq++
				g.queue = append(g.queue, delivery{g.now + 1 + float64(g.rng.Intn(5)), g.seq, v.Dst, id, v.Frame})
			}
		case Publish:
			g.views[id] = v.View
		case AdminReply:
			g.replies[v.ReqID] = append(g.replies[v.ReqID], v.Outcome)
		case PrepareSnapshot:
			data, err := store.EncodeSnapshot(store.Snapshot{Index: v.Index, Term: v.Term, State: v.Capture.Body()})
			if err != nil {
				g.t.Fatal(err)
			}
			g.do(id, g.nodes[id].Handle(SnapshotPrepared{NowMs: g.now, Index: v.Index, Term: v.Term, Data: data}))
		case Stop:
			g.t.Fatalf("%s stopped: %s", id, v.Reason)
		}
	}
}

// run moves the clock on by ms: ticks every 10 ms, frames delivered 1 to 5 ms after they were sent.
func (g *group) run(ms float64) {
	end := g.now + ms
	for {
		next, who := end, ""
		for _, id := range g.ids {
			if g.nodes[id] != nil && g.nextTick[id] < next {
				next, who = g.nextTick[id], id
			}
		}
		sort.Slice(g.queue, func(i, j int) bool {
			if g.queue[i].at != g.queue[j].at {
				return g.queue[i].at < g.queue[j].at
			}
			return g.queue[i].seq < g.queue[j].seq
		})
		if len(g.queue) > 0 && g.queue[0].at <= next {
			d := g.queue[0]
			g.queue = g.queue[1:]
			g.now = d.at
			if core := g.nodes[d.dst]; core != nil {
				g.do(d.dst, core.Handle(Frame{g.now, d.frame}))
			}
			continue
		}
		if who == "" {
			g.now = end
			return
		}
		g.now = next
		g.nextTick[who] = next + 10
		g.do(who, g.nodes[who].Handle(Tick{g.now, 1_700_000_000_000 + g.now}))
	}
}

func (g *group) leader() string {
	found := ""
	for _, id := range g.ids {
		if c := g.nodes[id]; c != nil && c.Raft.Role == raft.Leader && c.Raft.CommitIndex >= c.Raft.TermStartIndex() {
			found = id
		}
	}
	return found
}

func (g *group) settle(limit float64) string {
	for waited := 0.0; waited < limit; waited += 100 {
		if l := g.leader(); l != "" && g.allFresh() {
			return l
		}
		g.run(100)
	}
	g.t.Fatal("no leader with every node up fresh")
	return ""
}

func (g *group) allFresh() bool {
	for _, id := range g.ids {
		if g.nodes[id] == nil {
			continue
		}
		if v := g.views[id]; v == nil || v.RegimeAt(g.now) != Fresh {
			return false
		}
	}
	return true
}

func (g *group) write(id string, reqID any, opID string, op *ops.Operation) AdminOutcome {
	g.do(id, g.nodes[id].Handle(AdminRequest{NowMs: g.now, ReqID: reqID, Principal: "admin", OpID: opID, Op: op, WallMs: int64(g.now)}))
	for waited := 0.0; waited < 3000 && len(g.replies[reqID]) == 0; waited += 10 {
		g.run(10)
	}
	if len(g.replies[reqID]) == 0 {
		g.t.Fatalf("no reply to %s", opID)
	}
	return g.replies[reqID][len(g.replies[reqID])-1]
}

func name(t *testing.T, text string) dns.Name {
	n, err := dns.ParseName(text)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func createZone(t *testing.T, apex string) *ops.Operation {
	soa := dns.SOA{Mname: name(t, "ns1."+apex), Rname: name(t, "admin."+apex), Serial: 1, Refresh: 3600, Retry: 600, Expire: 86400, Minimum: 60}
	op, err := ops.MakeCreateZone(name(t, apex), soa, 300, []dns.Name{name(t, "ns1."+apex)}, 300)
	if err != nil {
		t.Fatal(err)
	}
	return op
}

func putA(t *testing.T, apex, owner string, octet byte) *ops.Operation {
	put, err := ops.MakePut(name(t, owner), dns.TypeA, 60, []dns.Rdata{dns.A{Address: []byte{10, 0, 0, octet}}})
	if err != nil {
		t.Fatal(err)
	}
	op, err := ops.MakePutRRset(name(t, apex), put, nil)
	if err != nil {
		t.Fatal(err)
	}
	return op
}

// served says whether the view a node publishes holds www with the address, as the DNS goroutines would read it.
func (g *group) served(id, owner string, octet byte) bool {
	v := g.views[id]
	if v == nil || v.RegimeAt(g.now) != Fresh {
		return false
	}
	z := v.Zones[name(g.t, "example.test.").Key()]
	if z == nil {
		return false
	}
	rs := z.RRset(name(g.t, owner), dns.TypeA)
	return rs != nil && len(rs.Rdata) == 1 && rs.Rdata[0].(dns.A).Address[3] == octet
}

func TestCheckpointThreeNodesAcceptAWriteAndEveryOneServesIt(t *testing.T) {
	g := newGroup(t, 3, 1)
	leader := g.settle(10_000)
	if o := g.write(leader, 1, "z1", createZone(t, "example.test.")); o.Status != "accepted" || o.Code != "applied" {
		t.Fatalf("%+v", o)
	}
	if o := g.write(leader, 2, "w1", putA(t, "example.test.", "www.example.test.", 1)); o.Status != "accepted" || !o.HasVersion {
		t.Fatalf("%+v", o)
	}
	g.run(500)
	for _, id := range g.ids {
		if !g.served(id, "www.example.test.", 1) {
			t.Fatalf("%s does not serve the write", id)
		}
	}
	// a retry of the same request gets the recorded outcome, and the write is not applied twice
	if o := g.write(leader, 3, "w1", putA(t, "example.test.", "www.example.test.", 1)); !o.Duplicate || o.Status != "accepted" {
		t.Fatalf("%+v", o)
	}
	// a follower says who the leader is
	for _, id := range g.ids {
		if id != leader {
			if o := g.write(id, "f"+id, "w2", putA(t, "example.test.", "www.example.test.", 2)); o.Code != "not_leader" || o.Leader != leader {
				t.Fatalf("%+v", o)
			}
		}
	}
}

func TestTheGroupSurvivesTheCrashOfItsLeaderAndTheNodeCatchesUp(t *testing.T) {
	g := newGroup(t, 3, 7)
	leader := g.settle(10_000)
	g.write(leader, 1, "z1", createZone(t, "example.test."))
	g.write(leader, 2, "w1", putA(t, "example.test.", "www.example.test.", 1))
	g.crash(leader)
	next := g.settle(10_000)
	if next == leader {
		t.Fatal("the crashed node is still the leader")
	}
	if o := g.write(next, 3, "w2", putA(t, "example.test.", "www.example.test.", 2)); o.Status != "accepted" {
		t.Fatalf("%+v", o)
	}
	g.start(leader) // it comes back with its files, and is brought up to date
	g.settle(10_000)
	g.run(1000)
	for _, id := range g.ids {
		if !g.served(id, "www.example.test.", 2) {
			t.Fatalf("%s does not serve the write made while it was down", id)
		}
	}
	want := g.nodes[next].State.Digests()
	for _, id := range g.ids {
		if got := g.nodes[id].State.Digests(); len(got) != 1 || got[0] != want[0] {
			t.Fatalf("%s holds %v, the leader %v", id, got, want)
		}
	}
}

func TestTheLeaderAppendsAtMostTheRateItIsGiven(t *testing.T) {
	g := newGroup(t, 3, 3)
	leader := g.settle(10_000)
	core := g.nodes[leader]
	core.cfg.MaxWriteRate, core.cfg.WriteBurst, core.tokens, core.hasToken = 1, 2, 2, false
	g.write(leader, "z", "z1", createZone(t, "example.test."))
	batch := func(prefix string, n int) []AdminOutcome {
		var requests []AdminRequest
		for i := 0; i < n; i++ {
			requests = append(requests, AdminRequest{NowMs: g.now, ReqID: prefix + string(rune('a'+i)), Principal: "admin",
				OpID: prefix + string(rune('a'+i)), Op: putA(t, "example.test.", prefix+string(rune('a'+i))+".example.test.", byte(i)),
				WallMs: int64(g.now)})
		}
		var out []AdminOutcome
		for _, a := range core.Handle(AdminBatch{g.now, requests}) {
			if r, ok := a.(AdminReply); ok {
				out = append(out, r.Outcome)
			}
		}
		g.run(500)
		return out
	}
	if refused := batch("x", 3); len(refused) != 2 || refused[0].Code != "rate_limited" { // the bucket held one: the create took the other
		t.Fatalf("%+v", refused)
	}
	g.run(20_000) // a long quiet time fills the bucket up to the burst, and no further
	if refused := batch("y", 3); len(refused) != 1 || refused[0].Code != "rate_limited" {
		t.Fatalf("%+v", refused)
	}
}

func TestEachStartIsAfterTheLastOneEvenWhenTheClockWentBack(t *testing.T) {
	files := memfs.New()
	rec, err := store.Recover(files, store.Meta{Node: "a1", Group: "test"}, store.SegmentSize, false)
	if err != nil {
		t.Fatal(err)
	}
	rec.Store.UpdateMeta(false, 5000)
	cfg := DefaultConfig("test", "a1", []string{"b1"}, 1000) // the clock of the host went back
	core, err := New(cfg, rec.Store, func(lo, _ int64) int64 { return lo }, nil, rec.Restored, nil, 7000, true)
	if err != nil {
		t.Fatal(err)
	}
	if core.bootMs != 7001 || rec.Store.Meta().BootMs != 7001 {
		t.Fatalf("boot %d, meta %d", core.bootMs, rec.Store.Meta().BootMs)
	}
}

func TestMicrosecondsAreRoundedAsPythonRoundsThem(t *testing.T) {
	// round() of Python rounds half to even: these products end in exactly .5
	for ms, want := range map[float64]uint64{2254.2605: 2254260, 1978.3495: 1978350, 7541.2105: 7541210, 6368.8875: 6368888} {
		if got := toMicros(ms); got != want {
			t.Fatalf("%v ms: %d, Python %d", ms, got, want)
		}
	}
}

func TestABadConfigurationIsRefused(t *testing.T) {
	files := memfs.New()
	rec, _ := store.Recover(files, store.Meta{Node: "a1", Group: "test"}, store.SegmentSize, false)
	for _, edit := range []func(*Config){
		func(c *Config) { c.Raft.MaxBatch = 65 },
		func(c *Config) { c.WriteBurst = 0 },
		func(c *Config) { c.MaxWriteRate = 1000 }, // the table of IDs would forget an ID a signed request can still carry
		func(c *Config) { c.Raft.LeaseMs = 5000 },
	} {
		cfg := DefaultConfig("test", "a1", []string{"b1"}, 1)
		edit(&cfg)
		if _, err := New(cfg, rec.Store, func(lo, _ int64) int64 { return lo }, nil, rec.Restored, nil, 0, false); err == nil {
			t.Fatalf("accepted %+v", cfg)
		}
	}
}

// A node that restarts with state is Stale if it was fresh within the stale window, and Expired if longer ago, never known, or if the
// wall clock is behind the time it remembers: then the age cannot be told, and the node errs on the side of not answering (DS-02 5.1).
func TestARestartedNodeIsStaleOrExpiredByTheAgeOfItsLastProof(t *testing.T) {
	for _, c := range []struct {
		last  uint64
		known bool
		want  Regime
	}{{1_000_000 - 100, true, Stale}, {1_000_000 - 40_000, true, Expired}, {0, false, Expired}, {1_000_000 + 5000, true, Expired}} {
		files := memfs.New()
		rec, _ := store.Recover(files, store.Meta{Node: "a1", Group: "test"}, store.SegmentSize, false)
		st := state.New(state.Cap, state.MaxZones)
		st.Apply(1, state.Noop)
		restored := raft.Restored{Term: 1, Log: []raft.Entry{{Term: 1}}, Applied: 1}
		core, err := New(DefaultConfig("test", "a1", []string{"b1", "c1"}, 1), rec.Store, func(lo, _ int64) int64 { return lo }, nil, restored, st,
			c.last, c.known)
		if err != nil {
			t.Fatal(err)
		}
		core.Start(0, 1_000_000)
		if got := core.View().RegimeAt(0); got != c.want {
			t.Fatalf("last proof %d (known %v): %s, want %s", c.last, c.known, got, c.want)
		}
	}
}
