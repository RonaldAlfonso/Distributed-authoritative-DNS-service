package runtime

// The tests of tests/test_runtime.py, on real sockets and real disks: runtimes joined by the TCP transport, each with its directory, each
// answering DNS on its own port.

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"p18/internal/dns"
	"p18/internal/faults"
	"p18/internal/fsstore"
	"p18/internal/memfs"
	"p18/internal/node"
	"p18/internal/ops"
	"p18/internal/raft"
	"p18/internal/transport"
)

func fast() raft.Config {
	c := raft.DefaultConfig()
	c.HeartbeatMs, c.ElectionMinMs, c.ElectionMaxMs, c.LeaseMs, c.StepdownMs, c.StaleWindowMs = 10, 250, 500, 60, 60, 2000
	return c
}

func name(t *testing.T, text string) dns.Name {
	n, err := dns.ParseName(text)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func createZone(t *testing.T) *ops.Operation {
	soa := dns.SOA{Mname: name(t, "ns1.example.com."), Rname: name(t, "admin.example.com."), Serial: 1, Refresh: 3600, Retry: 600, Expire: 86400,
		Minimum: 120}
	op, err := ops.MakeCreateZone(name(t, "example.com."), soa, 300, []dns.Name{name(t, "ns1.example.com.")}, 300)
	if err != nil {
		t.Fatal(err)
	}
	return op
}

func putA(t *testing.T, owner string, octet byte) *ops.Operation {
	p, err := ops.MakePut(name(t, owner), dns.TypeA, 60, []dns.Rdata{dns.A{Address: []byte{10, 0, 0, octet}}})
	if err != nil {
		t.Fatal(err)
	}
	op, err := ops.MakePutRRset(name(t, "example.com."), p, nil)
	if err != nil {
		t.Fatal(err)
	}
	return op
}

func waitFor(condition func() bool, timeout time.Duration) bool {
	end := time.Now().Add(timeout)
	for time.Now().Before(end) {
		if condition() {
			return true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return condition()
}

type member struct {
	rt      *Runtime
	server  *transport.PeerServer
	sender  *transport.Sender
	deliver func([]byte)
	mu      sync.Mutex
}

// cluster is runtimes on 127.0.0.1, on the TCP transport, each with a directory of its own.
type cluster struct {
	t       *testing.T
	ids     []string
	dirs    map[string]string
	addrs   map[string]string
	members map[string]*member
}

func newCluster(t *testing.T, size int) *cluster {
	c := &cluster{t: t, dirs: map[string]string{}, addrs: map[string]string{}, members: map[string]*member{}}
	root := t.TempDir()
	for i := 0; i < size; i++ {
		id := fmt.Sprintf("n%d", i)
		c.ids = append(c.ids, id)
		c.dirs[id] = filepath.Join(root, id)
		m := &member{}
		server, err := transport.Listen("127.0.0.1:0", func(frame []byte) {
			m.mu.Lock()
			deliver := m.deliver
			m.mu.Unlock()
			if deliver != nil {
				deliver(frame)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		m.server = server
		server.Start()
		c.addrs[id] = server.Addr().String()
		c.members[id] = m
	}
	for _, id := range c.ids {
		c.start(id, true)
	}
	t.Cleanup(c.stop)
	return c
}

func (c *cluster) start(id string, founder bool) {
	var peers []string
	addrs := map[string]string{}
	for _, p := range c.ids {
		if p != id {
			peers = append(peers, p)
			addrs[p] = c.addrs[p]
		}
	}
	cfg := node.DefaultConfig("local", id, peers, uint64(time.Now().UnixMilli()))
	cfg.Raft, cfg.Bootstrap = fast(), founder
	files, err := fsstore.Open(c.dirs[id])
	if err != nil {
		c.t.Fatal(err)
	}
	sender := transport.NewSender(addrs)
	rt, err := Recover(cfg, files, sender, Options{DNSHost: "127.0.0.1", AdminHost: "127.0.0.1"})
	if err != nil {
		c.t.Fatal(err)
	}
	m := c.members[id]
	m.mu.Lock()
	m.rt, m.sender, m.deliver = rt, sender, rt.Deliver
	m.mu.Unlock()
	if err := rt.Start(); err != nil {
		c.t.Fatal(err)
	}
}

// halt stops a node as a crash would: the process is gone. Its files stay.
func (c *cluster) halt(id string) {
	m := c.members[id]
	m.mu.Lock()
	m.deliver = nil
	rt, sender := m.rt, m.sender
	m.rt = nil
	m.mu.Unlock()
	rt.Stop()
	sender.Stop()
}

func (c *cluster) stop() {
	for _, id := range c.ids {
		if c.members[id].rt != nil {
			c.halt(id)
		}
		c.members[id].server.Stop()
	}
}

func (c *cluster) running() []*Runtime {
	var out []*Runtime
	for _, id := range c.ids {
		if rt := c.members[id].rt; rt != nil {
			out = append(out, rt)
		}
	}
	return out
}

func status(rt *Runtime) map[string]any {
	data, err := rt.Read("status", dns.Name{}, "", 2*time.Second)
	if err != nil {
		return nil
	}
	s, _ := data.(map[string]any)
	return s
}

// leader is the node that every running node names as leader, when they agree and every one is fresh.
func (c *cluster) leader() string {
	seen := ""
	for _, rt := range c.running() {
		s := status(rt)
		if s == nil || s["regime"] != "fresh" || s["leader"] == nil {
			return ""
		}
		if l := s["leader"].(string); seen == "" || seen == l {
			seen = l
		} else {
			return ""
		}
	}
	if seen != "" && c.members[seen].rt == nil {
		return "" // they still name a node that is gone: its lease has not ended yet
	}
	return seen
}

func (c *cluster) settle() string {
	var l string
	if !waitFor(func() bool { l = c.leader(); return l != "" }, 15*time.Second) {
		c.t.Fatal("no leader that every node names and is fresh")
	}
	return l
}

// dig asks a node a question over UDP, as dig does.
func dig(t *testing.T, rt *Runtime, owner string) *dns.Message {
	query, err := dns.EncodeMessage(&dns.Message{Header: dns.Header{ID: 7}, Questions: []dns.Question{{Name: name(t, owner), Qtype: dns.TypeA,
		Qclass: dns.ClassIN}}}, true)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.Dial("udp", rt.DNSAddress())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(2 * time.Second))
	conn.Write(query)
	buf := make([]byte, 4096)
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatal(err)
	}
	m, err := dns.DecodeMessage(buf[:n])
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func answers(m *dns.Message, octet byte) bool {
	return m.Header.Rcode == dns.RcodeNoError && len(m.Answers) == 1 && m.Answers[0].Data.(dns.A).Address[3] == octet
}

func TestAChangeOnTheLeaderIsAnsweredByEveryNodeOverDNS(t *testing.T) {
	c := newCluster(t, 3)
	l := c.settle()
	leader := c.members[l].rt
	if o := leader.Admin(createZone(t), "z1", "admin", 5*time.Second); o.Status != "accepted" {
		t.Fatalf("%+v", o)
	}
	if o := leader.Admin(putA(t, "www.example.com.", 1), "w1", "admin", 5*time.Second); o.Status != "accepted" {
		t.Fatalf("%+v", o)
	}
	for _, id := range c.ids {
		rt := c.members[id].rt
		if !waitFor(func() bool { return answers(dig(t, rt, "www.example.com."), 1) }, 5*time.Second) {
			t.Fatalf("%s does not answer the change over DNS", id)
		}
	}
	if m := dig(t, leader, "nope.example.com."); m.Header.Rcode != dns.RcodeNXDomain || !m.Header.AA {
		t.Fatalf("a missing name: rcode %d", m.Header.Rcode)
	}
}

func TestAFollowerSaysWhoTheLeaderIs(t *testing.T) {
	c := newCluster(t, 3)
	l := c.settle()
	for _, id := range c.ids {
		if id == l {
			continue
		}
		if o := c.members[id].rt.Admin(putA(t, "www.example.com.", 1), "w1", "admin", 5*time.Second); o.Code != "not_leader" || o.Leader != l {
			t.Fatalf("%+v", o)
		}
	}
}

func TestTheGroupGoesOnWhenItsLeaderStopsAndTheNodeCatchesUpFromItsDisk(t *testing.T) {
	c := newCluster(t, 3)
	l := c.settle()
	c.members[l].rt.Admin(createZone(t), "z1", "admin", 5*time.Second)
	c.members[l].rt.Admin(putA(t, "www.example.com.", 1), "w1", "admin", 5*time.Second)
	c.halt(l)
	next := c.settle()
	if next == l {
		t.Fatal("a stopped node is the leader")
	}
	if o := c.members[next].rt.Admin(putA(t, "www.example.com.", 2), "w2", "admin", 5*time.Second); o.Status != "accepted" {
		t.Fatalf("%+v", o)
	}
	// a retry on the new leader of what the old one took gets the recorded outcome
	if o := c.members[next].rt.Admin(putA(t, "www.example.com.", 1), "w1", "admin", 5*time.Second); !o.Duplicate {
		t.Fatalf("a retry was applied again: %+v", o)
	}
	c.start(l, false) // the same directory: it reads its log back and is brought up to date
	c.settle()
	rt := c.members[l].rt
	if !waitFor(func() bool { return answers(dig(t, rt, "www.example.com."), 2) }, 5*time.Second) {
		t.Fatal("the restarted node does not answer the change made while it was down")
	}
}

// --- the administrative endpoint ----------------------------------------------------------------------

// post sends an operation to the administrative endpoint of rt, unsigned (the endpoint listens on the loopback address without keys).
func post(t *testing.T, rt *Runtime, opID string, op map[string]any) (int, map[string]any) {
	data, _ := json.Marshal(map[string]any{"id": opID, "op": op})
	return httpCall(t, rt, "POST", "/v1/ops", data)
}

func httpCall(t *testing.T, rt *Runtime, method, path string, body []byte) (int, map[string]any) {
	t.Helper()
	request, _ := http.NewRequest(method, "http://"+rt.AdminAddress()+path, bytes.NewReader(body))
	client := http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	response, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var out map[string]any
	if err := json.NewDecoder(response.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	return response.StatusCode, out
}

func TestAWriteOverHTTPOnTheLeaderIsAnsweredByEveryNodeOverDNSAndAudited(t *testing.T) {
	c := newCluster(t, 3)
	l := c.settle()
	leader := c.members[l].rt
	create := map[string]any{"kind": "create_zone", "zone": "example.com.", "ttl": 300, "ns": []any{"ns1"},
		"soa": map[string]any{"mname": "ns1", "rname": "hostmaster", "refresh": "1h", "retry": "10m", "expire": "1d", "minimum": 120}}
	put := map[string]any{"kind": "put_rrset", "zone": "example.com.", "name": "www", "type": "A", "ttl": 60, "rdata": []any{"10.0.0.1"}}
	if status, body := post(t, leader, "z1", create); status != 200 || body["status"] != "accepted" {
		t.Fatalf("%d %v", status, body)
	}
	if status, body := post(t, leader, "w1", put); status != 200 || body["status"] != "accepted" {
		t.Fatalf("%d %v", status, body)
	}
	if status, body := post(t, leader, "w1", put); status != 200 || body["duplicate"] != true {
		t.Fatalf("a retry over HTTP: %d %v", status, body)
	}
	for _, id := range c.ids {
		rt := c.members[id].rt
		if !waitFor(func() bool { return answers(dig(t, rt, "www.example.com."), 1) }, 5*time.Second) {
			t.Fatalf("%s does not answer the change over DNS", id)
		}
		if id == l {
			continue
		}
		if status, body := post(t, rt, "w2", put); status != 421 || body["code"] != "not_leader" || body["leader"] != l {
			t.Fatalf("a follower: %d %v", status, body)
		}
		if !waitFor(func() bool {
			status, body := httpCall(t, rt, "GET", "/v1/ops/w1", nil)
			return status == 200 && body["status"] == "accepted"
		}, 5*time.Second) {
			t.Fatalf("%s cannot say what became of w1", id)
		}
	}
	stats := leader.Stats()
	if stats["admin_http"] == nil {
		t.Fatal("the stats of the runtime do not count the endpoint")
	}
	if counters, _ := stats["node"].(map[string]any); counters == nil || counters["admin_appended"] == nil {
		t.Fatalf("the stats do not carry the counters of the core, as the harness reads them: %v", stats["node"])
	}
	if d, _ := stats["dns"].(map[string]any); d == nil || d["queue_now"] == nil {
		t.Fatalf("the DNS stats have no queue_now: %v", stats["dns"])
	}
	address := leader.AdminAddress()
	c.halt(l)
	data, err := os.ReadFile(filepath.Join(c.dirs[l], "audit.log"))
	if err != nil || bytes.Count(data, []byte("\n")) < 3 || !bytes.Contains(data, []byte(`"w1"`)) {
		t.Fatalf("the audit file of the leader: %v %q", err, data)
	}
	if conn, err := net.DialTimeout("tcp", address, time.Second); err == nil { // a stopped node releases its port
		conn.Close()
		t.Fatal("the endpoint still listens after Stop")
	}
}

func TestWithoutKeysTheEndpointListensOnTheLoopbackOnly(t *testing.T) {
	cfg := node.DefaultConfig("local", "n0", []string{"n1"}, 1)
	if _, err := Recover(cfg, memfs.New(), transport.NewSender(nil), Options{AdminHost: "0.0.0.0"}); err == nil ||
		!strings.Contains(err.Error(), "loopback") {
		t.Fatalf("%v", err)
	}
}

func TestADamagedDiskStopsTheStartInsteadOfGuessing(t *testing.T) {
	files := memfs.New()
	files.Set("meta", []byte("not a record"))
	files.Set("hardstate", []byte("x"))
	_, err := Recover(node.DefaultConfig("local", "n0", []string{"n1"}, 1), files, transport.NewSender(nil), Options{})
	var rerr *RecoveryError
	if !errors.As(err, &rerr) {
		t.Fatalf("%v", err)
	}
}

// --- the queues -------------------------------------------------------------------------------------

func idle(t *testing.T, opts Options) *Runtime {
	cfg := node.DefaultConfig("local", "n0", []string{"n1", "n2"}, 1)
	cfg.Raft = fast()
	rt, err := Recover(cfg, memfs.New(), transport.NewSender(nil), opts)
	if err != nil {
		t.Fatal(err)
	}
	return rt
}

// TestTheFramesThatWaitAreTakenBeforeTheRequestsOfTheTurn: a frame that waited in the inbox is handed to the core before a request or a tick
// of the same turn, as runtime.py does. A select picks at random among the ready channels; without the rule a tick could come first and give
// a heartbeat that waited the time of the tick, so a lease that runs from now with an old commit (SC-13b on a slow disk, INV-6). Here the
// loop is paused while frames and then a request are queued, and on resume the request must find every frame already handled.
func TestTheFramesThatWaitAreTakenBeforeTheRequestsOfTheTurn(t *testing.T) {
	injected := faults.New(MonotonicMs, 1)
	rt := idle(t, Options{Faults: injected})
	if err := rt.Start(); err != nil {
		t.Fatal(err)
	}
	defer rt.Stop()
	dropped := func(core *node.Core) any {
		total := 0
		for key, value := range core.Counters() {
			if strings.HasPrefix(key, "frame_dropped") {
				total += value
			}
		}
		return total
	}
	base, _ := rt.InLoop(dropped, 2*time.Second)
	const frames = 20
	for round := 0; round < 20; round++ {
		injected.Apply(map[string]any{"do": "pause"}, nil)
		time.Sleep(20 * time.Millisecond) // the loop has seen the pause
		for i := 0; i < frames; i++ {
			rt.Deliver([]byte("not a frame")) // the core drops it and counts it
		}
		result := make(chan any, 1)
		go func() {
			seen, _ := rt.InLoop(dropped, 5*time.Second)
			result <- seen
		}()
		time.Sleep(20 * time.Millisecond) // the request waits in the admin queue next to the frames
		injected.Apply(map[string]any{"do": "resume"}, nil)
		want := base.(int) + (round+1)*frames
		if seen := (<-result).(int); seen != want {
			t.Fatalf("round %d: the request saw %d frames dropped, want %d: it was taken before frames that waited", round, seen, want)
		}
	}
}

// TestABacklogLongerThanOneTurnIsTakenBeforeTheRequestsOfTheTurn: a node that wakes from a long pause finds more frames than FramesPerTurn.
// Every frame that arrived before the turn is still handed to the core before the request and the tick of that turn; the ones left for a
// later turn would be handled after the tick, so with its time: a heartbeat that waited would give a lease from now with an old commit
// (SC-11c, INV-6).
func TestABacklogLongerThanOneTurnIsTakenBeforeTheRequestsOfTheTurn(t *testing.T) {
	injected := faults.New(MonotonicMs, 1)
	rt := idle(t, Options{Faults: injected})
	if err := rt.Start(); err != nil {
		t.Fatal(err)
	}
	defer rt.Stop()
	dropped := func(core *node.Core) any {
		total := 0
		for key, value := range core.Counters() {
			if strings.HasPrefix(key, "frame_dropped") {
				total += value
			}
		}
		return total
	}
	base, _ := rt.InLoop(dropped, 2*time.Second)
	const frames = 3 * FramesPerTurn
	for round := 0; round < 5; round++ {
		injected.Apply(map[string]any{"do": "pause"}, nil)
		time.Sleep(20 * time.Millisecond)
		for i := 0; i < frames; i++ {
			rt.Deliver([]byte("not a frame"))
		}
		result := make(chan any, 1)
		go func() {
			seen, _ := rt.InLoop(dropped, 5*time.Second)
			result <- seen
		}()
		time.Sleep(20 * time.Millisecond)
		injected.Apply(map[string]any{"do": "resume"}, nil)
		want := base.(int) + (round+1)*frames
		if seen := (<-result).(int); seen != want {
			t.Fatalf("round %d: the request saw %d frames dropped, want %d: frames that waited were left for after it", round, seen, want)
		}
	}
}

func TestDeliverNeverBlocksAndAFullInboxDropsTheNewest(t *testing.T) {
	rt := idle(t, Options{InboxSize: 2})
	done := make(chan struct{})
	go func() {
		for i := 0; i < 5; i++ {
			rt.Deliver([]byte{byte(i)})
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Deliver blocked")
	}
	if rt.stats["inbox_dropped"] != 3 || len(rt.inbox) != 2 || (<-rt.inbox).frame[0] != 0 {
		t.Fatalf("%v", rt.stats)
	}
}

func TestAFullAdminQueueAnswersRateLimitedAtOnce(t *testing.T) {
	rt := idle(t, Options{})
	for i := 0; i < AdminQueue; i++ {
		rt.admin <- node.AdminRead{}
	}
	start := time.Now()
	o := rt.Admin(putA(t, "www.example.com.", 1), "w1", "admin", 5*time.Second)
	if o.Code != "rate_limited" || time.Since(start) > 100*time.Millisecond {
		t.Fatalf("%+v after %v", o, time.Since(start))
	}
	if _, err := rt.Read("status", dns.Name{}, "", time.Second); !errors.As(err, new(*NoAnswer)) {
		t.Fatal("a read the node cannot take must say so, and not look like a missing thing:", err)
	}
}

func TestStoppingAnswersTheCallersThatWait(t *testing.T) {
	rt := idle(t, Options{})
	results := make(chan node.AdminOutcome, 1)
	go func() { results <- rt.Admin(putA(t, "www.example.com.", 1), "w1", "admin", 10*time.Second) }()
	time.Sleep(50 * time.Millisecond) // the request waits in the queue of a loop that never started
	rt.Stop()
	select {
	case o := <-results:
		if o.Status != "unknown" {
			t.Fatalf("%+v", o)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("a caller still waits after the stop")
	}
	if o := rt.Admin(putA(t, "www.example.com.", 1), "w2", "admin", time.Second); o.Code != "not_ready" {
		t.Fatalf("a stopped node answers at once: %+v", o)
	}
	if s, err := rt.Read("status", dns.Name{}, "", time.Second); err != nil || s.(map[string]any)["stopped"] != "stopped" {
		t.Fatalf("the status of a stopped node says why: %v %v", s, err)
	}
}

// --- the senders ------------------------------------------------------------------------------------

type gate struct {
	mu    sync.Mutex
	open  chan struct{}
	sent  [][]byte
	panic bool
}

func (g *gate) Send(dst string, frame []byte) {
	<-g.open
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.panic {
		panic("a transport that fails")
	}
	g.sent = append(g.sent, frame)
}

func frame(kind byte, mark byte) []byte { return []byte{'P', '1', '8', 'N', 1, kind, 0, mark} }

func TestANewerAppendEntriesReplacesTheOneThatWaitedAndOtherFramesStay(t *testing.T) {
	rt := idle(t, Options{})
	g := &gate{open: make(chan struct{})}
	o := newOutbound("n1", g, 8, rt)
	o.start()
	defer o.stop()
	o.put(frame(1, 0)) // taken by the goroutine, which waits at the gate
	time.Sleep(20 * time.Millisecond)
	o.put(frame(appendEntries, 1))
	o.put(frame(3, 2))
	o.put(frame(appendEntries, 3))
	close(g.open)
	waitFor(func() bool { g.mu.Lock(); defer g.mu.Unlock(); return len(g.sent) == 3 }, time.Second)
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.sent) != 3 || g.sent[1][7] != 2 || g.sent[2][7] != 3 {
		t.Fatalf("%v", g.sent)
	}
}

func TestAFullOutboundQueueDropsAndCountsAndAFailingTransportDoesNotEndTheSender(t *testing.T) {
	rt := idle(t, Options{})
	g := &gate{open: make(chan struct{})}
	o := newOutbound("n1", g, 2, rt)
	o.start()
	defer o.stop()
	o.put(frame(1, 0))
	time.Sleep(20 * time.Millisecond)
	for i := 1; i <= 4; i++ {
		o.put(frame(1, byte(i)))
	}
	if rt.stats["outbound_dropped"] != 2 {
		t.Fatal(rt.stats)
	}
	g.mu.Lock()
	g.panic = true
	g.mu.Unlock()
	close(g.open)
	if !waitFor(func() bool { rt.mu.Lock(); defer rt.mu.Unlock(); return rt.stats["send_errors"] == 3 }, time.Second) {
		t.Fatal("the sender stopped at the first failure:", rt.stats)
	}
}
