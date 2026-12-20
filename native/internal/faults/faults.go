package faults

// Faults inside one node (docs/testing/test-plan.md section 7). Port of src/p18/adapters/faults.py.
//
// A node that is opted in to fault injection has a Faults value. The driver of a scenario sends it commands, one object each
// ({"do": "loss", "rate": 0.2}), and the node changes how it behaves from then on. There is no proxy between the nodes: the faults are
// wrappers around what the node already uses.
//
//	block peers                    frames to those peers are dropped; a partition is a block on every node, each blocking the other side
//	heal                           no peer is blocked
//	loss rate                      each frame to a peer is dropped with that probability
//	duplicate rate                 each frame is sent twice with that probability
//	delay min max                  each frame waits a random time in milliseconds before it is sent, so frames can arrive out of order
//	drift rate                     the clock of the node runs at that many times real time, without a jump
//	pause / resume                 the loop and its DNS answers stop, and later go on; frames that arrive meanwhile wait in the inbox
//	corrupt zone name value        one record changes without a new version: the divergence check must find it
//	crash_at point nth             the process ends, as if killed, the nth time the node reaches that point of what it writes
//	fail_after writes              after that many writes every write of the node fails: the node stops and its status says why
//	slow ms                        every flush and replace takes that long more
//	reset                          every fault above is removed (a corrupted record stays: only a snapshot repairs it)
//
// Commands that cannot be applied come back as {"ok": false, "error": ...}. Nothing here panics to the caller.

import (
	"container/heap"
	"encoding/json"
	"fmt"
	"math/rand"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"p18/internal/dns"
	"p18/internal/obs"
	"p18/internal/state"
	"p18/internal/zone"
)

const MaxDelayMs = 10_000

var Commands = []string{"block", "heal", "loss", "duplicate", "delay", "drift", "pause", "resume", "corrupt", "crash_at", "fail_after", "slow",
	"reset"}

// DriftClock runs at Rate times the base clock and never jumps when the rate changes.
type DriftClock struct {
	base  func() float64
	mu    sync.Mutex
	at    float64 // base time at the last change
	local float64 // local time at the last change
	rate  float64
}

func NewDriftClock(base func() float64) *DriftClock {
	now := base()
	return &DriftClock{base: base, at: now, local: now, rate: 1}
}

func (c *DriftClock) Now() float64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.local + (c.base()-c.at)*c.rate
}

func (c *DriftClock) Rate() float64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rate
}

func (c *DriftClock) SetRate(rate float64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.base()
	c.local, c.at, c.rate = c.local+(now-c.at)*c.rate, now, rate
}

// Sender is what the faulty transport sends through: transport.Sender.
type Sender interface {
	Send(dst string, frame []byte)
}

type delayed struct {
	due   time.Time
	seq   int
	dst   string
	frame []byte
}

type delayHeap []delayed

func (h delayHeap) Len() int { return len(h) }
func (h delayHeap) Less(i, j int) bool {
	if !h[i].due.Equal(h[j].due) {
		return h[i].due.Before(h[j].due)
	}
	return h[i].seq < h[j].seq
}
func (h delayHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *delayHeap) Push(x any)   { *h = append(*h, x.(delayed)) }
func (h *delayHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

// delayLine sends frames at their due time, from one goroutine, in the order of their due times.
type delayLine struct {
	inner   Sender
	onError func(string, error)
	mu      sync.Mutex
	cond    *sync.Cond
	heap    delayHeap
	seq     int
}

func newDelayLine(inner Sender, onError func(string, error)) *delayLine {
	l := &delayLine{inner: inner, onError: onError}
	l.cond = sync.NewCond(&l.mu)
	go l.run()
	return l
}

func (l *delayLine) put(due time.Time, dst string, frame []byte) {
	l.mu.Lock()
	l.seq++
	heap.Push(&l.heap, delayed{due, l.seq, dst, frame})
	l.cond.Signal()
	l.mu.Unlock()
}

func (l *delayLine) run() {
	for {
		l.mu.Lock()
		for len(l.heap) == 0 {
			l.cond.Wait()
		}
		wait := time.Until(l.heap[0].due)
		if wait > 0 {
			l.mu.Unlock()
			time.Sleep(min(wait, 5*time.Millisecond)) // short naps: a frame put meanwhile may be due sooner
			continue
		}
		d := heap.Pop(&l.heap).(delayed)
		l.mu.Unlock()
		l.send(d)
	}
}

func (l *delayLine) send(d delayed) {
	defer func() {
		if r := recover(); r != nil { // the inner transport must not panic; if it does, the frame is lost, and the failure is reported
			obs.Report(l.onError, "faults.delay_line", obs.Failure(r))
		}
	}()
	l.inner.Send(d.dst, d.frame)
}

// Transport is the transport of a node with faults in front of another transport.
type Transport struct {
	inner     Sender
	f         *Faults
	mu        sync.Mutex
	blocked   map[string]bool
	loss      float64
	duplicate float64
	delayMin  float64
	delayMax  float64
	counts    map[string]int64
	line      *delayLine
}

func (t *Transport) Send(dst string, frame []byte) {
	if t.f.Paused() {
		t.count("paused") // a stopped process sends nothing
		return
	}
	t.mu.Lock()
	if t.blocked[dst] {
		t.counts["blocked"]++
		t.mu.Unlock()
		return
	}
	if t.loss > 0 && t.f.random() < t.loss {
		t.counts["lost"]++
		t.mu.Unlock()
		return
	}
	copies := 1
	if t.duplicate > 0 && t.f.random() < t.duplicate {
		copies = 2
		t.counts["duplicated"]++
	}
	low, high := t.delayMin, t.delayMax
	waits := make([]float64, copies)
	for i := range waits {
		if high > 0 {
			waits[i] = low + (high-low)*t.f.random()
		}
	}
	t.mu.Unlock()
	for _, wait := range waits {
		if wait <= 0 {
			t.inner.Send(dst, frame)
			continue
		}
		t.count("delayed")
		t.mu.Lock()
		if t.line == nil {
			t.line = newDelayLine(t.inner, t.f.OnError)
		}
		line := t.line
		t.mu.Unlock()
		line.put(time.Now().Add(time.Duration(wait*float64(time.Millisecond))), dst, frame)
	}
}

func (t *Transport) count(name string) {
	t.mu.Lock()
	t.counts[name]++
	t.mu.Unlock()
}

// Faults is the fault state of one node. Apply changes it; the wrappers read it.
type Faults struct {
	OnError   func(string, error) // told of a failure that a goroutine of the faults caught: the node gives its own
	Clock     *DriftClock
	rngMu     sync.Mutex
	rng       *rand.Rand
	paused    atomic.Bool
	transport *Transport
	files     *Files
	logMu     sync.Mutex
	log       []map[string]any
}

// New is the faults of a node whose clock is base, with the seed that fixes which frames the loss and delay faults pick.
func New(base func() float64, seed int64) *Faults {
	return &Faults{Clock: NewDriftClock(base), rng: rand.New(rand.NewSource(seed))}
}

func (f *Faults) random() float64 {
	f.rngMu.Lock()
	defer f.rngMu.Unlock()
	return f.rng.Float64()
}

// WrapTransport puts the faults in front of the transport of the node.
func (f *Faults) WrapTransport(inner Sender) *Transport {
	f.transport = &Transport{inner: inner, f: f, blocked: map[string]bool{}, counts: map[string]int64{"blocked": 0, "lost": 0, "duplicated": 0,
		"delayed": 0, "paused": 0}}
	return f.transport
}

// AttachFiles gives the faults the disk wrapper of the node.
func (f *Faults) AttachFiles(files *Files) { f.files = files }

func (f *Faults) Paused() bool { return f.paused.Load() }

func number(v any) (float64, bool) {
	switch x := v.(type) {
	case json.Number:
		f, err := x.Float64()
		return f, err == nil
	case float64:
		return x, true
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	}
	return 0, false
}

func rate(command map[string]any) (float64, bool) {
	r, ok := number(command["rate"])
	return r, ok && r >= 0 && r <= 1
}

// Apply applies a command. corrupt(zone, name, value) runs the corruption on the goroutine that owns the state and returns an error
// text, or "".
func (f *Faults) Apply(command map[string]any, corrupt func(zone, name, value string) string) (out map[string]any) {
	defer func() {
		if r := recover(); r != nil { // a bad command from the driver must not hurt the node
			out = map[string]any{"ok": false, "error": fmt.Sprint(r)}
		}
	}()
	return f.apply(command, corrupt)
}

func fail(format string, args ...any) map[string]any {
	return map[string]any{"ok": false, "error": fmt.Sprintf(format, args...)}
}

func (f *Faults) apply(command map[string]any, corrupt func(zone, name, value string) string) map[string]any {
	what, _ := command["do"].(string)
	known := false
	for _, c := range Commands {
		known = known || c == what
	}
	if !known {
		return fail("do is one of %s", strings.Join(Commands, ", "))
	}
	net := f.transport
	switch what {
	case "block":
		list, ok := command["peers"].([]any)
		peers := map[string]bool{}
		for _, p := range list {
			name, isText := p.(string)
			ok = ok && isText
			peers[name] = true
		}
		if !ok {
			return fail("peers is a list of node names")
		}
		net.mu.Lock()
		net.blocked = peers
		net.mu.Unlock()
	case "heal":
		net.mu.Lock()
		net.blocked = map[string]bool{}
		net.mu.Unlock()
	case "loss", "duplicate":
		r, ok := rate(command)
		if !ok {
			return fail("rate is a number from 0 to 1")
		}
		net.mu.Lock()
		if what == "loss" {
			net.loss = r
		} else {
			net.duplicate = r
		}
		net.mu.Unlock()
	case "delay":
		low, ok1 := number(command["min"])
		high, ok2 := number(command["max"])
		if !ok1 || !ok2 || low < 0 || high > MaxDelayMs || low > high {
			return fail("delay needs 0 <= min <= max <= %d ms", MaxDelayMs)
		}
		net.mu.Lock()
		net.delayMin, net.delayMax = low, high
		net.mu.Unlock()
	case "drift":
		r, ok := number(command["rate"])
		if !ok || r < 0.5 || r > 2 {
			return fail("rate is between 0.5 and 2")
		}
		f.Clock.SetRate(r)
	case "pause":
		f.paused.Store(true)
	case "resume":
		f.paused.Store(false)
	case "corrupt":
		if corrupt == nil {
			return fail("this node cannot corrupt a record")
		}
		zone, ok1 := command["zone"].(string)
		name, ok2 := command["name"].(string)
		value, ok3 := command["value"].(string)
		if !ok1 || !ok2 || !ok3 {
			return fail("corrupt needs zone, name and value as text")
		}
		if problem := corrupt(zone, name, value); problem != "" {
			return fail("%s", problem)
		}
	case "crash_at", "fail_after", "slow":
		if f.files == nil {
			return fail("this node has no disk wrapper")
		}
		var err error
		switch what {
		case "crash_at":
			point, _ := command["point"].(string)
			nth := 1.0
			if v, given := command["nth"]; given {
				nth, _ = number(v)
			}
			err = f.files.CrashAt(point, nth)
		case "fail_after":
			writes, ok := number(command["writes"])
			if !ok {
				writes = -1
			}
			err = f.files.FailAfter(writes)
		case "slow":
			ms, ok := number(command["ms"])
			if !ok {
				ms = -1
			}
			err = f.files.Slow(ms)
		}
		if err != nil {
			return fail("ValueError: %s", err)
		}
	case "reset":
		net.mu.Lock()
		net.blocked, net.loss, net.duplicate, net.delayMin, net.delayMax = map[string]bool{}, 0, 0, 0, 0
		net.mu.Unlock()
		if f.files != nil {
			f.files.Disarm()
		}
		f.Clock.SetRate(1)
		f.paused.Store(false)
	}
	copied := map[string]any{"t": f.Clock.Now()}
	for k, v := range command {
		copied[k] = v
	}
	f.logMu.Lock()
	f.log = append(f.log, copied)
	f.logMu.Unlock()
	out := f.State()
	out["ok"] = true
	return out
}

// State is what the faults are now: the answer to every command and a part of the stats.
func (f *Faults) State() map[string]any {
	net := f.transport
	net.mu.Lock()
	blocked := []string{}
	for p := range net.blocked {
		blocked = append(blocked, p)
	}
	sort.Strings(blocked)
	counts := map[string]any{}
	for k, v := range net.counts {
		counts[k] = v
	}
	out := map[string]any{"blocked": blocked, "loss": net.loss, "duplicate": net.duplicate, "delay": []any{net.delayMin, net.delayMax},
		"counts": counts}
	net.mu.Unlock()
	out["drift"] = f.Clock.Rate()
	out["paused"] = f.Paused()
	if f.files != nil {
		if armed := f.files.Armed(); armed != "" {
			out["armed"] = armed
		} else {
			out["armed"] = nil
		}
	} else {
		out["armed"] = nil
	}
	return out
}

// CorruptRecord replaces the A record at name in the zone by address, without a new version. It returns an error text, or "". The
// caller must be the goroutine that owns the state; the state takes a new generation, so the node publishes a new view.
func CorruptRecord(st *state.State, zoneText, nameText, address string) string {
	apex, err1 := dns.ParseName(zoneText)
	name, err2 := dns.ParseName(nameText)
	if err1 != nil || err2 != nil {
		return "corrupt needs zone, name and value as text"
	}
	good := st.Zone(apex)
	if good == nil {
		return "the node has no zone " + apex.String()
	}
	var octets [4]byte
	parts := strings.Split(address, ".")
	if len(parts) != 4 {
		return "value must be an IPv4 address"
	}
	for i, p := range parts {
		var n int
		if _, err := fmt.Sscanf(p, "%d", &n); err != nil || n < 0 || n > 255 || fmt.Sprint(n) != p {
			return "value must be an IPv4 address"
		}
		octets[i] = byte(n)
	}
	rrset, zerr := zone.MakeRRset(name, int64(dns.TypeA), 60, []dns.Rdata{dns.A{Address: octets[:]}})
	if zerr != nil {
		return zerr.Error()
	}
	changed, zerr := good.WithRRset(rrset)
	if zerr != nil {
		return zerr.Error()
	}
	st.ReplaceZoneForFaults(changed.WithVersion(good.Version))
	return ""
}
