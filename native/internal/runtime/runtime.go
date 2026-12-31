package runtime

// The runtime of a node: goroutines, queues and clocks around a node.Core (docs/architecture/architecture.md sections 2, 4.3, 6). Port of
// src/p18/adapters/runtime.py.
//
// The core is a function from events to actions. This package is what runs it:
//
//   - One loop goroutine owns the core. It takes events from bounded queues, calls Handle, and carries out the actions. Nothing else
//     touches the core, so the core needs no lock.
//   - Ticks come from the loop itself, every TickMs.
//   - Frames from peers are put in the inbox by Deliver, which never blocks: when the inbox is full the newest frame is dropped and
//     counted (R3.12: no unbounded queue). Administrative requests have their own small queue; when it is full the answer is
//     rate_limited at once.
//   - Frames to peers go through one bounded queue and one goroutine per peer, so a slow or dead peer cannot hold up the loop. A newer
//     AppendEntries replaces an older one waiting for the same peer: the leader resends from next_index every time, so the newer one
//     carries everything the older one did.
//   - The view is an atomic pointer, replaced by the loop and read without a lock by the DNS goroutines.
//   - DNS is served by the dnsserver of lane A on this node's address, reading that view.

import (
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"p18/internal/admin"
	"p18/internal/adminhttp"
	"p18/internal/dns"
	"p18/internal/dnsserver"
	"p18/internal/faults"
	"p18/internal/node"
	"p18/internal/obs"
	"p18/internal/ops"
	"p18/internal/ports"
	"p18/internal/raft"
	"p18/internal/resolver"
	"p18/internal/state"
	"p18/internal/store"
)

const (
	AdminQueue      = 256
	InboxSize       = 1024
	OutboundSize    = 64
	TickMs          = 10.0
	FramesPerTurn   = 64 // a burst is taken together, but the tick must not starve
	RequestsPerTurn = 32
	appendEntries   = 5 // the type octet of an AppendEntries frame
)

// Transport sends one frame to one peer and never fails (transport.Sender).
type Transport interface {
	Send(dst string, frame []byte)
}

// RecoveryError says that the disk of the node is damaged or unreadable: it must not start.
type RecoveryError struct{ Reason string }

func (e *RecoveryError) Error() string { return e.Reason }

// NoAnswer says that the node could not answer a read: its queue is full, the time is up, or it stopped. It is not "not found".
type NoAnswer struct{ Reason string }

func (e *NoAnswer) Error() string { return e.Reason }

var processStart = time.Now()

// MonotonicMs is the clock of the node: milliseconds of a monotonic clock since the process started.
func MonotonicMs() float64 { return float64(time.Since(processStart).Nanoseconds()) / 1e6 }

// Options of a runtime. A zero field takes its default.
type Options struct {
	Clock        func() float64
	Wall         func() float64
	Rand         ports.RandomMs
	Sink         ports.Sink
	DNSHost      string // "" for no DNS server
	DNSPort      int
	InboxSize    int
	OutboundSize int
	TickMs       float64
	SegmentSize  int64
	// Faults, for a node that takes part in failure tests: they wrap the transport and the clock, and let the loop be paused. Without
	// them none of that exists.
	Faults *faults.Faults
	// AdminHost is where the administrative endpoint (adminhttp, A4) listens, "" for no endpoint. Without AdminKeys it takes unsigned
	// requests, so it must then be a loopback address (adminhttp refuses any other).
	AdminHost string
	AdminPort int
	AdminKeys *admin.Keys
	// AuditFiles keeps audit.log, one record per administrative request. Recover sets it to the node's own files when it is nil; with
	// no files there is no audit file.
	AuditFiles ports.FileStore
}

type arrival struct {
	at    float64
	frame []byte
}

// call is a function for the loop goroutine to run.
type call struct {
	reqID int64
	fn    func() any
}

type Runtime struct {
	cfg      node.Config
	core     *node.Core
	clock    func() float64
	wall     func() float64
	sink     ports.Sink
	reporter *obs.Reporter
	faults   *faults.Faults
	tickMs   float64
	inbox    chan arrival
	held     *arrival // a frame taken from the inbox and kept for the next turn: it arrived after the time the tick of this turn runs at
	admin    chan any
	out      map[string]*outbound
	dns      *dnsserver.Server
	endpoint *adminhttp.Endpoint
	audit    *adminhttp.AuditLog
	files    ports.FileStore
	view     atomic.Pointer[node.View]
	counters atomic.Pointer[map[string]int64] // a copy of the counters of the core, made by the loop after it acts, for Stats
	stopCh   chan struct{}
	stopOnce sync.Once
	loopDone chan struct{}
	started  bool
	lastNow  float64

	mu      sync.Mutex // guards the fields below, never held while the core runs
	futures map[int64]chan any
	nextReq int64
	stats   map[string]int64
	reason  string // why the node stopped; "" while it runs
}

// Recover reads back what the node keeps in files and builds the runtime from it (DS-03 6.5). A damaged disk, or the files of another
// node, give a *RecoveryError: the node must not start on data it cannot trust. What the recovery repaired or skipped goes to the sink.
func Recover(cfg node.Config, files ports.FileStore, transport Transport, opts Options) (*Runtime, error) {
	segment := opts.SegmentSize
	if segment == 0 {
		segment = store.SegmentSize
	}
	rec, err := store.Recover(files, store.Meta{Node: cfg.NodeID, Group: cfg.Cluster}, segment, !cfg.Bootstrap && len(cfg.Peers) > 0)
	if err != nil {
		var serr *store.Error
		if errors.As(err, &serr) {
			return nil, &RecoveryError{serr.Error()}
		}
		return nil, err
	}
	restored, st, err := node.RebuildState(rec.Restored, rec.Snapshot)
	if err != nil {
		return nil, &RecoveryError{err.Error()}
	}
	if opts.AuditFiles == nil {
		opts.AuditFiles = files // the audit file goes on the same disk as the store
	}
	r, err := New(cfg, rec.Store, transport, restored, st, rec.LastCurrentMs, rec.HasLastCurrentMs, opts)
	if err != nil {
		return nil, err
	}
	r.files = files
	r.stats["recovered_entries"] = int64(len(restored.Log))
	for _, note := range rec.Notes {
		r.sink.Log(map[string]any{"event": "recovery", "node": cfg.NodeID, "note": note})
	}
	return r, nil
}

// New builds a runtime around a node made from what the recovery read back.
func New(cfg node.Config, storage node.Storage, transport Transport, restored raft.Restored, st *state.State, lastCurrentMs uint64, hasLastCurrent bool,
	opts Options) (*Runtime, error) {
	if opts.Clock == nil {
		opts.Clock = MonotonicMs
	}
	if opts.Faults != nil {
		transport = opts.Faults.WrapTransport(transport)
		opts.Clock = opts.Faults.Clock.Now // a clock that can drift, over the one given
	}
	if opts.Wall == nil {
		opts.Wall = obs.WallMs
	}
	if opts.Sink == nil {
		opts.Sink = ports.NullSink{}
	}
	if opts.Rand == nil {
		source := rand.New(rand.NewSource(time.Now().UnixNano()))
		var mu sync.Mutex
		opts.Rand = func(lo, hi int64) int64 {
			mu.Lock()
			defer mu.Unlock()
			return lo + source.Int63n(hi-lo+1)
		}
	}
	if opts.InboxSize <= 0 {
		opts.InboxSize = InboxSize
	}
	if opts.OutboundSize <= 0 {
		opts.OutboundSize = OutboundSize
	}
	if opts.TickMs <= 0 {
		opts.TickMs = TickMs
	}
	core, err := node.New(cfg, storage, opts.Rand, opts.Sink, restored, st, lastCurrentMs, hasLastCurrent)
	if err != nil {
		return nil, err
	}
	r := &Runtime{cfg: cfg, core: core, clock: opts.Clock, wall: opts.Wall, sink: opts.Sink, reporter: obs.NewReporter(opts.Sink, cfg.NodeID),
		faults: opts.Faults, tickMs: opts.TickMs, inbox: make(chan arrival, opts.InboxSize), admin: make(chan any, AdminQueue), out: map[string]*outbound{},
		stopCh: make(chan struct{}), loopDone: make(chan struct{}), futures: map[int64]chan any{}, stats: map[string]int64{}}
	if opts.Faults != nil && opts.Faults.OnError == nil {
		opts.Faults.OnError = r.ReportError // what a goroutine of the faults caught goes to the events of the node
	}
	for _, peer := range cfg.Peers {
		r.out[peer] = newOutbound(peer, transport, opts.OutboundSize, r)
	}
	if opts.DNSHost != "" {
		var paused func() bool
		if opts.Faults != nil {
			paused = opts.Faults.Paused
		}
		r.dns = dnsserver.New(opts.DNSHost, opts.DNSPort, func() *node.View { return r.view.Load() },
			dnsserver.Options{Clock: r.clock, Paused: paused, OnError: r.ReportError})
	}
	if opts.AdminHost != "" {
		var auditor adminhttp.Auditor
		if opts.AuditFiles != nil {
			audit, err := adminhttp.OpenAuditLog(opts.AuditFiles, cfg.NodeID, nil)
			if err != nil { // a node that cannot keep its audit file must not take administrative requests
				return nil, fmt.Errorf("the audit file cannot be opened: %w", err)
			}
			r.audit, auditor = audit, audit
			for _, note := range audit.Notes() {
				r.sink.Log(map[string]any{"event": "audit", "node": cfg.NodeID, "note": note})
			}
		}
		wall := r.wall
		endpoint, err := adminhttp.NewEndpoint(r, adminhttp.Options{Host: opts.AdminHost, Port: opts.AdminPort, Keys: opts.AdminKeys,
			WallS: func() float64 { return wall() / 1000 }, Audit: auditor, OnError: r.ReportError})
		if err != nil {
			return nil, err
		}
		r.endpoint = endpoint
	}
	return r, nil
}

// ReportError is the hook of every goroutine of this node: what a handler caught goes to the sink as an error event.
func (r *Runtime) ReportError(where string, failure error) { r.reporter.Report(where, failure) }

// --- lifecycle --------------------------------------------------------------------------------------

// Start publishes the first view, then starts the senders, the loop and the DNS server.
func (r *Runtime) Start() error {
	r.do(r.core.Start(r.clock(), r.wall()))
	for _, o := range r.out {
		o.start()
	}
	r.started = true
	go r.run()
	if r.dns != nil {
		if err := r.dns.Start(); err != nil {
			r.Stop()
			return err
		}
	}
	if r.endpoint != nil {
		r.endpoint.Start()
	}
	return nil
}

// Stop stops the node. Safe before Start and more than once. A node that stops cleanly says so ("stopped", unless an error had already
// given another reason), so that from here on a request is answered at once.
func (r *Runtime) Stop() {
	r.mu.Lock()
	if r.reason == "" {
		r.reason = "stopped"
	}
	r.mu.Unlock()
	r.stopOnce.Do(func() { close(r.stopCh) })
	for _, o := range r.out {
		o.stop()
	}
	if r.endpoint != nil {
		r.endpoint.Stop()
	}
	if r.dns != nil {
		r.dns.Stop()
	}
	if r.started {
		select {
		case <-r.loopDone:
		case <-time.After(2 * time.Second):
		}
	}
	r.failPending()
	if r.audit != nil {
		if err := r.audit.Flush(); err != nil { // the records of reads not flushed yet: a stop is the last chance to make them durable
			r.ReportError("runtime.audit_flush", err)
		}
	}
	if closer, ok := r.files.(interface{ Close() error }); ok { // a store on the file system keeps descriptors open
		if err := closer.Close(); err != nil {
			r.ReportError("runtime.files_close", err)
		}
	}
}

// StoppedReason is why the node stopped, or "" while it runs.
func (r *Runtime) StoppedReason() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.reason
}

// View is the view the node published last.
func (r *Runtime) View() *node.View { return r.view.Load() }

// DNSAddress is where the DNS server listens.
func (r *Runtime) DNSAddress() string {
	if r.dns == nil {
		return ""
	}
	return r.dns.Addr().String()
}

// copyCounters publishes a copy of the counters of the core when they changed. Only the loop goroutine calls it (through do), so the core
// is read by its owner; Stats reads the copy.
func (r *Runtime) copyCounters() {
	counters := r.core.Counters()
	if last := r.counters.Load(); last != nil && len(*last) == len(counters) {
		same := true
		for k, v := range counters {
			if (*last)[k] != int64(v) {
				same = false
				break
			}
		}
		if same {
			return
		}
	}
	copied := make(map[string]int64, len(counters))
	for k, v := range counters {
		copied[k] = int64(v)
	}
	r.counters.Store(&copied)
}

// AdminAddress is where the administrative endpoint listens, "" for none.
func (r *Runtime) AdminAddress() string {
	if r.endpoint == nil {
		return ""
	}
	return r.endpoint.Addr().String()
}

// Stats is the counters of the runtime and of its node (the stats of the control channel and of the status endpoint).
func (r *Runtime) Stats() map[string]any {
	r.mu.Lock()
	out := map[string]any{}
	for k, v := range r.stats {
		out[k] = v
	}
	r.mu.Unlock()
	out["boot_ms"] = r.core.BootMs()
	node := map[string]any{} // the counters of the core, by the names of the status view, as runtime.py gives them
	if counters := r.counters.Load(); counters != nil {
		for k, v := range *counters {
			node[k] = v
		}
	}
	out["node"] = node
	outbound := map[string]any{}
	for peer, o := range r.out {
		outbound[peer] = o.length()
	}
	out["queues"] = map[string]any{"inbox_now": len(r.inbox), "inbox_bound": cap(r.inbox), "admin_now": len(r.admin), "admin_bound": cap(r.admin),
		"outbound_now": outbound}
	if r.dns != nil {
		dnsStats := r.dns.Stats()
		dnsStats["queue_now"] = r.dns.QueueLength()
		out["dns"] = dnsStats
	}
	if r.endpoint != nil {
		out["admin_http"] = r.endpoint.Stats() // requests served and refused, connections turned away, workers busy, requests waiting
	}
	if r.faults != nil {
		out["faults"] = r.faults.State()
	}
	if m, ok := r.files.(interface{ Metrics() map[string]any }); ok {
		out["disk"] = m.Metrics() // how many fsyncs and how long they took
	}
	reported, suppressed := r.reporter.Counts()
	out["errors"] = map[string]any{"reported": reported, "suppressed": suppressed}
	return out
}

func (r *Runtime) count(name string, delta int64) {
	r.mu.Lock()
	r.stats[name] += delta
	r.mu.Unlock()
}

// --- what the transport and the administrative path call --------------------------------------------

// Deliver hands the node a frame from a peer. It never blocks: a full inbox drops the newest frame. The frame is stamped with the time it
// arrived: a heartbeat that waited in the inbox must not count as one that has just been heard.
func (r *Runtime) Deliver(frame []byte) {
	if r.StoppedReason() != "" { // nobody is reading the inbox any more
		r.count("inbox_dropped_stopped", 1)
		return
	}
	select {
	case r.inbox <- arrival{r.clock(), frame}:
		depth := int64(len(r.inbox))
		r.mu.Lock()
		if depth > r.stats["inbox_high_water"] {
			r.stats["inbox_high_water"] = depth // the most frames that ever waited: the bound is the size of the inbox
		}
		r.mu.Unlock()
	default:
		r.count("inbox_dropped", 1)
	}
}

func (r *Runtime) newFuture() (int64, chan any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nextReq++
	ch := make(chan any, 1)
	r.futures[r.nextReq] = ch
	return r.nextReq, ch
}

func (r *Runtime) dropFuture(id int64) {
	r.mu.Lock()
	delete(r.futures, id)
	r.mu.Unlock()
}

// stoppedMark is what a future gets when the node stopped before it was answered.
type stoppedMark struct{}

// Admin submits an operation and waits for its outcome. It blocks the caller, never the loop.
func (r *Runtime) Admin(op *ops.Operation, opID, principal string, timeout time.Duration) node.AdminOutcome {
	if reason := r.StoppedReason(); reason != "" { // nothing was taken: the refusal of DS-03 7.1, at once
		return node.AdminOutcome{Status: "refused", Code: "not_ready", Detail: "the node has stopped: " + reason}
	}
	id, ch := r.newFuture()
	request := node.AdminRequest{ReqID: id, Principal: principal, OpID: opID, Op: op, WallMs: int64(r.wall())}
	select {
	case r.admin <- request:
	default:
		r.dropFuture(id)
		r.count("admin_rate_limited", 1) // the answer is explicit and the queue stays at its bound
		return node.AdminOutcome{Status: "refused", Code: "rate_limited"}
	}
	r.releaseIfStopped()
	select {
	case result := <-ch:
		if outcome, ok := result.(node.AdminOutcome); ok {
			return outcome
		}
		// The request was queued when the node stopped: it may have been appended and committed, so it is unknown and the ID resolves it.
		return node.AdminOutcome{Status: "unknown", Code: "unknown", Detail: "the node stopped: " + r.StoppedReason()}
	case <-time.After(timeout):
		r.dropFuture(id)
		return node.AdminOutcome{Status: "unknown", Code: "unknown", Detail: "no answer in time"}
	}
}

// Read asks the loop for a view of the node: "status", "zones", "zone" or "op". A nil result means one thing: the loop answered and there
// is no such zone or operation. A node that cannot answer gives *NoAnswer, because a missing operation is evidence that it was never
// accepted and a busy node has no such evidence to give (DS-03 6.5).
func (r *Runtime) Read(what string, zone dns.Name, opID string, timeout time.Duration) (any, error) {
	if r.StoppedReason() != "" {
		return r.stoppedRead(what)
	}
	id, ch := r.newFuture()
	select {
	case r.admin <- node.AdminRead{ReqID: id, Principal: "admin", What: what, Zone: zone, OpID: opID}:
	default:
		r.dropFuture(id)
		return nil, &NoAnswer{"the queue of the node is full"}
	}
	r.releaseIfStopped()
	select {
	case result := <-ch:
		if _, stopped := result.(stoppedMark); stopped {
			return r.stoppedRead(what)
		}
		return result, nil
	case <-time.After(timeout):
		r.dropFuture(id)
		return nil, &NoAnswer{"no answer in time"}
	}
}

// stoppedRead is what a read gets from a node whose loop has ended: the status still says why, and the rest is not known.
func (r *Runtime) stoppedRead(what string) (any, error) {
	reason := r.StoppedReason()
	if what != "status" {
		return nil, &NoAnswer{"the node has stopped: " + reason}
	}
	regime := "down"
	if v := r.view.Load(); v != nil {
		regime = string(v.RegimeAt(r.clock()))
	}
	return map[string]any{"node": r.cfg.NodeID, "role": nil, "regime": regime, "stopped": reason}, nil
}

// Observe answers a DNS query as the DNS server would and says in which regime the node was when it did: what a test needs to judge
// the answer. ok is false if the node has no view yet or is paused (a stopped process answers nothing).
func (r *Runtime) Observe(query []byte) (reply []byte, regime string, divergent bool, ok bool) {
	view := r.view.Load()
	if view == nil || (r.faults != nil && r.faults.Paused()) {
		return nil, "", false, false
	}
	now := r.clock()
	reply = resolver.Resolve(view, now, query, true)
	if reply == nil {
		return nil, "", false, false
	}
	return reply, string(view.RegimeAt(now)), len(view.Divergent) > 0, true
}

// Fault applies a fault command. Only a node started with faults takes them.
func (r *Runtime) Fault(command map[string]any, timeout time.Duration) map[string]any {
	if r.faults == nil {
		return map[string]any{"ok": false, "error": "this node was not started for fault injection"}
	}
	return r.faults.Apply(command, func(zoneText, name, value string) string {
		result, err := r.InLoop(func(c *node.Core) any { return faults.CorruptRecord(c.State, zoneText, name, value) }, timeout)
		if err != nil {
			return err.Error()
		}
		return result.(string)
	})
}

// InLoop runs fn on the loop goroutine, which owns the core, and returns what it returns.
func (r *Runtime) InLoop(fn func(*node.Core) any, timeout time.Duration) (any, error) {
	if reason := r.StoppedReason(); reason != "" {
		return nil, &NoAnswer{"the node has stopped: " + reason}
	}
	id, ch := r.newFuture()
	select {
	case r.admin <- call{id, func() any { return fn(r.core) }}:
	default:
		r.dropFuture(id)
		return nil, &NoAnswer{"the node is busy"}
	}
	r.releaseIfStopped()
	select {
	case result := <-ch:
		if _, stopped := result.(stoppedMark); stopped {
			return nil, &NoAnswer{"the node has stopped: " + r.StoppedReason()}
		}
		return result, nil
	case <-time.After(timeout):
		r.dropFuture(id)
		return nil, &NoAnswer{"the node did not answer in time"}
	}
}

// releaseIfStopped completes the futures if the node stopped after one was registered: Stop sets the reason before it completes the
// pending futures, so either the reason is seen here or the future is seen there.
func (r *Runtime) releaseIfStopped() {
	if r.StoppedReason() != "" {
		r.failPending()
	}
}

// failPending completes every future that is waiting for the loop: the callers read it as "the node stopped".
func (r *Runtime) failPending() {
	r.mu.Lock()
	pending := r.futures
	r.futures = map[int64]chan any{}
	r.mu.Unlock()
	for _, ch := range pending {
		select {
		case ch <- stoppedMark{}:
		default:
		}
	}
}

func (r *Runtime) complete(id any, value any) {
	key, ok := id.(int64)
	if !ok {
		return
	}
	r.mu.Lock()
	ch := r.futures[key]
	delete(r.futures, key)
	r.mu.Unlock()
	if ch != nil {
		select {
		case ch <- value:
		default:
		}
	}
}

// --- the loop ---------------------------------------------------------------------------------------

// run is the goroutine of the node. Nothing may end it without a word: the node that stops says why, the status still answers, and
// what was waiting for the loop is told (DS-03 6.5, R7).
func (r *Runtime) run() {
	defer close(r.loopDone)
	defer func() {
		if p := recover(); p != nil { // a defect outside what the core guards: the loop is gone, and so is the node, so say it
			reason := fmt.Sprintf("internal error: %v", p)
			r.sink.Log(map[string]any{"event": "stop", "node": r.cfg.NodeID, "reason": reason})
			r.mu.Lock()
			r.reason = reason
			r.mu.Unlock()
			r.stopOnce.Do(func() { close(r.stopCh) })
			r.failPending()
		}
	}()
	r.loop()
}

func (r *Runtime) loop() {
	nextTick := r.clock()
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		if r.faults != nil && r.faults.Paused() {
			select { // a stopped process: frames and requests wait in their queues
			case <-r.stopCh:
				return
			case <-time.After(5 * time.Millisecond):
			}
			continue
		}
		wait := time.Duration(max(0, min(nextTick-r.clock(), 50)) * float64(time.Millisecond))
		inbox := r.inbox
		if r.held != nil { // the frame kept from the last turn goes before any newer one: do not wait, and do not take from the inbox here
			wait, inbox = 0, nil
		}
		timer.Reset(wait)
		var first any
		framesTaken := 0
		select {
		case <-r.stopCh:
			return
		case a := <-inbox:
			if !r.holdWhilePaused() {
				return
			}
			r.handleFrame(a)
			framesTaken = 1
		case item := <-r.admin:
			first = item
			if !r.holdWhilePaused() {
				return
			}
		case <-timer.C:
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		if r.stopping() {
			return
		}
		// Every turn takes the frames that wait before the requests and the tick, whichever woke the loop, as runtime.py does. A select picks
		// at random among the channels that are ready, so without this a tick could come first: it moves the core's clock to now, and a
		// heartbeat that waited behind it would then be handled as if it had just arrived, giving a lease that runs from now while the commit it
		// announces is old. On a follower whose disk is slow that is a Fresh answer behind the commit (SC-13b, INV-6). For the same reason
		// every frame that arrived before the time the tick and the requests of this turn run at is taken first, past FramesPerTurn if it
		// must: a node that wakes from a pause finds more than that waiting, and the ones left for a later turn would be handled after
		// the tick, so with that time (SC-11c).
		r.takeFrames(framesTaken, r.clock())
		r.takeRequests(first)
		if now := r.clock(); now >= nextTick {
			r.lastNow = max(r.lastNow, now)
			r.do(r.core.Handle(node.Tick{NowMs: now, WallMs: r.wall()}))
			nextTick = max(nextTick+r.tickMs, now)
		}
	}
}

// holdWhilePaused waits while the node is paused, holding what the loop has just taken: a pause that came while the loop waited for work
// must stop it before it handles that work, as a stopped process would. It is false if the node stopped meanwhile.
func (r *Runtime) holdWhilePaused() bool {
	for r.faults != nil && r.faults.Paused() {
		select {
		case <-r.stopCh:
			return false
		case <-time.After(5 * time.Millisecond):
		}
	}
	return true
}

func (r *Runtime) stopping() bool {
	select {
	case <-r.stopCh:
		return true
	default:
		return false
	}
}

// takeRequests takes the administrative requests that are waiting, up to RequestsPerTurn: those that come together are one batch, so one
// write of the log and one frame to each peer.
func (r *Runtime) takeRequests(first any) {
	var waiting []node.AdminRequest
	handle := func(item any) {
		if request, ok := item.(node.AdminRequest); ok {
			waiting = append(waiting, request)
			return
		}
		r.takeAdmin(&waiting) // what came before keeps its place before this
		now := r.clock()
		switch v := item.(type) {
		case call:
			r.answerCall(v)
		case node.SnapshotPrepared:
			r.lastNow = max(r.lastNow, now)
			v.NowMs = now
			r.do(r.core.Handle(v))
		case node.AdminRead:
			r.lastNow = max(r.lastNow, now)
			v.NowMs = now
			r.do(r.core.Handle(v))
		}
	}
	taken := 0
	if first != nil {
		handle(first)
		taken++
	}
	for ; taken < RequestsPerTurn; taken++ {
		select {
		case item := <-r.admin:
			handle(item)
			continue
		default:
		}
		break
	}
	r.takeAdmin(&waiting)
}

// takeAdmin gives the core the requests collected so far, as one batch.
func (r *Runtime) takeAdmin(waiting *[]node.AdminRequest) {
	if len(*waiting) == 0 {
		return
	}
	now := r.clock()
	r.lastNow = max(r.lastNow, now)
	requests := make([]node.AdminRequest, len(*waiting))
	for i, request := range *waiting {
		request.NowMs = now // the request carries the time at which the loop takes it
		requests[i] = request
	}
	*waiting = (*waiting)[:0]
	r.do(r.core.Handle(node.AdminBatch{NowMs: now, Requests: requests}))
}

// handleFrame hands the core a frame with the time it arrived, but never earlier than the last event the core saw: its clock does not
// go back.
// takeFrames handles the frames that wait: up to FramesPerTurn in the turn, counting the taken ones already handled, and past that every
// frame that arrived by until. The first one that arrived later is kept for the next turn, so the tick does not starve under a stream of
// frames and none is handled out of order.
func (r *Runtime) takeFrames(taken int, until float64) {
	for ; ; taken++ {
		if r.faults != nil && r.faults.Paused() {
			return // a node paused since the loop woke: the frames wait in the inbox, as in a stopped process
		}
		var a arrival
		if r.held != nil {
			a, r.held = *r.held, nil
		} else {
			select {
			case a = <-r.inbox:
			default:
				return
			}
		}
		if taken >= FramesPerTurn && a.at > until {
			r.held = &a
			return
		}
		r.handleFrame(a)
	}
}

func (r *Runtime) handleFrame(a arrival) {
	r.lastNow = max(a.at, r.lastNow)
	r.do(r.core.Handle(node.Frame{NowMs: r.lastNow, Data: a.frame}))
}

func (r *Runtime) answerCall(c call) {
	var result any
	func() {
		defer func() {
			if p := recover(); p != nil {
				result = fmt.Sprint(p)
			}
		}()
		result = c.fn()
	}()
	r.complete(c.reqID, result)
}

func (r *Runtime) do(actions []node.Action) {
	defer r.copyCounters()
	for _, action := range actions {
		switch a := action.(type) {
		case node.Send:
			if o := r.out[a.Dst]; o != nil {
				o.put(a.Frame)
			}
		case node.Publish:
			r.view.Store(a.View)
		case node.AdminReply:
			r.complete(a.ReqID, a.Outcome)
		case node.ReadReply:
			r.complete(a.ReqID, a.Data)
		case node.PrepareSnapshot:
			go r.prepareSnapshot(a)
		case node.Stop:
			r.mu.Lock()
			r.reason = a.Reason
			r.mu.Unlock()
			r.stopOnce.Do(func() { close(r.stopCh) })
			r.failPending()
		}
	}
}

// prepareSnapshot encodes a snapshot off the loop and gives it back to the loop to write. Only the capture is read here, and it is
// immutable: nothing the loop owns is touched.
func (r *Runtime) prepareSnapshot(a node.PrepareSnapshot) {
	event := node.SnapshotPrepared{Index: a.Index, Term: a.Term}
	func() {
		defer func() {
			if p := recover(); p != nil { // the loop must be told whatever went wrong, so that it stops and says why
				event.Data, event.Error = nil, fmt.Sprint(p)
			}
		}()
		data, err := store.EncodeSnapshot(store.Snapshot{Index: a.Index, Term: a.Term, State: a.Capture.Body()})
		if err != nil {
			event.Error = err.Error()
		} else {
			event.Data = data
		}
	}()
	for {
		select {
		case r.admin <- event:
			return
		case <-r.stopCh:
			return
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// --- the senders ------------------------------------------------------------------------------------

// outbound is a bounded queue of frames for one peer, drained by its own goroutine.
type outbound struct {
	dst       string
	transport Transport
	capacity  int
	r         *Runtime
	mu        sync.Mutex
	cond      *sync.Cond
	frames    [][]byte
	stopped   bool
}

func newOutbound(dst string, t Transport, capacity int, r *Runtime) *outbound {
	o := &outbound{dst: dst, transport: t, capacity: capacity, r: r}
	o.cond = sync.NewCond(&o.mu)
	return o
}

func (o *outbound) start() { go o.run() }

func (o *outbound) stop() {
	o.mu.Lock()
	o.stopped = true
	o.cond.Broadcast()
	o.mu.Unlock()
}

func (o *outbound) length() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.frames)
}

func (o *outbound) put(frame []byte) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(frame) > 5 && frame[5] == appendEntries {
		kept := o.frames[:0:0]
		for _, f := range o.frames {
			if f[5] != appendEntries {
				kept = append(kept, f)
			}
		}
		o.frames = kept // the newer AppendEntries replaces the one still waiting
	}
	if len(o.frames) >= o.capacity {
		o.r.count("outbound_dropped", 1)
		return
	}
	o.frames = append(o.frames, frame)
	o.cond.Signal()
}

func (o *outbound) run() {
	for {
		o.mu.Lock()
		for len(o.frames) == 0 && !o.stopped {
			o.cond.Wait()
		}
		if o.stopped {
			o.mu.Unlock()
			return
		}
		frame := o.frames[0]
		o.frames = o.frames[1:]
		o.mu.Unlock()
		o.send(frame)
	}
}

// send hands a frame to the transport: a transport must not panic, but one that does must not end the goroutine.
func (o *outbound) send(frame []byte) {
	defer func() {
		if p := recover(); p != nil {
			o.r.count("send_errors", 1)
			o.r.ReportError("runtime.send", obs.Failure(p))
		}
	}()
	o.transport.Send(o.dst, frame)
}
