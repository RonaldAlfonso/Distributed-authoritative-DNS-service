package node

// The node core (components C4 node-fsm and C5 repl-logic; docs/architecture/architecture.md section 3). Port of src/p18/core/node.py.
//
// A node is a function from events to actions. The runtime (or a simulation) feeds it events and carries out the actions it returns; the
// core itself reads no clock, draws no random number, touches no disk except through its storage port, and sends nothing:
//
//	Tick, Frame, AdminRequest, AdminBatch, AdminRead, SnapshotPrepared        the events
//	Send, AdminReply, ReadReply, Publish, PrepareSnapshot, Stop                 the actions
//
// Inside it joins three things that were built apart: the replicated log (raft), the replicated state that applies committed entries
// (state) and the frame codec (msg).
//
// Administrative writes (DS-03 4.2, 4.3). Only the leader takes them, and only once it has committed an entry of its own term. It first
// looks the ID up in the table and in the entries appended but not yet applied, so a retry gets the recorded outcome. New requests are
// appended and replicated, those of one batch as one write of the log and one frame to each peer, and a reply is sent when the entry is
// applied. If the node stops being leader, or the entry does not apply within AdminTimeoutMs, the reply is Unknown, and the client
// retries with the same ID.
//
// The view. After every event the core computes freshUntil: the time until which the node proves it is current. For a follower it is the
// end of its lease, and only while it has applied everything the leader announced; for a leader it is the (quorum-1)-th newest
// acknowledgement plus the step-down time. It publishes a new view when that changes, when the zones change, when a zone is found
// divergent, and about every ViewRefreshMs while fresh. A node is Starting, and answers SERVFAIL, until it has been fresh once.
//
// Divergence. The leader sends a hash of each zone with its heartbeats. A follower that holds the same version of a zone compares hashes;
// a different one marks the zone divergent and the view makes the node answer SERVFAIL for it, until a later comparison matches.
//
// All times are the node's own monotonic milliseconds. The wall clock appears only in the at of an entry and in the boot of the frames.

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"

	"p18/internal/dns"
	"p18/internal/msg"
	"p18/internal/ops"
	"p18/internal/ports"
	"p18/internal/raft"
	"p18/internal/state"
	"p18/internal/store"
	"p18/internal/zone"
)

// Inf stands for "never": a time later than any the node will see.
const Inf = float64(1 << 62)

// TimeWindowS is the tolerance of the time of a signed request (DS-03 8.4): auth.TIME_WINDOW_S.
const TimeWindowS = 300

type Config struct {
	Cluster        string
	NodeID         string
	Peers          []string
	BootMs         uint64 // wall-clock time at which this process started: a larger value is a newer process
	Key            []byte // cluster key for the MAC of frames; nil disables it
	Raft           raft.Config
	AdminTimeoutMs float64
	ViewRefreshMs  float64
	MaxEntryBytes  int
	SnapshotEvery  uint64 // entries applied since the last snapshot that make the node take one (DS-03 6.4); 0: never
	LogKeep        uint64 // entries before the newest snapshot that stay in the log
	HintEveryMs    float64
	Bootstrap      bool // this node is one of the founders of the group
	MaxWriteRate   int  // operations a second that the leader appends; 0: no limit
	WriteBurst     int  // operations the leader appends at once after a quiet time
}

// DefaultConfig is the configuration of node.py for one node.
func DefaultConfig(cluster, nodeID string, peers []string, bootMs uint64) Config {
	return Config{Cluster: cluster, NodeID: nodeID, Peers: peers, BootMs: bootMs, Raft: raft.DefaultConfig(), AdminTimeoutMs: 5000,
		ViewRefreshMs: 50, MaxEntryBytes: 1_000_000, SnapshotEvery: 1000, LogKeep: 1000, HintEveryMs: 1000, MaxWriteRate: 100,
		WriteBurst: 1000}
}

// WriteWindowOperations is the most operations the leader appends while a signed request can still be repeated: the burst and the rate
// over twice the time window. The table of IDs must keep more than this.
func WriteWindowOperations(rate, burst int) int { return burst + rate*2*TimeWindowS }

// Storage is what the node keeps on its disk: the storage of Raft, the snapshots, the hint and meta. *store.Store implements it.
type Storage interface {
	ports.RaftStorage[raft.Entry]
	Meta() store.Meta
	UpdateMeta(joining bool, bootMs uint64) error
	SnapshotIndexes() ([]uint64, error)
	SnapshotFile(index uint64) ([]byte, bool, error)
	SaveSnapshotBytes(index uint64, data []byte) error
	Compact(keepFrom uint64) (int, error)
	InstallSnapshot(s store.Snapshot) error
	SaveHint(h store.Hint) error
}

var _ Storage = (*store.Store)(nil)

// --- events -----------------------------------------------------------------------------------------

type Event interface{ at() float64 }

type Tick struct {
	NowMs  float64
	WallMs float64 // the wall clock, for the hint file; 0 if the runtime does not give it, and then no hint is written
}

type Frame struct {
	NowMs float64
	Data  []byte
}

// SnapshotPrepared is the answer to PrepareSnapshot: the encoded snapshot (store.EncodeSnapshot), or why it could not be made.
type SnapshotPrepared struct {
	NowMs float64
	Index uint64
	Term  uint64
	Data  []byte
	Error string
}

type AdminRequest struct {
	NowMs     float64
	ReqID     any
	Principal string
	OpID      string
	Op        *ops.Operation
	WallMs    int64 // the runtime's wall clock: stored in the entry as at
}

// AdminBatch is the administrative requests the loop found waiting, in the order they came. They are decided one by one, but what they
// add to the log is written to disk once and sent to each peer once.
type AdminBatch struct {
	NowMs    float64
	Requests []AdminRequest
}

type AdminRead struct {
	NowMs     float64
	ReqID     any
	Principal string
	What      string // "status", "zones", "zone" or "op"
	Zone      dns.Name
	OpID      string // for "op": the ID to look up in the deduplication table
}

func (e Tick) at() float64             { return e.NowMs }
func (e Frame) at() float64            { return e.NowMs }
func (e SnapshotPrepared) at() float64 { return e.NowMs }
func (e AdminRequest) at() float64     { return e.NowMs }
func (e AdminBatch) at() float64       { return e.NowMs }
func (e AdminRead) at() float64        { return e.NowMs }

// --- actions ----------------------------------------------------------------------------------------

type Action interface{ action() }

type Send struct {
	Dst   string
	Frame []byte
}

type AdminOutcome struct {
	Status     string // "accepted", "rejected", "refused" or "unknown"
	Code       string // applied, no_change, a rejection code of DS-03 2.2, a refusal code, or "unknown"
	Version    uint64
	HasVersion bool
	Index      uint64
	HasIndex   bool
	Detail     string
	Leader     string // on not_leader: who to ask instead
	Duplicate  bool   // the ID had been applied before: this is the recorded outcome
}

type AdminReply struct {
	ReqID   any
	Outcome AdminOutcome
}

type ReadReply struct {
	ReqID any
	Data  any
}

type Publish struct{ View *View }

// PrepareSnapshot asks the runtime to encode a snapshot of Capture with store.EncodeSnapshot and answer with SnapshotPrepared. Encoding
// the whole state grows with its size, so the runtime does it off the loop; the files are still written by the loop, when the answer
// comes, because they have one owner.
type PrepareSnapshot struct {
	Index   uint64
	Term    uint64
	Capture state.Capture
}

type Stop struct{ Reason string }

func (Send) action()            {}
func (AdminReply) action()      {}
func (ReadReply) action()       {}
func (Publish) action()         {}
func (PrepareSnapshot) action() {}
func (Stop) action()            {}

type waiter struct {
	reqID     any
	opID      string
	principal string
	deadline  float64
}

// failure carries an error out of the event that met it, to the Stop of handle.
type failure struct{ err error }

func must(err error) {
	if err != nil {
		panic(failure{err})
	}
}

// --- the node ---------------------------------------------------------------------------------------

type Core struct {
	cfg     Config
	sink    ports.Sink
	State   *state.State
	storage Storage
	Raft    *raft.Node
	joining bool
	bootMs  uint64
	sender  *msg.Sender
	tracker *msg.PeerTracker

	tokens   float64
	tokensAt float64
	hasToken bool

	// OnStateReplaced is called with the new state after a snapshot from the leader replaced it.
	OnStateReplaced func(*state.State)

	restoredLastCurrent    uint64
	hasRestoredLastCurrent bool
	latestSnapshot         *latest
	snapshotInflight       bool
	lastSnapshot           uint64
	hintAt                 float64
	hasHintAt              bool
	hintFresh              bool

	counters    map[string]int
	divergent   map[string]dns.Name
	waiters     map[uint64]*waiter
	out         []Action
	stopped     bool
	starting    bool
	lastCurrent float64
	view        *View
	signature   *signature
	seenRole    roleSeen
	wasFresh    bool

	startedAt      float64
	freshSince     float64
	hasFreshSince  bool
	divergentSince map[string]float64
	firstFreshAt   float64
	hasFirstFresh  bool
	wallOffset     float64
	hasWallOffset  bool
}

type latest struct {
	index, term uint64
	data        []byte
}

type roleSeen struct {
	role   raft.Role
	leader string
	term   uint64
}

type signature struct {
	generation state.Generation
	divergent  string
	starting   bool
	freshUntil float64
	fresh      bool
}

// New makes the core of a node. restored is what the node read back from its disk (RebuildState); st is the state rebuilt from it, and
// lastCurrentMs the wall-clock time at which the node was last fresh, from the hint (hasLastCurrent false: unknown). An error is a
// configuration or a restored state the node must not start with.
func New(cfg Config, storage Storage, rand ports.RandomMs, sink ports.Sink, restored raft.Restored, st *state.State, lastCurrentMs uint64,
	hasLastCurrent bool) (*Core, error) {
	if sink == nil {
		sink = ports.NullSink{}
	}
	problems := cfg.Raft.Problems()
	if cfg.Raft.MaxBatch > msg.MaxEntries {
		problems = append(problems, fmt.Sprintf("max_batch (%d) is above the %d entries a frame can carry", cfg.Raft.MaxBatch, msg.MaxEntries))
	}
	if cfg.MaxWriteRate < 0 {
		problems = append(problems, "max_write_rate must be a whole number above zero, or None")
	}
	if cfg.WriteBurst < 1 {
		problems = append(problems, "write_burst must be a whole number above zero")
	}
	if len(problems) > 0 {
		return nil, errors.New("invalid configuration: " + strings.Join(problems, "; "))
	}
	for _, text := range cfg.Raft.Advice(200) {
		sink.Log(map[string]any{"event": "config_advice", "node": cfg.NodeID, "advice": text})
	}
	if st == nil {
		st = state.New(state.Cap, state.MaxZones)
	}
	if cfg.MaxWriteRate != 0 {
		// The limit is what keeps the table of operation IDs from forgetting an ID while a signed request that carries it can still be
		// repeated (DS-03 8.4).
		kept, needed := st.DedupCap(), WriteWindowOperations(cfg.MaxWriteRate, cfg.WriteBurst)
		if needed >= kept {
			return nil, fmt.Errorf("invalid configuration: at %d writes a second and a burst of %d the group can append %d operations while "+
				"a signed request is valid, and the table of operation IDs keeps %d", cfg.MaxWriteRate, cfg.WriteBurst, needed, kept)
		}
	}
	if st.LastApplied != restored.Applied {
		return nil, fmt.Errorf("the restored log says %d entries are applied, but the state holds %d", restored.Applied, st.LastApplied)
	}
	c := &Core{cfg: cfg, sink: sink, State: st, storage: storage, counters: map[string]int{}, divergent: map[string]dns.Name{},
		waiters: map[uint64]*waiter{}, divergentSince: map[string]float64{}, seenRole: roleSeen{raft.Follower, "", 0},
		tokens: float64(cfg.WriteBurst), restoredLastCurrent: lastCurrentMs, hasRestoredLastCurrent: hasLastCurrent}
	meta := storage.Meta()
	// What the files say, not what the configuration says: a node does not become a founder by a restart. A group of one has no leader
	// that could bring a node up to date, so nothing can be joining in it.
	c.joining = meta.Joining && len(cfg.Peers) > 0
	// The peers drop the frames of an incarnation older than the one they know. So each start is after the last one, which the files
	// remember (meta), and after the last wall time the previous process reached (the hint).
	after := int64(meta.BootMs)
	if hasLastCurrent {
		after = max(after, int64(lastCurrentMs))
	} else {
		after = max(after, -1)
	}
	c.bootMs = uint64(max(int64(cfg.BootMs), after+1))
	if c.bootMs != meta.BootMs {
		if err := storage.UpdateMeta(meta.Joining, c.bootMs); err != nil {
			return nil, err
		}
	}
	c.sender = msg.NewSender(cfg.Cluster, cfg.NodeID, c.bootMs, cfg.Key)
	c.tracker = msg.NewPeerTracker()
	if restored.Base > 0 {
		c.lastSnapshot = max(restored.Applied, restored.Base)
	}
	indexes, err := storage.SnapshotIndexes()
	if err != nil {
		return nil, err
	}
	if len(indexes) > 0 {
		c.lastSnapshot = indexes[len(indexes)-1]
	}
	r, err := raft.New(cfg.NodeID, cfg.Peers, cfg.Raft, storage, rand, c.apply, restored, snapshots{c}, c.joining)
	if err != nil {
		return nil, err
	}
	c.Raft = r
	c.starting = restored.Applied == 0 // with state loaded the node is Stale or Expired from the start, with none it knows nothing
	return c, nil
}

// --- the interface ----------------------------------------------------------------------------------

// Start gives the first view. With nothing loaded it is Starting: the node answers SERVFAIL until it has been fresh once. With state
// loaded from a snapshot and the hint it is Stale if the node was fresh within the stale window and Expired if longer ago or never known.
func (c *Core) Start(nowMs, wallMs float64) []Action {
	c.out = nil
	c.startedAt = nowMs
	if wallMs != 0 {
		c.wallOffset, c.hasWallOffset = wallMs-nowMs, true
	}
	if !c.starting {
		window := float64(c.Raft.Cfg.StaleWindowMs)
		known := float64(c.restoredLastCurrent)
		if c.hasRestoredLastCurrent && wallMs >= known && wallMs-known <= window {
			c.lastCurrent = nowMs - (wallMs - known)
		} else {
			c.lastCurrent = nowMs - window - 1
		}
		c.Raft.LastCurrent, c.Raft.HasLastCurrent = c.lastCurrent, true
	}
	c.refresh(nowMs, true)
	return c.take()
}

// View is the view last published.
func (c *Core) View() *View { return c.view }

// BootMs is the boot number of this process: a changed value means the process was restarted.
func (c *Core) BootMs() uint64 { return c.bootMs }

// Joining says whether the node is still waiting to be brought up to date by a leader.
func (c *Core) Joining() bool { return c.joining }

// Handle gives the node one event and returns what it must do.
func (c *Core) Handle(event Event) (actions []Action) {
	if c.stopped {
		return nil
	}
	c.out = nil
	defer func() {
		if r := recover(); r != nil { // an invariant of the log or the state broke, the disk failed, or a defect: stop and say why
			var reason string
			if f, ok := r.(failure); ok {
				reason = f.err.Error()
			} else {
				reason = fmt.Sprint(r)
			}
			c.stopped = true
			c.out = append(c.out, Stop{reason})
			c.sink.Log(map[string]any{"event": "stop", "node": c.cfg.NodeID, "reason": reason})
			actions = c.take()
		}
	}()
	if c.view == nil {
		c.refresh(event.at(), true)
	}
	switch e := event.(type) {
	case Tick:
		if e.WallMs != 0 {
			c.wallOffset, c.hasWallOffset = e.WallMs-e.NowMs, true
		}
		c.onTick(e.NowMs)
	case Frame:
		c.onFrame(e.NowMs, e.Data)
	case AdminRequest:
		c.onAdmin(e.NowMs, []AdminRequest{e})
	case AdminBatch:
		c.onAdmin(e.NowMs, e.Requests)
	case AdminRead:
		c.onRead(e)
	case SnapshotPrepared:
		c.onSnapshotPrepared(e)
	default:
		c.count("unknown_event")
	}
	c.refresh(event.at(), false)
	c.maintain(event)
	return c.take()
}

// --- events -----------------------------------------------------------------------------------------

func (c *Core) onTick(now float64) {
	sends, err := c.Raft.Tick(now)
	must(err)
	c.sendAll(sends, now)
	if c.joining && !c.Raft.Joining {
		must(c.storage.UpdateMeta(false, c.storage.Meta().BootMs)) // a restart must not make the node join again
		c.joining = false
		c.sink.Log(map[string]any{"event": "joined", "node": c.cfg.NodeID, "term": c.Raft.Term, "last_applied": c.Raft.LastApplied})
	}
	for _, index := range c.waiterIndexes() {
		w := c.waiters[index]
		if now >= w.deadline {
			delete(c.waiters, index)
			c.reply(w.reqID, AdminOutcome{Status: "unknown", Code: "unknown", Index: index, HasIndex: true, Detail: "no answer in time"}, w.opID)
		}
	}
}

// waiterIndexes is the indexes of the waiters in the order Python's dict holds them: the order they were added, which is index order.
func (c *Core) waiterIndexes() []uint64 {
	out := make([]uint64, 0, len(c.waiters))
	for i := range c.waiters {
		out = append(out, i)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func messageName(m any) string {
	name := fmt.Sprintf("%T", m)
	return name[strings.LastIndex(name, ".")+1:]
}

func (c *Core) onFrame(now float64, data []byte) {
	envelope, ferr := msg.DecodeFrame(data, c.cfg.Cluster, c.cfg.Key)
	if ferr != nil {
		c.count("frame_dropped", "reason", ferr.Code)
		return
	}
	known := false
	for _, p := range c.cfg.Peers {
		known = known || p == envelope.Sender
	}
	if !known {
		c.count("frame_dropped", "reason", "unknown_sender")
		return
	}
	verdict := c.tracker.Check(envelope)
	if !verdict.Process {
		c.count("frame_dropped", "reason", "old_boot")
		return
	}
	message := envelope.Message
	c.count("frame_received", "type", messageName(message))
	wire, ok := c.fromWire(message)
	if !ok {
		return
	}
	leaseBefore, readyBefore := c.Raft.LeaseUntil(), c.Raft.LeaderReady()
	sends, err := c.Raft.Receive(now, envelope.Sender, wire)
	must(err)
	if !verdict.ExtendLease {
		// A repeated or late heartbeat is no sign of life, and no news about the leader either: an older ready = false must not turn a
		// fresh node stale until the next heartbeat.
		c.Raft.RestoreLease(leaseBefore, readyBefore)
		c.count("heartbeat_not_newer")
	}
	if ae, isAppend := message.(msg.AppendEntries); isAppend && ae.Term == c.Raft.Term && c.Raft.LeaderID == envelope.Sender {
		c.checkDigests(ae.Digests, now)
	}
	c.sendAll(sends, now)
}

func notLeader(r *raft.Node) AdminOutcome {
	if r.LeaderID != "" {
		return AdminOutcome{Status: "refused", Code: "not_leader", Leader: r.LeaderID}
	}
	return AdminOutcome{Status: "refused", Code: "no_leader"}
}

type pendingOp struct{ principal, digest string }

func (c *Core) onAdmin(now float64, requests []AdminRequest) {
	r := c.Raft
	if r.Role != raft.Leader || r.CommitIndex < r.TermStartIndex() {
		for _, request := range requests {
			outcome := AdminOutcome{Status: "refused", Code: "not_ready"}
			if r.Role != raft.Leader {
				outcome = notLeader(r)
			}
			c.reply(request.ReqID, outcome, request.OpID)
		}
		return
	}
	var pending map[string]pendingOp // the operations in the log that are not applied yet, read once for the whole batch
	type take struct {
		request AdminRequest
		command state.Command
	}
	var taken []take
	for _, request := range requests {
		command, problem := state.MakeOperationCommand(request.OpID, request.Principal, request.WallMs, request.Op)
		if problem != nil {
			c.reply(request.ReqID, AdminOutcome{Status: "refused", Code: "malformed", Detail: problem.Error()}, request.OpID)
			continue
		}
		if len(state.EncodeEntry(r.LastIndex()+1+uint64(len(taken)), r.Term, command)) > c.cfg.MaxEntryBytes {
			c.reply(request.ReqID, AdminOutcome{Status: "refused", Code: "too_large"}, request.OpID)
			continue
		}
		digest := ops.Digest(request.Op)
		if seen, ok := c.State.Lookup(request.OpID); ok {
			if seen.Principal == request.Principal && seen.Digest == digest {
				status := "rejected"
				if seen.Accepted {
					status = "accepted"
				}
				c.reply(request.ReqID, AdminOutcome{Status: status, Code: seen.Code, Version: seen.Version, HasVersion: seen.HasVersion,
					Index: seen.Index, HasIndex: true, Duplicate: true}, request.OpID)
			} else {
				c.reply(request.ReqID, AdminOutcome{Status: "refused", Code: "id_reused"}, request.OpID)
			}
			continue
		}
		if pending == nil {
			pending = map[string]pendingOp{}
			for _, u := range c.unapplied() {
				pending[u.opID] = pendingOp{u.principal, u.digest}
			}
		}
		if earlier, ok := pending[request.OpID]; ok {
			if earlier == (pendingOp{request.Principal, digest}) {
				c.reply(request.ReqID, AdminOutcome{Status: "unknown", Code: "unknown", Detail: "the same request is already in the log"},
					request.OpID)
			} else {
				c.reply(request.ReqID, AdminOutcome{Status: "refused", Code: "id_reused"}, request.OpID)
			}
			continue
		}
		if !c.takeWriteToken(now) {
			// Not appended, so nothing was decided about it and the client may send it again.
			c.count("admin_write_limited")
			c.reply(request.ReqID, AdminOutcome{Status: "refused", Code: "rate_limited",
				Detail: fmt.Sprintf("the group accepts at most %d writes a second", c.cfg.MaxWriteRate)}, request.OpID)
			continue
		}
		pending[request.OpID] = pendingOp{request.Principal, digest}
		taken = append(taken, take{request, command})
	}
	if len(taken) == 0 {
		return
	}
	first := r.LastIndex() + 1
	// The waiters go in first: in a group of one the entry commits, and is applied, inside ProposeMany.
	for k, t := range taken {
		c.waiters[first+uint64(k)] = &waiter{t.request.ReqID, t.request.OpID, t.request.Principal, now + c.cfg.AdminTimeoutMs}
	}
	commands := make([][]byte, len(taken))
	for k, t := range taken {
		commands[k] = state.CommandToBytes(t.command)
	}
	index, sends, err := r.ProposeMany(now, commands)
	must(err)
	if index == 0 {
		for k, t := range taken {
			delete(c.waiters, first+uint64(k))
			c.reply(t.request.ReqID, notLeader(r), t.request.OpID)
		}
		return
	}
	c.count("admin_batch")
	for k, t := range taken {
		c.count("admin_appended")
		c.logOp("appended", t.request.OpID, "principal", t.request.Principal, "index", first+uint64(k), "term", r.Term)
	}
	c.sendAll(sends, now)
}

// takeWriteToken takes one operation more for the leader to append, or says it has used up the rate. A bucket: WriteBurst operations at
// once, and MaxWriteRate more every second, on the clock of this node only.
func (c *Core) takeWriteToken(now float64) bool {
	rate := c.cfg.MaxWriteRate
	if rate == 0 {
		return true
	}
	if c.hasToken && now > c.tokensAt {
		c.tokens = math.Min(float64(c.cfg.WriteBurst), c.tokens+(now-c.tokensAt)*float64(rate)/1000.0)
	}
	if !c.hasToken {
		c.tokensAt, c.hasToken = now, true
	} else {
		c.tokensAt = math.Max(c.tokensAt, now)
	}
	if c.tokens < 1.0 {
		return false
	}
	c.tokens -= 1.0
	return true
}

func (c *Core) onRead(request AdminRead) {
	now := request.NowMs
	var data any
	switch request.What {
	case "zones":
		data = digestsJSON(c.State.Digests())
	case "zone":
		if z := c.State.Zone(request.Zone); z != nil {
			data = z
		}
	case "op":
		if record, ok := c.State.Lookup(request.OpID); ok && request.OpID != "" {
			var version any
			if record.HasVersion {
				version = record.Version
			}
			data = map[string]any{"principal": record.Principal, "accepted": record.Accepted, "code": record.Code, "version": version,
				"index": record.Index}
		}
	default:
		view := c.view
		r := c.Raft
		var leader any
		if r.LeaderID != "" {
			leader = r.LeaderID
		}
		divergent := []any{}
		for _, text := range c.divergentTexts() {
			divergent = append(divergent, text)
		}
		var recovery any
		if c.hasFirstFresh {
			recovery = int64(c.firstFreshAt - c.startedAt)
		}
		replication := map[string]any{}
		if r.Role == raft.Leader {
			for peer, match := range r.MatchIndex {
				lag := uint64(0)
				if r.LastIndex() > match {
					lag = r.LastIndex() - match
				}
				replication[peer] = map[string]any{"match_index": match, "lag_entries": lag}
			}
		}
		states := map[string]any{}
		for text, z := range c.zoneStates(now, view) {
			states[text] = z.AsMap()
		}
		counters := map[string]any{}
		for k, v := range c.counters {
			counters[k] = int64(v)
		}
		data = map[string]any{
			"node": c.cfg.NodeID, "role": string(r.Role), "term": r.Term, "leader": leader, "regime": string(view.RegimeAt(now)),
			"starting": c.starting, "joining": c.joining, "commit_index": r.CommitIndex, "last_index": r.LastIndex(),
			"last_applied": r.LastApplied, "fresh_until": view.FreshUntil, "divergent": divergent, "zones": digestsJSON(c.State.Digests()),
			"base": r.Base, "last_snapshot": c.lastSnapshot, "recovery_ms": recovery, "replication": replication, "zone_states": states,
			"counters": counters,
		}
	}
	c.out = append(c.out, ReadReply{request.ReqID, data})
}

func digestsJSON(ds []state.ZoneDigest) []any {
	out := []any{}
	for _, d := range ds {
		out = append(out, []any{d.Zone, d.Version, d.Hash})
	}
	return out
}

func (c *Core) divergentTexts() []string {
	out := []string{}
	for _, apex := range c.divergent {
		out = append(out, apex.String())
	}
	sort.Strings(out)
	return out
}

// zoneStates is the state of each zone (R7.1). A node with no zones reports none.
func (c *Core) zoneStates(now float64, view *View) map[string]zone.ZoneState {
	r := c.Raft
	facts := zone.Facts{Regime: string(view.RegimeAt(now)), Now: now, Role: string(r.Role), HasLeader: r.LeaderID != "",
		CommitIndex: r.CommitIndex, LastApplied: r.LastApplied, FreshUntil: view.FreshUntil, LastCurrent: view.LastCurrent,
		StaleWindowMs: view.StaleWindowMs, StartedAt: c.startedAt, FreshSince: c.freshSince, HasFreshSince: c.hasFreshSince,
		WallOffset: c.wallOffset, HasWallOffset: c.hasWallOffset}
	var zones []zone.ZoneVersion
	for _, d := range c.State.Digests() {
		zones = append(zones, zone.ZoneVersion{Zone: d.Zone, Version: d.Version})
	}
	return zone.Describe(facts, zones, c.divergentSince)
}

// --- the state machine ------------------------------------------------------------------------------

// apply is called by the replicated log, once per committed entry, in order.
func (c *Core) apply(index uint64, entry raft.Entry) {
	command := state.CommandFromBytes(entry.Command)
	outcome, err := c.State.Apply(index, command)
	must(err)
	c.count("entry_applied", "kind", command.Kind)
	w := c.waiters[index]
	delete(c.waiters, index)
	if outcome != nil {
		c.count("operation", "code", outcome.Code)
		if command.Kind == state.KindOp {
			var version any
			if outcome.HasVersion {
				version = outcome.Version
			}
			c.logOp("applied", command.OpID, "index", index, "code", outcome.Code, "accepted", outcome.Accepted, "version", version)
		}
		if outcome.Code == "internal_error" { // a defect in the apply function: the entry was rejected on every node, and this says why
			c.sink.Log(map[string]any{"event": "apply_error", "node": c.cfg.NodeID, "index": index, "op_id": command.OpID, "detail": outcome.Detail})
		}
	}
	if w == nil {
		return
	}
	mine := command.Kind == state.KindOp && command.OpID == w.opID && command.Principal == w.principal
	if !mine || outcome == nil {
		c.reply(w.reqID, AdminOutcome{Status: "unknown", Code: "unknown", Index: index, HasIndex: true,
			Detail: "the entry was replaced by another leader"}, w.opID)
		return
	}
	status := "rejected"
	if outcome.Accepted {
		status = "accepted"
	}
	c.reply(w.reqID, AdminOutcome{Status: status, Code: outcome.Code, Version: outcome.Version, HasVersion: outcome.HasVersion,
		Index: outcome.Index, HasIndex: true, Detail: outcome.Detail, Duplicate: outcome.Duplicate}, w.opID)
}

type unappliedOp struct{ opID, principal, digest string }

// unapplied is (id, principal, digest) of the operations in the log that are not applied yet.
func (c *Core) unapplied() []unappliedOp {
	var out []unappliedOp
	for _, entry := range c.Raft.EntriesAfter(c.Raft.LastApplied) {
		command := state.CommandFromBytes(entry.Command)
		if command.Kind == state.KindOp && command.Op != nil {
			out = append(out, unappliedOp{command.OpID, command.Principal, ops.Digest(command.Op)})
		}
	}
	return out
}

// checkDigests compares the leader's zone hashes with ours, for the zones where we hold the same version.
func (c *Core) checkDigests(digests []msg.Digest, now float64) {
	mine := map[string]state.ZoneDigest{}
	for _, d := range c.State.Digests() {
		mine[d.Zone] = d
	}
	byText := map[string]dns.Name{}
	for _, z := range c.State.Zones() {
		byText[z.Apex.String()] = z.Apex
	}
	for _, d := range digests {
		have, ok := mine[d.Zone]
		if !ok || have.Version != d.Version {
			continue
		}
		apex := byText[d.Zone]
		_, isDivergent := c.divergent[apex.Key()]
		if have.Hash != d.Hash && !isDivergent {
			c.divergent[apex.Key()] = apex
			c.divergentSince[d.Zone] = now
			c.count("divergence_detected")
			c.sink.Log(map[string]any{"event": "divergence", "node": c.cfg.NodeID, "zone": d.Zone, "version": d.Version})
		} else if have.Hash == d.Hash && isDivergent {
			delete(c.divergent, apex.Key())
			delete(c.divergentSince, d.Zone)
			c.sink.Log(map[string]any{"event": "divergence_cleared", "node": c.cfg.NodeID, "zone": d.Zone, "version": d.Version})
		}
	}
}

// --- frames -----------------------------------------------------------------------------------------

// fromWire is the message of the codec as the message of the log; ok is false if it cannot be used.
func (c *Core) fromWire(m msg.Message) (any, bool) {
	switch v := m.(type) {
	case msg.PreVote:
		return raft.PreVote{Term: v.Term, Candidate: v.Candidate, LastLogIndex: v.LastLogIndex, LastLogTerm: v.LastLogTerm}, true
	case msg.PreVoteReply:
		return raft.PreVoteReply{Term: v.Term, ForTerm: v.ForTerm, Granted: v.Granted}, true
	case msg.RequestVote:
		return raft.RequestVote{Term: v.Term, Candidate: v.Candidate, LastLogIndex: v.LastLogIndex, LastLogTerm: v.LastLogTerm}, true
	case msg.VoteReply:
		return raft.VoteReply{Term: v.Term, Granted: v.Granted}, true
	case msg.AppendReply:
		return raft.AppendReply{Term: v.Term, Success: v.Success, MatchIndex: v.MatchIndex, SentAt: float64(v.SentUs) / 1000, Hint: v.Hint}, true
	case msg.AppendEntries:
		entries := make([]raft.Entry, 0, len(v.Entries))
		for position, e := range v.Entries {
			if e.Index != v.PrevIndex+1+uint64(position) {
				c.count("frame_dropped", "reason", "entry_index")
				return nil, false
			}
			fields := map[string]any{"i": int64(e.Index), "t": int64(e.Term)} // as JSON reads them
			for k, value := range e.Command {
				fields[k] = value
			}
			_, _, command, err := state.EntryFromJSON(fields)
			must(err) // the codec checked the entry already
			var bytes []byte
			if command.Kind == state.KindOp {
				bytes = state.CommandToBytes(command)
			}
			entries = append(entries, raft.Entry{Term: e.Term, Command: bytes})
		}
		return raft.AppendEntries{Term: v.Term, Leader: v.Leader, PrevIndex: v.PrevIndex, PrevTerm: v.PrevTerm, Entries: entries, Commit: v.Commit,
			Ready: v.Ready, SentAt: float64(v.SentUs) / 1000}, true
	case msg.InstallSnapshot:
		return raft.InstallSnapshot{Term: v.Term, Leader: v.Leader, Index: v.Index, SnapTerm: v.SnapTerm, Total: v.Total, SHA256: v.SHA256,
			Offset: v.Offset, Data: v.Data, Done: v.Done}, true
	case msg.SnapshotReply:
		return raft.SnapshotReply{Term: v.Term, Index: v.Index, NextOffset: v.NextOffset, OK: v.OK}, true
	}
	c.count("frame_dropped", "reason", "unsupported_type")
	return nil, false
}

// toMicros is round(ms * 1000) as Python rounds: half to even.
func toMicros(ms float64) uint64 { return uint64(math.RoundToEven(ms * 1000)) }

// toWire is the message of the log as the message of the codec; ok is false if the log holds an entry nobody can read.
func (c *Core) toWire(m any, shorten int) (msg.Message, bool) {
	switch v := m.(type) {
	case raft.PreVote:
		return msg.PreVote{Term: v.Term, Candidate: v.Candidate, LastLogIndex: v.LastLogIndex, LastLogTerm: v.LastLogTerm}, true
	case raft.PreVoteReply:
		return msg.PreVoteReply{Term: v.Term, ForTerm: v.ForTerm, Granted: v.Granted}, true
	case raft.RequestVote:
		return msg.RequestVote{Term: v.Term, Candidate: v.Candidate, LastLogIndex: v.LastLogIndex, LastLogTerm: v.LastLogTerm}, true
	case raft.VoteReply:
		return msg.VoteReply{Term: v.Term, Granted: v.Granted}, true
	case raft.AppendReply:
		return msg.AppendReply{Term: v.Term, Success: v.Success, MatchIndex: v.MatchIndex, SentUs: toMicros(v.SentAt), Hint: v.Hint}, true
	case raft.InstallSnapshot:
		return msg.InstallSnapshot{Term: v.Term, Leader: v.Leader, Index: v.Index, SnapTerm: v.SnapTerm, Total: v.Total, SHA256: v.SHA256,
			Offset: v.Offset, Data: v.Data, Done: v.Done}, true
	case raft.SnapshotReply:
		return msg.SnapshotReply{Term: v.Term, Index: v.Index, NextOffset: v.NextOffset, OK: v.OK}, true
	}
	ae := m.(raft.AppendEntries)
	entries := ae.Entries
	if shorten >= 0 {
		entries = entries[:shorten]
	}
	wire := make([]msg.Entry, 0, len(entries))
	for k, e := range entries {
		command := state.CommandFromBytes(e.Command)
		if command.Malformed != "" {
			return nil, false // the log holds an entry nobody can read: it is not sent, and the caller counts it
		}
		wire = append(wire, msg.Entry{Index: ae.PrevIndex + 1 + uint64(k), Term: e.Term, Command: state.CommandToJSON(command)})
	}
	// The zone hashes ride on the heartbeats, which carry no entries: a node that is being sent entries is behind, and its hashes would be
	// compared at other versions and ignored.
	var digests []msg.Digest
	if len(wire) == 0 {
		for i, d := range c.State.Digests() {
			if i >= msg.MaxDigests {
				break
			}
			digests = append(digests, msg.Digest{Zone: d.Zone, Version: d.Version, Hash: d.Hash})
		}
	}
	return msg.AppendEntries{Term: ae.Term, Leader: ae.Leader, PrevIndex: ae.PrevIndex, PrevTerm: ae.PrevTerm, Entries: wire, Commit: ae.Commit,
		Ready: ae.Ready, SentUs: toMicros(ae.SentAt), Digests: digests}, true
}

func (c *Core) sendAll(sends []raft.Send, now float64) {
	for _, s := range sends {
		shorten := -1
		var data []byte
		var ferr *msg.FrameError
		var built bool
		for {
			var wire msg.Message
			wire, built = c.toWire(s.Msg, shorten)
			if !built {
				c.count("frame_not_built", "reason", "unreadable_entry")
				break
			}
			data, ferr = c.sender.Frame(wire)
			if ae, isAppend := s.Msg.(raft.AppendEntries); ferr != nil && ferr.Code == "too_large" && isAppend {
				count := len(ae.Entries)
				if shorten >= 0 {
					count = shorten
				}
				if count > 1 {
					shorten = count / 2 // fewer entries per message: the follower acknowledges what it got and the leader goes on
					continue
				}
			}
			break
		}
		if !built {
			continue
		}
		if ferr != nil {
			c.count("frame_not_built", "reason", ferr.Code)
			continue
		}
		c.count("frame_sent", "type", messageName(s.Msg))
		c.out = append(c.out, Send{s.To, data})
	}
}

// --- the view ---------------------------------------------------------------------------------------

func (c *Core) freshUntil(now float64) float64 {
	r := c.Raft
	if r.Role == raft.Leader {
		if r.CommitIndex < r.TermStartIndex() {
			return now
		}
		need := r.Quorum - 1
		if need == 0 {
			return Inf
		}
		acks := make([]float64, 0, len(r.Peers))
		for _, p := range r.Peers {
			t, ok := r.AckSentAt(p)
			if !ok {
				t = -Inf
			}
			acks = append(acks, t)
		}
		sort.Sort(sort.Reverse(sort.Float64Slice(acks)))
		return acks[need-1] + float64(r.Cfg.StepdownMs)
	}
	if r.LeaderReady() && r.LastApplied >= r.AnnouncedCommit() {
		return r.LeaseUntil()
	}
	return now
}

func (c *Core) refresh(now float64, force bool) {
	r := c.Raft
	if r.Role != raft.Leader && len(c.waiters) > 0 {
		for _, index := range c.waiterIndexes() { // no longer the leader: the entry may or may not commit
			w := c.waiters[index]
			c.reply(w.reqID, AdminOutcome{Status: "unknown", Code: "unknown", Index: index, HasIndex: true,
				Detail: "this node stopped being the leader"}, w.opID)
		}
		c.waiters = map[uint64]*waiter{}
	}
	seen := roleSeen{r.Role, r.LeaderID, r.Term}
	if seen != c.seenRole {
		if seen.role != c.seenRole.role || seen.leader != c.seenRole.leader {
			var leader any
			if r.LeaderID != "" {
				leader = r.LeaderID
			}
			c.sink.Log(map[string]any{"event": "role", "node": c.cfg.NodeID, "role": string(r.Role), "leader": leader, "term": r.Term})
		}
		if seen.term != c.seenRole.term {
			c.count("term_changed")
		}
		c.seenRole = seen
	}
	zones := c.State.Zones()
	for key := range c.divergent { // a zone that was deleted is no longer divergent
		if _, ok := zones[key]; !ok {
			delete(c.divergent, key)
		}
	}
	if len(c.divergentSince) > 0 {
		still := map[string]bool{}
		for _, text := range c.divergentTexts() {
			still[text] = true
		}
		for text := range c.divergentSince {
			if !still[text] {
				delete(c.divergentSince, text)
			}
		}
	}
	freshUntil := c.freshUntil(now)
	fresh := now < freshUntil
	if fresh {
		c.starting = false
		if !c.wasFresh {
			c.freshSince, c.hasFreshSince = now, true
			if !c.hasFirstFresh {
				c.firstFreshAt, c.hasFirstFresh = now, true
			}
		}
	}
	previous := c.view
	sig := &signature{c.State.Generation, strings.Join(c.divergentTexts(), "\n"), c.starting, freshUntil, fresh}
	due := previous != nil && fresh && now-previous.LastCurrent >= c.cfg.ViewRefreshMs
	if !force && previous != nil && c.signature != nil && *sig == *c.signature && !due {
		return
	}
	if fresh {
		c.lastCurrent = now
	}
	c.signature = sig
	divergent := map[string]dns.Name{}
	for k, v := range c.divergent {
		divergent[k] = v
	}
	c.view = &View{Zones: zones, FreshUntil: freshUntil, LastCurrent: c.lastCurrent, StaleWindowMs: float64(r.Cfg.StaleWindowMs),
		Divergent: divergent, Starting: c.starting}
	c.out = append(c.out, Publish{c.view})
	if previous == nil || fresh != c.wasFresh {
		value := 0.0
		if fresh {
			value = 1
		}
		c.sink.Metric("node_fresh", value, map[string]string{"node": c.cfg.NodeID})
	}
	c.wasFresh = fresh
}

// --- snapshots and the hint (DS-03 6.3, 6.4) --------------------------------------------------------

// maintain asks for a snapshot when enough entries were applied since the last one, and on a tick writes the hint.
func (c *Core) maintain(event Event) {
	r := c.Raft
	if c.cfg.SnapshotEvery > 0 && !c.snapshotInflight && r.LastApplied >= c.lastSnapshot+c.cfg.SnapshotEvery {
		c.startSnapshot()
	}
	if tick, ok := event.(Tick); ok && tick.WallMs != 0 {
		c.writeHint(tick.NowMs, tick.WallMs)
	}
}

// startSnapshot is the first half of a snapshot: capture the applied state, which costs references and not data, and have the runtime
// encode it.
func (c *Core) startSnapshot() {
	r := c.Raft
	index := r.LastApplied
	term, _ := r.TermAt(index)
	c.snapshotInflight = true
	c.out = append(c.out, PrepareSnapshot{index, term, c.State.Capture()})
}

// onSnapshotPrepared is the second half: write the snapshot, then drop from memory and from the files the log that is far enough behind
// it. An answer that comes after a newer snapshot was installed from the leader is out of date and is dropped.
func (c *Core) onSnapshotPrepared(e SnapshotPrepared) {
	c.snapshotInflight = false
	if e.Error != "" || e.Data == nil {
		must(fmt.Errorf("a snapshot at %d could not be made: %s", e.Index, e.Error)) // a defect: stop and say so
	}
	if e.Index <= c.lastSnapshot {
		c.count("snapshot_outdated")
		return
	}
	r := c.Raft
	must(c.storage.SaveSnapshotBytes(e.Index, e.Data))
	c.lastSnapshot, c.latestSnapshot = e.Index, &latest{e.Index, e.Term, e.Data}
	keep := uint64(0)
	if e.Index > c.cfg.LogKeep {
		keep = e.Index - c.cfg.LogKeep
	}
	r.Compact(keep)
	_, err := c.storage.Compact(keep + 1)
	must(err)
	c.count("snapshot_taken")
	c.sink.Log(map[string]any{"event": "snapshot", "node": c.cfg.NodeID, "index": e.Index, "term": e.Term, "log_from": r.Base + 1})
}

// writeHint replaces the hint at most every HintEveryMs while fresh, and once when the node stops being fresh (DS-03 6.3).
func (c *Core) writeHint(now, wall float64) {
	fresh := now < c.freshUntil(now)
	due := !c.hasHintAt || now-c.hintAt >= c.cfg.HintEveryMs
	if (fresh && due) || (!fresh && c.hintFresh) {
		last := now
		if !fresh {
			last = c.lastCurrent
		}
		must(c.storage.SaveHint(store.Hint{LastCurrentMs: uint64(max(0, int64(wall-(now-last)))), Commit: c.Raft.CommitIndex}))
		c.hintAt, c.hasHintAt = now, true
	}
	c.hintFresh = fresh
}

// --- small helpers ----------------------------------------------------------------------------------

func (c *Core) reply(reqID any, outcome AdminOutcome, opID string) {
	c.count("admin_reply", "status", outcome.Status, "code", outcome.Code)
	if opID != "" {
		var index any
		if outcome.HasIndex {
			index = outcome.Index
		}
		c.logOp("replied", opID, "status", outcome.Status, "code", outcome.Code, "index", index)
	}
	c.out = append(c.out, AdminReply{reqID, outcome})
}

// logOp writes one record of the life of an operation (R10.2): appended on the leader, applied on every node, replied on the node that
// took the request. Fields are name, value pairs; a nil value is left out.
func (c *Core) logOp(stage, opID string, fields ...any) {
	record := map[string]any{"event": "op", "stage": stage, "node": c.cfg.NodeID, "op_id": opID}
	for i := 0; i+1 < len(fields); i += 2 {
		if fields[i+1] != nil {
			record[fields[i].(string)] = fields[i+1]
		}
	}
	c.sink.Log(record)
}

// count adds one to a counter. labels are name, value pairs; the key is the name and the labels sorted, as the status view writes it.
func (c *Core) count(name string, labels ...string) {
	type pair struct{ k, v string }
	var pairs []pair
	for i := 0; i+1 < len(labels); i += 2 {
		pairs = append(pairs, pair{labels[i], labels[i+1]})
	}
	sort.Slice(pairs, func(i, j int) bool { return pairs[i].k < pairs[j].k })
	key := name
	metric := map[string]string{"node": c.cfg.NodeID}
	for _, p := range pairs {
		key += "," + p.k + "=" + p.v
		metric[p.k] = p.v
	}
	c.counters[key]++
	c.sink.Metric(name, 1, metric)
}

// Counters is the counters of the node, by the name the status view writes.
func (c *Core) Counters() map[string]int { return c.counters }

func (c *Core) take() []Action {
	out := c.out
	c.out = nil
	return out
}

// --- snapshots for the log --------------------------------------------------------------------------

// snapshots is what the log needs of the snapshots (DS-03 6.4): the newest one, to send it, and the installation of one received.
type snapshots struct{ c *Core }

func (s snapshots) Latest() (uint64, uint64, []byte, bool) {
	c := s.c
	indexes, err := c.storage.SnapshotIndexes()
	must(err)
	if len(indexes) == 0 {
		return 0, 0, nil, false
	}
	newest := indexes[len(indexes)-1]
	if c.latestSnapshot == nil || c.latestSnapshot.index != newest {
		data, _, err := c.storage.SnapshotFile(newest)
		must(err)
		snap, serr := store.DecodeSnapshot(data)
		if serr != nil {
			return 0, 0, nil, false // not whole: nothing to send
		}
		c.latestSnapshot = &latest{snap.Index, snap.Term, data}
	}
	return c.latestSnapshot.index, c.latestSnapshot.term, c.latestSnapshot.data, true
}

// Install verifies a snapshot from the leader (DS-03 6.4): the envelope and its SHA-256, the zones against their hashes and the serials
// against the versions, then writes it, replaces the log, and swaps the state in one step. False, and nothing changed, if anything is wrong.
func (s snapshots) Install(index, term uint64, data []byte) bool {
	c := s.c
	snap, serr := store.DecodeSnapshot(data)
	if serr != nil || snap.Index != index || snap.Term != term {
		c.count("snapshot_refused", "reason", "envelope")
		return false
	}
	st, err := state.FromSnapshot(snap.State, state.Cap, state.MaxZones)
	if err != nil || st.LastApplied != index {
		c.count("snapshot_refused", "reason", "state")
		return false
	}
	must(c.storage.InstallSnapshot(snap))
	c.State = st
	c.lastSnapshot, c.latestSnapshot = index, &latest{index, term, data}
	c.divergent = map[string]dns.Name{}
	c.count("snapshot_installed")
	c.sink.Log(map[string]any{"event": "snapshot_installed", "node": c.cfg.NodeID, "index": index, "term": term})
	if c.OnStateReplaced != nil {
		c.OnStateReplaced(st)
	}
	return true
}

// --- a restart --------------------------------------------------------------------------------------

// RebuildState is step 7 of DS-03 6.5: the state a restarted node starts with, and the Restored that agrees with it.
//
// restored is what the store read back, and snapshot the newest good snapshot (nil for none). The state is loaded from the snapshot, or
// starts empty, and the log entries after it are applied up to restored.Applied: the entries the node knew were committed when it
// stopped. Raft is told that the state holds them, so they are not applied twice. An error means that the snapshot does not fit the log,
// and the node must not start.
func RebuildState(restored raft.Restored, snapshot *store.Snapshot) (raft.Restored, *state.State, error) {
	st := state.New(state.Cap, state.MaxZones)
	if snapshot != nil {
		at := snapshot.Index
		var err error
		if st, err = state.FromSnapshot(snapshot.State, state.Cap, state.MaxZones); err != nil {
			return raft.Restored{}, nil, fmt.Errorf("the snapshot at %d cannot be restored: %s", at, err)
		}
		if st.LastApplied != at {
			return raft.Restored{}, nil, fmt.Errorf("the snapshot at %d holds the state at %d", at, st.LastApplied)
		}
		if end := restored.Base + uint64(len(restored.Log)); at > end {
			return raft.Restored{}, nil, fmt.Errorf("the snapshot is at %d, but the log ends at %d", at, end)
		}
	}
	if st.LastApplied < restored.Base {
		return raft.Restored{}, nil, fmt.Errorf("the log starts after entry %d, but the state holds only %d", restored.Base, st.LastApplied)
	}
	for index := st.LastApplied + 1; index <= restored.Applied; index++ {
		entry := restored.Log[index-restored.Base-1]
		if _, err := st.Apply(index, state.CommandFromBytes(entry.Command)); err != nil {
			return raft.Restored{}, nil, err
		}
	}
	out := restored
	out.Applied = st.LastApplied
	return out, st, nil
}
