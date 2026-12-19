package node

// Replays tests/golden/node-traces.jsonl.gz: every call the Python node simulator made on a NodeCore, with what came out. The Go nodes
// recover their own files with the Go store, are fed the same events and the same random numbers, and must return the same actions (the
// same frame bytes, replies, reads and views), reach the same state of Raft and leave the same files. See
// tests/golden/build_node_traces.py.

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"

	"p18/internal/dns"
	"p18/internal/golden"
	"p18/internal/memfs"
	"p18/internal/ops"
	"p18/internal/raft"
	"p18/internal/store"
	"p18/internal/zone"
)

func short(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])[:16]
}

func filesDigest(f *memfs.Files) string {
	h := sha256.New()
	paths, _ := f.List("")
	for _, p := range paths {
		data, _, _ := f.Read(p)
		sum := sha256.Sum256(data)
		h.Write([]byte(p))
		h.Write([]byte{0})
		h.Write(sum[:])
	}
	return hex.EncodeToString(h.Sum(nil))[:16]
}

// norm makes the numbers of both sides comparable: every number is a float64. The values in the traces are all below 2^53 but the
// "never" of a leader, 2^62, which a float64 holds exactly.
func norm(v any) any {
	switch x := v.(type) {
	case json.Number:
		f, err := strconv.ParseFloat(string(x), 64)
		if err != nil {
			panic(err)
		}
		return f
	case int:
		return float64(x)
	case int64:
		return float64(x)
	case uint64:
		return float64(x)
	case float64:
		return x
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = norm(e)
		}
		return out
	case []string:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = e
		}
		return out
	case map[string]any:
		out := map[string]any{}
		for k, e := range x {
			out[k] = norm(e)
		}
		return out
	}
	return v
}

func orNil[T comparable](v T, has bool) any {
	if !has {
		return nil
	}
	return v
}

func zoneJSON(z *zone.Zone) []any { return []any{z.Apex.String(), z.Version, zone.HashHex(z)} }

func zonesJSON(zones map[string]*zone.Zone) []any {
	list := make([]*zone.Zone, 0, len(zones))
	for _, z := range zones {
		list = append(list, z)
	}
	sort.Slice(list, func(i, j int) bool { return dns.CompareNames(list[i].Apex, list[j].Apex) < 0 })
	out := []any{}
	for _, z := range list {
		out = append(out, zoneJSON(z))
	}
	return out
}

func plain(v any) any {
	switch x := v.(type) {
	case *zone.Zone:
		return zoneJSON(x)
	case map[string]any:
		out := map[string]any{}
		for k, e := range x {
			out[k] = plain(e)
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = plain(e)
		}
		return out
	}
	return v
}

type replay struct {
	files    map[string]*memfs.Files
	nodes    map[string]*Core
	draws    map[string][]any
	frames   map[string][]byte
	prepared map[string][]byte
	segment  int64
	problem  string // a rand call that did not match: reported after the event
}

func (r *replay) actionsJSON(node string, actions []Action) []any {
	out := []any{}
	for _, a := range actions {
		switch v := a.(type) {
		case Send:
			r.frames[short(v.Frame)] = v.Frame
			out = append(out, []any{"send", v.Dst, short(v.Frame)})
		case AdminReply:
			o := v.Outcome
			out = append(out, []any{"reply", v.ReqID, o.Status, o.Code, orNil(o.Version, o.HasVersion), orNil(o.Index, o.HasIndex), o.Detail,
				orNil(o.Leader, o.Leader != ""), o.Duplicate})
		case ReadReply:
			out = append(out, []any{"read", v.ReqID, plain(v.Data)})
		case Publish:
			divergent := []any{}
			texts := []string{}
			for _, apex := range v.View.Divergent {
				texts = append(texts, apex.String())
			}
			sort.Strings(texts)
			for _, t := range texts {
				divergent = append(divergent, t)
			}
			out = append(out, []any{"publish", zonesJSON(v.View.Zones), v.View.FreshUntil, v.View.LastCurrent, v.View.StaleWindowMs, divergent,
				v.View.Starting})
		case PrepareSnapshot:
			data, err := store.EncodeSnapshot(store.Snapshot{Index: v.Index, Term: v.Term, State: v.Capture.Body()})
			var digest any
			if err == nil {
				r.prepared[node] = data
				digest = short(data)
			}
			out = append(out, []any{"prepare", v.Index, v.Term, digest})
		case Stop:
			out = append(out, []any{"stop", v.Reason})
		}
	}
	return out
}

func raftJSON(n *raft.Node) []any {
	return []any{string(n.Role), n.Term, orNil(n.VotedFor, n.VotedFor != ""), orNil(n.LeaderID, n.LeaderID != ""), n.CommitIndex, n.LastApplied,
		n.LastIndex(), n.Base}
}

func restoredJSON(r raft.Restored) map[string]any {
	log := []any{}
	for _, e := range r.Log {
		var command any
		if e.Command != nil {
			command = string(e.Command)
		}
		log = append(log, []any{e.Term, command})
	}
	return map[string]any{"term": r.Term, "vote": orNil(r.VotedFor, r.VotedFor != ""), "log": log, "applied": r.Applied, "base": r.Base,
		"base_term": orNil(r.BaseTerm, r.HasBaseTerm)}
}

func num(v any) float64 { return norm(v).(float64) }

func configOf(raw map[string]any) Config {
	rc := raw["raft"].(map[string]any)
	r := raft.Config{HeartbeatMs: int64(num(rc["heartbeat_ms"])), ElectionMinMs: int64(num(rc["election_min_ms"])),
		ElectionMaxMs: int64(num(rc["election_max_ms"])), LeaseMs: int64(num(rc["lease_ms"])), StepdownMs: int64(num(rc["stepdown_ms"])),
		StaleWindowMs: int64(num(rc["stale_window_ms"])), MaxBatch: int64(num(rc["max_batch"])), SnapshotChunk: int64(num(rc["snapshot_chunk"]))}
	if q, ok := rc["quorum_timeout_ms"].(json.Number); ok {
		v := int64(num(q))
		r.QuorumTimeoutMs = &v
	}
	var peers []string
	for _, p := range raw["peers"].([]any) {
		peers = append(peers, p.(string))
	}
	c := Config{Cluster: raw["cluster"].(string), NodeID: raw["node_id"].(string), Peers: peers, BootMs: uint64(num(raw["boot_ms"])), Raft: r,
		AdminTimeoutMs: num(raw["admin_timeout_ms"]), ViewRefreshMs: num(raw["view_refresh_ms"]), MaxEntryBytes: int(num(raw["max_entry_bytes"])),
		SnapshotEvery: uint64(num(raw["snapshot_every"])), LogKeep: uint64(num(raw["log_keep"])), HintEveryMs: num(raw["hint_every_ms"]),
		Bootstrap: raw["bootstrap"].(bool), WriteBurst: int(num(raw["write_burst"]))}
	if key, ok := raw["key"].(string); ok {
		c.Key, _ = hex.DecodeString(key)
	}
	if rate, ok := raw["max_write_rate"].(json.Number); ok {
		c.MaxWriteRate = int(num(rate))
	}
	return c
}

func (r *replay) rand(node string) func(lo, hi int64) int64 {
	return func(lo, hi int64) int64 {
		queue := r.draws[node]
		if len(queue) == 0 {
			if r.problem == "" {
				r.problem = fmt.Sprintf("%s drew a number in [%d, %d] that Python did not draw", node, lo, hi)
			}
			return lo
		}
		d := queue[0].([]any)
		r.draws[node] = queue[1:]
		if int64(num(d[0])) != lo || int64(num(d[1])) != hi {
			if r.problem == "" {
				r.problem = fmt.Sprintf("%s drew in [%d, %d], Python in [%v, %v]", node, lo, hi, d[0], d[1])
			}
		}
		return int64(num(d[2]))
	}
}

func requestOf(raw map[string]any) (AdminRequest, error) {
	op, err := ops.Decode([]byte(raw["op"].(string)))
	if err != nil {
		return AdminRequest{}, err
	}
	return AdminRequest{NowMs: num(raw["now"]), ReqID: norm(raw["req"]), Principal: raw["principal"].(string), OpID: raw["op_id"].(string), Op: op,
		WallMs: int64(num(raw["wall"]))}, nil
}

func (r *replay) eventOf(node string, raw map[string]any) (Event, error) {
	now := num(raw["now"])
	switch raw["e"] {
	case "tick":
		return Tick{now, num(raw["wall"])}, nil
	case "frame":
		data, ok := r.frames[raw["frame"].(string)]
		if !ok {
			return nil, fmt.Errorf("frame %s was never sent by a Go node", raw["frame"])
		}
		return Frame{now, data}, nil
	case "admin":
		return requestOf(raw)
	case "batch":
		var requests []AdminRequest
		for _, q := range raw["requests"].([]any) {
			request, err := requestOf(q.(map[string]any))
			if err != nil {
				return nil, err
			}
			requests = append(requests, request)
		}
		return AdminBatch{now, requests}, nil
	case "read":
		read := AdminRead{NowMs: now, ReqID: norm(raw["req"]), Principal: raw["principal"].(string), What: raw["what"].(string)}
		if text, ok := raw["zone"].(string); ok {
			read.Zone, _ = dns.ParseName(text)
		}
		if id, ok := raw["op_id"].(string); ok {
			read.OpID = id
		}
		return read, nil
	case "prepared":
		e := SnapshotPrepared{NowMs: now, Index: uint64(num(raw["index"])), Term: uint64(num(raw["term"]))}
		if digest, ok := raw["data"].(string); ok {
			if data := r.prepared[node]; data != nil && short(data) == digest {
				e.Data = data
			} else {
				return nil, fmt.Errorf("the snapshot Python prepared (%s) is not the one this node prepared", digest)
			}
		}
		if text, ok := raw["error"].(string); ok {
			e.Error = text
		}
		return e, nil
	}
	return nil, fmt.Errorf("unknown event %v", raw["e"])
}

// compareActions compares the actions; the reason of a Stop is the text of an exception in Python, so only the Stop itself is compared.
func compareActions(got, want []any) error {
	g, w := norm(got).([]any), norm(want).([]any)
	for i := range g {
		if a, ok := g[i].([]any); ok && len(a) > 0 && a[0] == "stop" {
			g[i] = []any{"stop"}
		}
	}
	if !reflect.DeepEqual(g, w) {
		gotJSON, _ := json.Marshal(g)
		wantJSON, _ := json.Marshal(w)
		return fmt.Errorf("actions\n  Go:     %.1500s\n  Python: %.1500s", gotJSON, wantJSON)
	}
	return nil
}

func (r *replay) step(line map[string]any) error {
	node, _ := line["node"].(string)
	switch line["op"] {
	case "run":
		args := line["arguments"].(map[string]any)
		*r = replay{files: map[string]*memfs.Files{}, nodes: map[string]*Core{}, draws: map[string][]any{}, frames: map[string][]byte{},
			prepared: map[string][]byte{}, segment: store.SegmentSize}
		if size, ok := args["segment_size"].(json.Number); ok {
			r.segment = int64(num(size))
		}
	case "result":
		if v := line["violations"].([]any); len(v) > 0 {
			return fmt.Errorf("the Python run had violations: %v", v)
		}
	case "crash":
		r.files[node].Crash(nil)
		r.nodes[node] = nil
	case "new":
		cfg := configOf(line["config"].(map[string]any))
		files := r.files[node]
		if files == nil {
			files = memfs.New()
			r.files[node] = files
		}
		rec, err := store.Recover(files, store.Meta{Node: node, Group: cfg.Cluster}, r.segment, !cfg.Bootstrap)
		if err != nil {
			return fmt.Errorf("%s does not recover: %v", node, err)
		}
		if got := filesDigest(files); got != line["files"] { // after recovery, which writes meta for a new node and repairs
			return fmt.Errorf("%s starts on other files: %s, Python %s", node, got, line["files"])
		}
		restored, st, err := RebuildState(rec.Restored, rec.Snapshot)
		if err != nil {
			return fmt.Errorf("%s does not rebuild its state: %v", node, err)
		}
		if !reflect.DeepEqual(norm(restoredJSON(restored)), norm(line["restored"])) {
			return fmt.Errorf("%s recovered\n  %v\nPython\n  %v", node, restoredJSON(restored), line["restored"])
		}
		var stateJSON any
		if line["state"] != nil {
			stateJSON = []any{st.LastApplied, short(st.SnapshotBody())}
		}
		if !reflect.DeepEqual(norm(stateJSON), norm(line["state"])) {
			return fmt.Errorf("%s rebuilt the state %v, Python %v", node, stateJSON, line["state"])
		}
		var last uint64
		known := line["last_current_ms"] != nil
		if known {
			last = uint64(num(line["last_current_ms"]))
		}
		if known != rec.HasLastCurrentMs || last != rec.LastCurrentMs {
			return fmt.Errorf("%s read last_current_ms %d %v, Python %v", node, rec.LastCurrentMs, rec.HasLastCurrentMs, line["last_current_ms"])
		}
		if line["state"] == nil {
			st = nil
		}
		core, err := New(cfg, rec.Store, r.rand(node), nil, restored, st, last, known)
		if err != nil {
			return fmt.Errorf("%s: %v", node, err)
		}
		r.nodes[node] = core
	case "start", "event":
		core := r.nodes[node]
		if core == nil {
			return fmt.Errorf("%s is not running", node)
		}
		r.draws[node] = line["draws"].([]any)
		r.problem = ""
		var actions []Action
		if line["op"] == "start" {
			actions = core.Start(num(line["now"]), num(line["wall"]))
		} else {
			event, err := r.eventOf(node, line["event"].(map[string]any))
			if err != nil {
				return err
			}
			actions = core.Handle(event)
		}
		if r.problem != "" {
			return fmt.Errorf("%s", r.problem)
		}
		if left := r.draws[node]; len(left) > 0 {
			return fmt.Errorf("%s did not draw %d numbers Python drew", node, len(left))
		}
		if err := compareActions(r.actionsJSON(node, actions), line["actions"].([]any)); err != nil {
			return err
		}
		if got := raftJSON(core.Raft); !reflect.DeepEqual(norm(got), norm(line["raft"])) {
			return fmt.Errorf("raft %v, Python %v", got, line["raft"])
		}
		if got := filesDigest(r.files[node]); got != line["files"] {
			return fmt.Errorf("the files differ after the event")
		}
	default:
		return fmt.Errorf("unknown line %v", line["op"])
	}
	return nil
}

func TestTheNodeDoesWhatThePythonNodeDid(t *testing.T) {
	data, err := golden.Read("node-traces.jsonl.gz")
	if err != nil {
		t.Fatal(err)
	}
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(gz)
	scanner.Buffer(make([]byte, 1<<20), 64<<20)
	r := &replay{}
	events, runs := 0, 0
	name := ""
	for number := 1; scanner.Scan(); number++ {
		decoder := json.NewDecoder(strings.NewReader(scanner.Text()))
		decoder.UseNumber()
		var line map[string]any
		if err := decoder.Decode(&line); err != nil {
			t.Fatal(err)
		}
		if line["op"] == "run" {
			name, runs = line["name"].(string), runs+1
		}
		if line["op"] == "event" {
			events++
		}
		if err := r.step(line); err != nil {
			t.Fatalf("%s, line %d (%v %v): %v", name, number, line["op"], line["node"], err)
		}
	}
	if runs < 5 || events < 20000 {
		t.Fatalf("too little: %d runs, %d events", runs, events)
	}
	t.Logf("%d runs, %d events", runs, events)
}
