package raft

// The Go core repeats what the Python core did (tests/golden/raft-traces.jsonl.gz, built by tests/golden/build_raft_traces.py): the same
// calls with the same random numbers must give the same writes to the storage, entries applied, messages and state, in order.

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"reflect"
	"testing"

	"p18/internal/golden"
)

type traceRecord struct {
	Node       string         `json:"node"`
	Op         string         `json:"op"`
	Name       string         `json:"name"`
	ID         string         `json:"id"`
	Peers      []string       `json:"peers"`
	Config     map[string]any `json:"config"`
	Joining    bool           `json:"joining"`
	Restored   *traceRestored `json:"restored"`
	Now        float64        `json:"now"`
	Src        string         `json:"src"`
	Message    map[string]any `json:"message"`
	Command    string         `json:"command"`
	Draws      [][3]int64     `json:"draws"`
	Writes     []any          `json:"writes"`
	Applied    []any          `json:"applied"`
	Out        []any          `json:"out"`
	State      map[string]any `json:"state"`
	Index      *uint64        `json:"index"`
	Violations []string       `json:"violations"`
}

type traceRestored struct {
	Term     uint64   `json:"term"`
	VotedFor *string  `json:"voted_for"`
	Log      [][2]any `json:"log"`
	Applied  uint64   `json:"applied"`
	Base     uint64   `json:"base"`
	BaseTerm *uint64  `json:"base_term"`
}

func entryFromJSON(raw [2]any) Entry {
	e := Entry{Term: uint64(raw[0].(float64))}
	if text, ok := raw[1].(string); ok {
		e.Command, _ = hex.DecodeString(text)
		if e.Command == nil {
			e.Command = []byte{}
		}
	}
	return e
}

func entryToJSON(e Entry) []any {
	if e.Command == nil {
		return []any{e.Term, nil}
	}
	return []any{e.Term, hex.EncodeToString(e.Command)}
}

func num(m map[string]any, k string) uint64 { return uint64(m[k].(float64)) }

func messageFromJSON(m map[string]any) any {
	switch m["type"] {
	case "PreVote":
		return PreVote{num(m, "term"), m["candidate"].(string), num(m, "last_log_index"), num(m, "last_log_term")}
	case "PreVoteReply":
		return PreVoteReply{num(m, "term"), num(m, "for_term"), m["granted"].(bool)}
	case "RequestVote":
		return RequestVote{num(m, "term"), m["candidate"].(string), num(m, "last_log_index"), num(m, "last_log_term")}
	case "VoteReply":
		return VoteReply{num(m, "term"), m["granted"].(bool)}
	case "AppendEntries":
		var entries []Entry
		for _, raw := range m["entries"].([]any) {
			pair := raw.([]any)
			entries = append(entries, entryFromJSON([2]any{pair[0], pair[1]}))
		}
		return AppendEntries{num(m, "term"), m["leader"].(string), num(m, "prev_index"), num(m, "prev_term"), entries, num(m, "commit"),
			m["ready"].(bool), m["sent_at"].(float64)}
	case "AppendReply":
		return AppendReply{num(m, "term"), m["success"].(bool), num(m, "match_index"), m["sent_at"].(float64), num(m, "hint")}
	case "InstallSnapshot":
		data, _ := hex.DecodeString(m["data"].(string))
		return InstallSnapshot{num(m, "term"), m["leader"].(string), num(m, "index"), num(m, "snap_term"), num(m, "total"), m["sha256"].(string),
			num(m, "offset"), data, m["done"].(bool)}
	case "SnapshotReply":
		return SnapshotReply{num(m, "term"), num(m, "index"), num(m, "next_offset"), m["ok"].(bool)}
	}
	panic(fmt.Sprintf("unknown message %v", m["type"]))
}

func messageToJSON(msg any) map[string]any {
	switch m := msg.(type) {
	case PreVote:
		return map[string]any{"type": "PreVote", "term": m.Term, "candidate": m.Candidate, "last_log_index": m.LastLogIndex, "last_log_term": m.LastLogTerm}
	case PreVoteReply:
		return map[string]any{"type": "PreVoteReply", "term": m.Term, "for_term": m.ForTerm, "granted": m.Granted}
	case RequestVote:
		return map[string]any{"type": "RequestVote", "term": m.Term, "candidate": m.Candidate, "last_log_index": m.LastLogIndex, "last_log_term": m.LastLogTerm}
	case VoteReply:
		return map[string]any{"type": "VoteReply", "term": m.Term, "granted": m.Granted}
	case AppendEntries:
		entries := []any{}
		for _, e := range m.Entries {
			entries = append(entries, entryToJSON(e))
		}
		return map[string]any{"type": "AppendEntries", "term": m.Term, "leader": m.Leader, "prev_index": m.PrevIndex, "prev_term": m.PrevTerm,
			"entries": entries, "commit": m.Commit, "ready": m.Ready, "sent_at": m.SentAt}
	case AppendReply:
		return map[string]any{"type": "AppendReply", "term": m.Term, "success": m.Success, "match_index": m.MatchIndex, "sent_at": m.SentAt, "hint": m.Hint}
	case InstallSnapshot:
		return map[string]any{"type": "InstallSnapshot", "term": m.Term, "leader": m.Leader, "index": m.Index, "snap_term": m.SnapTerm, "total": m.Total,
			"sha256": m.SHA256, "offset": m.Offset, "data": hex.EncodeToString(m.Data), "done": m.Done}
	case SnapshotReply:
		return map[string]any{"type": "SnapshotReply", "term": m.Term, "index": m.Index, "next_offset": m.NextOffset, "ok": m.OK}
	}
	panic(fmt.Sprintf("unknown message %T", msg))
}

// normal passes a value through encoding/json, so the numbers of Go and of the trace are compared as the same float64.
func normal(v any) any {
	data, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	var out any
	if err := json.Unmarshal(data, &out); err != nil {
		panic(err)
	}
	return out
}

func orNil(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func configFromJSON(m map[string]any) Config {
	c := Config{HeartbeatMs: int64(num(m, "heartbeat_ms")), ElectionMinMs: int64(num(m, "election_min_ms")), ElectionMaxMs: int64(num(m, "election_max_ms")),
		LeaseMs: int64(num(m, "lease_ms")), StepdownMs: int64(num(m, "stepdown_ms")), StaleWindowMs: int64(num(m, "stale_window_ms")),
		MaxBatch: int64(num(m, "max_batch")), SnapshotChunk: int64(num(m, "snapshot_chunk"))}
	if q, ok := m["quorum_timeout_ms"].(float64); ok {
		v := int64(q)
		c.QuorumTimeoutMs = &v
	}
	return c
}

// tracedNode is a node fed by the trace: rand gives the recorded numbers, storage and apply are recorded to be compared.
type tracedNode struct {
	node    *Node
	draws   [][3]int64
	used    int
	writes  []any
	applied []any
	bad     error
}

type traceStorage struct{ t *tracedNode }

func (s traceStorage) SaveHardState(term uint64, votedFor string) error {
	s.t.writes = append(s.t.writes, []any{"hard_state", term, orNil(votedFor)})
	return nil
}

func (s traceStorage) ReplaceLogSuffix(from uint64, entries []Entry) error {
	list := []any{}
	for _, e := range entries {
		list = append(list, entryToJSON(e))
	}
	s.t.writes = append(s.t.writes, []any{"log_suffix", from, list})
	return nil
}

func TestTheGoCoreRepeatsThePythonTraces(t *testing.T) {
	compressed, err := golden.Read("raft-traces.jsonl.gz")
	if err != nil {
		t.Fatal(err)
	}
	reader, err := gzip.NewReader(bytes.NewReader(compressed))
	if err != nil {
		t.Fatal(err)
	}
	nodes := map[string]*tracedNode{}
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(nil, 1<<26)
	events, runs, line := 0, 0, 0
	for scanner.Scan() {
		line++
		var r traceRecord
		if err := json.Unmarshal(scanner.Bytes(), &r); err != nil {
			t.Fatalf("line %d: %v", line, err)
		}
		switch r.Op {
		case "run":
			runs++
			continue
		case "result":
			if len(r.Violations) > 0 {
				t.Fatalf("the Python run %q has violations: %v", r.Name, r.Violations)
			}
			continue
		case "new":
			tn := &tracedNode{}
			restored := Restored{Term: r.Restored.Term, Applied: r.Restored.Applied, Base: r.Restored.Base}
			if r.Restored.VotedFor != nil {
				restored.VotedFor = *r.Restored.VotedFor
			}
			if r.Restored.BaseTerm != nil {
				restored.BaseTerm, restored.HasBaseTerm = *r.Restored.BaseTerm, true
			}
			for _, e := range r.Restored.Log {
				restored.Log = append(restored.Log, entryFromJSON(e))
			}
			rand := func(low, high int64) int64 {
				if tn.used >= len(tn.draws) {
					tn.bad = fmt.Errorf("drew a number the Python core did not draw (%d to %d)", low, high)
					return low
				}
				d := tn.draws[tn.used]
				tn.used++
				if d[0] != low || d[1] != high {
					tn.bad = fmt.Errorf("drew from %d to %d, Python from %d to %d", low, high, d[0], d[1])
				}
				return d[2]
			}
			apply := func(index uint64, e Entry) { tn.applied = append(tn.applied, []any{index, entryToJSON(e)}) }
			node, err := New(r.ID, r.Peers, configFromJSON(r.Config), traceStorage{tn}, rand, apply, restored, nil, r.Joining)
			if err != nil {
				t.Fatalf("line %d: %v", line, err)
			}
			tn.node = node
			nodes[r.Node] = tn
			continue
		}
		tn := nodes[r.Node]
		tn.draws, tn.used, tn.writes, tn.applied, tn.bad = r.Draws, 0, nil, nil, nil
		var out []Send
		var index uint64
		switch r.Op {
		case "tick":
			out, err = tn.node.Tick(r.Now)
		case "receive":
			out, err = tn.node.Receive(r.Now, r.Src, messageFromJSON(r.Message))
		case "propose":
			command, _ := hex.DecodeString(r.Command)
			index, out, err = tn.node.Propose(r.Now, command)
		}
		where := fmt.Sprintf("line %d (%s %s at %v)", line, r.Node, r.Op, r.Now)
		if err != nil {
			t.Fatalf("%s: %v", where, err)
		}
		if tn.bad != nil || tn.used != len(tn.draws) {
			t.Fatalf("%s: random numbers: %v (used %d of %d)", where, tn.bad, tn.used, len(tn.draws))
		}
		gotOut := []any{}
		for _, s := range out {
			gotOut = append(gotOut, []any{s.To, messageToJSON(s.Msg)})
		}
		compare := func(what string, got, want any) {
			if g, w := normal(got), normal(want); !reflect.DeepEqual(g, w) {
				t.Fatalf("%s: %s differ\ngo:     %v\npython: %v", where, what, g, w)
			}
		}
		compare("writes", nonNil(tn.writes), nonNil(r.Writes))
		compare("applied", nonNil(tn.applied), nonNil(r.Applied))
		compare("messages", gotOut, nonNil(r.Out))
		n := tn.node
		state := map[string]any{"role": string(n.Role), "term": n.Term, "voted_for": orNil(n.VotedFor), "leader": orNil(n.LeaderID),
			"commit": n.CommitIndex, "applied": n.LastApplied, "last_index": n.LastIndex(), "fresh": n.IsFresh(r.Now),
			"regime": string(n.Regime(r.Now)), "joining": n.Joining}
		compare("state", state, r.State)
		if r.Op == "propose" {
			var want any
			if r.Index != nil {
				want = *r.Index
			}
			var got any
			if index != 0 {
				got = index
			}
			compare("index", got, want)
		}
		events++
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	if runs < 10 || events < 80000 {
		t.Fatalf("only %d runs and %d events", runs, events)
	}
	t.Logf("%d runs, %d events, %d nodes: the same as Python", runs, events, len(nodes))
}

func nonNil(v []any) []any {
	if v == nil {
		return []any{}
	}
	return v
}
