package adminhttp

// Replays tests/golden/endpoint-cases.jsonl.gz: what admin_http.py and audit_log.py answered to seeded requests in front of a scripted
// node, and what the JSON, path and UTF-8 helpers of the answers gave. Every answer must be the same bytes here: status, headers (the
// response signature included) and body, the call to the node, and the audit lines. A loose answer is compared but for its detail,
// which is in the words of each language's JSON reader. See tests/golden/build_endpoint_cases.py.

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/netip"
	"strconv"
	"strings"
	"testing"
	"time"

	"p18/internal/admin"
	"p18/internal/dns"
	"p18/internal/golden"
	"p18/internal/memfs"
	"p18/internal/node"
	"p18/internal/ops"
	"p18/internal/zone"
)

// native is a value decoded with UseNumber, with each number as Python had it: an integer (int64, or uint64 past it) or a float.
func native(value any) any {
	switch v := value.(type) {
	case json.Number:
		text := string(v)
		if strings.ContainsAny(text, ".eE") {
			f, err := strconv.ParseFloat(text, 64)
			if err != nil {
				panic(err)
			}
			return f
		}
		if n, err := strconv.ParseInt(text, 10, 64); err == nil {
			return n
		}
		n, err := strconv.ParseUint(text, 10, 64)
		if err != nil {
			panic(err)
		}
		return n
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = native(item)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(v))
		for key, item := range v {
			out[key] = native(item)
		}
		return out
	}
	return value
}

func decodeLine(t testing.TB, data []byte) map[string]any {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var value any
	if err := dec.Decode(&value); err != nil {
		t.Fatal(err)
	}
	return native(value).(map[string]any)
}

// untag is the value of a tagged tree of a json case.
func untag(t testing.TB, tree any) any {
	node := tree.([]any)
	switch node[0] {
	case "d":
		out := map[string]any{}
		for key, item := range node[1].(map[string]any) {
			out[key] = untag(t, item)
		}
		return out
	case "l":
		out := []any{}
		for _, item := range node[1].([]any) {
			out = append(out, untag(t, item))
		}
		return out
	case "s", "b":
		return node[1]
	case "i":
		text := node[1].(string)
		if n, err := strconv.ParseInt(text, 10, 64); err == nil {
			return n
		}
		n, err := strconv.ParseUint(text, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		return n
	case "f":
		bits, err := strconv.ParseUint(node[1].(string), 16, 64)
		if err != nil {
			t.Fatal(err)
		}
		return math.Float64frombits(bits)
	case "n":
		return nil
	}
	t.Fatalf("unknown tag %v", node[0])
	return nil
}

// latin1 is text read back to the bytes it was decoded from as Latin-1.
func latin1(t testing.TB, text string) []byte {
	out := make([]byte, 0, len(text))
	for _, r := range text {
		if r > 0xFF {
			t.Fatalf("%q is not Latin-1", text)
		}
		out = append(out, byte(r))
	}
	return out
}

// scripted is the node of a case: what it answers comes from the case, and what it is asked is written down.
type scripted struct {
	t     testing.TB
	zones []*zone.Zone
	spec  map[string]any
	calls []any
	asked bool // whether the stats were read in this request
}

func (n *scripted) Admin(op *ops.Operation, opID, principal string, timeout time.Duration) node.AdminOutcome {
	n.calls = append(n.calls, []any{admin.OperationText(op), opID, principal, timeout.Seconds()})
	spec := n.spec["outcome"].(map[string]any)
	out := node.AdminOutcome{Status: spec["status"].(string), Code: spec["code"].(string)}
	if version, ok := spec["version"].(int64); ok {
		out.Version, out.HasVersion = uint64(version), true
	}
	if index, ok := spec["index"].(int64); ok {
		out.Index, out.HasIndex = uint64(index), true
	}
	out.Detail, _ = spec["detail"].(string)
	out.Leader, _ = spec["leader"].(string)
	out.Duplicate, _ = spec["duplicate"].(bool)
	return out
}

func (n *scripted) Read(what string, apex dns.Name, opID string, timeout time.Duration) (any, error) {
	if timeout != ReadTimeout {
		n.t.Errorf("a read waits %v, Python's waits 5 s", timeout)
	}
	switch what {
	case "status":
		status, ok := n.spec["status"].(map[string]any)
		if !ok {
			return nil, errors.New("the node did not answer")
		}
		if reason, stopped := n.spec["stopped"].(string); stopped {
			return map[string]any{"node": status["node"], "role": nil, "regime": status["regime"], "stopped": reason}, nil
		}
		return status, nil
	case "zone":
		if !n.spec["zone_answers"].(bool) {
			return nil, errors.New("the node did not answer")
		}
		for _, z := range n.zones {
			if z.Apex.Equal(apex) {
				return z, nil
			}
		}
		return nil, nil
	case "op":
		if !n.spec["op_answers"].(bool) {
			return nil, errors.New("the node did not answer")
		}
		if record, ok := n.spec["ops"].(map[string]any)[opID].(map[string]any); ok {
			return record, nil
		}
		return nil, nil
	}
	n.t.Errorf("a read of %q", what)
	return nil, errors.New("no such read")
}

func (n *scripted) Stats() map[string]any {
	n.asked = true
	return n.spec["stats"].(map[string]any)
}

func (n *scripted) StoppedReason() string {
	reason, _ := n.spec["stopped"].(string)
	return reason
}

// fixedClock is a monotonic clock that does not move: the lazy flush never comes due within a case.
func fixedClock() time.Time { return time.Unix(0, 0) }

// replayEndpoint sends the requests of one case and returns how many differed.
func replayEndpoint(t *testing.T, line int, c map[string]any) int {
	setup := c["setup"].(map[string]any)
	var keys *admin.Keys
	if document := setup["keys"]; document != nil {
		data, err := json.Marshal(document)
		if err != nil {
			t.Fatal(err)
		}
		if keys, err = admin.ReadKeys(data); err != nil {
			t.Fatal(err)
		}
	}
	var zones []*zone.Zone
	for _, item := range c["zones"].([]any) {
		z := item.(map[string]any)
		loaded, problem := zone.Load(z["text"].(string), "", uint64(z["version"].(int64)))
		if problem == nil {
			zones = append(zones, loaded)
		}
	}
	scriptedNode := &scripted{t: t, zones: zones, spec: c["node"].(map[string]any)}
	files := memfs.New()
	var auditor Auditor
	if setup["audit"].(bool) {
		log, err := OpenAuditLog(files, "n1", fixedClock)
		if err != nil {
			t.Fatal(err)
		}
		auditor = log
	}
	now := 0.0
	seconds := setup["write_timeout"].(float64)
	e, _, err := newEndpoint(scriptedNode, Options{Principal: setup["principal"].(string), MaxBody: int(setup["max_body"].(int64)), Keys: keys,
		WriteTimeout: time.Duration(seconds * float64(time.Second)), WallS: func() float64 { return now }, Audit: auditor})
	if err != nil {
		t.Fatal(err)
	}
	failures := 0
	for number, item := range c["requests"].([]any) {
		want := item.(map[string]any)
		for key, value := range want["changes"].(map[string]any) {
			scriptedNode.spec[key] = value
		}
		now = want["now"].(float64)
		if n, ok := want["now"].(int64); ok {
			now = float64(n)
		}
		before, _, _ := files.Read(AuditPath)
		scriptedNode.calls, scriptedNode.asked = nil, false
		head, problem := admin.ParseRequestHead(latin1(t, want["head"].(string)))
		if problem != nil {
			t.Fatalf("line %d: the head does not parse: %v", line, problem)
		}
		rest := latin1(t, want["body"].(string))
		declared, _ := head.ContentLength()
		_, expect := head.Headers.Get("Expect")
		request := &Request{Method: head.Method, Path: head.Target, Version: head.Version, Headers: head.Headers,
			Remote: netip.AddrPortFrom(netip.MustParseAddr(want["remote"].(string)), 40000),
			Body:   &Body{buffer: rest, timeout: time.Second, expect: expect, unread: declared - int64(len(rest))}}
		response := e.handle(request)
		after, _, _ := files.Read(AuditPath)
		got := map[string]any{"status": int64(response.Status), "response": string(response.Body), "audit": string(after[len(before):])}
		headers := []any{}
		for _, pair := range response.Headers {
			headers = append(headers, []any{pair[0], pair[1]})
		}
		got["headers"] = headers
		got["admin"] = nil
		if len(scriptedNode.calls) == 1 {
			got["admin"] = scriptedNode.calls[0]
		} else if len(scriptedNode.calls) > 1 {
			got["admin"] = scriptedNode.calls
		}
		if metrics, _ := want["metrics"].(bool); metrics != scriptedNode.asked {
			t.Errorf("line %d request %d: Python read the stats: %v, Go: %v", line, number+1, metrics, scriptedNode.asked)
		}
		if differs(want, got) {
			failures++
			if failures <= 3 {
				t.Errorf("line %d request %d: %s %s\n python: %s %v %s audit %q admin %s\n     go: %s %v %s audit %q admin %s", line, number+1,
					head.Method, head.Target, pyText(want["status"]), want["headers"], want["response"], want["audit"], pyText(want["admin"]),
					pyText(got["status"]), got["headers"], got["response"], got["audit"], pyText(got["admin"]))
			}
		}
	}
	return failures
}

func pyText(value any) string { return string(encodePy(value, styleCompact)) }

// differs is whether Go answered other than Python. A loose answer may differ in its detail, and so in its response signature.
func differs(want, got map[string]any) bool {
	for _, key := range []string{"status", "audit", "admin"} {
		if pyText(want[key]) != pyText(got[key]) {
			return true
		}
	}
	prefix, loose := want["loose"].(string)
	if !loose {
		return pyText(want["headers"]) != pyText(got["headers"]) || want["response"] != got["response"]
	}
	var wantBody, gotBody map[string]any
	if json.Unmarshal([]byte(want["response"].(string)), &wantBody) != nil || json.Unmarshal([]byte(got["response"].(string)), &gotBody) != nil {
		return true
	}
	detail, _ := gotBody["detail"].(string)
	if !strings.HasPrefix(detail, prefix) {
		return true
	}
	delete(wantBody, "detail")
	delete(gotBody, "detail")
	withoutSignature := func(headers any) string {
		var kept []any
		for _, pair := range headers.([]any) {
			if pair.([]any)[0] != admin.HeaderResponseSignature {
				kept = append(kept, pair)
			}
		}
		return pyText(kept)
	}
	return pyText(wantBody) != pyText(gotBody) || withoutSignature(want["headers"]) != withoutSignature(got["headers"])
}

func TestEndpointCasesFromPython(t *testing.T) {
	data, err := golden.Read("endpoint-cases.jsonl.gz")
	if err != nil {
		t.Fatal(err)
	}
	reader, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(nil, 1<<24)
	counts := map[string]int{}
	failures := 0
	report := func(line int, op string, want, got any) {
		failures++
		if failures <= 10 {
			t.Errorf("line %d: %s\n python: %q\n     go: %q", line, op, want, got)
		}
	}
	for line := 1; scanner.Scan(); line++ {
		c := decodeLine(t, scanner.Bytes())
		op := c["op"].(string)
		counts[op]++
		switch op {
		case "json":
			value := untag(t, c["value"])
			for _, style := range []struct {
				field string
				style jsonStyle
			}{{"indented", styleIndented}, {"compact", styleCompact}, {"spaced", styleSpaced}} {
				if got := string(encodePy(value, style.style)); got != c[style.field] {
					report(line, op+" "+style.field, c[style.field], got)
				}
			}
		case "unquote":
			if got := unquote(c["text"].(string)); got != c["out"] {
				report(line, op+" "+fmt.Sprintf("%q", c["text"]), c["out"], got)
			}
		case "decode":
			raw, err := hex.DecodeString(c["hex"].(string))
			if err != nil {
				t.Fatal(err)
			}
			if got := pyDecodeReplace(raw); got != c["out"] {
				report(line, op+" "+c["hex"].(string), c["out"], got)
			}
		case "endpoint":
			failures += replayEndpoint(t, line, c)
			counts["request"] += len(c["requests"].([]any))
		default:
			t.Fatalf("line %d: unknown op %q", line, op)
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	for _, op := range []string{"json", "unquote", "decode", "endpoint"} {
		if counts[op] < 1000 {
			t.Errorf("only %d %s cases", counts[op], op)
		}
	}
	if failures > 0 {
		t.Errorf("%d cases differ from Python", failures)
	}
	t.Logf("cases: %v", counts)
}
