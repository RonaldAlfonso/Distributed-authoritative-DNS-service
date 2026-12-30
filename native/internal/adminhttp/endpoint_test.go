package adminhttp

// The administrative endpoint on real sockets, in front of a node of the test. Port of what tests/test_admin_http.py,
// test_admin_auth_http.py (SEC-01 to SEC-08), test_admin_rate_limit.py (SEC-09), test_admin_zone_cache.py and the endpoint parts of
// test_audit_log.py and test_httpserve_hardening.py check of the endpoint itself. What they check of a group of nodes (a write that
// DNS then answers on every node, an election under load) waits for the runtime; the byte-for-byte comparison with Python is
// cases_test.go.

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"p18/internal/admin"
	"p18/internal/dns"
	"p18/internal/memfs"
	"p18/internal/node"
	"p18/internal/ops"
	"p18/internal/zone"
)

var secrets = map[string]string{"root-1": strings.Repeat("a1", 32), "writer-1": strings.Repeat("b2", 32), "reader-1": strings.Repeat("c3", 32),
	"other-1": strings.Repeat("d4", 32), "blind-1": strings.Repeat("e5", 32)}

var keyDocument = `{"format": 1, "identities": [
 {"principal": "root", "keys": {"root-1": "` + secrets["root-1"] + `"}, "grants": [{"zone": "*", "allow": ["read", "write", "zone_admin"]}]},
 {"principal": "writer", "keys": {"writer-1": "` + secrets["writer-1"] + `"}, "grants": [{"zone": "example.com.", "allow": ["read", "write"]}]},
 {"principal": "reader", "keys": {"reader-1": "` + secrets["reader-1"] + `"}, "grants": [{"zone": "example.com.", "allow": ["read"]}]},
 {"principal": "other", "keys": {"other-1": "` + secrets["other-1"] + `"},
  "grants": [{"zone": "other.test.", "allow": ["read", "write", "zone_admin"]}]},
 {"principal": "blind", "keys": {"blind-1": "` + secrets["blind-1"] + `"}, "grants": [{"zone": "example.com.", "allow": ["write"]}]}]}`

func testKeys(t testing.TB) *admin.Keys {
	t.Helper()
	keys, err := admin.ReadKeys([]byte(keyDocument))
	if err != nil {
		t.Fatal(err)
	}
	return keys
}

const exampleZone = "$ORIGIN example.com.\n$TTL 300\n@ SOA ns1 admin 1 3600 600 86400 120\n@ NS ns1\nns1 A 192.0.2.53\nwww A 192.0.2.7\n"

func loadZone(t testing.TB, text string, version uint64) *zone.Zone {
	t.Helper()
	z, problem := zone.Load(text, "", version)
	if problem != nil {
		t.Fatal(problem)
	}
	return z
}

type adminCall struct {
	op        *ops.Operation
	opID      string
	principal string
	timeout   time.Duration
}

// fakeNode is a node that answers from its fields, as *runtime.Runtime answers from its loop.
type fakeNode struct {
	mu         sync.Mutex
	regime     string
	zones      []*zone.Zone
	ops        map[string]map[string]any
	noAnswer   bool          // a read fails: the node could not answer
	wrongShape bool          // a read of the status gives a value that is not a map: a bug
	panicReads bool          // a read panics
	hold       chan struct{} // when set, a read of the status waits for it
	stopped    string
	outcome    node.AdminOutcome
	admins     []adminCall
	waits      []time.Duration // how long each read was told to wait
}

func newFakeNode(t testing.TB) *fakeNode {
	return &fakeNode{regime: "fresh", zones: []*zone.Zone{loadZone(t, exampleZone, 3)}, ops: map[string]map[string]any{
		"zone-1": {"principal": "root", "accepted": true, "code": "applied", "version": uint64(1), "index": uint64(2)}},
		outcome: node.AdminOutcome{Status: "accepted", Code: "applied", Version: 4, HasVersion: true, Index: 9, HasIndex: true}}
}

func (n *fakeNode) Admin(op *ops.Operation, opID, principal string, timeout time.Duration) node.AdminOutcome {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.admins = append(n.admins, adminCall{op, opID, principal, timeout})
	return n.outcome
}

func (n *fakeNode) Read(what string, apex dns.Name, opID string, timeout time.Duration) (any, error) {
	if hold := n.hold; hold != nil && what == "status" {
		<-hold
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.waits = append(n.waits, timeout)
	switch {
	case n.panicReads:
		panic(errors.New("a bug in the runtime"))
	case n.stopped != "" && what == "status": // what runtime.go's stoppedRead gives
		return map[string]any{"node": "n0", "role": nil, "regime": "down", "stopped": n.stopped}, nil
	case n.stopped != "":
		return nil, errors.New("the node has stopped: " + n.stopped)
	case n.noAnswer:
		return nil, errors.New("the queue of the node is full")
	}
	switch what {
	case "status":
		if n.wrongShape {
			return "fresh", nil
		}
		zones := []any{}
		for _, z := range n.zones {
			zones = append(zones, []any{z.Apex.String(), z.Version, zone.HashHex(z)})
		}
		return map[string]any{"node": "n0", "regime": n.regime, "zones": zones, "role": "leader", "term": uint64(2), "fresh_until": 1500.5,
			"counters": map[string]any{"operation,code=applied": int64(3), "admin_reply,status=accepted,code=applied": int64(2)}}, nil
	case "zone":
		for _, z := range n.zones {
			if z.Apex.Equal(apex) {
				return z, nil
			}
		}
	case "op":
		if record, ok := n.ops[opID]; ok {
			return record, nil
		}
	}
	return nil, nil
}

func (n *fakeNode) Stats() map[string]any {
	return map[string]any{"boot_ms": int64(1767225600000), "admin_rate_limited": int64(1),
		"dns":    map[string]any{"rcodes": map[string]any{"0": uint64(6), "3": uint64(2)}, "aa_answers": uint64(7), "udp_queue_full": uint64(1)},
		"queues": map[string]any{"inbox_now": 0, "inbox_bound": 1024}}
}

func (n *fakeNode) StoppedReason() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.stopped
}

func (n *fakeNode) set(change func(*fakeNode)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	change(n)
}

func startEndpoint(t testing.TB, n Node, opt Options) *Endpoint {
	t.Helper()
	if opt.Host == "" {
		opt.Host = "127.0.0.1"
	}
	e, err := NewEndpoint(n, opt)
	if err != nil {
		t.Fatal(err)
	}
	e.Start()
	t.Cleanup(e.Stop)
	return e
}

// sendFrom sends bytes as they are from the address source ("" for any) and reads the answer until the endpoint closes.
func sendFrom(t testing.TB, e *Endpoint, source string, data []byte) answered {
	t.Helper()
	dialer := net.Dialer{Timeout: 5 * time.Second}
	if source != "" {
		dialer.LocalAddr = &net.TCPAddr{IP: net.ParseIP(source)}
	}
	conn, err := dialer.Dial("tcp", e.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.Write(data); err != nil {
		t.Fatal(err)
	}
	raw := readAll(conn, 10*time.Second)
	end := admin.FindHeadEnd(raw)
	if end < 0 {
		t.Fatalf("no answer: %q", raw)
	}
	head, problem := admin.ParseResponseHead(raw[:end])
	if problem != nil {
		t.Fatalf("%v: %q", problem, raw)
	}
	return answered{head.Status, head.Headers, raw[end:]}
}

func request(t testing.TB, e *Endpoint, method, target string, headers [][2]string, body []byte) answered {
	t.Helper()
	return sendFrom(t, e, "", admin.EncodeRequest(method, target, "x", headers, body))
}

func (a answered) json(t testing.TB) map[string]any {
	t.Helper()
	var out map[string]any
	if err := json.Unmarshal(a.body, &out); err != nil {
		t.Fatalf("%v: %q", err, a.body)
	}
	return out
}

func postBody(opID string, op map[string]any) []byte {
	data, _ := json.Marshal(map[string]any{"id": opID, "op": op})
	return data
}

func put(name, address string) map[string]any {
	return map[string]any{"kind": "put_rrset", "zone": "example.com.", "name": name, "type": "A", "ttl": 60, "rdata": []any{address}}
}

var create = map[string]any{"kind": "create_zone", "zone": "example.com.", "ttl": 300, "ns": []any{"ns1"},
	"soa": map[string]any{"mname": "ns1", "rname": "hostmaster", "refresh": "1h", "retry": "10m", "expire": "1d", "minimum": 120}}

// --- without keys -------------------------------------------------------------------------------------------------------------------

func TestEndpointAWriteGoesToTheNodeAsTheAdministratorAndItsOutcomeComesBack(t *testing.T) {
	n := newFakeNode(t)
	e := startEndpoint(t, n, Options{WriteTimeout: 2500 * time.Millisecond})
	got := request(t, e, "POST", "/v1/ops", nil, postBody("www-1", put("www", "192.0.2.7")))
	body := got.json(t)
	if got.status != 200 || body["status"] != "accepted" || body["code"] != "applied" || body["version"] != 4.0 || body["index"] != 9.0 {
		t.Fatal(got.status, body)
	}
	if len(n.admins) != 1 || n.admins[0].opID != "www-1" || n.admins[0].principal != "admin" || n.admins[0].timeout != 2500*time.Millisecond ||
		n.admins[0].op.Kind != ops.PutRRset {
		t.Fatal(n.admins)
	}
	if !bytes.HasPrefix(got.body, []byte("{\n \"code\": \"applied\",\n")) { // the indented form of Python
		t.Fatalf("%q", got.body)
	}
	for _, outcome := range []struct {
		outcome node.AdminOutcome
		status  int
	}{
		{node.AdminOutcome{Status: "refused", Code: "not_leader", Leader: "n2"}, 421},
		{node.AdminOutcome{Status: "rejected", Code: "if_version_mismatch", Index: 3, HasIndex: true}, 409},
		{node.AdminOutcome{Status: "unknown", Code: "unknown"}, 504},
		{node.AdminOutcome{Status: "refused", Code: "no_leader"}, 503},
	} {
		n.set(func(n *fakeNode) { n.outcome = outcome.outcome })
		if got := request(t, e, "POST", "/v1/ops", nil, postBody("w-2", put("www", "192.0.2.8"))); got.status != outcome.status {
			t.Error(outcome, got.status)
		}
	}
}

func TestEndpointWhatIsWrongWithTheRequestIsA4xxWithAReason(t *testing.T) {
	n := newFakeNode(t)
	e := startEndpoint(t, n, Options{})
	for label, raw := range map[string]string{
		"not json": "{nope", "a list": "[1]", "a float": `{"id":"a","op":{"kind":"delete_zone","zone":"x.test.","if_version":1.5}}`,
		"a duplicate key": `{"id":"a","id":"b","op":{}}`, "NaN": `{"id":"a","op":NaN}`,
		"an unknown field": `{"id":"a","op":{"kind":"delete_zone","zone":"x.test.","x":1}}`,
		"no id":            `{"op":{"kind":"delete_zone","zone":"x.test."}}`, "empty": "", "not UTF-8": "{\"id\":\"\xff\"}",
	} {
		got := request(t, e, "POST", "/v1/ops", [][2]string{{"Content-Length", strconv.Itoa(len(raw))}}, []byte(raw))
		if body := got.json(t); got.status != 400 || body["code"] != "malformed" || body["detail"] == nil {
			t.Error(label, got.status, body)
		}
	}
	if len(n.admins) != 0 {
		t.Fatal(n.admins)
	}
}

func TestEndpointRoutesAndMethods(t *testing.T) {
	e := startEndpoint(t, newFakeNode(t), Options{})
	for _, c := range []struct {
		method, target string
		status         int
	}{
		{"GET", "/", 404}, {"GET", "/v2/status", 404}, {"GET", "/v1/nothing", 404}, {"POST", "/v1/status", 404}, {"PUT", "/v1/ops", 405},
		{"DELETE", "/v1/ops/x", 405}, {"GET", "/v1/ops/a%20b", 400}, {"GET", "/v1/zones/bad..name", 400}, {"GET", "/v1/status", 200},
		{"GET", "/v1/status?verbose=1", 200}, {"GET", "/v1/zones/%65xample.com.", 200}, {"GET", "/v1/ops/zone-1", 200},
		{"GET", "/v1/ops/nobody", 404}, {"GET", "/v1/metrics", 200},
	} {
		var body []byte
		if c.method != "GET" {
			body = []byte("{}")
		}
		if got := request(t, e, c.method, c.target, nil, body); got.status != c.status {
			t.Error(c, got.status, string(got.body))
		}
	}
}

func TestEndpointABodyThatIsTooLargeIs413WithoutReadingItAndAPostWithoutALengthIs400(t *testing.T) {
	e := startEndpoint(t, newFakeNode(t), Options{})
	got := sendFrom(t, e, "", []byte("POST /v1/ops HTTP/1.0\r\nContent-Length: 300000\r\n\r\n"))
	if got.status != 413 || got.json(t)["code"] != "too_large" {
		t.Fatal(got.status, string(got.body))
	}
	if got := sendFrom(t, e, "", []byte("POST /v1/ops HTTP/1.0\r\n\r\n")); got.status != 400 ||
		got.json(t)["detail"] != "a Content-Length header is required" {
		t.Fatal(got.status, string(got.body))
	}
}

func TestEndpointANodeThatCannotAnswerIsNotANodeWithoutTheThing(t *testing.T) {
	// A 404 on /v1/ops/{id} says the operation was never accepted, and a client that reads it may send the change again under another ID.
	// A node that is busy or slow must say "not known now": 503 with Retry-After, on every read that can say "not found".
	n := newFakeNode(t)
	e := startEndpoint(t, n, Options{})
	n.set(func(n *fakeNode) { n.noAnswer = true })
	for _, path := range []string{"/v1/ops/zone-1", "/v1/ops/nobody", "/v1/zones/example.com.", "/v1/zones/other.test.", "/v1/zones",
		"/v1/status", "/v1/metrics"} {
		got := request(t, e, "GET", path, nil, nil)
		retry, _ := got.headers.Get("Retry-After")
		if got.status != 503 || retry != "1" || string(got.body) != "{\n \"error\": \"the node did not answer\"\n}\n" {
			t.Error(path, got.status, retry, string(got.body))
		}
	}
	n.set(func(n *fakeNode) { n.noAnswer = false })
	if got := request(t, e, "GET", "/v1/ops/nobody", nil, nil); got.status != 404 {
		t.Fatal(got.status)
	}
}

func TestEndpointTheListOfZonesAndTheContentOfOne(t *testing.T) {
	n := newFakeNode(t)
	e := startEndpoint(t, n, Options{})
	list := request(t, e, "GET", "/v1/zones", nil, nil).json(t)
	zones := list["zones"].([]any)
	if list["regime"] != "fresh" || len(zones) != 1 || zones[0].(map[string]any)["zone"] != "example.com." {
		t.Fatal(list)
	}
	content := request(t, e, "GET", "/v1/zones/example.com.", nil, nil).json(t)
	if content["zone"] != "example.com." || content["regime"] != "fresh" || content["version"] != zones[0].(map[string]any)["version"] {
		t.Fatal(content)
	}
	found := false
	for _, record := range content["records"].([]any) {
		r := record.(map[string]any)
		if r["name"] == "www.example.com." && r["type"] == "A" && fmt.Sprint(r["rdata"]) == "[192.0.2.7]" {
			found = true
		}
	}
	if !found {
		t.Fatal(content["records"])
	}
	missing := request(t, e, "GET", "/v1/zones/other.test.", nil, nil)
	body := missing.json(t)
	if missing.status != 404 || body["status"] != "not_found" || body["regime"] != "fresh" || body["zone"] != "other.test." {
		t.Fatal(missing.status, body)
	}
}

func TestEndpointTheStatusIsWhatTheNodeSaysAndTheMetricsAreTheNodesDocument(t *testing.T) {
	now := 1767225600.25
	e := startEndpoint(t, newFakeNode(t), Options{WallS: func() float64 { return now }})
	status := request(t, e, "GET", "/v1/status", nil, nil)
	if body := status.json(t); status.status != 200 || body["role"] != "leader" || body["fresh_until"] != 1500.5 {
		t.Fatal(status.status, body)
	}
	if !bytes.Contains(status.body, []byte(`"fresh_until": 1500.5`)) {
		t.Fatalf("%q", status.body)
	}
	metrics := request(t, e, "GET", "/v1/metrics", nil, nil).json(t)
	queries := metrics["queries"].(map[string]any)
	if metrics["time_ms"] != 1767225600250.0 || metrics["schema"] != 1.0 || metrics["node"] != "n0" || metrics["boot_ms"] != 1767225600000.0 ||
		queries["answered"] != 8.0 || queries["aa_share"] != 0.875 || queries["shed"] != 1.0 ||
		fmt.Sprint(queries["by_rcode"]) != "map[NOERROR:6 NXDOMAIN:2]" ||
		fmt.Sprint(metrics["operations"]) != "map[answered_by_status:map[accepted:2] applied_by_code:map[applied:3]]" ||
		metrics["runtime"].(map[string]any)["admin_rate_limited"] != 1.0 {
		t.Fatal(metrics)
	}
}

func TestEndpointAStoppedNodeSaysSoForZonesAndOperations(t *testing.T) {
	n := newFakeNode(t)
	e := startEndpoint(t, n, Options{})
	n.set(func(n *fakeNode) { n.stopped = "the loop failed" })
	for _, path := range []string{"/v1/zones", "/v1/zones/example.com.", "/v1/ops/zone-1"} {
		got := request(t, e, "GET", path, nil, nil)
		if body := got.json(t); got.status != 503 || body["code"] != "not_ready" || body["detail"] != "the node has stopped: the loop failed" {
			t.Error(path, got.status, body)
		}
	}
	if got := request(t, e, "GET", "/v1/status", nil, nil); got.status != 200 || got.json(t)["stopped"] != "the loop failed" {
		t.Fatal(got.status, string(got.body)) // what the process still knows says why
	}
	metrics := request(t, e, "GET", "/v1/metrics", nil, nil)
	if body := metrics.json(t); metrics.status != 200 || body["stopped"] != "the loop failed" || body["role"] != nil || body["regime"] != "down" ||
		body["dns"] == nil || body["queues"] == nil || fmt.Sprint(body["admin_http"]) != "map[]" {
		t.Fatal(metrics.status, body)
	}
}

func TestEndpointEveryReadWaitsAsLongAsPythonsRead(t *testing.T) {
	n := newFakeNode(t)
	e := startEndpoint(t, n, Options{})
	for _, path := range []string{"/v1/status", "/v1/metrics", "/v1/zones", "/v1/zones/example.com.", "/v1/ops/zone-1"} {
		request(t, e, "GET", path, nil, nil)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(n.waits) != 6 { // the content of a zone reads the zone and the status (for its regime)
		t.Fatal(n.waits)
	}
	for _, wait := range n.waits {
		if wait != 5*time.Second {
			t.Fatal(n.waits)
		}
	}
}

func TestEndpointAPileOfRandomRequestsNeverGivesAServerError(t *testing.T) {
	n := newFakeNode(t)
	e := startEndpoint(t, n, Options{})
	rng := rand.New(rand.NewSource(8))
	seeds := []map[string]any{{"id": "r1", "op": put("www", "10.0.0.1")}, {"id": "r2", "op": create},
		{"id": "r3", "op": map[string]any{"kind": "delete_zone", "zone": "example.com."}}}
	junk := []any{nil, 0, -1, "", "zz", []any{}, map[string]any{}, []any{1}, "10.0.0.1", 1.5, true, "a b"}
	statuses := map[int]bool{}
	for i := 0; i < 200; i++ {
		var body map[string]any
		seed, _ := json.Marshal(seeds[rng.Intn(len(seeds))])
		_ = json.Unmarshal(seed, &body)
		target := body
		if rng.Float64() < 0.8 {
			target = body["op"].(map[string]any)
		}
		keys := make([]string, 0, len(target))
		for key := range target {
			keys = append(keys, key)
		}
		slices.Sort(keys)
		target[keys[rng.Intn(len(keys))]] = junk[rng.Intn(len(junk))]
		data, _ := json.Marshal(body)
		statuses[request(t, e, "POST", "/v1/ops", nil, data).status] = true
	}
	for status := range statuses {
		if status >= 500 {
			t.Fatal(statuses)
		}
	}
	if !statuses[400] {
		t.Fatal(statuses)
	}
}

func TestEndpointASlowClientIsCutOffAndDoesNotHoldTheServer(t *testing.T) {
	socketTimeout = 500 * time.Millisecond
	defer func() { socketTimeout = SocketTimeout }()
	e := startEndpoint(t, newFakeNode(t), Options{})
	slow, err := net.Dial("tcp", e.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Close()
	_, _ = slow.Write([]byte("POST /v1/ops HTTP/1.0\r\nContent-Length: 50\r\n\r\n{")) // promises 50 bytes, sends one
	if got := request(t, e, "GET", "/v1/status", nil, nil); got.status != 200 {       // another client is served meanwhile
		t.Fatal(got.status)
	}
	started := time.Now()
	answer := readAll(slow, 5*time.Second) // the endpoint gives up on it
	if time.Since(started) > 3*time.Second || statusOf(answer) != 400 {
		t.Fatalf("%q after %v", answer, time.Since(started))
	}
}

func TestEndpointAFullQueueIs429RateLimitedInTheShapeOfEveryRefusal(t *testing.T) {
	n := newFakeNode(t)
	n.hold = make(chan struct{})
	e := startEndpoint(t, n, Options{Workers: 1, QueueSize: 1})
	defer close(n.hold)
	hold := func() {
		conn, err := net.Dial("tcp", e.Addr().String())
		if err == nil {
			t.Cleanup(func() { _ = conn.Close() })
			_, _ = conn.Write([]byte("GET /v1/status HTTP/1.0\r\n\r\n"))
		}
	}
	hold()
	waitFor(func() bool { return e.Stats()["in_flight"] == 1 }, 5*time.Second)
	hold()
	waitFor(func() bool { return e.Stats()["queued"] == 1 }, 5*time.Second)
	got := request(t, e, "GET", "/v1/status", nil, nil)
	if retry, _ := got.headers.Get("Retry-After"); got.status != 429 || got.json(t)["code"] != "rate_limited" || retry != "1" ||
		e.Stats()["overloaded"] != 1 {
		t.Fatal(got.status, string(got.body), retry, e.Stats())
	}
}

func TestEndpointTheAnswersThatSayNotNowSayHowLongToWaitAndTheOthersDoNot(t *testing.T) {
	e, _, err := newEndpoint(newFakeNode(t), Options{})
	if err != nil {
		t.Fatal(err)
	}
	for _, status := range []int{200, 400, 401, 403, 404, 409, 413, 421, 429, 503} {
		response := e.response(reply{status: status, body: map[string]any{"code": "no_leader"}}, nil)
		has := slices.Contains(response.Headers, [2]string{"Retry-After", "1"})
		if has != (status == 429 || status == 503) {
			t.Error(status, response.Headers)
		}
	}
}

func TestEndpointWithoutAKeyFileOnlyTheLoopbackAddressIsAccepted(t *testing.T) {
	for _, host := range []string{"0.0.0.0", "192.168.1.5", "::"} {
		if _, err := NewEndpoint(newFakeNode(t), Options{Host: host}); err == nil ||
			err.Error() != "without a key file the administrative interface listens on the loopback address only" {
			t.Fatal(host, err)
		}
	}
	for _, host := range []string{"127.0.0.1", "localhost", ""} {
		e, err := NewEndpoint(newFakeNode(t), Options{Host: host})
		if err != nil {
			t.Fatal(host, err)
		}
		e.Stop()
	}
	e, err := NewEndpoint(newFakeNode(t), Options{Host: "0.0.0.0", Keys: testKeys(t)}) // with a key file, any address
	if err != nil {
		t.Fatal(err)
	}
	e.Stop()
}

func TestEndpointStartingAndStoppingNeverBlocksAndFreesThePort(t *testing.T) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 60; i++ {
			e, err := NewEndpoint(newFakeNode(t), Options{})
			if err != nil {
				t.Error(err)
				return
			}
			e.Start()
			e.Stop()
		}
	}()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("start followed by stop blocked")
	}
	e, err := NewEndpoint(newFakeNode(t), Options{})
	if err != nil {
		t.Fatal(err)
	}
	port := int(e.Addr().Port())
	e.Start()
	e.Stop()
	again, err := NewEndpoint(newFakeNode(t), Options{Port: port})
	if err != nil {
		t.Fatal(err)
	}
	again.Stop()
}

// --- signed requests (SEC-01 to SEC-08) ---------------------------------------------------------------------------------------------

type client struct {
	keyID  string
	secret []byte
}

func newClient(t testing.TB, keyID, secretHex string) client {
	secret, err := hexBytes(secretHex)
	if err != nil {
		t.Fatal(err)
	}
	return client{keyID, secret}
}

func hexBytes(text string) ([]byte, error) {
	out := make([]byte, len(text)/2)
	for i := range out {
		n, err := strconv.ParseUint(text[2*i:2*i+2], 16, 8)
		if err != nil {
			return nil, err
		}
		out[i] = byte(n)
	}
	return out, nil
}

type sent struct {
	method, target string
	headers        [][2]string
	body           []byte
}

// signed is a request signed at the time when, then perhaps changed after signing as a man in the middle would.
func (c client) signed(t testing.TB, method, target string, body []byte, when int64, change func(*sent)) sent {
	t.Helper()
	timeText := strconv.FormatInt(when, 10)
	signature, err := admin.RequestSignature(c.secret, method, target, timeText, c.keyID, body)
	if err != nil {
		t.Fatal(err)
	}
	s := sent{method, target, [][2]string{{admin.HeaderKey, c.keyID}, {admin.HeaderTime, timeText}, {admin.HeaderSignature, signature}}, body}
	if change != nil {
		change(&s)
	}
	return s
}

func (c client) verified(s sent, got answered) bool {
	var signature string
	for _, pair := range s.headers {
		if pair[0] == admin.HeaderSignature {
			signature = pair[1]
		}
	}
	answer, ok := got.headers.Get(admin.HeaderResponseSignature)
	return ok && answer == admin.ResponseSignature(c.secret, signature, got.status, got.body)
}

func without(names ...string) func(*sent) {
	return func(s *sent) {
		s.headers = slices.DeleteFunc(s.headers, func(pair [2]string) bool { return slices.Contains(names, pair[0]) })
	}
}

type signedSetup struct {
	node                               *fakeNode
	e                                  *Endpoint
	now                                atomic.Int64 // the wall clock of the node, in milliseconds
	files                              *memfs.Files
	root, writer, reader, other, blind client
}

func newSignedSetup(t *testing.T) *signedSetup {
	s := &signedSetup{node: newFakeNode(t), files: memfs.New()}
	s.now.Store(1_700_000_000_000)
	log, err := OpenAuditLog(s.files, "n0", nil)
	if err != nil {
		t.Fatal(err)
	}
	s.e = startEndpoint(t, s.node, Options{Keys: testKeys(t), Audit: log, WallS: func() float64 { return float64(s.now.Load()) / 1000 }})
	s.root, s.writer, s.reader = newClient(t, "root-1", secrets["root-1"]), newClient(t, "writer-1", secrets["writer-1"]),
		newClient(t, "reader-1", secrets["reader-1"])
	s.other, s.blind = newClient(t, "other-1", secrets["other-1"]), newClient(t, "blind-1", secrets["blind-1"])
	return s
}

func (s *signedSetup) send(t testing.TB, source string, request sent) answered {
	t.Helper()
	return sendFrom(t, s.e, source, admin.EncodeRequest(request.method, request.target, "x", request.headers, request.body))
}

func (s *signedSetup) ask(t testing.TB, c client, method, target string, body []byte, change func(*sent)) (sent, answered) {
	t.Helper()
	request := c.signed(t, method, target, body, s.now.Load()/1000, change)
	return request, s.send(t, "", request)
}

func refused(t testing.TB, got answered, status int, code string) {
	t.Helper()
	body := got.json(t)
	if got.status != status || body["status"] != "refused" || body["code"] != code {
		t.Fatal(got.status, body)
	}
}

func TestSignedAWriteIsSentUnderItsPrincipalAndTheAnswerIsSigned(t *testing.T) {
	s := newSignedSetup(t)
	request, got := s.ask(t, s.writer, "POST", "/v1/ops", postBody("w-1", put("w1", "192.0.2.1")), nil)
	if got.status != 200 || !s.writer.verified(request, got) || s.root.verified(request, got) { // signed under the writer's key, not another
		t.Fatal(got.status, string(got.body))
	}
	if len(s.node.admins) != 1 || s.node.admins[0].principal != "writer" {
		t.Fatal(s.node.admins)
	}
}

func TestSignedARequestWithNoSignatureIs401AndChangesNothing(t *testing.T) {
	// SEC-01
	s := newSignedSetup(t)
	_, got := s.ask(t, s.writer, "POST", "/v1/ops", postBody("u-1", put("u1", "192.0.2.2")),
		without(admin.HeaderKey, admin.HeaderTime, admin.HeaderSignature))
	refused(t, got, 401, "unauthenticated")
	if _, has := got.json(t)["detail"]; has || got.headers.Has(admin.HeaderResponseSignature) { // nothing about which check failed
		t.Fatal(string(got.body), got.headers.Items())
	}
	_, got = s.ask(t, s.reader, "GET", "/v1/status", nil, without(admin.HeaderSignature))
	refused(t, got, 401, "unauthenticated")
	if len(s.node.admins) != 0 {
		t.Fatal(s.node.admins)
	}
}

func TestSignedAWrongSignatureOrAnUnknownKeyIs401(t *testing.T) {
	// SEC-02
	s := newSignedSetup(t)
	forged := newClient(t, "writer-1", secrets["root-1"])
	_, got := s.ask(t, forged, "POST", "/v1/ops", postBody("f-1", put("f1", "192.0.2.3")), nil)
	refused(t, got, 401, "unauthenticated")
	_, got = s.ask(t, newClient(t, "carol-1", strings.Repeat("f6", 32)), "GET", "/v1/status", nil, nil)
	refused(t, got, 401, "unauthenticated")
	if len(s.node.admins) != 0 {
		t.Fatal(s.node.admins)
	}
}

func TestSignedABodyChangedAfterSigningIs401(t *testing.T) {
	// SEC-03
	s := newSignedSetup(t)
	_, got := s.ask(t, s.writer, "POST", "/v1/ops", postBody("s-1", put("s1", "192.0.2.4")), func(r *sent) {
		r.body = bytes.ReplaceAll(r.body, []byte("192.0.2.4"), []byte("192.0.2.66"))
	})
	refused(t, got, 401, "unauthenticated")
	if len(s.node.admins) != 0 {
		t.Fatal(s.node.admins)
	}
}

func TestSignedATimeTenMinutesOffIs401BadTimeWithASignedAnswer(t *testing.T) {
	// SEC-04
	s := newSignedSetup(t)
	request := s.writer.signed(t, "POST", "/v1/ops", postBody("l-1", put("l1", "192.0.2.5")), s.now.Load()/1000-600, nil)
	got := s.send(t, "", request)
	refused(t, got, 401, "bad_time")
	if !s.writer.verified(request, got) || len(s.node.admins) != 0 {
		t.Fatal(got.headers.Items(), s.node.admins)
	}
}

func TestSignedAWriteToAZoneWithNoGrantIs403(t *testing.T) {
	// SEC-06
	s := newSignedSetup(t)
	elsewhere := put("x1", "192.0.2.7")
	elsewhere["zone"] = "other.test."
	request, got := s.ask(t, s.writer, "POST", "/v1/ops", postBody("e-1", elsewhere), nil)
	refused(t, got, 403, "forbidden")
	if got.json(t)["detail"] != "writer has no write grant on zone other.test." || !s.writer.verified(request, got) || len(s.node.admins) != 0 {
		t.Fatal(string(got.body))
	}
}

func TestSignedAnIdentityWithReadOnlyCannotWriteButCanRead(t *testing.T) {
	// SEC-07
	s := newSignedSetup(t)
	request, got := s.ask(t, s.reader, "POST", "/v1/ops", postBody("r-1", put("x2", "192.0.2.8")), nil)
	refused(t, got, 403, "forbidden")
	if !s.reader.verified(request, got) {
		t.Fatal(got.headers.Items())
	}
	for _, path := range []string{"/v1/status", "/v1/zones", "/v1/zones/example.com.", "/v1/ops/zone-1", "/v1/metrics"} {
		request, got := s.ask(t, s.reader, "GET", path, nil, nil)
		if got.status != 200 || !s.reader.verified(request, got) {
			t.Error(path, got.status, string(got.body))
		}
	}
}

func TestSignedCreatingOrDeletingAZoneNeedsZoneAdmin(t *testing.T) {
	s := newSignedSetup(t)
	_, got := s.ask(t, s.writer, "POST", "/v1/ops", postBody("drop-1", map[string]any{"kind": "delete_zone", "zone": "example.com."}), nil)
	refused(t, got, 403, "forbidden")
	other := map[string]any{}
	for key, value := range create {
		other[key] = value
	}
	other["zone"] = "example.org."
	_, got = s.ask(t, s.writer, "POST", "/v1/ops", postBody("make-1", other), nil)
	refused(t, got, 403, "forbidden")
	if _, got = s.ask(t, s.root, "POST", "/v1/ops", postBody("make-2", other), nil); got.status != 200 {
		t.Fatal(got.status)
	}
}

func TestSignedReadsNeedAReadGrant(t *testing.T) {
	s := newSignedSetup(t)
	_, got := s.ask(t, s.other, "GET", "/v1/zones/example.com.", nil, nil)
	refused(t, got, 403, "forbidden")
	if _, got := s.ask(t, s.other, "GET", "/v1/zones/other.test.", nil, nil); got.status != 404 { // allowed: it does not exist
		t.Fatal(got.status)
	}
	for _, path := range []string{"/v1/status", "/v1/zones", "/v1/ops/zone-1", "/v1/metrics"} {
		_, got := s.ask(t, s.blind, "GET", path, nil, nil)
		refused(t, got, 403, "forbidden")
		if got.json(t)["detail"] != "blind has no read grant on any zone" {
			t.Fatal(string(got.body))
		}
	}
}

func TestSignedASignedClientLearnsWhatIsWrongWithItsRequest(t *testing.T) {
	s := newSignedSetup(t)
	request, got := s.ask(t, s.writer, "POST", "/v1/ops", []byte(`{"id":"bad-1","op":{"kind":"nothing"}}`), nil)
	refused(t, got, 400, "malformed")
	if got.json(t)["detail"] == nil || !s.writer.verified(request, got) {
		t.Fatal(string(got.body))
	}
}

func TestSignedABodyThatIsTooLargeIs413BeforeAnythingIsRead(t *testing.T) {
	// SEC-08
	s := newSignedSetup(t)
	got := sendFrom(t, s.e, "", []byte("POST /v1/ops HTTP/1.0\r\nContent-Length: 300000\r\n\r\n")) // no headers, no body
	if got.status != 413 || got.headers.Has(admin.HeaderResponseSignature) {
		t.Fatal(got.status, got.headers.Items())
	}
}

func TestSignedAHeadThatCannotBeSignedIsAnsweredWithoutWaitingForTheBody(t *testing.T) {
	// A client that cannot sign must not hold a worker for the whole timeout by sending its body slowly: what needs only the head (the
	// three headers, their form, a known key) is checked before the body is read.
	s := newSignedSetup(t)
	body := make([]byte, 1000)
	whole := admin.EncodeRequest("POST", "/v1/ops", "x", newClient(t, "nobody-1", secrets["root-1"]).signed(t, "POST", "/v1/ops", body,
		s.now.Load()/1000, nil).headers, body)
	heads := map[string][]byte{
		"no headers":  []byte("POST /v1/ops HTTP/1.1\r\nHost: x\r\nContent-Length: 1000\r\n\r\n"),
		"unknown key": whole[:len(whole)-len(body)],
	}
	for name, head := range heads {
		t.Run(name, func(t *testing.T) {
			conn, err := net.Dial("tcp", s.e.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			started := time.Now()
			if _, err := conn.Write(head); err != nil { // the head only: the 1000 bytes of the body never come
				t.Fatal(err)
			}
			answer := readAll(conn, 5*time.Second)
			if statusOf(answer) != 401 || time.Since(started) > 2*time.Second {
				t.Fatalf("%v after %v: %q", statusOf(answer), time.Since(started), answer)
			}
		})
	}
	if len(s.node.admins) != 0 {
		t.Fatal(s.node.admins)
	}
}

// --- limits on failed requests (SEC-09) ---------------------------------------------------------------------------------------------

// On Linux the whole of 127.0.0.0/8 is the loopback, so a client can send from 127.0.0.2.

func (s *signedSetup) bad(t testing.TB, source string) int {
	forged := newClient(t, "reader-1", secrets["root-1"]) // the reader's key ID, another secret
	request := forged.signed(t, "GET", "/v1/status", nil, s.now.Load()/1000, nil)
	return s.send(t, source, request).status
}

func (s *signedSetup) good(t testing.TB, source string) answered {
	return s.send(t, source, s.reader.signed(t, "GET", "/v1/status", nil, s.now.Load()/1000, nil))
}

func TestRateLimitAfterTwentyFailuresInAMinuteTheAddressIsRefusedAtOnce(t *testing.T) {
	s := newSignedSetup(t)
	var statuses []int
	for i := 0; i < 30; i++ {
		statuses = append(statuses, s.bad(t, "127.0.0.1"))
	}
	want := append(slices.Repeat([]int{401}, 20), slices.Repeat([]int{429}, 10)...)
	if !slices.Equal(statuses, want) {
		t.Fatal(statuses)
	}
	got := s.good(t, "127.0.0.1") // even a good request: no signature is checked any more
	refused(t, got, 429, "rate_limited")
	if got.headers.Has(admin.HeaderResponseSignature) {
		t.Fatal(got.headers.Items())
	}
}

func TestRateLimitAHeadThatCannotBeReadCountsAsAFailure(t *testing.T) {
	requireLoopbackAlias(t)
	// What the server refuses before the handler is counted against the address, so a flood of heads that cost their sender nothing is
	// blocked like a flood of bad signatures. The 429 that it then gets is not counted again.
	s := newSignedSetup(t)
	for i := 0; i < 20; i++ {
		conn, err := net.Dial("tcp", s.e.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		_, _ = conn.Write([]byte("NOT AN HTTP REQUEST\r\n\r\n"))
		if answer := readAll(conn, 5*time.Second); statusOf(answer) != 400 {
			t.Fatalf("%q", answer)
		}
		_ = conn.Close()
	}
	refused(t, s.good(t, "127.0.0.1"), 429, "rate_limited")
	if got := s.good(t, "127.0.0.2"); got.status != 200 {
		t.Fatal("another address is not affected", got.status)
	}
}

func TestRateLimitAGoodRequestFromAnotherAddressStillWorks(t *testing.T) {
	requireLoopbackAlias(t)
	s := newSignedSetup(t)
	for i := 0; i < 20; i++ {
		s.bad(t, "127.0.0.1")
	}
	if got := s.good(t, "127.0.0.2"); got.status != 200 || !got.headers.Has(admin.HeaderResponseSignature) {
		t.Fatal(got.status, got.headers.Items())
	}
}

func TestRateLimitTheBlockEndsAfterAMinuteAndTheCountStartsAgain(t *testing.T) {
	s := newSignedSetup(t)
	for i := 0; i < 20; i++ {
		s.bad(t, "127.0.0.1")
	}
	s.now.Add(59_000)
	if got := s.good(t, "127.0.0.1"); got.status != 429 {
		t.Fatal(got.status)
	}
	s.now.Add(1_000)
	if got := s.good(t, "127.0.0.1"); got.status != 200 {
		t.Fatal(got.status)
	}
	for i := 0; i < 19; i++ {
		if status := s.bad(t, "127.0.0.1"); status != 401 {
			t.Fatal(i, status)
		}
	}
}

func TestRateLimitATurnAwayOfTheServerIsNotAFailureOfTheClient(t *testing.T) {
	// A 429 is the server's own doing (the queue or the share of the address was full): it is not counted against the address.
	e, _, err := newEndpoint(newFakeNode(t), Options{Keys: testKeys(t), WallS: func() float64 { return 1_700_000_000 }})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2*admin.FailuresAllowed; i++ {
		if err := e.refusedBeforeTheHandler("10.0.0.1", 429, "the queue is full"); err != nil {
			t.Fatal(err)
		}
	}
	if e.failures.Blocked("10.0.0.1", 1_700_000_000) {
		t.Fatal("blocked for the server's own refusals")
	}
	for i := 0; i < admin.FailuresAllowed; i++ {
		_ = e.refusedBeforeTheHandler("10.0.0.1", 400, "a control character in the head")
	}
	if !e.failures.Blocked("10.0.0.1", 1_700_000_000) {
		t.Fatal("not blocked after twenty heads that could not be read")
	}
}

// --- the audit of the endpoint ------------------------------------------------------------------------------------------------------

type auditSetup struct {
	files *calls
	node  *fakeNode
	e     *Endpoint
	errs  *reported
}

func newAuditSetup(t *testing.T, auditor func(*calls) Auditor) *auditSetup {
	s := &auditSetup{files: newCalls(), node: newFakeNode(t), errs: &reported{}}
	var a Auditor
	if auditor != nil {
		a = auditor(s.files)
	} else {
		a = openLog(t, s.files, nil)
	}
	s.e = startEndpoint(t, s.node, Options{Audit: a, OnError: s.errs.hook})
	return s
}

func TestAuditTheRequestsOfABlockedAddressAreSampled(t *testing.T) {
	// A refusal costs its sender nothing, so it must not cost the node an fsync on the disk of the Raft log, and the requests of an address
	// that is blocked are recorded RefusalAuditPerSecond a second, as the refusals before the handler are, with a note of the rest.
	s := newSignedSetup(t)
	files := s.files
	for i := 0; i < 300; i++ {
		s.bad(t, "127.0.0.1") // 20 are 401, then the address is blocked and the rest are 429
	}
	data, _, err := files.Read(AuditPath)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Count(string(data), "\n")
	if lines != 20+RefusalAuditPerSecond { // the clock of the node does not move: one second
		t.Fatal("records:", lines)
	}
	s.now.Add(1000)
	s.bad(t, "127.0.0.1")
	data, _, _ = files.Read(AuditPath)
	if !strings.Contains(string(data), fmt.Sprintf("not_recorded_%d", 300-20-RefusalAuditPerSecond)) {
		t.Fatal("no note of what was left out")
	}
}

func TestAuditOnlyAWriteTheNodeTookIsFlushedAndReadsAndRefusalsWait(t *testing.T) {
	s := newAuditSetup(t, nil)
	if request(t, s.e, "GET", "/v1/status", nil, nil).status != 200 || request(t, s.e, "GET", "/v1/nothing", nil, nil).status != 404 {
		t.Fatal("reads") // a read that was answered, whatever the answer
	}
	if s.files.flushes() != 0 {
		t.Fatal(s.files.log)
	}
	if got := request(t, s.e, "POST", "/v1/ops", nil, postBody("w-1", put("www", "192.0.2.1"))); got.status != 200 {
		t.Fatal(got.status)
	}
	if s.files.flushes() != 1 { // the write, and with it the two reads before it
		t.Fatal(s.files.log)
	}
	if request(t, s.e, "POST", "/v1/ops", nil, []byte("not json")).status != 400 || request(t, s.e, "PUT", "/v1/ops", nil, nil).status != 405 {
		t.Fatal("refusals")
	}
	if s.files.flushes() != 1 { // a refusal changed nothing: its record waits for the next flush, as a read does
		t.Fatal(s.files.log)
	}
	var outcomes []string
	for _, record := range auditRecords(t, s.files) {
		outcomes = append(outcomes, record["outcome"].(string))
	}
	if !slices.Equal(outcomes, []string{"read", "read", "accepted", "refused", "refused"}) {
		t.Fatal(outcomes)
	}
	last := auditRecords(t, s.files)[2]
	if last["version"] != 4.0 || last["index"] != 9.0 || last["request"].(map[string]any)["id"] != "w-1" || last["principal"] != "admin" {
		t.Fatal(last)
	}
}

func TestAuditAHandlerThatFailsIsReportedAndTheRecordSaysWhatFailed(t *testing.T) {
	for _, c := range []struct {
		change func(*fakeNode)
		name   string
	}{{func(n *fakeNode) { n.wrongShape = true }, "TypeAssertionError"}, {func(n *fakeNode) { n.panicReads = true }, "errorString"}} {
		s := newAuditSetup(t, nil)
		s.node.set(c.change)
		got := request(t, s.e, "GET", "/v1/status", nil, nil)
		if body := got.json(t); got.status != 500 || body["error"] != "internal error" || body["detail"] != c.name {
			t.Fatal(got.status, body)
		}
		if !slices.Equal(s.errs.list(), []string{"admin.handler"}) {
			t.Fatal(s.errs.list())
		}
		record := auditRecords(t, s.files)[0]
		if record["status"] != 500.0 || record["outcome"] != "unknown" || record["code"] != "internal_error:"+c.name || s.files.flushes() != 1 {
			t.Fatal(record, s.files.log)
		}
	}
}

type brokenAudit struct{}

func (brokenAudit) Write(admin.AuditEntry, bool) (uint64, error) {
	return 0, errors.New("the disk is full")
}
func (brokenAudit) Node() string { return "n0" }

func TestAuditNoAnswerGoesOutWithoutItsRecord(t *testing.T) {
	s := newAuditSetup(t, func(*calls) Auditor { return brokenAudit{} })
	got := request(t, s.e, "GET", "/v1/status", nil, nil)
	if body := got.json(t); got.status != 500 || body["error"] != "the audit record could not be written" || body["detail"] != "errorString" {
		t.Fatal(got.status, body)
	}
	if !slices.Equal(s.errs.list(), []string{"admin.audit"}) {
		t.Fatal(s.errs.list())
	}
}

func TestAuditARequestTheServerRefusesHasARecord(t *testing.T) {
	s := newAuditSetup(t, nil)
	for _, c := range []struct {
		raw    string
		status int
	}{{"GET / HTTP/2.0\r\n\r\n", 505}, {"POST /v1/ops HTTP/1.0\r\nTransfer-Encoding: chunked\r\n\r\n", 501},
		{"GET /" + strings.Repeat("a", 5000) + " HTTP/1.0\r\n\r\n", 414}} {
		before := len(auditRecords(t, s.files))
		if got := sendFrom(t, s.e, "", []byte(c.raw)); got.status != c.status {
			t.Fatal(got.status)
		}
		records := auditRecords(t, s.files)
		record := records[len(records)-1]
		if len(records)-before != 1 || record["status"] != float64(c.status) || record["outcome"] != "refused" ||
			record["code"] != fmt.Sprintf("http_%d", c.status) || record["remote"] != "127.0.0.1" || record["request"].(map[string]any)["path"] != "-" {
			t.Fatal(len(records)-before, record)
		}
	}
}

func TestAuditAFloodOfRefusalsDoesNotBecomeAFloodOfRecordsAndSaysHowManyWereLeftOut(t *testing.T) {
	files := newCalls()
	now := 1767225600.0
	var mu sync.Mutex
	e := startEndpoint(t, newFakeNode(t), Options{Audit: openLog(t, files, nil), WallS: func() float64 {
		mu.Lock()
		defer mu.Unlock()
		return now
	}})
	count := 3 * RefusalAuditPerSecond
	for i := 0; i < count; i++ {
		sendFrom(t, e, "", []byte("GET / HTTP/2.0\r\n\r\n"))
	}
	if got := len(auditRecords(t, files)); got != RefusalAuditPerSecond {
		t.Fatal(got)
	}
	mu.Lock()
	now++
	mu.Unlock()
	sendFrom(t, e, "", []byte("GET / HTTP/2.0\r\n\r\n")) // the next second: the record that says how many were left out comes first
	records := auditRecords(t, files)
	leftOut := fmt.Sprintf("not_recorded_%d", count-RefusalAuditPerSecond)
	if len(records) != RefusalAuditPerSecond+2 || records[RefusalAuditPerSecond]["code"] != leftOut ||
		records[RefusalAuditPerSecond]["remote"] != "-" || records[RefusalAuditPerSecond+1]["code"] != "http_505" {
		t.Fatal(len(records), records[len(records)-2:])
	}
}

// --- the cache of the body of a zone ------------------------------------------------------------------------------------------------

const cachedZone = "$ORIGIN example.com.\n$TTL 300\n@ SOA ns1 admin 1 3600 600 86400 120\n@ NS ns1\nns1 A 192.0.2.53\n"

func bigZone(t testing.TB, version uint64, extra string) *zone.Zone {
	var text strings.Builder
	text.WriteString(cachedZone)
	for i := 0; i < 200; i++ {
		fmt.Fprintf(&text, "host%d A 10.0.%d.%d\n", i, i/256, i%256)
	}
	text.WriteString(extra)
	return loadZone(t, text.String(), version)
}

type zoneCacheSetup struct {
	node   *fakeNode
	e      *Endpoint
	mu     sync.Mutex
	builds []string
	delay  time.Duration
}

func newZoneCacheSetup(t *testing.T, opt Options) *zoneCacheSetup {
	s := &zoneCacheSetup{node: newFakeNode(t)}
	s.node.zones = []*zone.Zone{bigZone(t, 1, "")}
	zoneJSON = func(z *zone.Zone, regime string) map[string]any {
		s.mu.Lock()
		s.builds = append(s.builds, fmt.Sprintf("%d %s", z.Version, regime))
		delay := s.delay
		s.mu.Unlock()
		time.Sleep(delay)
		return admin.ZoneJSON(z, regime)
	}
	t.Cleanup(func() { zoneJSON = admin.ZoneJSON })
	s.e = startEndpoint(t, s.node, opt)
	return s
}

func (s *zoneCacheSetup) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.builds)
}

func TestZoneCacheTheSameZoneIsEncodedOnceAndTheBytesAreTheSame(t *testing.T) {
	s := newZoneCacheSetup(t, Options{})
	first := request(t, s.e, "GET", "/v1/zones/example.com.", nil, nil)
	second := request(t, s.e, "GET", "/v1/zones/example.com.", nil, nil)
	if first.status != 200 || !bytes.Equal(first.body, second.body) || !slices.Equal(s.builds, []string{"1 fresh"}) {
		t.Fatal(first.status, s.builds)
	}
}

func TestZoneCacheTheBodyIsCompactZoneJSON(t *testing.T) {
	s := newZoneCacheSetup(t, Options{})
	got := request(t, s.e, "GET", "/v1/zones/example.com.", nil, nil)
	want := append(encodePy(admin.ZoneJSON(s.node.zones[0], "fresh"), styleCompact), '\n')
	if !bytes.Equal(got.body, want) || bytes.Contains(got.body[:len(got.body)-1], []byte("\n")) { // no indentation: one line
		t.Fatalf("%.200q", got.body)
	}
}

func TestZoneCacheANewVersionANewContentOrAnotherRegimeIsANewBody(t *testing.T) {
	s := newZoneCacheSetup(t, Options{})
	fetch := func() map[string]any { return request(t, s.e, "GET", "/v1/zones/example.com.", nil, nil).json(t) }
	base := request(t, s.e, "GET", "/v1/zones/example.com.", nil, nil).body
	s.node.set(func(n *fakeNode) { n.zones = []*zone.Zone{bigZone(t, 2, "")} })
	if newer := fetch(); newer["version"] != 2.0 {
		t.Fatal(newer["version"])
	}
	s.node.set(func(n *fakeNode) { n.zones = []*zone.Zone{bigZone(t, 2, "extra A 192.0.2.9\n")} }) // the same version, other content
	other := fetch()
	if !strings.Contains(fmt.Sprint(other["records"]), "extra.example.com.") {
		t.Fatal("the hash did not tell the content apart")
	}
	s.node.set(func(n *fakeNode) { n.regime = "stale" })
	if stale := fetch(); stale["regime"] != "stale" || s.count() != 4 {
		t.Fatal(stale["regime"], s.builds)
	}
	s.node.set(func(n *fakeNode) { n.regime, n.zones = "fresh", []*zone.Zone{bigZone(t, 1, "")} })
	if again := request(t, s.e, "GET", "/v1/zones/example.com.", nil, nil).body; !bytes.Equal(again, base) || s.count() != 4 {
		t.Fatal("the first body was not kept", s.builds) // still kept, and the same
	}
}

func TestZoneCacheIsBoundedAndDropsTheOneUsedLongestAgo(t *testing.T) {
	s := newZoneCacheSetup(t, Options{})
	for version := uint64(1); version <= ZoneCacheEntries+2; version++ {
		s.node.set(func(n *fakeNode) { n.zones = []*zone.Zone{bigZone(t, version, "")} })
		request(t, s.e, "GET", "/v1/zones/example.com.", nil, nil)
	}
	if len(s.e.zoneCache) != ZoneCacheEntries {
		t.Fatal(len(s.e.zoneCache))
	}
	built := s.count()
	request(t, s.e, "GET", "/v1/zones/example.com.", nil, nil) // the newest is kept
	if s.count() != built {
		t.Fatal(s.builds)
	}
	s.node.set(func(n *fakeNode) { n.zones = []*zone.Zone{bigZone(t, 1, "")} })
	request(t, s.e, "GET", "/v1/zones/example.com.", nil, nil) // the oldest was dropped
	if s.count() != built+1 {
		t.Fatal(s.builds)
	}
}

func TestZoneCacheReadersWhoComeAtOnceBuildTheBodyOnce(t *testing.T) {
	s := newZoneCacheSetup(t, Options{Workers: 8})
	s.delay = 300 * time.Millisecond // long enough for every reader to be waiting when the first one builds
	bodies := make(chan answered, 8)
	for i := 0; i < 8; i++ {
		go func() { bodies <- request(t, s.e, "GET", "/v1/zones/example.com.", nil, nil) }()
	}
	first := <-bodies
	for i := 1; i < 8; i++ {
		if got := <-bodies; got.status != 200 || !bytes.Equal(got.body, first.body) {
			t.Fatal(got.status)
		}
	}
	if !slices.Equal(s.builds, []string{"1 fresh"}) {
		t.Fatal(s.builds)
	}
}

func TestZoneCacheAMissingZoneIs404AndANodeThatDoesNotAnswerIs503(t *testing.T) {
	s := newZoneCacheSetup(t, Options{})
	missing := request(t, s.e, "GET", "/v1/zones/other.test.", nil, nil)
	if missing.status != 404 || string(missing.body) != "{\n \"regime\": \"fresh\",\n \"status\": \"not_found\",\n \"zone\": \"other.test.\"\n}\n" {
		t.Fatalf("%d %q", missing.status, missing.body)
	}
	s.node.set(func(n *fakeNode) { n.noAnswer = true })
	if got := request(t, s.e, "GET", "/v1/zones/example.com.", nil, nil); got.status != 503 || s.count() != 0 {
		t.Fatal(got.status, s.builds)
	}
}

func TestZoneCacheTheOtherAnswersAreStillIndented(t *testing.T) {
	s := newZoneCacheSetup(t, Options{})
	if got := request(t, s.e, "GET", "/v1/zones/..bad", nil, nil); got.status != 400 || !bytes.Contains(got.body, []byte("\n \"")) {
		t.Fatalf("%d %q", got.status, got.body)
	}
}

func TestZoneCacheTheSignatureOfACachedBodyVerifiesEveryTime(t *testing.T) {
	keys, err := admin.ReadKeys([]byte(`{"format": 1, "identities": [{"principal": "reader", "keys": {"reader-1": "` + strings.Repeat("ab", 32) +
		`"}, "grants": [{"zone": "example.com.", "allow": ["read"]}]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	s := newZoneCacheSetup(t, Options{Keys: keys})
	reader := newClient(t, "reader-1", strings.Repeat("ab", 32))
	var bodies [][]byte
	for i := 0; i < 3; i++ {
		r := reader.signed(t, "GET", "/v1/zones/example.com.", nil, time.Now().Unix(), nil)
		got := sendFrom(t, s.e, "", admin.EncodeRequest(r.method, r.target, "x", r.headers, nil))
		if got.status != 200 || !reader.verified(r, got) {
			t.Fatal(got.status, got.headers.Items())
		}
		got.body[len(got.body)-2] ^= 1 // a body changed on the way does not verify
		if reader.verified(r, got) {
			t.Fatal("a changed body verified")
		}
		bodies = append(bodies, got.body)
	}
	if s.count() != 1 || !bytes.Equal(bodies[0], bodies[2]) {
		t.Fatal(s.builds)
	}
}

// --- the key file -------------------------------------------------------------------------------------------------------------------

func writeKeyFile(t *testing.T, mode os.FileMode, content string) string {
	path := filepath.Join(t.TempDir(), "admin-keys.json")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestKeyFileForTheOwnerOnlyIsRead(t *testing.T) {
	for _, mode := range []os.FileMode{0o600, 0o400} {
		keys, err := LoadKeys(writeKeyFile(t, mode, keyDocument))
		if err != nil || !slices.Equal(keys.KeyIDs(), testKeys(t).KeyIDs()) {
			t.Fatal(mode, err)
		}
	}
}

func TestKeyFileTheGroupOrOthersMayReadIsRefused(t *testing.T) {
	for _, mode := range []os.FileMode{0o644, 0o640, 0o604, 0o660} {
		path := writeKeyFile(t, mode, keyDocument)
		keys, err := LoadKeys(path)
		want := fmt.Sprintf("%s: the group or others may read it (mode %o); it holds secret keys and must be 0600", path, uint32(mode))
		if keys != nil || err == nil || err.Error() != want {
			t.Fatal(mode, err)
		}
	}
}

func TestKeyFileMissingOrWrongIsRefusedWithItsPath(t *testing.T) {
	path := writeKeyFile(t, 0o600, `{"format": 2, "identities": []}`)
	if _, err := LoadKeys(path + ".none"); err == nil || !strings.HasPrefix(err.Error(), path+".none: ") || !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if _, err := LoadKeys(path); err == nil || !strings.Contains(err.Error(), "unknown version") || !strings.HasPrefix(err.Error(), path+": ") {
		t.Fatal(err)
	}
}

func TestFailureNameIsTheTypeWithoutItsPackage(t *testing.T) {
	type custom struct{}
	for value, want := range map[any]string{errors.New("x"): "errorString", "text": "string", &custom{}: "custom", nil: "nil",
		netip.Addr{}: "Addr"} {
		if got := failureName(value); got != want {
			t.Error(value, got, want)
		}
	}
}

// FuzzEndpoint sends any request that the server would hand to the endpoint, with and without keys: the answer is never a 500 (the node
// here never fails), it is JSON, and it leaves exactly one record in a chain that stays whole.
func FuzzEndpoint(f *testing.F) {
	for _, seed := range []string{
		"GET /v1/status HTTP/1.0\r\n\r\n", "GET /v1/zones/example.com. HTTP/1.0\r\n\r\n", "GET /v1/ops/zone-1 HTTP/1.1\r\nHost: x\r\n\r\n",
		"POST /v1/ops HTTP/1.0\r\nContent-Length: 77\r\n\r\n" + string(postBody("w-1", put("www", "192.0.2.1"))),
		"POST /v1/ops HTTP/1.0\r\nContent-Length: 5\r\n\r\n{\"id\"", "PUT /v1/ops HTTP/1.0\r\n\r\n", "GET /v1/zones/%ff%c3. HTTP/1.0\r\n\r\n",
		"GET /v1/status HTTP/1.0\r\nX-P18-Key: reader-1\r\nX-P18-Time: 1700000000\r\nX-P18-Signature: " + strings.Repeat("0", 64) + "\r\n\r\n",
	} {
		f.Add([]byte(seed), false)
		f.Add([]byte(seed), true)
	}
	keys, err := admin.ReadKeys([]byte(keyDocument))
	if err != nil {
		f.Fatal(err)
	}
	f.Fuzz(func(t *testing.T, data []byte, keyed bool) {
		end := admin.FindHeadEnd(data)
		if end < 0 {
			return
		}
		head, problem := admin.ParseRequestHead(data[:end])
		if problem != nil {
			return
		}
		files := memfs.New()
		log, err := OpenAuditLog(files, "n0", fixedClock)
		if err != nil {
			t.Fatal(err)
		}
		opt := Options{Audit: log, WallS: func() float64 { return 1_700_000_000 }}
		if keyed {
			opt.Keys = keys
		}
		e, _, err := newEndpoint(newFakeNode(t), opt)
		if err != nil {
			t.Fatal(err)
		}
		declared, _ := head.ContentLength()
		rest := data[end:]
		response := e.handle(&Request{Method: head.Method, Path: head.Target, Version: head.Version, Headers: head.Headers,
			Remote: netip.MustParseAddrPort("127.0.0.1:40000"), Body: &Body{buffer: rest, timeout: time.Second, unread: declared - int64(len(rest))}})
		var body any
		if response.Status == 500 || json.Unmarshal(response.Body, &body) != nil {
			t.Fatalf("%d %q for %q", response.Status, response.Body, data)
		}
		if report := admin.CheckChain(fileOf(t, files)); report != (admin.AuditReport{Records: 1}) {
			t.Fatalf("%+v for %q", report, data)
		}
	})
}
