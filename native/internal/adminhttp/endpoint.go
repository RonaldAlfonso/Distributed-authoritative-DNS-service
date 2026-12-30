package adminhttp

// The administrative HTTP endpoint (component A4; docs/design/data-persistence-security.md section 7.1). Port of
// src/p18/adapters/admin_http.py.
//
// HTTP/1.0 with JSON bodies (the wire of server.go: one request on each connection, Connection: close), on its own port, so that DNS
// keeps answering when administration is down.
//
//	Request              Meaning                                                         Grant needed
//	POST /v1/ops         Submit an operation. Only the leader takes it                   write or zone_admin
//	GET /v1/ops/{id}     State of an operation and who sent it, from this node's table   read on some zone
//	GET /v1/zones        The zones, with version and hash, and the regime of the node    read on some zone
//	GET /v1/zones/{zone} The content and version of one zone                             read on that zone
//	GET /v1/status       Role, regime, applied index, zones, divergent zones, counters   read on some zone
//	GET /v1/metrics      The metrics of the node                                         read on some zone
//
// Signed requests (DS-03 8.2 to 8.6). Given the identities of admin-keys.json (Options.Keys), the endpoint takes only signed requests,
// and may listen on any address. Each request goes through, in order: the address (429 rate_limited for one minute after 20 failed
// authentications from it in a minute, with nothing read or checked), the size of the body (413, before it is read), admin.Authenticate
// with the node's wall clock (401 unauthenticated or bad_time), the route and the JSON, then the grant of the identity for the zone and
// the kind of request (403 forbidden). The identity is the principal written into the entry. The answer to every correctly signed request
// carries X-P18-Response-Signature. The grant is checked on the node that receives the request, before it reaches the core: on the leader
// that is before the entry is appended (DS-03 8.3), and any other node refuses a write anyway.
//
// Audit (DS-03 8.5). With an Auditor every request gets one record, refused and unauthenticated ones included, written before the answer
// goes out; if it cannot be written the answer is 500. Every method goes through the same path, so a PUT is audited too. A record of a
// request that changed or could have changed something (accepted, rejected, unknown, refused) is flushed to disk before the answer; the
// record of a read that was answered is only appended and is made durable by the next flush or at most a second later (auditlog.go).
//
// Without keys there is no authentication: everyone who can reach the port is the administrator Options.Principal. This is for
// development and tests only, so the endpoint then listens on the loopback address only.
//
// The server is the one of server.go: a fixed pool of workers and a bounded queue, a deadline on the head and on the body, and a limit
// on the size of a body, so a client that is slow or sends too much cannot hold the node, and sixteen writers at once are at most Workers
// calls on the loop of the node, the others waiting in the queue or being told 429 rate_limited (DS-03 8.6, 7.1). A write waits for its
// outcome up to WriteTimeout; if no outcome comes the answer is 504, and the administrator reads GET /v1/ops/{id} or sends the same
// request again (R5.1).
//
// The body of a zone is encoded once. GET /v1/zones/{zone} builds the text of every record and encodes it, which for a zone of ten
// thousand records is the costliest answer there is, and pollers ask for it again and again. The zone is an immutable value and its
// version and hash identify its content, so the encoded body is kept for (apex, version, hash, regime) in a small LRU, and a miss is built
// under a lock so that readers who come at the same moment build it once. The body is encoded compactly for this route only.
//
// Every answer is the same bytes a Python node sends for the same request and the same state of the node (pyjson.go;
// tests/golden/endpoint-cases.jsonl.gz), so a client and a signature made against one work against the other. Two things differ, and
// only in a detail: the name of a failure in a 500 (Python names the class of the exception, Go the type of the panic or error), and the
// words of a JSON syntax error, which are those of the JSON reader of each language.

import (
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"p18/internal/admin"
	"p18/internal/dns"
	"p18/internal/node"
	"p18/internal/ops"
	"p18/internal/state"
	"p18/internal/zone"
)

const (
	RetryAfterS           = 1  // one second: about a heartbeat and a half of waiting is no use, and an election takes one to two
	RefusalAuditPerSecond = 20 // records for what the server refuses before the handler, per second; the rest are counted in the next one
	ZoneCacheEntries      = 8  // encoded bodies of GET /v1/zones/{zone} that are kept: a few zones, in the regimes a poller sees them in
	SocketTimeout         = 10 * time.Second
)

// socketTimeout is how long the body of a request may take; a variable so that a test can make a slow client slower than it.
var socketTimeout = SocketTimeout

// zoneJSON builds the body of GET /v1/zones/{zone}; a variable so that a test can count how often it is built.
var zoneJSON = admin.ZoneJSON

// Loopback are the hosts the endpoint may listen on without keys.
var Loopback = []string{"127.0.0.1", "::1", "localhost"}

// retryAfterStatuses are the answers that say "not now": the node is busy, has no leader, or is not ready (DS-02 5.2).
var retryAfterStatuses = []int{429, 503}

// ReadTimeout is how long a read waits for the loop of the node, as runtime.py's read waits by default.
const ReadTimeout = 5 * time.Second

// Node is what the endpoint needs of the node it serves. *runtime.Runtime implements it as it is.
type Node interface {
	// Admin submits a write to the core and waits up to timeout for its outcome; with no outcome in time, the outcome is unknown.
	Admin(op *ops.Operation, opID, principal string, timeout time.Duration) node.AdminOutcome
	// Read asks the loop for a view of the node: "status" (a map with at least "regime" and "zones", a list of [zone, version, hash]),
	// "zone" (the *zone.Zone with that apex) or "op" (the record of the operation in the deduplication table, a map). A nil value means
	// one thing: the node answered and has no such zone or operation. An error means the node could not answer (it is busy, the time ran
	// out, it stopped), and is never "not found": the endpoint answers it 503 (DS-03 6.5).
	Read(what string, zone dns.Name, opID string, timeout time.Duration) (any, error)
	// Stats are the counters of the runtime and its DNS server, for GET /v1/metrics (metrics.go).
	Stats() map[string]any
	// StoppedReason is why the loop of the node has ended, or "" while it runs.
	StoppedReason() string
}

// errNoAnswer is a read of the status that gave nothing.
var errNoAnswer = errors.New("the node did not answer")

// readStatus is the status of the node; an error when it could not answer.
func readStatus(n Node) (map[string]any, error) {
	value, err := n.Read("status", dns.Name{}, "", ReadTimeout)
	if err != nil {
		return nil, err
	}
	if value == nil {
		return nil, errNoAnswer
	}
	return value.(map[string]any), nil
}

// Auditor keeps the audit records (AuditLog does).
type Auditor interface {
	Write(entry admin.AuditEntry, durable bool) (uint64, error)
	Node() string
}

// Options are the settings of an endpoint. A zero value means the default.
type Options struct {
	Host         string        // default 127.0.0.1
	Port         int           // 0: any free port
	Principal    string        // the identity of every request when there are no keys; default "admin"
	WriteTimeout time.Duration // default 10 s
	MaxBody      int           // default admin.MaxRequestBytes
	Keys         *admin.Keys   // turns on signed requests
	WallS        func() float64
	Audit        Auditor
	Workers      int
	QueueSize    int
	// OnError is told of every failure a catch-all caught, the endpoint's (admin.handler, admin.audit) and the server's.
	OnError func(where string, failure error)
}

// Endpoint is the administrative endpoint of one node. Make it with NewEndpoint, then Start and Stop.
type Endpoint struct {
	node                    Node
	principal               string
	writeTimeout            time.Duration
	maxBody                 int
	keys                    *admin.Keys
	wallS                   func() float64
	audit                   Auditor
	onError                 func(where string, failure error)
	server                  *Server
	zoneMu                  sync.Mutex // held while an encoded body is built, so that concurrent misses build it once
	zoneCache               []zoneCached
	failuresMu              sync.Mutex
	failures                *admin.FailureLimit // failed authentications per address (DS-03 8.6)
	refusalMu               sync.Mutex
	refusalSecond           int64
	refusalWritten, skipped int // the budget of audit records for what the server refuses
}

type zoneKey struct {
	apex    string
	version uint64
	hash    string
	regime  string
}

type zoneCached struct {
	key  zoneKey
	body []byte
}

// NewEndpoint binds the port and makes the endpoint; it serves once Start is called.
func NewEndpoint(n Node, opt Options) (*Endpoint, error) {
	e, opt, err := newEndpoint(n, opt)
	if err != nil {
		return nil, err
	}
	server, err := NewServer(opt.Host, opt.Port, e.handle, ServerOptions{Workers: opt.Workers, QueueSize: opt.QueueSize, Timeout: socketTimeout,
		Overload: e.overloaded, Refusal: e.refusedBeforeTheHandler, OnError: opt.OnError})
	if err != nil {
		return nil, err
	}
	e.server = server
	return e, nil
}

// newEndpoint is the endpoint without its server, and the options with their defaults: what handles a request, for a test to call.
func newEndpoint(n Node, opt Options) (*Endpoint, Options, error) {
	if opt.Host == "" {
		opt.Host = "127.0.0.1"
	}
	if opt.Keys == nil && !slices.Contains(Loopback, opt.Host) {
		return nil, opt, errors.New("without a key file the administrative interface listens on the loopback address only")
	}
	if opt.Principal == "" {
		opt.Principal = "admin"
	}
	if opt.WriteTimeout <= 0 {
		opt.WriteTimeout = 10 * time.Second
	}
	if opt.MaxBody <= 0 {
		opt.MaxBody = admin.MaxRequestBytes
	}
	if opt.WallS == nil {
		opt.WallS = func() float64 { return float64(time.Now().UnixNano()) / 1e9 }
	}
	e := &Endpoint{node: n, principal: opt.Principal, writeTimeout: opt.WriteTimeout, maxBody: opt.MaxBody, keys: opt.Keys, wallS: opt.WallS,
		audit: opt.Audit, onError: opt.OnError,
		failures: admin.NewFailureLimit(admin.FailuresAllowed, admin.FailureWindowS, admin.BlockS, admin.MaxAddresses)}
	return e, opt, nil
}

// Addr is the address the endpoint listens on.
func (e *Endpoint) Addr() netip.AddrPort { return e.server.Addr() }

// Start starts serving.
func (e *Endpoint) Start() { e.server.Start() }

// Stop stops serving and releases the port. Safe on an endpoint that was never started, and at any moment after.
func (e *Endpoint) Stop() { e.server.Stop() }

// Stats are what the server counts (Server.Stats).
func (e *Endpoint) Stats() map[string]int64 { return e.server.Stats() }

// LoadKeys reads admin-keys.json for a node that starts (DS-03 8.3).
//
// A node must not start with a file it refuses: it would turn every administrator away, or take other permissions than the operator
// meant. The file holds every administrator's key, so it must be readable by its owner only, as ssh asks of a private key: one that the
// group or others may read is refused. The file is read once, at start, so a change takes effect when the node restarts.
func LoadKeys(path string) (*admin.Keys, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, unwrapPath(err))
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, unwrapPath(err))
	}
	data, err := io.ReadAll(file)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, unwrapPath(err))
	}
	if mode := uint32(info.Mode().Perm()); mode&0o077 != 0 {
		return nil, fmt.Errorf("%s: the group or others may read it (mode %o); it holds secret keys and must be 0600", path, mode)
	}
	keys, err := admin.ReadKeys(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return keys, nil
}

// unwrapPath is the cause of an error of the file system without the operation and path it names, which the caller says already.
func unwrapPath(err error) error {
	var pathError *os.PathError
	if errors.As(err, &pathError) {
		return pathError.Err
	}
	return err
}

// --- what the server refuses before the handler sees it ---------------------------------------------------------------------------

// refusedBeforeTheHandler is told of a request that never reached handle: a head that is malformed, too long or late, or a connection
// turned away. DS-03 8.5 says every request has a record, and 8.6 that a peer that keeps sending what cannot be read is counted against
// its address.
//
// These requests cost their sender nothing, so a flood of them must not become a flood of records: see sampleRefusal.
func (e *Endpoint) refusedBeforeTheHandler(host string, status int, reason string) error {
	now := e.wallS()
	if e.keys != nil && status != 429 { // a 429 is the server's own doing, not a failure of the client
		e.failuresMu.Lock()
		e.failures.Failed(host, now)
		e.failuresMu.Unlock()
	}
	if e.audit == nil {
		return nil
	}
	write, err := e.sampleRefusal(now)
	if err != nil || !write {
		return err
	}
	code := fmt.Sprintf("http_%d", status)
	entry := admin.AuditEntry{TimeMs: int64(now * 1000), Node: e.audit.Node(), Remote: host, Method: "-", Path: "-", Status: status,
		Outcome: "refused", Code: &code}
	_, err = e.audit.Write(entry, false)
	return err
}

// sampleRefusal says whether the record of a refusal that cost its sender nothing is written: RefusalAuditPerSecond of them each second,
// for the refusals before the handler and for the requests of an address that is blocked. When a second starts after some were left
// out, it first writes the record that says how many. Like the record of a read, these records are made durable by the next flush and
// not by an fsync of their own (auditlog.go): a refused request changed nothing, and a flood of them must not become a flood of fsyncs
// on the disk of the Raft log.
func (e *Endpoint) sampleRefusal(now float64) (bool, error) {
	second := int64(now)
	e.refusalMu.Lock()
	leftOut := 0
	if second != e.refusalSecond {
		leftOut, e.refusalSecond, e.refusalWritten, e.skipped = e.skipped, second, 0, 0
	}
	if e.refusalWritten >= RefusalAuditPerSecond {
		e.skipped++
		e.refusalMu.Unlock()
		return false, nil
	}
	e.refusalWritten++
	e.refusalMu.Unlock()
	if leftOut > 0 {
		code := fmt.Sprintf("not_recorded_%d", leftOut)
		entry := admin.AuditEntry{TimeMs: int64(now * 1000), Node: e.audit.Node(), Remote: "-", Method: "-", Path: "-", Status: 0,
			Outcome: "refused", Code: &code}
		if _, err := e.audit.Write(entry, false); err != nil {
			return false, err
		}
	}
	return true, nil
}

// --- one request --------------------------------------------------------------------------------------------------------------------

// reply is a status and a body: a map, encoded by response, or bytes already encoded (the body of a zone, kept in the cache).
type reply struct {
	status int
	body   map[string]any
	raw    []byte
}

func refusal(code, detail string) reply {
	status, body := admin.RefusalResponse(code, detail)
	return reply{status: status, body: body}
}

func errorReply(status int, text string) reply {
	return reply{status: status, body: map[string]any{"error": text}}
}

// signer signs an answer: the value of X-P18-Response-Signature for its status and body.
type signer func(status int, data []byte) string

// auditInfo is what a request tells its audit record as it goes: the key it claimed, its principal, its operation, and the failure that
// made it a 500.
type auditInfo struct {
	key, principal       *string
	opID, kind, zoneText *string
	failure              string
	blocked              bool // the address was blocked: the record goes through sampleRefusal
}

// overloaded is the answer to a connection that finds the queue full: 429 rate_limited, written before anything of the request is read.
func (e *Endpoint) overloaded() Response {
	return e.response(refusal(admin.RateLimited, ""), nil)
}

func (e *Endpoint) report(where string, failure error) {
	if e.onError == nil {
		return
	}
	defer func() { _ = recover() }() // the hook is somebody else's code, and this runs inside a handler of a failure
	e.onError(where, failure)
}

// failureName is what a 500 says failed: the name of the type of the panic or the error, without its package.
func failureName(failure any) string {
	t := reflect.TypeOf(failure)
	if t == nil {
		return "nil"
	}
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.Name() != "" {
		return t.Name()
	}
	return t.String()
}

// response encodes an answer: the body as Python's json.dumps(body, sort_keys=True, indent=1) and a line feed, or the bytes given.
func (e *Endpoint) response(answer reply, sign signer) Response {
	data := answer.raw
	if answer.body != nil {
		data = append(encodePy(answer.body, styleIndented), '\n')
	}
	headers := [][2]string{{"Content-Type", "application/json"}}
	if slices.Contains(retryAfterStatuses, answer.status) { // no leader yet, or a node that is not ready, or too busy: wait and try again
		headers = append(headers, [2]string{"Retry-After", strconv.Itoa(RetryAfterS)})
	}
	if sign != nil {
		headers = append(headers, [2]string{admin.HeaderResponseSignature, sign(answer.status, data)})
	}
	return Response{answer.status, headers, data}
}

type route func(request *Request, body []byte, caller *admin.Identity, info *auditInfo) (reply, error)

// handle answers one request: authenticate it, route it, write its audit record, and sign the answer. Every method goes the same way.
func (e *Endpoint) handle(request *Request) Response {
	var chosen route
	switch request.Method {
	case "GET":
		chosen = e.get
	case "POST":
		chosen = e.post
	default:
		chosen = e.notAllowed // a PUT is audited like any other request
	}
	info := &auditInfo{}
	answer, sign, failure := e.answerGuarded(request, chosen, info)
	if failure != nil { // a bug in a handler must answer 500, not end the goroutine silently
		e.report("admin.handler", panicError(failure))
		name := failureName(failure)
		answer, sign = reply{status: 500, body: map[string]any{"error": "internal error", "detail": name}}, nil
		info.failure = name // the audit record says what failed, as the body does and no more
	}
	if err := e.recordGuarded(request, answer, info); err != nil { // no answer goes out without its record (DS-03 8.5)
		e.report("admin.audit", panicError(err))
		answer = reply{status: 500, body: map[string]any{"error": "the audit record could not be written", "detail": failureName(err)}}
		sign = nil
	}
	return e.response(answer, sign)
}

// answerGuarded is answer with a panic or an error turned into the failure to answer 500 for.
func (e *Endpoint) answerGuarded(request *Request, chosen route, info *auditInfo) (answer reply, sign signer, failure any) {
	defer func() {
		if r := recover(); r != nil {
			answer, sign, failure = reply{}, nil, r
		}
	}()
	answer, sign, err := e.answer(request, chosen, info)
	if err != nil {
		return reply{}, nil, err
	}
	return answer, sign, nil
}

func (e *Endpoint) recordGuarded(request *Request, answer reply, info *auditInfo) (failure any) {
	defer func() {
		if r := recover(); r != nil {
			failure = r
		}
	}()
	if err := e.record(request, answer, info); err != nil {
		return err
	}
	return nil
}

// --- authentication, then the route -------------------------------------------------------------------------------------------------

func headerPointer(headers admin.Headers, name string) *string {
	if value, ok := headers.Get(name); ok {
		return &value
	}
	return nil
}

// answer is the answer to one request and the signer of it, which is nil unless the request was correctly signed: a node never signs for
// a client that could not prove it holds a key. With keys, an address that failed too often is refused first, before anything is read
// or checked.
func (e *Endpoint) answer(request *Request, chosen route, info *auditInfo) (reply, signer, error) {
	now, host := e.wallS(), request.Host()
	if e.keys != nil {
		e.failuresMu.Lock()
		blocked := e.failures.Blocked(host, now)
		e.failuresMu.Unlock()
		if blocked {
			info.blocked = true
			return refusal(admin.RateLimited, ""), nil, nil
		}
	}
	declared, refused := e.bodyLength(request)
	if refused != nil {
		return *refused, nil, nil
	}
	if e.keys != nil { // what needs only the head is checked before the body is read: see admin.HeadVerdict
		head := admin.Signed{Method: request.Method, Target: request.Path, KeyID: headerPointer(request.Headers, admin.HeaderKey),
			Time: headerPointer(request.Headers, admin.HeaderTime), Signature: headerPointer(request.Headers, admin.HeaderSignature)}
		if verdict, refused := admin.HeadVerdict(e.keys, head); refused {
			e.failuresMu.Lock()
			e.failures.Failed(host, now)
			e.failuresMu.Unlock()
			if verdict.KeyID != "" {
				info.key = &verdict.KeyID
			}
			return refusal(verdict.Code, ""), nil, nil
		}
	}
	body := []byte{}
	if declared >= 0 {
		body = request.Body.Read(int(declared))
	}
	if e.keys == nil {
		info.principal = &e.principal
		answer, err := chosen(request, body, nil, info)
		return answer, nil, err
	}
	verdict := admin.Authenticate(e.keys, admin.Signed{Method: request.Method, Target: request.Path,
		KeyID: headerPointer(request.Headers, admin.HeaderKey), Time: headerPointer(request.Headers, admin.HeaderTime),
		Signature: headerPointer(request.Headers, admin.HeaderSignature), Body: body}, now, e.maxBody)
	if verdict.Code == admin.Unauthenticated || verdict.Code == admin.BadTime {
		e.failuresMu.Lock()
		e.failures.Failed(host, now)
		e.failuresMu.Unlock()
	}
	if verdict.KeyID != "" { // the key ID claimed, when well formed
		info.key = &verdict.KeyID
	}
	if verdict.Identity != nil {
		info.principal = &verdict.Identity.Principal
	}
	var sign signer
	if verdict.Signature != "" {
		key, _ := e.keys.Lookup(verdict.KeyID)
		sign = func(status int, data []byte) string {
			return admin.ResponseSignature(key.Secret, verdict.Signature, status, data)
		}
	}
	if verdict.Code != "" {
		return refusal(verdict.Code, ""), sign, nil // no detail: the client learns only the code
	}
	answer, err := chosen(request, body, verdict.Identity, info)
	return answer, sign, err
}

// bodyLength is the length of the body of a POST, checked to be within the limit, from its head: the body is read later, once the head of
// the request is known to be signed by a known key. A GET has none (-1).
func (e *Endpoint) bodyLength(request *Request) (int64, *reply) {
	if request.Method != "POST" {
		return -1, nil
	}
	length, ok := request.Headers.Get("Content-Length")
	declared, err := strconv.ParseInt(length, 10, 64)
	if !ok || err != nil || strings.TrimLeft(length, "0123456789") != "" {
		answer := refusal("malformed", "a Content-Length header is required")
		return 0, &answer
	}
	if declared > int64(e.maxBody) {
		answer := refusal(admin.TooLarge, fmt.Sprintf("a request is at most %d bytes", e.maxBody))
		return 0, &answer
	}
	return declared, nil
}

// auditOutcome is the outcome and the code of an answer, for its audit record (DS-03 8.5). A write the node took keeps the outcome of
// DS-03 4.2; any refusal is refused; an answer with no outcome is read if it was answered and unknown if the node failed to answer (5xx).
func auditOutcome(method string, answer reply) (string, *string) {
	var found any
	var code *string
	if answer.body != nil {
		found = answer.body["status"]
		if text, ok := answer.body["code"].(string); ok {
			code = &text
		}
	}
	switch {
	case found == "refused":
		return "refused", code
	case method == "POST" && (found == "accepted" || found == "rejected" || found == "unknown"):
		return found.(string), code
	case answer.status >= 500:
		return "unknown", code
	case method == "GET":
		return "read", nil
	}
	return "refused", code // a POST to no route, or another method
}

// record writes the audit record of a request and its answer, if the node keeps an audit file.
func (e *Endpoint) record(request *Request, answer reply, info *auditInfo) error {
	if e.audit == nil {
		return nil
	}
	if info.blocked {
		if write, err := e.sampleRefusal(e.wallS()); err != nil || !write {
			return err
		}
	}
	outcome, code := auditOutcome(request.Method, answer)
	if code == nil && info.failure != "" {
		text := "internal_error:" + info.failure
		code = &text
	}
	entry := admin.AuditEntry{TimeMs: int64(e.wallS() * 1000), Node: e.audit.Node(), Remote: request.Host(), Method: request.Method,
		Path: request.Path, Status: answer.status, Outcome: outcome, Code: code, Key: info.key, Principal: info.principal,
		OpID: info.opID, Kind: info.kind, Zone: info.zoneText}
	if outcome == "accepted" || outcome == "rejected" {
		if version, ok := answer.body["version"].(uint64); ok {
			entry.Version = &version
		}
		if index, ok := answer.body["index"].(uint64); ok {
			entry.Index = &index
		}
	}
	// Only a write that the node took (accepted, rejected, or unknown when it failed to answer) waits for an fsync of its record. A read or a
	// refusal changed nothing: its record is made durable by the next flush, at most flushAfter later (auditlog.go).
	durable := outcome == "accepted" || outcome == "rejected" || outcome == "unknown"
	_, err := e.audit.Write(entry, durable)
	return err
}

// zoneBody is the encoded body of GET /v1/zones/{zone}: from the cache if this very zone was encoded in this regime, else built (once,
// whoever asks at the same moment) and kept. The key is what identifies the content of the zone: its apex, its version and its hash.
func (e *Endpoint) zoneBody(z *zone.Zone, regime string) []byte {
	key := zoneKey{z.Apex.String(), z.Version, zone.HashHex(z), regime}
	e.zoneMu.Lock()
	defer e.zoneMu.Unlock()
	for i, cached := range e.zoneCache {
		if cached.key == key {
			e.zoneCache = append(append(e.zoneCache[:i:i], e.zoneCache[i+1:]...), cached) // now the most recently used
			return cached.body
		}
	}
	body := append(encodePy(zoneJSON(z, regime), styleCompact), '\n')
	e.zoneCache = append(e.zoneCache, zoneCached{key, body})
	if len(e.zoneCache) > ZoneCacheEntries {
		e.zoneCache = e.zoneCache[len(e.zoneCache)-ZoneCacheEntries:]
	}
	return body
}

func (e *Endpoint) notAllowed(*Request, []byte, *admin.Identity, *auditInfo) (reply, error) {
	return errorReply(405, "method not allowed"), nil
}

// forbidden is the 403 answer when caller has no grant for permission on zone (or on any zone, for nil), else nil. Without keys there are
// no grants to check.
func (e *Endpoint) forbidden(caller *admin.Identity, permission string, zone *dns.Name) *reply {
	if e.keys == nil || caller.May(permission, zone) {
		return nil
	}
	where := "any zone"
	if zone != nil {
		where = "zone " + zone.String()
	}
	answer := refusal("forbidden", fmt.Sprintf("%s has no %s grant on %s", caller.Principal, permission, where))
	return &answer
}

// --- the routes ---------------------------------------------------------------------------------------------------------------------

// pathParts are the parts of the path of a request, without its query, with %XX decoded.
func pathParts(target string) []string {
	path, _, _ := strings.Cut(target, "?")
	parts := strings.Split(strings.Trim(path, "/"), "/")
	for i, part := range parts {
		parts[i] = unquote(part)
	}
	return parts
}

func (e *Endpoint) get(request *Request, _ []byte, caller *admin.Identity, _ *auditInfo) (reply, error) {
	answer, err := e.getRoutes(request, caller)
	if err != nil {
		// A node that cannot answer is not a node that has no such zone or operation: a 404 on an operation says "never accepted", and the
		// client that gets it may send the change again under another ID. 503 says "not known now" (and carries Retry-After).
		return errorReply(503, "the node did not answer"), nil
	}
	return answer, nil
}

// getRoutes is the answer to a GET. Its error is a read the node could not answer.
func (e *Endpoint) getRoutes(request *Request, caller *admin.Identity) (reply, error) {
	parts := pathParts(request.Path)
	if parts[0] != "v1" {
		return errorReply(404, "not found"), nil
	}
	is := func(want ...string) bool { return slices.Equal(parts, want) }
	if is("v1", "status") {
		if denied := e.forbidden(caller, admin.Read, nil); denied != nil {
			return *denied, nil
		}
		status, err := readStatus(e.node)
		if err != nil {
			return reply{}, err
		}
		return reply{status: 200, body: status}, nil
	}
	if is("v1", "metrics") {
		if denied := e.forbidden(caller, admin.Read, nil); denied != nil {
			return *denied, nil
		}
		if metrics := collect(e.node, int64(e.wallS()*1000)); metrics != nil {
			return reply{status: 200, body: metrics}, nil
		}
		return reply{}, errNoAnswer
	}
	if stopped := e.node.StoppedReason(); stopped != "" && len(parts) > 1 && (parts[1] == "zones" || parts[1] == "ops") {
		// The loop has ended and holds the only copy of the zones and of the table of operations in this process. Say so: a 404 would tell
		// the administrator that an operation was never accepted, and that is the answer they need most when it is not known.
		return refusal("not_ready", "the node has stopped: "+stopped), nil
	}
	if is("v1", "zones") {
		if denied := e.forbidden(caller, admin.Read, nil); denied != nil {
			return *denied, nil
		}
		status, err := readStatus(e.node)
		if err != nil {
			return reply{}, err
		}
		zones := []any{}
		for _, item := range status["zones"].([]any) {
			digest := item.([]any)
			zones = append(zones, map[string]any{"zone": digest[0], "version": digest[1], "hash": digest[2]})
		}
		return reply{status: 200, body: map[string]any{"regime": status["regime"], "zones": zones}}, nil
	}
	if len(parts) == 3 && parts[1] == "zones" {
		apex, err := dns.ParseName(parts[2])
		if err != nil {
			return refusal("malformed", "zone: "+err.Error()), nil
		}
		if denied := e.forbidden(caller, admin.Read, &apex); denied != nil {
			return *denied, nil
		}
		found, err := e.node.Read("zone", apex, "", ReadTimeout)
		if err != nil {
			return reply{}, err
		}
		status, err := readStatus(e.node)
		if err != nil {
			return reply{}, err
		}
		if found == nil {
			return reply{status: 404, body: map[string]any{"zone": apex.String(), "status": "not_found", "regime": status["regime"]}}, nil
		}
		return reply{status: 200, raw: e.zoneBody(found.(*zone.Zone), status["regime"].(string))}, nil
	}
	if len(parts) == 3 && parts[1] == "ops" {
		if !state.ValidOpID(parts[2]) {
			return refusal("malformed", "id is 1 to 64 characters from A-Z a-z 0-9 - _"), nil
		}
		if denied := e.forbidden(caller, admin.Read, nil); denied != nil {
			return *denied, nil
		}
		found, err := e.node.Read("op", dns.Name{}, parts[2], ReadTimeout)
		if err != nil {
			return reply{}, err
		}
		var record map[string]any
		if found != nil {
			record = found.(map[string]any)
		}
		status, body := admin.OpStateResponse(parts[2], record)
		return reply{status: status, body: body}, nil
	}
	return errorReply(404, "not found"), nil
}

func (e *Endpoint) post(request *Request, raw []byte, caller *admin.Identity, info *auditInfo) (reply, error) {
	if !slices.Equal(pathParts(request.Path), []string{"v1", "ops"}) {
		return errorReply(404, "not found"), nil
	}
	body, err := admin.ReadRequestJSON(raw)
	if err != nil {
		return refusal("malformed", "not valid JSON: "+err.Error()), nil
	}
	parsed, err := admin.ParseRequest(body)
	if err != nil {
		return refusal("malformed", err.Error()), nil
	}
	zoneText := parsed.Op.Zone.String()
	info.opID, info.kind, info.zoneText = &parsed.OpID, &parsed.Op.Kind, &zoneText
	permission, apex := admin.Required(parsed.Op)
	if denied := e.forbidden(caller, permission, &apex); denied != nil {
		return *denied, nil
	}
	principal := e.principal
	if e.keys != nil {
		principal = caller.Principal
	}
	status, answer := admin.OutcomeResponse(e.node.Admin(parsed.Op, parsed.OpID, principal, e.writeTimeout))
	return reply{status: status, body: answer}, nil
}
