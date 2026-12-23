package admin

// Administrative requests and answers (C7; docs/design/data-persistence-security.md section 7). Port of src/p18/core/admin.py.
//
// The interface takes values as text, in the form of a master file, and the core of the node works with typed values. This file is the
// translation, in both directions, and nothing else: it checks nothing about who is asking (auth.go) and sends nothing.
//
// A request is a JSON object {"id": "...", "op": {...}}. The operation, by kind:
//
//	{"kind": "create_zone", "zone": "example.com.", "ttl": 300, "ns": ["ns1"],
//	 "soa": {"mname": "ns1", "rname": "hostmaster", "refresh": "1h", "retry": "10m", "expire": "1d", "minimum": 300}}
//	{"kind": "delete_zone", "zone": "example.com."}
//	{"kind": "put_rrset", "zone": "example.com.", "name": "www", "type": "A", "ttl": 300, "rdata": ["192.0.2.1", "192.0.2.2"]}
//	{"kind": "delete_rrset", "zone": "example.com.", "name": "www", "type": "A"}
//	{"kind": "batch", "zone": "example.com.", "items": [{"kind": "put_rrset", ...}, {"kind": "delete_rrset", ...}]}
//
// and any operation except create_zone may carry "if_version": N. Names follow the rules of a master file: with a final dot they are
// absolute, @ is the zone, anything else is relative to the zone. Times are seconds or 1h30m. The serial of an SOA is not accepted from
// the administrator: it is derived (DS-03 3). Unknown fields are refused, so that a misspelled one does not pass silently. Answers follow
// the table of DS-03 7.1.
//
// The values come from ReadJSON: nil, bool, int64, BigInt, string, []any and map[string]any. Every error is the one admin.py gives for
// the same value, word for word (tests/golden/admin-cases.jsonl.gz).

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"p18/internal/canonical"
	"p18/internal/dns"
	"p18/internal/node"
	"p18/internal/ops"
	"p18/internal/state"
	"p18/internal/zone"
)

const MaxRequestBytes = 256 * 1024 // DS-03 2.3

// Kinds are the kinds of operation, in the order the error messages name them.
var Kinds = []string{ops.CreateZone, ops.DeleteZone, ops.PutRRset, ops.DeleteRRset, ops.Batch}

// Request is a write: the operation ID and the operation.
type Request struct {
	OpID string
	Op   *ops.Operation
}

// The refusals of a request body, in the words of adapters/admin_http.py (its own hooks of json.loads).
var requestWords = JSONWords{
	Fraction:  func(string) string { return "numbers must be integers" },
	Constant:  func(name string) string { return name + " is not valid JSON" },
	Duplicate: func(key string) string { return "duplicate key " + canonical.Repr(key) },
}

// ReadRequestJSON reads the body of a request as the endpoint does. The error is the reason alone.
func ReadRequestJSON(data []byte) (any, error) { return ReadJSON(data, requestWords) }

// fieldsExact checks the fields of obj as _exact in admin.py: the first missing field in sorted order, else the first unknown one.
func fieldsExact(obj map[string]any, required []string, optional ...string) string {
	var missing, extra []string
	for _, field := range required {
		if _, ok := obj[field]; !ok {
			missing = append(missing, field)
		}
	}
	for key := range obj {
		if !slices.Contains(required, key) && !slices.Contains(optional, key) {
			extra = append(extra, key)
		}
	}
	if len(missing) > 0 {
		return "missing field " + canonical.Repr(slices.Min(missing))
	}
	if len(extra) > 0 {
		return "unknown field " + canonical.Repr(slices.Min(extra))
	}
	return ""
}

func zoneOf(obj map[string]any) (dns.Name, error) {
	text, ok := obj["zone"].(string)
	if !ok {
		return dns.Name{}, errors.New("zone is a string")
	}
	name, err := dns.ParseName(text)
	if err != nil {
		return dns.Name{}, fmt.Errorf("zone: %s", err)
	}
	return name, nil
}

// seconds is parse_time of masterfile.py on a value of the JSON text, as an int64 for the constructors of ops: a time past the int64 is
// past every limit, and they refuse it with the same words.
func seconds(value any) (int64, bool) {
	if big, ok := value.(BigInt); ok {
		return math.MaxInt64, !big.Negative()
	}
	n, ok := zone.ParseTime(value)
	if !ok {
		return 0, false
	}
	return int64(min(n, math.MaxInt64)), true
}

func timeField(obj map[string]any, field string) (int64, error) {
	n, ok := seconds(obj[field])
	if !ok {
		return 0, fmt.Errorf("%s is a time in seconds (or 1h30m)", field)
	}
	return n, nil
}

// nameText is parse_name_text of masterfile.py on a value of the JSON text.
func nameText(value any, origin dns.Name) (dns.Name, error) {
	text, ok := value.(string)
	if !ok {
		return dns.Name{}, errors.New("a name is a string")
	}
	return zone.ParseNameText(text, &origin)
}

// typeNumber is type_number of masterfile.py on a value of the JSON text.
func typeNumber(value any) (uint16, bool) {
	text, ok := value.(string)
	if !ok {
		return 0, false
	}
	return zone.TypeNumber(text)
}

// version is the if_version of an operation: none (absent or null), or a check of ops.py that fails with its words.
func version(value any) (*uint64, error) {
	if value == nil {
		return nil, nil
	}
	if n, ok := value.(int64); ok && n >= 0 {
		v := uint64(n)
		return &v, nil
	}
	return nil, errors.New("if_version must be an integer from 0 to 2^63-1")
}

// item is a put or delete of one record set, from its text form.
func item(value any, apex dns.Name) (ops.Item, error) {
	obj, ok := value.(map[string]any)
	if !ok {
		return nil, errors.New("an item is an object")
	}
	kind := obj["kind"]
	if kind != ops.PutRRset && kind != ops.DeleteRRset {
		return nil, fmt.Errorf("an item is put_rrset or delete_rrset, not %s", repr(kind))
	}
	required := []string{"kind", "name", "type"}
	if kind == ops.PutRRset {
		required = append(required, "ttl", "rdata")
	}
	if problem := fieldsExact(obj, required); problem != "" {
		return nil, errors.New(problem)
	}
	name, err := nameText(obj["name"], apex)
	if err != nil {
		return nil, fmt.Errorf("name: %s", err)
	}
	rtype, ok := typeNumber(obj["type"])
	if !ok {
		return nil, fmt.Errorf("type %s is not supported", repr(obj["type"]))
	}
	if kind == ops.DeleteRRset {
		return ops.MakeDelete(name, rtype)
	}
	ttl, err := timeField(obj, "ttl")
	if err != nil {
		return nil, err
	}
	texts, ok := obj["rdata"].([]any)
	if !ok || len(texts) == 0 {
		return nil, errors.New("rdata is a list of one or more values")
	}
	values := make([]dns.Rdata, 0, len(texts))
	for _, raw := range texts {
		text, ok := raw.(string)
		if !ok {
			return nil, fmt.Errorf("rdata %s: rdata is a string", repr(raw))
		}
		value, err := zone.ParseRdataText(rtype, text, &apex)
		if err != nil {
			return nil, fmt.Errorf("rdata %s: %s", repr(raw), err)
		}
		values = append(values, value)
	}
	return ops.MakePut(name, rtype, ttl, values)
}

// ParseOperation is the typed operation for an operation object in text form, or why it cannot be read.
func ParseOperation(value any) (*ops.Operation, error) {
	obj, ok := value.(map[string]any)
	if !ok {
		return nil, errors.New("an operation is an object")
	}
	kind, _ := obj["kind"].(string)
	if !slices.Contains(Kinds, kind) {
		return nil, fmt.Errorf("kind is one of %s", strings.Join(Kinds, ", "))
	}
	apex, err := zoneOf(obj)
	if err != nil {
		return nil, err
	}
	ifVersion := obj["if_version"]
	switch kind {
	case ops.CreateZone:
		return createZone(obj, apex)
	case ops.DeleteZone:
		if problem := fieldsExact(obj, []string{"kind", "zone"}, "if_version"); problem != "" {
			return nil, errors.New(problem)
		}
		v, err := version(ifVersion)
		if err != nil {
			return nil, err
		}
		return ops.MakeDeleteZone(apex, v)
	case ops.PutRRset, ops.DeleteRRset:
		fields := map[string]any{}
		for key, value := range obj {
			if key != "zone" && key != "if_version" {
				fields[key] = value
			}
		}
		one, err := item(fields, apex)
		if err != nil {
			return nil, err
		}
		v, err := version(ifVersion)
		if err != nil {
			return nil, err
		}
		if put, isPut := one.(ops.Put); isPut {
			return ops.MakePutRRset(apex, put, v)
		}
		return ops.MakeDeleteRRset(apex, one.(ops.Delete), v)
	}
	if problem := fieldsExact(obj, []string{"kind", "zone", "items"}, "if_version"); problem != "" {
		return nil, errors.New(problem)
	}
	raw, ok := obj["items"].([]any)
	if !ok {
		return nil, errors.New("items is a list")
	}
	items := make([]ops.Item, 0, len(raw))
	for position, value := range raw {
		one, err := item(value, apex)
		if err != nil {
			return nil, fmt.Errorf("item %d: %s", position, err)
		}
		items = append(items, one)
	}
	v, versionErr := version(ifVersion)
	op, err := ops.MakeBatch(apex, items, v) // the number of items is checked before the version, as in ops.py
	if err != nil {
		return nil, err
	}
	if versionErr != nil {
		return nil, versionErr
	}
	return op, nil
}

func createZone(obj map[string]any, apex dns.Name) (*ops.Operation, error) {
	if problem := fieldsExact(obj, []string{"kind", "zone", "soa", "ns"}, "ttl", "soa_ttl", "ns_ttl"); problem != "" {
		return nil, errors.New(problem)
	}
	var ttls [2]int64
	for i, field := range []string{"soa_ttl", "ns_ttl"} {
		source := field
		if _, given := obj[field]; !given {
			source = "ttl"
		}
		if _, given := obj[source]; !given {
			return nil, errors.New("give ttl, or soa_ttl and ns_ttl")
		}
		n, err := timeField(obj, source)
		if err != nil {
			return nil, err
		}
		ttls[i] = n
	}
	soa, ok := obj["soa"].(map[string]any)
	if !ok {
		return nil, errors.New("soa is an object")
	}
	if problem := fieldsExact(soa, []string{"mname", "rname", "refresh", "retry", "expire", "minimum"}); problem != "" {
		return nil, errors.New("soa: " + problem)
	}
	var names [2]dns.Name
	for i, field := range []string{"mname", "rname"} {
		name, err := nameText(soa[field], apex)
		if err != nil {
			return nil, fmt.Errorf("soa %s: %s", field, err)
		}
		names[i] = name
	}
	var numbers [4]int64
	outOfRange := false
	for i, field := range []string{"refresh", "retry", "expire", "minimum"} {
		n, err := timeField(soa, field)
		if err != nil {
			return nil, errors.New("soa " + err.Error())
		}
		numbers[i] = n
		outOfRange = outOfRange || n > math.MaxUint32
	}
	rawNS, ok := obj["ns"].([]any)
	if !ok {
		return nil, errors.New("ns is a list of names")
	}
	ns := make([]dns.Name, 0, len(rawNS))
	for _, text := range rawNS {
		name, err := nameText(text, apex)
		if err != nil {
			return nil, fmt.Errorf("ns: %s", err)
		}
		ns = append(ns, name)
	}
	value := dns.SOA{Mname: names[0], Rname: names[1]}
	if !outOfRange {
		value.Refresh, value.Retry, value.Expire, value.Minimum = uint32(numbers[0]), uint32(numbers[1]), uint32(numbers[2]), uint32(numbers[3])
	}
	op, err := ops.MakeCreateZone(apex, value, ttls[0], ns, ttls[1])
	if outOfRange && (err == nil || !strings.HasPrefix(err.Error(), "soa: ")) {
		// A number of the SOA that does not fit 32 bits: dns.SOA cannot hold it, and Python refuses it in the same check of the SOA
		// record set, after its TTL and before the NS set.
		return nil, fmt.Errorf("soa: invalid_rdata: %s type %d: SOA number out of range", apex, dns.TypeSOA)
	}
	return op, err
}

func itemText(it ops.Item) map[string]any {
	switch v := it.(type) {
	case ops.Put:
		name, _ := zone.TypeName(v.Type)
		rdata := make([]any, len(v.Rdata))
		for i, value := range v.Rdata {
			rdata[i] = zone.FormatRdata(v.Type, value)
		}
		return map[string]any{"kind": ops.PutRRset, "name": v.Name.String(), "type": name, "ttl": int64(v.TTL), "rdata": rdata}
	case ops.Delete:
		name, _ := zone.TypeName(v.Type)
		return map[string]any{"kind": ops.DeleteRRset, "name": v.Name.String(), "type": name}
	}
	panic("admin: an item that is neither a put nor a delete")
}

// OperationText is the operation as the text form of the interface (ParseOperation reads it back): what a client sends over HTTP. Names
// are absolute, so the same operation is meant whatever zone they are read against.
func OperationText(op *ops.Operation) map[string]any {
	out := map[string]any{"kind": op.Kind, "zone": op.Zone.String()}
	if op.HasIfVersion {
		out["if_version"] = int64(op.IfVersion)
	}
	switch op.Kind {
	case ops.CreateZone:
		soa := op.SOA
		out["soa"] = map[string]any{"mname": soa.Mname.String(), "rname": soa.Rname.String(), "refresh": int64(soa.Refresh),
			"retry": int64(soa.Retry), "expire": int64(soa.Expire), "minimum": int64(soa.Minimum)}
		ns := make([]any, len(op.NS))
		for i, name := range op.NS {
			ns[i] = name.String()
		}
		out["soa_ttl"], out["ns"], out["ns_ttl"] = int64(op.SOATTL), ns, int64(op.NSTTL)
	case ops.PutRRset, ops.DeleteRRset:
		for key, value := range itemText(op.Items[0]) {
			if key != "kind" {
				out[key] = value
			}
		}
	case ops.Batch:
		items := make([]any, len(op.Items))
		for i, it := range op.Items {
			items[i] = itemText(it)
		}
		out["items"] = items
	}
	return out
}

// ParseRequest is the request in a decoded JSON body, or the reason it is malformed.
func ParseRequest(body any) (*Request, error) {
	obj, ok := body.(map[string]any)
	if !ok {
		return nil, errors.New("a request is a JSON object")
	}
	if problem := fieldsExact(obj, []string{"id", "op"}); problem != "" {
		return nil, errors.New(problem)
	}
	id, ok := obj["id"].(string)
	if !ok || !state.ValidOpID(id) {
		return nil, errors.New("id is 1 to 64 characters from A-Z a-z 0-9 - _")
	}
	op, err := ParseOperation(obj["op"])
	if err != nil {
		return nil, err
	}
	return &Request{id, op}, nil
}

// --- answers ------------------------------------------------------------------------------------------------------------------------

var refusedStatus = map[string]int{
	"malformed": 400, TooLarge: 413, Unauthenticated: 401, BadTime: 401, "forbidden": 403, "id_reused": 409,
	"not_leader": 421, "no_leader": 503, "not_ready": 503, RateLimited: 429,
}

func refusedCode(code string) int {
	if status, ok := refusedStatus[code]; ok {
		return status
	}
	return 400
}

// OutcomeResponse is the HTTP status and the JSON body for the outcome of a write (DS-03 7.1). Unknown is 504: no answer in time, and the
// client reads GET /v1/ops/{id} or sends the same request again.
func OutcomeResponse(outcome node.AdminOutcome) (int, map[string]any) {
	body := map[string]any{"status": outcome.Status, "code": outcome.Code}
	if outcome.HasVersion {
		body["version"] = outcome.Version
	}
	if outcome.HasIndex {
		body["index"] = outcome.Index
	}
	if outcome.Leader != "" {
		body["leader"] = outcome.Leader
	}
	if outcome.Detail != "" {
		body["detail"] = outcome.Detail
	}
	if outcome.Duplicate {
		body["duplicate"] = true
	}
	switch outcome.Status {
	case "accepted":
		return 200, body
	case "rejected":
		return 409, body
	case "refused":
		return refusedCode(outcome.Code), body
	}
	return 504, body
}

// RefusalResponse is the HTTP status and the JSON body of a request that the endpoint refuses before the node sees it (DS-03 7.1).
func RefusalResponse(code, detail string) (int, map[string]any) {
	body := map[string]any{"status": "refused", "code": code}
	if detail != "" {
		body["detail"] = detail
	}
	return refusedCode(code), body
}

// OpStateResponse is the state of an operation from the deduplication table: found, with its outcome and who sent it (DS-03 8.5), or
// not found (record nil). record is what the node reads for "op".
func OpStateResponse(opID string, record map[string]any) (int, map[string]any) {
	if record == nil {
		return 404, map[string]any{"id": opID, "status": "not_found"}
	}
	status := "rejected"
	if accepted, _ := record["accepted"].(bool); accepted {
		status = "accepted"
	}
	body := map[string]any{"id": opID, "status": status, "code": record["code"], "version": record["version"], "index": record["index"]}
	if principal, _ := record["principal"].(string); principal != "" {
		body["principal"] = principal
	}
	return 200, body
}

// ZoneJSON is a zone for GET /v1/zones/{zone}: its version, the regime of the node that answers, and every record set in the text form of
// the interface, with absolute names, in the canonical order of names and then by type.
func ZoneJSON(z *zone.Zone, regime string) map[string]any {
	sets := z.RRsets()
	slices.SortFunc(sets, func(a, b *zone.RRset) int {
		if c := dns.CompareNames(a.Name, b.Name); c != 0 {
			return c
		}
		return int(a.Type) - int(b.Type)
	})
	records := make([]any, len(sets))
	for i, rs := range sets {
		name, ok := zone.TypeName(rs.Type)
		if !ok {
			name = "TYPE" + strconv.Itoa(int(rs.Type))
		}
		rdata := make([]any, len(rs.Rdata))
		for j, value := range rs.Rdata {
			rdata[j] = zone.FormatRdata(rs.Type, value)
		}
		records[i] = map[string]any{"name": rs.Name.String(), "type": name, "ttl": int64(rs.TTL), "rdata": rdata}
	}
	return map[string]any{"zone": z.Apex.String(), "version": z.Version, "hash": zone.HashHex(z), "regime": regime, "records": records}
}
