package admin

// The tests of tests/test_admin.py, one for one, with the operations given as JSON text, as the endpoint gets them. Python's
// test_the_operations_a_scenario_makes_come_back_as_they_went has no counterpart here: the scenario code stays in Python, and its
// operations are among the generated cases (cases_test.go). The reader of JSON text has tests of its own at the end.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"p18/internal/canonical"
	"p18/internal/dns"
	"p18/internal/node"
	"p18/internal/ops"
	"p18/internal/state"
	"p18/internal/zone"
)

func decoded(t testing.TB, text string) any {
	t.Helper()
	value, err := ReadRequestJSON([]byte(text))
	if err != nil {
		t.Fatalf("ReadRequestJSON(%s): %v", text, err)
	}
	return value
}

func good(t testing.TB, text string) *ops.Operation {
	t.Helper()
	op, err := ParseOperation(decoded(t, text))
	if err != nil {
		t.Fatalf("ParseOperation(%s): %v", text, err)
	}
	return op
}

// ok is the value of a call that cannot fail in a test: a panic fails the test.
func ok[V any](value V, err error) V {
	if err != nil {
		panic(err)
	}
	return value
}

func same(t testing.TB, got, want *ops.Operation) {
	t.Helper()
	if !ops.Equal(got, want) {
		t.Fatalf("operation %s, want %s", ops.Encode(got), ops.Encode(want))
	}
}

func a(octets ...byte) dns.A { return dns.A{Address: octets} }

func u64(v uint64) *uint64 { return &v }

var apex = func() dns.Name { name, _ := dns.ParseName("example.com."); return name }()

func TestAPutInTextFormIsTheSameOperationAsTheTypedOne(t *testing.T) {
	put := ok(ops.MakePut(n(t, "www.example.com."), dns.TypeA, 300, []dns.Rdata{a(192, 0, 2, 1), a(192, 0, 2, 2)}))
	typed := ok(ops.MakePutRRset(apex, put, u64(4)))
	text := good(t, `{"kind": "put_rrset", "zone": "example.com.", "name": "www", "type": "A", "ttl": 300, "rdata": ["192.0.2.2", "192.0.2.1"],
		"if_version": 4}`)
	same(t, text, typed)
	if ops.Digest(text) != ops.Digest(typed) { // a retry in another order is the same request
		t.Fatal("the digests differ")
	}
}

func TestEveryRecordTypeInTextForm(t *testing.T) {
	cases := []struct {
		mnemonic, text string
		rtype          uint16
		value          dns.Rdata
	}{
		{"A", "192.0.2.9", dns.TypeA, a(192, 0, 2, 9)},
		{"AAAA", "2001:db8::1", dns.TypeAAAA, dns.AAAA{Address: unhex("20010db8000000000000000000000001")}},
		{"NS", "ns1", dns.TypeNS, dns.NameData{Name: n(t, "ns1.example.com.")}},
		{"CNAME", "www.other.org.", dns.TypeCNAME, dns.NameData{Name: n(t, "www.other.org.")}},
		{"MX", "10 mail", dns.TypeMX, dns.MX{Preference: 10, Exchange: n(t, "mail.example.com.")}},
		{"TXT", `"v=spf1 -all" "second"`, dns.TypeTXT, dns.TXT{Strings: [][]byte{[]byte("v=spf1 -all"), []byte("second")}}},
	}
	for _, c := range cases {
		owner := "x"
		if c.mnemonic == "NS" {
			owner = "@"
		}
		obj := map[string]any{"kind": "put_rrset", "zone": "example.com", "name": owner, "type": strings.ToLower(c.mnemonic), "ttl": "1h",
			"rdata": []any{c.text}}
		op, err := ParseOperation(obj)
		if err != nil {
			t.Fatalf("%s: %v", c.mnemonic, err)
		}
		put := op.Items[0].(ops.Put)
		if len(put.Rdata) != 1 || ops.RdataToHex(c.rtype, put.Rdata[0]) != ops.RdataToHex(c.rtype, c.value) || put.TTL != 3600 {
			t.Errorf("%s: %+v", c.mnemonic, put)
		}
	}
}

func TestNamesFollowTheRulesOfAMasterFile(t *testing.T) {
	for name, want := range map[string]string{"www": "www.example.com.", "@": "example.com.", "a.b": "a.b.example.com.",
		"www.example.com.": "www.example.com.", "WWW": "WWW.example.com."} {
		op := good(t, `{"kind": "delete_rrset", "zone": "example.com.", "name": "`+name+`", "type": "A"}`)
		if got := op.Items[0].(ops.Delete).Name.String(); got != want {
			t.Errorf("%s: %s, want %s", name, got, want)
		}
	}
}

func TestCreateZoneAndDeleteZone(t *testing.T) {
	op := good(t, `{"kind": "create_zone", "zone": "example.com", "ttl": 300, "ns": ["ns1", "ns2.example.com."],
		"soa": {"mname": "ns1", "rname": "hostmaster", "refresh": "1h", "retry": "10m", "expire": "1d", "minimum": 120}}`)
	soa := dns.SOA{Mname: n(t, "ns1.example.com."), Rname: n(t, "hostmaster.example.com."), Refresh: 3600, Retry: 600, Expire: 86400, Minimum: 120}
	same(t, op, ok(ops.MakeCreateZone(apex, soa, 300, []dns.Name{n(t, "ns1.example.com."), n(t, "ns2.example.com.")}, 300)))
	separate := good(t, `{"kind": "create_zone", "zone": "example.com.", "soa_ttl": 60, "ns_ttl": 600, "ns": ["ns1"],
		"soa": {"mname": "ns1", "rname": "h", "refresh": 1, "retry": 1, "expire": 1, "minimum": 1}}`)
	if separate.SOATTL != 60 || separate.NSTTL != 600 {
		t.Fatalf("TTLs %d %d", separate.SOATTL, separate.NSTTL)
	}
	same(t, good(t, `{"kind": "delete_zone", "zone": "example.com.", "if_version": 7}`), ok(ops.MakeDeleteZone(apex, u64(7))))
}

func TestABatch(t *testing.T) {
	op := good(t, `{"kind": "batch", "zone": "example.com.", "if_version": 9, "items": [
		{"kind": "put_rrset", "name": "a", "type": "A", "ttl": 60, "rdata": ["10.0.0.1"]}, {"kind": "delete_rrset", "name": "b", "type": "TXT"}]}`)
	if op.Kind != ops.Batch || !op.HasIfVersion || op.IfVersion != 9 || len(op.Items) != 2 || op.Items[1].(ops.Delete).Type != dns.TypeTXT {
		t.Fatalf("%s", ops.Encode(op))
	}
}

func TestWhatTheInterfaceAcceptsTheNodeApplies(t *testing.T) {
	st := state.New(1000, 100)
	requests := []string{
		`{"kind": "create_zone", "zone": "example.com.", "ttl": 300, "ns": ["ns1"],
		  "soa": {"mname": "ns1", "rname": "h", "refresh": 1, "retry": 1, "expire": 1, "minimum": 60}}`,
		`{"kind": "put_rrset", "zone": "example.com.", "name": "www", "type": "A", "ttl": 60, "rdata": ["10.0.0.1"]}`,
		`{"kind": "put_rrset", "zone": "example.com.", "name": "alias", "type": "CNAME", "ttl": 60, "rdata": ["www"]}`,
		`{"kind": "put_rrset", "zone": "example.com.", "name": "@", "type": "MX", "ttl": 60, "rdata": ["10 mail"]}`,
	}
	for i, text := range requests {
		command := ok(state.MakeOperationCommand(fmt.Sprintf("r%d", i+1), "admin", 1, good(t, text)))
		outcome := ok(st.Apply(uint64(i+1), command))
		if !outcome.Accepted || outcome.Code != "applied" {
			t.Fatalf("request %d: %+v", i+1, outcome)
		}
	}
	alias := st.Zones()[apex.Key()].RRset(n(t, "alias.example.com."), dns.TypeCNAME)
	if alias == nil || len(alias.Rdata) != 1 || !alias.Rdata[0].(dns.NameData).Name.Equal(n(t, "www.example.com.")) {
		t.Fatalf("alias %+v", alias)
	}
}

// --- malformed operations -----------------------------------------------------------------------------------------------------------

// with is the put of MalformedTest with fields changed; a value of deleted removes the field.
type deletedField struct{}

var deleted deletedField

func with(changes ...any) map[string]any {
	obj := map[string]any{"kind": "put_rrset", "zone": "example.com.", "name": "www", "type": "A", "ttl": int64(300), "rdata": []any{"10.0.0.1"}}
	for i := 0; i < len(changes); i += 2 {
		if changes[i+1] == deleted {
			delete(obj, changes[i].(string))
		} else {
			obj[changes[i].(string)] = changes[i+1]
		}
	}
	return obj
}

func TestEachMistakeIsRefusedWithAReason(t *testing.T) {
	soa := func() map[string]any {
		return map[string]any{"mname": "ns1", "rname": "h", "refresh": int64(1), "retry": int64(1), "expire": int64(1), "minimum": int64(1)}
	}
	create := func(changes ...any) map[string]any {
		obj := map[string]any{"kind": "create_zone", "zone": "example.com.", "ttl": int64(300), "ns": []any{"ns1"}, "soa": soa()}
		for i := 0; i < len(changes); i += 2 {
			if changes[i+1] == deleted {
				delete(obj, changes[i].(string))
			} else {
				obj[changes[i].(string)] = changes[i+1]
			}
		}
		return obj
	}
	withSerial, withoutRetry := soa(), soa()
	withSerial["serial"] = int64(5)
	delete(withoutRetry, "retry")
	repeated := make([]any, 101)
	for i := range repeated {
		repeated[i] = map[string]any{"kind": "delete_rrset", "name": "x", "type": "A"}
	}
	cases := map[string]any{
		"not an object": []any{}, "no kind": with("kind", deleted), "unknown kind": with("kind", "rename"), "no zone": with("zone", deleted),
		"zone not a string": with("zone", int64(5)), "bad zone": with("zone", "a..b"), "no name": with("name", deleted),
		"bad name": with("name", "a..b"), "unknown type": with("type", "PTR"), "type not a string": with("type", int64(1)),
		"no ttl": with("ttl", deleted), "ttl negative": with("ttl", int64(-1)), "ttl a float": with("ttl", 1.5),
		"ttl a bool": with("ttl", true), "ttl too big": with("ttl", int64(1<<31)), "ttl text": with("ttl", "soon"),
		"no rdata": with("rdata", deleted), "rdata empty": with("rdata", []any{}), "rdata not a list": with("rdata", "10.0.0.1"),
		"rdata not text": with("rdata", []any{int64(10)}), "bad address": with("rdata", []any{"10.0.0"}),
		"address with a mask": with("rdata", []any{"10.0.0.1/24"}), "unknown field": with("extra", int64(1)),
		"if_version negative": with("if_version", int64(-1)), "if_version text": with("if_version", "7"),
		"if_version too big":   with("if_version", BigInt("18446744073709551616")),
		"create without a ttl": create("ttl", deleted), "create with a serial": create("soa", withSerial),
		"create without ns": create("ns", []any{}), "create ns not a list": create("ns", "ns1"),
		"create with an if_version": create("if_version", int64(1)), "create soa missing a field": create("soa", withoutRetry),
		"create soa number too big": create("soa", func() map[string]any { s := soa(); s["refresh"] = int64(1 << 32); return s }()),
		"delete_zone with a name":   map[string]any{"kind": "delete_zone", "zone": "example.com.", "name": "x"},
		"delete_rrset with a ttl":   map[string]any{"kind": "delete_rrset", "zone": "example.com.", "name": "x", "type": "A", "ttl": int64(5)},
		"batch empty":               map[string]any{"kind": "batch", "zone": "example.com.", "items": []any{}},
		"batch too long":            map[string]any{"kind": "batch", "zone": "example.com.", "items": repeated},
		"batch with a create":       map[string]any{"kind": "batch", "zone": "example.com.", "items": []any{map[string]any{"kind": "create_zone"}}},
		"batch item not an object":  map[string]any{"kind": "batch", "zone": "example.com.", "items": []any{int64(5)}},
	}
	for label, obj := range cases {
		if op, err := ParseOperation(obj); op != nil || err == nil || err.Error() == "" {
			t.Errorf("%s: %v, %v", label, op, err)
		}
	}
}

func TestTheItemThatIsWrongIsNamed(t *testing.T) {
	_, err := ParseOperation(decoded(t, `{"kind": "batch", "zone": "example.com.", "items": [{"kind": "delete_rrset", "name": "a", "type": "A"},
		{"kind": "put_rrset", "name": "b", "type": "A", "ttl": 1, "rdata": ["nope"]}]}`))
	if err == nil || !strings.Contains(err.Error(), "item 1") {
		t.Fatalf("%v", err)
	}
}

func TestARequestNeedsAnIDAndAnOperationAndNothingElse(t *testing.T) {
	op := with()
	for _, body := range []any{map[string]any{}, map[string]any{"id": "r1"}, map[string]any{"op": op}, map[string]any{"id": "", "op": op},
		map[string]any{"id": "a b", "op": op}, map[string]any{"id": strings.Repeat("x", 65), "op": op}, map[string]any{"id": int64(5), "op": op},
		map[string]any{"id": "r1", "op": op, "extra": int64(1)}, "text", []any{int64(1)}} {
		if _, err := ParseRequest(body); err == nil {
			t.Errorf("ParseRequest(%v) was read", body)
		}
	}
	request, err := ParseRequest(map[string]any{"id": strings.Repeat("x", 64), "op": op})
	if err != nil || request.OpID != strings.Repeat("x", 64) {
		t.Fatalf("%v, %v", request, err)
	}
}

// deepCopy copies a value of the JSON text.
func deepCopy(value any) any {
	switch v := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(v))
		for key, item := range v {
			out[key] = deepCopy(item)
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = deepCopy(item)
		}
		return out
	}
	return value
}

func TestRandomDamageNeverPanics(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 3))
	seeds := []any{with("if_version", int64(2)), map[string]any{"kind": "batch", "zone": "example.com.", "items": []any{with()}},
		decoded(t, `{"kind": "create_zone", "zone": "example.com.", "ttl": 300, "ns": ["ns1"],
			"soa": {"mname": "ns1", "rname": "h", "refresh": 1, "retry": 1, "expire": 1, "minimum": 1}}`)}
	junk := []any{nil, int64(0), int64(-1), BigInt("1180591620717411303424"), true, "", "zz", []any{}, map[string]any{}, []any{int64(1)},
		map[string]any{"a": int64(1)}, "10.0.0.1", 1.5, "1h", "@"}
	for range 4000 {
		obj := deepCopy(seeds[rng.IntN(len(seeds))])
		node := obj
		for range 1 + rng.IntN(3) {
			fields, ok := node.(map[string]any)
			if !ok || len(fields) == 0 {
				break
			}
			keys := make([]string, 0, len(fields))
			for key := range fields {
				keys = append(keys, key)
			}
			key := keys[rng.IntN(len(keys))]
			if rng.Float64() < 0.25 {
				delete(fields, key)
				break
			}
			if inner, ok := fields[key].(map[string]any); ok && len(inner) > 0 && rng.Float64() < 0.6 {
				node = inner
				continue
			}
			fields[key] = junk[rng.IntN(len(junk))]
			break
		}
		if op, err := ParseOperation(obj); (op == nil) == (err == nil) {
			t.Fatalf("%v: %v, %v", obj, op, err)
		}
	}
}

// Every function that reads text promises a value or an error. These inputs are legal JSON, and in Python each of them used to raise an
// exception that the endpoint turned into a 500: a name with a lone surrogate, a TXT string with one, and numbers of thousands of digits.
func TestTextThatCannotBeParsedIsRefusedNotRaised(t *testing.T) {
	digits := strings.Repeat("9", 4400)
	put := `{"id": "t1", "op": {"kind": "put_rrset", "zone": "example.com.", `
	for label, text := range map[string]string{
		"zone with a lone surrogate":           `{"id": "t1", "op": {"kind": "delete_zone", "zone": "\ud800.example."}}`,
		"owner with a lone surrogate":          put + `"name": "\ud800", "type": "A", "ttl": 60, "rdata": ["10.0.0.1"]}}`,
		"TXT with a lone surrogate":            put + `"name": "a", "type": "TXT", "ttl": 60, "rdata": ["\"\ud800\""]}}`,
		"MX preference of thousands of digits": put + `"name": "a", "type": "MX", "ttl": 60, "rdata": ["` + digits + ` mail"]}}`,
		"TTL of thousands of digits as text":   put + `"name": "a", "type": "A", "ttl": "` + digits + `", "rdata": ["10.0.0.1"]}}`,
		"TTL of thousands of digits":           put + `"name": "a", "type": "A", "ttl": ` + digits + `, "rdata": ["10.0.0.1"]}}`,
	} {
		value, err := ReadRequestJSON([]byte(text))
		if err == nil {
			_, err = ParseRequest(value)
		}
		if err == nil {
			t.Errorf("%s was read", label)
		}
	}
}

// --- answers ------------------------------------------------------------------------------------------------------------------------

func outcome(status, code string, fields ...any) node.AdminOutcome {
	o := node.AdminOutcome{Status: status, Code: code}
	for i := 0; i < len(fields); i += 2 {
		switch fields[i] {
		case "version":
			o.Version, o.HasVersion = fields[i+1].(uint64), true
		case "index":
			o.Index, o.HasIndex = fields[i+1].(uint64), true
		case "leader":
			o.Leader = fields[i+1].(string)
		case "detail":
			o.Detail = fields[i+1].(string)
		case "duplicate":
			o.Duplicate = true
		}
	}
	return o
}

func TestTheTableOfHTTPStatuses(t *testing.T) {
	table := []struct {
		outcome node.AdminOutcome
		status  int
	}{
		{outcome("accepted", "applied", "version", uint64(5), "index", uint64(5)), 200},
		{outcome("accepted", "no_change", "version", uint64(5), "index", uint64(6)), 200},
		{outcome("rejected", "cname_conflict", "detail", "x"), 409}, {outcome("rejected", "version_mismatch"), 409},
		{outcome("refused", "malformed"), 400}, {outcome("refused", "too_large"), 413}, {outcome("refused", "id_reused"), 409},
		{outcome("refused", "not_leader", "leader", "n2"), 421}, {outcome("refused", "no_leader"), 503}, {outcome("refused", "not_ready"), 503},
		{outcome("refused", "rate_limited"), 429}, {outcome("refused", "unauthenticated"), 401}, {outcome("refused", "bad_time"), 401},
		{outcome("refused", "forbidden"), 403}, {outcome("unknown", "unknown"), 504},
	}
	for _, row := range table {
		if status, _ := OutcomeResponse(row.outcome); status != row.status {
			t.Errorf("%s: %d, want %d", row.outcome.Code, status, row.status)
		}
	}
}

func encoded(t testing.TB, value any) string {
	t.Helper()
	return string(ok(canonical.Encode(value)))
}

func TestTheBodySaysWhatHappened(t *testing.T) {
	status, body := OutcomeResponse(outcome("refused", "not_leader", "leader", "n2"))
	if got := encoded(t, body); status != 421 || got != `{"code":"not_leader","leader":"n2","status":"refused"}` {
		t.Fatalf("%d %s", status, got)
	}
	_, body = OutcomeResponse(outcome("accepted", "applied", "version", uint64(7), "index", uint64(7), "duplicate", true))
	if got := encoded(t, body); got != `{"code":"applied","duplicate":true,"index":7,"status":"accepted","version":7}` {
		t.Fatal(got)
	}
	if _, body = OutcomeResponse(outcome("rejected", "cname_conflict", "detail", "item 1: x")); body["detail"] != "item 1: x" {
		t.Fatalf("%v", body)
	}
}

func TestTheStateOfAnOperation(t *testing.T) {
	if status, body := OpStateResponse("r1", nil); status != 404 || encoded(t, body) != `{"id":"r1","status":"not_found"}` {
		t.Fatalf("%d %v", status, body)
	}
	applied := map[string]any{"accepted": true, "code": "applied", "version": uint64(3), "index": uint64(3)}
	if _, body := OpStateResponse("r1", applied); body["status"] != "accepted" {
		t.Fatalf("%v", body)
	}
	_, body := OpStateResponse("r1",
		map[string]any{"accepted": false, "code": "cname_conflict", "version": nil, "index": uint64(9), "principal": "alice"})
	if got := encoded(t, body); got != `{"code":"cname_conflict","id":"r1","index":9,"principal":"alice","status":"rejected","version":null}` {
		t.Fatal(got)
	}
}

func TestAZoneInTheTextFormOfTheInterface(t *testing.T) {
	rrset := func(name string, rtype uint16, rdata ...dns.Rdata) *zone.RRset {
		rs, err := zone.MakeRRset(n(t, name), int64(rtype), 300, rdata)
		if err != nil {
			t.Fatal(err)
		}
		return rs
	}
	z, err := zone.Make(apex, []*zone.RRset{
		rrset("example.com.", dns.TypeSOA, dns.SOA{Mname: n(t, "ns1.example.com."), Rname: n(t, "h.example.com."), Serial: 7, Refresh: 3600,
			Retry: 600, Expire: 86400, Minimum: 120}),
		rrset("example.com.", dns.TypeNS, dns.NameData{Name: n(t, "ns1.example.com.")}),
		rrset("www.example.com.", dns.TypeA, a(10, 0, 0, 1)),
		rrset("example.com.", dns.TypeMX, dns.MX{Preference: 10, Exchange: n(t, "mail.example.com.")}),
		rrset("t.example.com.", dns.TypeTXT, dns.TXT{Strings: [][]byte{[]byte("a b")}}),
	}, 7)
	if err != nil {
		t.Fatal(err)
	}
	body := ZoneJSON(z, "fresh")
	if body["zone"] != "example.com." || body["version"] != uint64(7) || body["regime"] != "fresh" || len(body["hash"].(string)) != 64 {
		t.Fatalf("%v", body)
	}
	var order []string
	by := map[string][]any{}
	for _, record := range body["records"].([]any) {
		r := record.(map[string]any)
		key := r["name"].(string) + " " + r["type"].(string)
		order = append(order, key)
		by[key] = r["rdata"].([]any)
	}
	if got := strings.Join(order, ", "); got != "example.com. NS, example.com. SOA, example.com. MX, t.example.com. TXT, www.example.com. A" {
		t.Fatal(got)
	}
	if fmt.Sprint(by["example.com. MX"]) != "[10 mail.example.com.]" || fmt.Sprint(by["t.example.com. TXT"]) != `["a b"]` {
		t.Fatalf("%v", by)
	}
	again := good(t, `{"kind": "put_rrset", "zone": "example.com.", "name": "example.com.", "type": "MX", "ttl": 300, `+
		`"rdata": ["10 mail.example.com."]}`)
	want := dns.MX{Preference: 10, Exchange: n(t, "mail.example.com.")}
	if ops.RdataToHex(dns.TypeMX, again.Items[0].(ops.Put).Rdata[0]) != ops.RdataToHex(dns.TypeMX, want) {
		t.Fatal("what the interface writes it cannot read back")
	}
	encoded(t, body) // and it is JSON
}

// --- the text form of an operation, back and forth ----------------------------------------------------------------------------------

func roundTrip(t *testing.T, op *ops.Operation) {
	t.Helper()
	text := OperationText(op)
	back, err := ParseOperation(text)
	if err != nil {
		t.Fatalf("%v: %v", text, err)
	}
	same(t, back, op)
	again, err := ReadRequestJSON(ok(canonical.Encode(text)))
	if err != nil {
		t.Fatal(err)
	}
	same(t, ok(ParseOperation(again)), op) // and after it went through JSON
}

func TestEveryKindOfOperationComesBackAsItWent(t *testing.T) {
	soa := dns.SOA{Mname: n(t, "ns1.example.com."), Rname: n(t, "hostmaster.example.com."), Refresh: 3600, Retry: 600, Expire: 86400, Minimum: 60}
	roundTrip(t, ok(ops.MakeCreateZone(apex, soa, 300, []dns.Name{n(t, "ns1.example.com."), n(t, "ns2.example.com.")}, 120)))
	roundTrip(t, ok(ops.MakeDeleteZone(apex, nil)))
	roundTrip(t, ok(ops.MakeDeleteZone(apex, u64(7))))
	put := ok(ops.MakePut(n(t, "www.example.com."), dns.TypeA, 60, []dns.Rdata{a(10, 0, 0, 1), a(10, 0, 0, 2)}))
	roundTrip(t, ok(ops.MakePutRRset(apex, put, u64(4))))
	roundTrip(t, ok(ops.MakeDeleteRRset(apex, ok(ops.MakeDelete(n(t, "www.example.com."), dns.TypeA)), nil)))
	items := []ops.Item{ok(ops.MakePut(n(t, "a.example.com."), dns.TypeA, 60, []dns.Rdata{a(1, 2, 3, 4)})),
		ok(ops.MakeDelete(n(t, "b.example.com."), dns.TypeTXT))}
	roundTrip(t, ok(ops.MakeBatch(apex, items, u64(9))))
}

func TestEveryRecordTypeTheInterfaceStoresComesBackAsItWent(t *testing.T) {
	sixteen := make([]byte, 16)
	for i := range sixteen {
		sixteen[i] = byte(i)
	}
	values := map[uint16][]dns.Rdata{
		dns.TypeA: {a(192, 0, 2, 1)}, dns.TypeAAAA: {dns.AAAA{Address: sixteen}}, dns.TypeCNAME: {dns.NameData{Name: n(t, "target.example.com.")}},
		dns.TypeNS:  {dns.NameData{Name: n(t, "ns9.example.com.")}},
		dns.TypeMX:  {dns.MX{Preference: 10, Exchange: n(t, "mail.example.com.")}, dns.MX{Preference: 20, Exchange: n(t, "mail2.example.com.")}},
		dns.TypeTXT: {dns.TXT{Strings: [][]byte{[]byte("v=spf1 -all")}}, dns.TXT{Strings: [][]byte{[]byte("two"), []byte("parts")}}},
	}
	for rtype, rdata := range values {
		roundTrip(t, ok(ops.MakePutRRset(apex, ok(ops.MakePut(n(t, "x.example.com."), rtype, 30, rdata)), nil)))
	}
}

func TestTextWithQuotesBackslashesSpacesAndAnyByteComesBackAsItWent(t *testing.T) {
	txt := func(raw []byte) *ops.Operation {
		put := ok(ops.MakePut(n(t, "t.example.com."), dns.TypeTXT, 30, []dns.Rdata{dns.TXT{Strings: [][]byte{raw}}}))
		return ok(ops.MakePutRRset(apex, put, nil))
	}
	rng := rand.New(rand.NewPCG(5, 5))
	for range 200 {
		raw := make([]byte, 1+rng.IntN(59))
		for i := range raw {
			raw[i] = byte(rng.IntN(256))
		}
		roundTrip(t, txt(raw))
	}
	for _, raw := range []string{`say "hi"`, `back\slash`, "; not a comment", "a b  c", "\xff\x00\x01", strings.Repeat("x", 200)} {
		roundTrip(t, txt([]byte(raw)))
	}
}

func TestTheNamesAreAbsoluteSoTheZoneOfTheOperationDoesNotChangeWhatTheyMean(t *testing.T) {
	put := ok(ops.MakePut(n(t, "www.example.com."), dns.TypeCNAME, 60, []dns.Rdata{dns.NameData{Name: apex}}))
	text := OperationText(ok(ops.MakePutRRset(apex, put, nil)))
	if text["name"] != "www.example.com." || fmt.Sprint(text["rdata"]) != "[example.com.]" {
		t.Fatalf("%v", text)
	}
}

// --- the reader of JSON text --------------------------------------------------------------------------------------------------------

func TestTheReaderRefusesWhatTwoReadersCouldReadTwoWays(t *testing.T) {
	cases := map[string]string{
		`{"a": 1, "a": 2}`:        "duplicate key 'a'",
		`{"a": {"b": 1, "b": 1}}`: "duplicate key 'b'",
		`{"a": 1.5}`:              "numbers must be integers",
		`{"a": 1e3}`:              "numbers must be integers",
		`NaN`:                     "NaN is not valid JSON",
		`[1, Infinity]`:           "Infinity is not valid JSON",
		`{"a": -Infinity}`:        "-Infinity is not valid JSON",
		`{"a": "\ud800"}`:         `\ud800, half of a surrogate pair`,
		`{"a": "x\udc00\ud800"}`:  `\udc00, half of a surrogate pair`,
		`{"a": 1, "a": NaN}`:      "NaN is not valid JSON", // a fault in a value comes before the repeated key, as in Python
		"{\"a\": \"\xff\"}":       "not UTF-8",
		`{"a": 1} x`:              "extra data",
		`{"a": 1`:                 "unexpected end of JSON input",
		``:                        "the text ends before the value does",
		strings.Repeat("[", 2000): "nesting deeper",
		`[1 NaN]`:                 "invalid character 'N' after array element",
	}
	for text, words := range cases {
		if value, err := ReadRequestJSON([]byte(text)); err == nil || !strings.Contains(err.Error(), words) {
			t.Errorf("ReadRequestJSON(%.40q) = %v, %v; want an error with %q", text, value, err, words)
		}
	}
}

func TestTheReaderGivesTheValuesOfTheText(t *testing.T) {
	value := decoded(t, `{"i": -12, "big": 123456789012345678901234567890, "neg": -99999999999999999999, "s": "\ud83d\ude00 \"q\"",
		"l": [true, false, null, {}], "e": "\\ud800"}`)
	want := map[string]any{"i": int64(-12), "big": BigInt("123456789012345678901234567890"), "neg": BigInt("-99999999999999999999"),
		"s": "\U0001F600 \"q\"", "l": []any{true, false, nil, map[string]any{}}, "e": `\ud800`}
	if fmt.Sprintf("%#v", value) != fmt.Sprintf("%#v", want) {
		t.Fatalf("%#v", value)
	}
	if !BigInt("-1").Negative() || BigInt("1").Negative() {
		t.Fatal("Negative")
	}
	data, _ := json.Marshal(map[string]any{"x": strings.Repeat("y", 10)})
	if !bytes.Contains(data, []byte("yyyy")) {
		t.Fatal("encoding/json")
	}
}
