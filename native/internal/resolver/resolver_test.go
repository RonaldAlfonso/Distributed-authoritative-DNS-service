package resolver

// The tests of tests/test_resolver.py, one for one, and the 31 DNS vectors of tests/golden/vectors.json, byte for byte.
// cases_test.go compares the port with Python on generated queries.

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"p18/internal/dns"
	"p18/internal/golden"
	"p18/internal/node"
	"p18/internal/zone"
)

const (
	now    = 1000.0
	window = 30_000.0
)

func n(t *testing.T, text string) dns.Name {
	t.Helper()
	name, err := dns.ParseName(text)
	if err != nil {
		t.Fatalf("ParseName(%q): %v", text, err)
	}
	return name
}

const example = `$ORIGIN example.com.
$TTL 300
@ SOA ns1 admin 7 3600 600 86400 120
@ NS ns1
@ NS ns2.other.net.
@ MX 10 mail
ns1 A 192.0.2.53
mail A 192.0.2.25
mail AAAA 2001:db8::25
www A 192.0.2.1
www A 192.0.2.2
www TXT "hello"
alias CNAME www
alias2 CNAME alias
ext CNAME target.elsewhere.org.
dangling CNAME nothere
a.b.c A 192.0.2.77
loop1 CNAME loop2
loop2 CNAME loop1
other CNAME www.second.org.
Mixed.Case A 192.0.2.9
`

const second = `$ORIGIN second.org.
$TTL 60
@ SOA ns1 admin 1 1 1 1 1
@ NS ns1
ns1 A 192.0.2.60
www A 192.0.2.61
`

func mustZone(t *testing.T, text string) *zone.Zone {
	t.Helper()
	z, err := zone.Load(text, "", 0)
	if err != nil {
		t.Fatalf("zone.Load: %v", err)
	}
	return z
}

// viewOf builds a view of the zones in one of the regimes, as view_of does in the Python tests.
func viewOf(t *testing.T, state string, divergent []string, texts ...string) *node.View {
	t.Helper()
	v := &node.View{Zones: map[string]*zone.Zone{}, StaleWindowMs: window, Divergent: map[string]dns.Name{}}
	for _, text := range texts {
		z := mustZone(t, text)
		v.Zones[z.Apex.Key()] = z
	}
	switch state {
	case "fresh":
		v.FreshUntil, v.LastCurrent = now+1000, now
	case "stale":
		v.FreshUntil, v.LastCurrent = now-1, now-500
	case "expired":
		v.FreshUntil, v.LastCurrent = now-1, now-window-1
	case "starting":
		v.Starting = true
	default:
		t.Fatalf("no state %s", state)
	}
	for _, d := range divergent {
		name := n(t, d)
		v.Divergent[name.Key()] = name
	}
	return v
}

func opt(payload uint16, version uint8, do bool, options []byte, name dns.Name) dns.ResourceRecord {
	ttl := uint32(version) << 16
	if do {
		ttl |= 1 << 15
	}
	return dns.ResourceRecord{Name: name, Type: TypeOPT, Class: payload, TTL: ttl, Data: dns.Raw{Data: options}}
}

func plainOpt() dns.ResourceRecord { return opt(4096, 0, false, nil, dns.Root) }

// q is one query of a test: the name and the defaults of the Python helper, changed by options.
type q struct {
	qtype, qclass uint16
	rd            bool
	opcode, z     uint8
	additional    []dns.ResourceRecord
	id            uint16
	udp           bool
	at            float64
}

type option func(*q)

func qtype(t uint16) option                      { return func(x *q) { x.qtype = t } }
func qclass(c uint16) option                     { return func(x *q) { x.qclass = c } }
func noRD() option                               { return func(x *q) { x.rd = false } }
func opcode(o uint8) option                      { return func(x *q) { x.opcode = o } }
func zbits(z uint8) option                       { return func(x *q) { x.z = z } }
func extra(records ...dns.ResourceRecord) option { return func(x *q) { x.additional = records } }
func tcp() option                                { return func(x *q) { x.udp = false } }
func at(ms float64) option                       { return func(x *q) { x.at = ms } }

func build(options []option) q {
	x := q{qtype: dns.TypeA, qclass: dns.ClassIN, rd: true, id: 0x1234, udp: true, at: now}
	for _, o := range options {
		o(&x)
	}
	return x
}

func query(t *testing.T, name string, options ...option) []byte {
	t.Helper()
	x := build(options)
	m := &dns.Message{Header: dns.Header{ID: x.id, RD: x.rd, Opcode: x.opcode, Z: x.z},
		Questions: []dns.Question{{Name: n(t, name), Qtype: x.qtype, Qclass: x.qclass}}, Additional: x.additional}
	wire, err := dns.EncodeMessage(m, true)
	if err != nil {
		t.Fatalf("EncodeMessage: %v", err)
	}
	return wire
}

func decode(t *testing.T, wire []byte) *dns.Message {
	t.Helper()
	if wire == nil {
		t.Fatal("no response")
	}
	m, err := dns.DecodeMessage(wire)
	if err != nil {
		t.Fatalf("DecodeMessage: %v", err)
	}
	return m
}

func ask(t *testing.T, view *node.View, name string, options ...option) *dns.Message {
	t.Helper()
	x := build(options)
	return decode(t, Resolve(view, x.at, query(t, name, options...), x.udp))
}

// edeCode is the info code of the extended error of a response, or -1.
func edeCode(m *dns.Message) int {
	for _, r := range m.Additional {
		if r.Type != TypeOPT {
			continue
		}
		data := r.Data.(dns.Raw).Data
		for pos := 0; pos+4 <= len(data); {
			code, length := binary.BigEndian.Uint16(data[pos:]), int(binary.BigEndian.Uint16(data[pos+2:]))
			if code == 15 {
				return int(binary.BigEndian.Uint16(data[pos+4:]))
			}
			pos += 4 + length
		}
	}
	return -1
}

func a(octets ...byte) dns.Rdata { return dns.A{Address: octets} }

func rdatas(records []dns.ResourceRecord) []dns.Rdata {
	out := []dns.Rdata{}
	for _, r := range records {
		out = append(out, r.Data)
	}
	return out
}

func types(records []dns.ResourceRecord) []uint16 {
	out := []uint16{}
	for _, r := range records {
		out = append(out, r.Type)
	}
	return out
}

// owners is each record as "name type", for the chains.
func owners(records []dns.ResourceRecord) []string {
	out := []string{}
	for _, r := range records {
		out = append(out, fmt.Sprintf("%s %d", r.Name, r.Type))
	}
	return out
}

func sameRdata(a, b []dns.Rdata) bool { return slices.EqualFunc(a, b, dns.RdataEqual) }

// --- PositiveAnswerTest -----------------------------------------------------------------------------------------------------------------

func TestWholeRecordSetWithAAAndCopiedRD(t *testing.T) {
	view := viewOf(t, "fresh", nil, example, second)
	reply := ask(t, view, "www.example.com.")
	h := reply.Header
	if h.ID != 0x1234 || !h.QR || !h.AA || !h.RD || h.RA || h.TC || h.Rcode != dns.RcodeNoError || h.Opcode != 0 {
		t.Errorf("header %+v", h)
	}
	if len(reply.Questions) != 1 || reply.Questions[0].Name.String() != "www.example.com." || reply.Questions[0].Qtype != dns.TypeA ||
		reply.Questions[0].Qclass != dns.ClassIN {
		t.Errorf("questions %+v", reply.Questions)
	}
	if !sameRdata(rdatas(reply.Answers), []dns.Rdata{a(192, 0, 2, 1), a(192, 0, 2, 2)}) {
		t.Errorf("answers %v", reply.Answers)
	}
	for _, r := range reply.Answers {
		if r.TTL != 300 {
			t.Errorf("TTL %d", r.TTL)
		}
	}
	if len(reply.Authority) != 0 {
		t.Errorf("authority %v", reply.Authority)
	}
	if ask(t, view, "www.example.com.", noRD()).Header.RD {
		t.Error("RD was not copied")
	}
}

func TestNamesMatchWithoutCaseAndKeepTheirCase(t *testing.T) {
	view := viewOf(t, "fresh", nil, example, second)
	reply := ask(t, view, "WWW.Example.COM.")
	if len(reply.Answers) != 2 || reply.Questions[0].Name.String() != "WWW.Example.COM." {
		t.Fatalf("%v %v", reply.Questions, reply.Answers)
	}
	for _, r := range reply.Answers {
		if r.Name.String() != "www.example.com." {
			t.Errorf("answer name %s", r.Name)
		}
	}
	mixed := ask(t, view, "mixed.CASE.example.com.")
	if !dns.RdataEqual(mixed.Answers[0].Data, a(192, 0, 2, 9)) || mixed.Answers[0].Name.String() != "Mixed.Case.example.com." {
		t.Errorf("%v", mixed.Answers) // as written in the zone
	}
}

func TestOtherTypes(t *testing.T) {
	view := viewOf(t, "fresh", nil, example, second)
	hello := []dns.Rdata{dns.TXT{Strings: [][]byte{[]byte("hello")}}}
	if got := rdatas(ask(t, view, "www.example.com.", qtype(dns.TypeTXT)).Answers); !sameRdata(got, hello) {
		t.Errorf("TXT %v", got)
	}
	if got := ask(t, view, "mail.example.com.", qtype(dns.TypeAAAA)).Answers[0].Data.(dns.AAAA).Address; got[0] != 0x20 || got[1] != 0x01 {
		t.Errorf("AAAA %x", got)
	}
	if soa := ask(t, view, "example.com.", qtype(dns.TypeSOA)).Answers[0].Data.(dns.SOA); soa.Serial != 7 || soa.Minimum != 120 {
		t.Errorf("SOA %+v", soa)
	}
}

func TestApexNSBringsTheAddressesItHosts(t *testing.T) {
	reply := ask(t, viewOf(t, "fresh", nil, example, second), "example.com.", qtype(dns.TypeNS))
	if len(reply.Answers) != 2 {
		t.Errorf("answers %v", reply.Answers)
	}
	if got := owners(reply.Additional); !slices.Equal(got, []string{"ns1.example.com. 1"}) ||
		!dns.RdataEqual(reply.Additional[0].Data, a(192, 0, 2, 53)) {
		t.Errorf("additional %v", reply.Additional)
	}
}

func TestMXBringsAAndAAAAOfTheExchange(t *testing.T) {
	view := viewOf(t, "fresh", nil, example, second)
	reply := ask(t, view, "example.com.", qtype(dns.TypeMX))
	if !sameRdata(rdatas(reply.Answers), []dns.Rdata{dns.MX{Preference: 10, Exchange: n(t, "mail.example.com.")}}) {
		t.Errorf("answers %v", reply.Answers)
	}
	got := types(reply.Additional)
	slices.Sort(got)
	if !slices.Equal(got, []uint16{dns.TypeA, dns.TypeAAAA}) {
		t.Errorf("additional %v", got)
	}
}

func TestANYReturnsEveryRecordSet(t *testing.T) {
	got := types(ask(t, viewOf(t, "fresh", nil, example, second), "www.example.com.", qtype(TypeANY)).Answers)
	slices.Sort(got)
	if !slices.Equal(got, []uint16{dns.TypeA, dns.TypeA, dns.TypeTXT}) {
		t.Errorf("%v", got)
	}
}

// Replicas that hold the same version may have built the zone by different paths (the log, a snapshot): their answers must be the same.
func TestANYAnswersInTheSameOrderWhateverTheOrderTheZoneWasBuiltIn(t *testing.T) {
	head := "$ORIGIN example.com.\n$TTL 60\n@ SOA ns1 admin 1 1 1 1 1\n@ NS ns1\nns1 A 192.0.2.1\n"
	one := viewOf(t, "fresh", nil, head+"w TXT \"x\"\nw A 192.0.2.2\nw AAAA 2001:db8::2\n")
	other := viewOf(t, "fresh", nil, head+"w AAAA 2001:db8::2\nw A 192.0.2.2\nw TXT \"x\"\n")
	first := types(ask(t, one, "w.example.com.", qtype(TypeANY)).Answers)
	second := types(ask(t, other, "w.example.com.", qtype(TypeANY)).Answers)
	if !slices.Equal(first, []uint16{dns.TypeA, dns.TypeTXT, dns.TypeAAAA}) || !slices.Equal(first, second) {
		t.Errorf("%v %v", first, second)
	}
}

func TestTheNearestZoneAnswers(t *testing.T) {
	sub := "$ORIGIN www.example.com.\n$TTL 60\n@ SOA ns1 admin 1 1 1 1 1\n@ NS ns1\nns1 A 192.0.2.99\nx A 192.0.2.100\n"
	view := viewOf(t, "fresh", nil, example, sub)
	if got := ask(t, view, "x.www.example.com.").Answers; len(got) != 1 || !dns.RdataEqual(got[0].Data, a(192, 0, 2, 100)) {
		t.Errorf("%v", got)
	}
	if got := ask(t, view, "www.example.com.").Answers; len(got) != 0 { // the sub zone owns the name now
		t.Errorf("%v", got)
	}
	if got := ask(t, view, "mail.example.com.").Answers; !dns.RdataEqual(got[0].Data, a(192, 0, 2, 25)) {
		t.Errorf("%v", got)
	}
}

// --- NegativeAnswerTest -----------------------------------------------------------------------------------------------------------------

func checkNegative(t *testing.T, reply *dns.Message, rcode uint8) {
	t.Helper()
	if reply.Header.Rcode != rcode || !reply.Header.AA || len(reply.Answers) != 0 || len(reply.Authority) != 1 {
		t.Fatalf("header %+v, answers %v, authority %v", reply.Header, reply.Answers, reply.Authority)
	}
	soa := reply.Authority[0]
	if soa.Type != dns.TypeSOA || soa.Name.String() != "example.com." || soa.TTL != 120 { // min(SOA TTL 300, MINIMUM 120)
		t.Errorf("authority %+v", soa)
	}
}

func TestNXDOMAIN(t *testing.T) {
	view := viewOf(t, "fresh", nil, example, second)
	checkNegative(t, ask(t, view, "nothing.example.com."), dns.RcodeNXDomain)
	checkNegative(t, ask(t, view, "deep.nothing.example.com."), dns.RcodeNXDomain)
}

func TestNODATA(t *testing.T) {
	view := viewOf(t, "fresh", nil, example, second)
	checkNegative(t, ask(t, view, "www.example.com.", qtype(dns.TypeMX)), dns.RcodeNoError)
	checkNegative(t, ask(t, view, "ns1.example.com.", qtype(dns.TypeAAAA)), dns.RcodeNoError)
}

func TestEmptyNonTerminalIsNODATANotNXDOMAIN(t *testing.T) {
	view := viewOf(t, "fresh", nil, example, second)
	checkNegative(t, ask(t, view, "b.c.example.com."), dns.RcodeNoError)
	checkNegative(t, ask(t, view, "c.example.com.", qtype(TypeANY)), dns.RcodeNoError)
}

func TestSOATTLIsTheSmallerOne(t *testing.T) {
	view := viewOf(t, "fresh", nil, "$ORIGIN z.test.\n@ 30 SOA ns1 admin 1 1 1 1 900\n@ 30 NS ns1\nns1 30 A 192.0.2.1\n")
	if got := ask(t, view, "nope.z.test.").Authority[0].TTL; got != 30 {
		t.Errorf("TTL %d", got)
	}
}

// --- CnameTest --------------------------------------------------------------------------------------------------------------------------

func TestChainIsFollowedInsideTheZone(t *testing.T) {
	reply := ask(t, viewOf(t, "fresh", nil, example, second), "alias2.example.com.")
	want := []string{"alias2.example.com. 5", "alias.example.com. 5", "www.example.com. 1", "www.example.com. 1"}
	if got := owners(reply.Answers); !slices.Equal(got, want) || reply.Header.Rcode != dns.RcodeNoError {
		t.Errorf("%v rcode %d", got, reply.Header.Rcode)
	}
}

func TestAQueryForCNAMEOrANYDoesNotFollow(t *testing.T) {
	view := viewOf(t, "fresh", nil, example, second)
	for _, qt := range []uint16{dns.TypeCNAME, TypeANY} {
		if got := types(ask(t, view, "alias.example.com.", qtype(qt)).Answers); !slices.Equal(got, []uint16{dns.TypeCNAME}) {
			t.Errorf("type %d: %v", qt, got)
		}
	}
}

func TestChainEndingInAMissingName(t *testing.T) {
	reply := ask(t, viewOf(t, "fresh", nil, example, second), "dangling.example.com.")
	if reply.Header.Rcode != dns.RcodeNXDomain || !slices.Equal(types(reply.Answers), []uint16{dns.TypeCNAME}) ||
		reply.Authority[0].Type != dns.TypeSOA {
		t.Errorf("%+v %v %v", reply.Header, reply.Answers, reply.Authority)
	}
}

func TestChainEndingWithoutDataOfTheType(t *testing.T) {
	reply := ask(t, viewOf(t, "fresh", nil, example, second), "alias.example.com.", qtype(dns.TypeMX))
	if reply.Header.Rcode != dns.RcodeNoError || !slices.Equal(types(reply.Answers), []uint16{dns.TypeCNAME}) ||
		reply.Authority[0].Type != dns.TypeSOA {
		t.Errorf("%+v %v %v", reply.Header, reply.Answers, reply.Authority)
	}
}

func TestTargetOutsideEveryHostedZoneLeavesTheCNAMEAlone(t *testing.T) {
	reply := ask(t, viewOf(t, "fresh", nil, example, second), "ext.example.com.")
	if reply.Header.Rcode != dns.RcodeNoError || !reply.Header.AA || !slices.Equal(types(reply.Answers), []uint16{dns.TypeCNAME}) ||
		len(reply.Authority) != 0 {
		t.Errorf("%+v %v %v", reply.Header, reply.Answers, reply.Authority)
	}
}

func TestTargetInAnotherHostedZoneIsFollowed(t *testing.T) {
	reply := ask(t, viewOf(t, "fresh", nil, example, second), "other.example.com.")
	if got := owners(reply.Answers); !slices.Equal(got, []string{"other.example.com. 5", "www.second.org. 1"}) {
		t.Errorf("%v", got)
	}
}

func TestALoopIsSERVFAIL(t *testing.T) {
	reply := ask(t, viewOf(t, "fresh", nil, example, second), "loop1.example.com.")
	if reply.Header.Rcode != dns.RcodeServFail || reply.Header.AA || len(reply.Answers) != 0 {
		t.Errorf("%+v %v", reply.Header, reply.Answers)
	}
}

func TestALongChainIsSERVFAIL(t *testing.T) {
	lines := []string{"$ORIGIN long.test.", "$TTL 60", "@ SOA ns1 admin 1 1 1 1 1", "@ NS ns1", "ns1 A 192.0.2.1"}
	count := MaxCNAMEChain + 2
	for i := range count {
		lines = append(lines, fmt.Sprintf("c%d CNAME c%d", i, i+1))
	}
	lines = append(lines, fmt.Sprintf("c%d A 192.0.2.2", count))
	view := viewOf(t, "fresh", nil, strings.Join(lines, "\n")+"\n")
	if got := ask(t, view, "c0.long.test.").Header.Rcode; got != dns.RcodeServFail {
		t.Errorf("c0: rcode %d", got)
	}
	if got := ask(t, view, fmt.Sprintf("c%d.long.test.", count-MaxCNAMEChain+1)).Header.Rcode; got != dns.RcodeNoError {
		t.Errorf("rcode %d", got)
	}
}

// --- OutsideAndMalformedTest ------------------------------------------------------------------------------------------------------------

func TestOutsideEveryZoneIsRefused(t *testing.T) {
	view := viewOf(t, "fresh", nil, example)
	for _, name := range []string{"www.other.org.", "com.", "."} {
		reply := ask(t, view, name)
		if reply.Header.Rcode != dns.RcodeRefused || reply.Header.AA || len(reply.Answers) != 0 {
			t.Errorf("%s: %+v", name, reply.Header)
		}
	}
}

func TestClassOtherThanINAndTransfersAreRefused(t *testing.T) {
	view := viewOf(t, "fresh", nil, example)
	for _, reply := range []*dns.Message{
		ask(t, view, "www.example.com.", qclass(3)), ask(t, view, "www.example.com.", qclass(255)),
		ask(t, view, "example.com.", qtype(TypeAXFR)), ask(t, view, "example.com.", qtype(251)),
	} {
		if reply.Header.Rcode != dns.RcodeRefused {
			t.Errorf("rcode %d", reply.Header.Rcode)
		}
	}
}

func TestOtherOpcodesAreNOTIMPWithTheQuestionEchoed(t *testing.T) {
	view := viewOf(t, "fresh", nil, example)
	for _, op := range []uint8{1, 2, 4, 5} {
		reply := ask(t, view, "www.example.com.", opcode(op))
		if reply.Header.Rcode != dns.RcodeNotImp || reply.Header.Opcode != op || reply.Header.AA || len(reply.Questions) != 1 {
			t.Errorf("opcode %d: %+v", op, reply.Header)
		}
	}
}

func TestFORMERRForWhatCannotBeRead(t *testing.T) {
	reply := decode(t, Resolve(viewOf(t, "fresh", nil, example), now, []byte("\xab\xcd\x01\x00\x00\x01\x00\x00\x00\x00\x00\x00\xff"), true))
	if h := reply.Header; h.ID != 0xABCD || h.Rcode != dns.RcodeFormErr || !h.QR || !h.RD {
		t.Errorf("%+v", h)
	}
}

func TestTwoQuestionsOrNoneIsFORMERR(t *testing.T) {
	view := viewOf(t, "fresh", nil, example)
	for _, questions := range [][]dns.Question{nil, {{Name: n(t, "a.example.com."), Qtype: 1}, {Name: n(t, "b.example.com."), Qtype: 1}}} {
		wire, err := dns.EncodeMessage(&dns.Message{Header: dns.Header{ID: 5}, Questions: questions}, true)
		if err != nil {
			t.Fatal(err)
		}
		if got := decode(t, Resolve(view, now, wire, true)).Header.Rcode; got != dns.RcodeFormErr {
			t.Errorf("%d questions: rcode %d", len(questions), got)
		}
	}
}

func TestAResponseOrAShortDatagramGetsNoAnswer(t *testing.T) {
	view := viewOf(t, "fresh", nil, example)
	wire := query(t, "www.example.com.")
	wire[2] |= 0x80
	for _, data := range [][]byte{wire, {}, make([]byte, 11)} {
		if got := Resolve(view, now, data, true); got != nil {
			t.Errorf("%x got %x", data, got)
		}
	}
}

func TestADCDAndZBitsAreAcceptedAndCleared(t *testing.T) {
	view := viewOf(t, "fresh", nil, example)
	for z := range uint8(8) {
		if h := ask(t, view, "www.example.com.", zbits(z)).Header; h.Rcode != dns.RcodeNoError || h.Z != 0 {
			t.Errorf("z %d: %+v", z, h)
		}
	}
}

func TestAQuestionOfTypeOPTIsFORMERR(t *testing.T) {
	if got := ask(t, viewOf(t, "fresh", nil, example), "example.com.", qtype(TypeOPT)).Header.Rcode; got != dns.RcodeFormErr {
		t.Errorf("rcode %d", got)
	}
}

func TestResolveNeverPanics(t *testing.T) {
	rng := rand.New(rand.NewPCG(18, 18))
	valid := query(t, "www.example.com.", extra(opt(4096, 0, false, []byte("\x00\x0a\x00\x02ab"), dns.Root)))
	views := []*node.View{viewOf(t, "fresh", nil, example), viewOf(t, "expired", nil, example), viewOf(t, "starting", nil, example)}
	for range 3000 {
		var data []byte
		if rng.IntN(2) == 0 {
			data = make([]byte, rng.IntN(80))
			for i := range data {
				data[i] = byte(rng.IntN(256))
			}
		} else {
			data = slices.Clone(valid)
			for range 1 + rng.IntN(5) {
				data[rng.IntN(len(data))] = byte(rng.IntN(256))
			}
			data = data[:len(data)-3+rng.IntN(4)]
		}
		for _, view := range views {
			if reply := Resolve(view, now, data, rng.IntN(2) == 0); reply != nil {
				if m := decode(t, reply); !m.Header.QR {
					t.Fatalf("%x: QR not set", data)
				}
			}
		}
	}
}

// --- EdnsTest ---------------------------------------------------------------------------------------------------------------------------

func optsOf(m *dns.Message) []dns.ResourceRecord {
	var out []dns.ResourceRecord
	for _, r := range m.Additional {
		if r.Type == TypeOPT {
			out = append(out, r)
		}
	}
	return out
}

func TestNoOPTInTheQueryMeansNoOPTInTheAnswer(t *testing.T) {
	if got := optsOf(ask(t, viewOf(t, "fresh", nil, example), "www.example.com.")); len(got) != 0 {
		t.Errorf("%v", got)
	}
}

func TestOPTIsAnsweredWithVersionZeroAndOurPayload(t *testing.T) {
	reply := ask(t, viewOf(t, "fresh", nil, example), "www.example.com.", extra(opt(4096, 0, true, nil, dns.Root)))
	records := optsOf(reply)
	if len(records) != 1 {
		t.Fatalf("%v", records)
	}
	r := records[0] // version 0, no flags, no DO
	if !r.Name.IsRoot() || r.Class != EDNSPayload || r.TTL != 0 || len(r.Data.(dns.Raw).Data) != 0 {
		t.Errorf("%+v", r)
	}
	if reply.Header.Rcode != dns.RcodeNoError || len(reply.Answers) != 2 {
		t.Errorf("%+v %v", reply.Header, reply.Answers)
	}
}

func TestUnknownOptionsAreIgnored(t *testing.T) {
	unknown := opt(4096, 0, false, []byte("\x00\x0a\x00\x04abcd\xfd\xe9\x00\x00"), dns.Root)
	reply := ask(t, viewOf(t, "fresh", nil, example), "www.example.com.", extra(unknown))
	if reply.Header.Rcode != dns.RcodeNoError || len(optsOf(reply)[0].Data.(dns.Raw).Data) != 0 {
		t.Errorf("%+v %v", reply.Header, optsOf(reply))
	}
}

func badOpts(t *testing.T) [][]dns.ResourceRecord {
	return [][]dns.ResourceRecord{
		{plainOpt(), plainOpt()},
		{opt(4096, 0, false, []byte("\x00\x0a\x00\x09ab"), dns.Root)},
		{opt(4096, 0, false, []byte("\x00\x0a\x00"), dns.Root)},
		{opt(4096, 0, false, nil, n(t, "x.example.com."))},
	}
}

func TestTwoOPTRecordsOrADamagedOneAreFORMERR(t *testing.T) {
	view := viewOf(t, "fresh", nil, example)
	for i, records := range badOpts(t) {
		if got := ask(t, view, "www.example.com.", extra(records...)).Header.Rcode; got != dns.RcodeFormErr {
			t.Errorf("case %d: rcode %d", i, got)
		}
	}
}

func TestABadOPTGetsFORMERRWithTheQuestionEchoedAndNoOPT(t *testing.T) {
	view := viewOf(t, "fresh", nil, example)
	for i, records := range badOpts(t)[:2] {
		reply := ask(t, view, "www.example.com.", extra(records...))
		if reply.Header.Rcode != dns.RcodeFormErr || len(reply.Questions) != 1 || reply.Questions[0].Name.String() != "www.example.com." ||
			len(optsOf(reply)) != 0 {
			t.Errorf("case %d: %+v %v %v", i, reply.Header, reply.Questions, optsOf(reply))
		}
	}
}

func TestAHigherVersionIsBADVERS(t *testing.T) {
	reply := ask(t, viewOf(t, "fresh", nil, example), "www.example.com.", extra(opt(4096, 1, false, nil, dns.Root)))
	records := optsOf(reply)
	if len(records) != 1 {
		t.Fatalf("%v", records)
	}
	got := int(reply.Header.Rcode) | int(records[0].TTL>>24)<<4
	if got != RcodeBadVers || records[0].TTL>>16&0xFF != 0 || len(reply.Answers) != 0 {
		t.Errorf("rcode %d, OPT %+v, answers %v", got, records[0], reply.Answers)
	}
}

func TestExtendedErrorOnlyWithAnOPTRecord(t *testing.T) {
	view := viewOf(t, "fresh", nil, example)
	if plain := ask(t, view, "www.other.org."); plain.Header.Rcode != dns.RcodeRefused || edeCode(plain) != -1 {
		t.Errorf("%+v %d", plain.Header, edeCode(plain))
	}
	withOpt := ask(t, view, "www.other.org.", extra(plainOpt()))
	if withOpt.Header.Rcode != dns.RcodeRefused || edeCode(withOpt) != EDENotAuthoritative {
		t.Errorf("%+v %d", withOpt.Header, edeCode(withOpt))
	}
}

// --- TruncationTest ---------------------------------------------------------------------------------------------------------------------

func truncationView(t *testing.T) *node.View {
	var text strings.Builder
	text.WriteString("$ORIGIN t.test.\n$TTL 60\n@ SOA ns1 admin 1 1 1 1 1\n@ NS ns1\nns1 A 192.0.2.1\n@ MX 10 mx\nsmall A 192.0.2.5\n")
	for i := range 40 {
		fmt.Fprintf(&text, "many A 10.0.%d.%d\n", i/256, i%256)
	}
	for i := range 35 {
		fmt.Fprintf(&text, "mx A 10.1.0.%d\n", i)
	}
	return viewOf(t, "fresh", nil, text.String())
}

func TestASetThatDoesNotFitOverUDPSetsTCAndIsRemovedWhole(t *testing.T) {
	reply := ask(t, truncationView(t), "many.t.test.")
	if !reply.Header.TC || len(reply.Answers) != 0 || reply.Header.Rcode != dns.RcodeNoError {
		t.Errorf("%+v %d answers", reply.Header, len(reply.Answers))
	}
}

func TestTCPHasNoSuchLimit(t *testing.T) {
	reply := ask(t, truncationView(t), "many.t.test.", tcp())
	if reply.Header.TC || len(reply.Answers) != 40 {
		t.Errorf("%+v %d answers", reply.Header, len(reply.Answers))
	}
}

// Nothing above 65 535 octets can be sent on TCP, so a reply that would be larger is cut down like a UDP one.
func TestTCPIsLimitedToWhatItsLengthPrefixCanSay(t *testing.T) {
	raw := resolve(truncationView(t), now, query(t, "many.t.test."), false, 400)
	if len(raw) > 400 {
		t.Fatalf("%d octets", len(raw))
	}
	if reply := decode(t, raw); !reply.Header.TC || len(reply.Answers) != 0 {
		t.Errorf("%+v %d answers", reply.Header, len(reply.Answers))
	}
}

func TestEDNSRaisesTheLimitUpToOurPayload(t *testing.T) {
	view := truncationView(t)
	big := extra(opt(4096, 0, false, nil, dns.Root))
	if reply := ask(t, view, "many.t.test.", big); reply.Header.TC || len(reply.Answers) != 40 {
		t.Errorf("%+v %d answers", reply.Header, len(reply.Answers))
	}
	if raw := Resolve(view, now, query(t, "many.t.test.", big), true); len(raw) > EDNSPayload {
		t.Errorf("%d octets", len(raw))
	}
	if small := ask(t, view, "many.t.test.", extra(opt(100, 0, false, nil, dns.Root))); !small.Header.TC { // below 512 counts as 512
		t.Errorf("%+v", small.Header)
	}
}

func TestOnlyAdditionalDataThatDoesNotFitIsDroppedWithoutTC(t *testing.T) {
	view := truncationView(t)
	if reply := ask(t, view, "t.test.", qtype(dns.TypeMX)); reply.Header.TC || len(reply.Answers) != 1 || len(reply.Additional) != 0 {
		t.Errorf("%+v %d answers %d additional", reply.Header, len(reply.Answers), len(reply.Additional))
	}
	if full := ask(t, view, "t.test.", qtype(dns.TypeMX), tcp()); len(full.Additional) != 35 {
		t.Errorf("%d additional", len(full.Additional))
	}
}

func TestSmallAnswersAreUntouched(t *testing.T) {
	if reply := ask(t, truncationView(t), "small.t.test."); reply.Header.TC || len(reply.Answers) != 1 {
		t.Errorf("%+v %d answers", reply.Header, len(reply.Answers))
	}
}

func TestEveryUDPResponseRespectsTheLimit(t *testing.T) {
	view := truncationView(t)
	for _, c := range []struct {
		name  string
		qtype uint16
	}{{"many.t.test.", dns.TypeA}, {"t.test.", dns.TypeMX}, {"t.test.", TypeANY}, {"nope.t.test.", dns.TypeA}} {
		if wire := Resolve(view, now, query(t, c.name, qtype(c.qtype)), true); len(wire) > 512 {
			t.Errorf("%s %d: %d octets", c.name, c.qtype, len(wire))
		}
	}
}

// --- RegimeTest -------------------------------------------------------------------------------------------------------------------------

var kinds = map[string]struct {
	name  string
	qtype uint16
}{"K1": {"www.example.com.", dns.TypeA}, "K2": {"www.example.com.", dns.TypeMX}, "K3": {"nope.example.com.", dns.TypeA},
	"K4": {"www.other.org.", dns.TypeA}}

type outcome struct {
	rcode uint8
	aa    bool
	ede   int
}

func codes(t *testing.T, view *node.View, kind string) outcome {
	t.Helper()
	k := kinds[kind]
	reply := ask(t, view, k.name, qtype(k.qtype), extra(plainOpt()))
	return outcome{reply.Header.Rcode, reply.Header.AA, edeCode(reply)}
}

func TestStaleAnswersLikeFresh(t *testing.T) {
	fresh, stale := viewOf(t, "fresh", nil, example), viewOf(t, "stale", nil, example)
	for kind := range kinds {
		if a, b := codes(t, stale, kind), codes(t, fresh, kind); a != b {
			t.Errorf("%s: stale %+v, fresh %+v", kind, a, b)
		}
	}
	for kind, want := range map[string]outcome{"K1": {dns.RcodeNoError, true, -1}, "K3": {dns.RcodeNXDomain, true, -1},
		"K4": {dns.RcodeRefused, false, EDENotAuthoritative}} {
		if got := codes(t, stale, kind); got != want {
			t.Errorf("%s: %+v, want %+v", kind, got, want)
		}
	}
}

func TestExpiredIsSERVFAILForHostedNamesAndRefusedForOthers(t *testing.T) {
	view := viewOf(t, "expired", nil, example)
	for _, kind := range []string{"K1", "K2", "K3"} {
		if got := codes(t, view, kind); got != (outcome{dns.RcodeServFail, false, EDEInvalidData}) {
			t.Errorf("%s: %+v", kind, got)
		}
	}
	if got := codes(t, view, "K4"); got != (outcome{dns.RcodeRefused, false, EDENotAuthoritative}) {
		t.Errorf("K4: %+v", got)
	}
	if got := ask(t, view, "www.example.com.").Answers; len(got) != 0 {
		t.Errorf("%v", got)
	}
}

func TestStartingIsSERVFAILForEverythingAZoneQuestionCovers(t *testing.T) {
	view := viewOf(t, "starting", nil, example)
	for kind := range kinds {
		if got := codes(t, view, kind); got != (outcome{dns.RcodeServFail, false, EDENotReady}) {
			t.Errorf("%s: %+v", kind, got)
		}
	}
}

func TestANodeWithoutAnyZoneThatIsStartingAnswersSERVFAIL(t *testing.T) {
	view := &node.View{Zones: map[string]*zone.Zone{}, StaleWindowMs: window, Starting: true}
	if got := ask(t, view, "www.example.com.").Header.Rcode; got != dns.RcodeServFail {
		t.Errorf("rcode %d", got)
	}
}

func TestADivergentZoneIsSERVFAILButOtherZonesAnswer(t *testing.T) {
	view := viewOf(t, "fresh", []string{"example.com."}, example, second)
	if got := codes(t, view, "K1"); got != (outcome{dns.RcodeServFail, false, EDEInvalidData}) {
		t.Errorf("K1: %+v", got)
	}
	if got := codes(t, view, "K4"); got != (outcome{dns.RcodeRefused, false, EDENotAuthoritative}) {
		t.Errorf("K4: %+v", got)
	}
	if got := ask(t, view, "www.second.org.").Header.Rcode; got != dns.RcodeNoError {
		t.Errorf("rcode %d", got)
	}
}

func TestACNAMEIntoADivergentZoneIsNotFollowed(t *testing.T) {
	view := viewOf(t, "fresh", []string{"second.org."}, example, second)
	if got := types(ask(t, view, "other.example.com.").Answers); !slices.Equal(got, []uint16{dns.TypeCNAME}) {
		t.Errorf("%v", got)
	}
}

func TestTheK5RuleHoldsInEveryRegime(t *testing.T) {
	for _, state := range []string{"fresh", "stale", "expired", "starting"} {
		view := viewOf(t, state, nil, example)
		if got := ask(t, view, "www.example.com.", opcode(4)).Header.Rcode; got != dns.RcodeNotImp {
			t.Errorf("%s: opcode 4 rcode %d", state, got)
		}
		if got := ask(t, view, "www.example.com.", qclass(3)).Header.Rcode; got != dns.RcodeRefused {
			t.Errorf("%s: class 3 rcode %d", state, got)
		}
		raw := Resolve(view, now, []byte("\x00\x01\x01\x00\x00\x01\x00\x00\x00\x00\x00\x00\xff"), true)
		if got := decode(t, raw).Header.Rcode; got != dns.RcodeFormErr {
			t.Errorf("%s: rcode %d", state, got)
		}
	}
}

func TestTheRegimeFollowsTheClock(t *testing.T) {
	view := viewOf(t, "fresh", nil, example)
	if got := ask(t, view, "www.example.com.", at(now)).Header.Rcode; got != dns.RcodeNoError {
		t.Errorf("fresh: %d", got)
	}
	if got := ask(t, view, "nope.example.com.", at(now+5000)).Header.Rcode; got != dns.RcodeNXDomain { // stale
		t.Errorf("stale: %d", got)
	}
	if got := ask(t, view, "www.example.com.", at(now+window+5000)).Header.Rcode; got != dns.RcodeServFail { // expired
		t.Errorf("expired: %d", got)
	}
}

// --- only for the port ------------------------------------------------------------------------------------------------------------------

func TestRefusedReadsOnlyTheHeader(t *testing.T) {
	wire := query(t, "www.example.com.", noRD(), opcode(2))
	reply := decode(t, Refused(wire))
	if h := reply.Header; h.ID != 0x1234 || !h.QR || h.Opcode != 2 || h.RD || h.Rcode != dns.RcodeRefused || len(reply.Questions) != 0 {
		t.Errorf("%+v", reply)
	}
	wire[2] |= 0x80
	if Refused(wire) != nil || Refused(make([]byte, 11)) != nil {
		t.Error("answered a response or a short datagram")
	}
}

// The 31 vectors of the DNS conformance plan: the exact bytes the Python resolver gave for example.test.zone.
func TestGoldenDNSVectors(t *testing.T) {
	vectors, err := golden.DNS()
	if err != nil {
		t.Fatal(err)
	}
	text, err := golden.Read(vectors.Zone)
	if err != nil {
		t.Fatal(err)
	}
	z := mustZone(t, string(text))
	view := &node.View{Zones: map[string]*zone.Zone{z.Apex.Key(): z}, FreshUntil: 1 << 62}
	if len(vectors.Vectors) != 31 {
		t.Errorf("%d vectors", len(vectors.Vectors))
	}
	for _, v := range vectors.Vectors {
		got := Resolve(view, 0, v.Query, v.Transport == "udp")
		if (got == nil) != (v.Response == nil) || !bytes.Equal(got, v.Response) {
			t.Errorf("%s (%s): got %x\nwant %x", v.ID, v.Description, got, []byte(v.Response))
		}
	}
}

// FuzzResolve looks for a query that makes the resolver panic or write a response that does not decode.
func FuzzResolve(f *testing.F) {
	f.Add([]byte("\x12\x34\x01\x00\x00\x01\x00\x00\x00\x00\x00\x01\x03www\x07example\x03com\x00\x00\x01\x00\x01"+
		"\x00\x00\x29\x10\x00\x00\x00\x00\x00\x00\x00"), true)
	f.Add([]byte("\xab\xcd\x01\x00\x00\x01\x00\x00\x00\x00\x00\x00\xff"), false)
	f.Fuzz(func(t *testing.T, data []byte, udp bool) {
		view := &node.View{Zones: map[string]*zone.Zone{}, FreshUntil: 1 << 62}
		for _, text := range []string{example, second} {
			z, _ := zone.Load(text, "", 0)
			view.Zones[z.Apex.Key()] = z
		}
		reply := Resolve(view, 0, data, udp)
		if reply == nil {
			return
		}
		m, err := dns.DecodeMessage(reply)
		if err != nil || !m.Header.QR {
			t.Fatalf("%x gave %x: %v", data, reply, err)
		}
		if udp && len(reply) > EDNSPayload {
			t.Fatalf("%d octets over UDP", len(reply))
		}
	})
}
