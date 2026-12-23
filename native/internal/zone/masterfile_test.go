package zone

// The tests of tests/test_masterfile.py, one for one, and a few for what only the Go port has to get right: the IPv6 parser and writer,
// numbers past 64 bits, and text that is not UTF-8. masterfile_cases_test.go compares the port with Python on generated input.

import (
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"

	"p18/internal/dns"
	"p18/internal/golden"
)

func mustName(t *testing.T, text string) dns.Name {
	t.Helper()
	name, err := dns.ParseName(text)
	if err != nil {
		t.Fatalf("ParseName(%q): %v", text, err)
	}
	return name
}

const head = "$ORIGIN example.com.\n" +
	"$TTL 300\n" +
	"@   IN SOA ns1 admin ( 2024010101 ; serial\n" +
	"                       1h 10m 1d 5m )\n" +
	"    IN NS ns1\n"

func mustLoad(t *testing.T, text, origin string, version uint64) *Zone {
	t.Helper()
	z, err := Load(text, origin, version)
	if err != nil {
		t.Fatalf("Load: %v\n%s", err, text)
	}
	return z
}

func mustFail(t *testing.T, text, origin string) *Error {
	t.Helper()
	z, err := Load(text, origin, 0)
	if z != nil || err == nil {
		t.Fatalf("Load gave a zone, expected an error\n%s", text)
	}
	return err
}

func rdataEqual(a, b []dns.Rdata) bool { return slices.EqualFunc(a, b, dns.RdataEqual) }

func rrset(t *testing.T, z *Zone, name string, rtype uint16) *RRset {
	t.Helper()
	rs := z.RRset(mustName(t, name), rtype)
	if rs == nil {
		t.Fatalf("no %s type %d", name, rtype)
	}
	return rs
}

func a(octets ...byte) dns.Rdata { return dns.A{Address: octets} }

// --- LoadTest ---------------------------------------------------------------------------------------------------------------------------

func TestSOAOverSeveralLinesWithCommentsAndUnits(t *testing.T) {
	z := mustLoad(t, head, "", 0)
	if !z.Apex.Equal(mustName(t, "example.com.")) {
		t.Fatalf("apex %s", z.Apex)
	}
	want := dns.SOA{Mname: mustName(t, "ns1.example.com."), Rname: mustName(t, "admin.example.com."), Serial: 2024010101, Refresh: 3600,
		Retry: 600, Expire: 86400, Minimum: 300}
	if !dns.RdataEqual(z.SOA().Rdata[0], want) || z.SOA().TTL != 300 || z.Version != 0 {
		t.Fatalf("SOA %+v ttl %d version %d", z.SOA().Rdata[0], z.SOA().TTL, z.Version)
	}
}

func TestRelativeNamesAtSignAndBlankOwner(t *testing.T) {
	z := mustLoad(t, head+
		"www        A     192.0.2.1\n"+
		"           A     192.0.2.2\n"+
		"           AAAA  2001:db8::1\n"+
		"alias      CNAME www\n"+
		"@          MX    10 mail\n"+
		"mail.example.com. A 192.0.2.9\n", "", 0)
	if got := rrset(t, z, "www.example.com.", dns.TypeA).Rdata; !rdataEqual(got, []dns.Rdata{a(192, 0, 2, 1), a(192, 0, 2, 2)}) {
		t.Errorf("www A %v", got)
	}
	if got := rrset(t, z, "www.example.com.", dns.TypeAAAA).Rdata[0].(dns.AAAA).Address[:2]; got[0] != 0x20 || got[1] != 0x01 {
		t.Errorf("www AAAA %x", got)
	}
	cname := []dns.Rdata{dns.NameData{Name: mustName(t, "www.example.com.")}}
	if got := rrset(t, z, "alias.example.com.", dns.TypeCNAME).Rdata; !rdataEqual(got, cname) {
		t.Errorf("alias CNAME %v", got)
	}
	mx := []dns.Rdata{dns.MX{Preference: 10, Exchange: mustName(t, "mail.example.com.")}}
	if got := rrset(t, z, "example.com.", dns.TypeMX).Rdata; !rdataEqual(got, mx) {
		t.Errorf("MX %v", got)
	}
	rrset(t, z, "mail.example.com.", dns.TypeA)
}

func TestOriginDirectiveChangesTheOrigin(t *testing.T) {
	z := mustLoad(t, head+"$ORIGIN sub.example.com.\nhost A 192.0.2.5\n$ORIGIN example.com.\nbox A 192.0.2.6\n", "", 0)
	rrset(t, z, "host.sub.example.com.", dns.TypeA)
	rrset(t, z, "box.example.com.", dns.TypeA)
}

func TestOriginArgumentAndApexFromTheSOA(t *testing.T) {
	z := mustLoad(t, "@ 300 IN SOA ns1 admin 1 1 1 1 1\n@ 300 IN NS ns1\nwww 300 IN A 192.0.2.1\n", "example.net.", 12)
	if !z.Apex.Equal(mustName(t, "example.net.")) || z.Version != 12 {
		t.Fatalf("apex %s version %d", z.Apex, z.Version)
	}
	rrset(t, z, "www.example.net.", dns.TypeA)
}

func TestTTLAndClassInEitherOrderAndUnits(t *testing.T) {
	z := mustLoad(t, head+"a 1h IN A 192.0.2.1\nb IN 2d A 192.0.2.2\nc 1w1d A 192.0.2.3\nd 0 A 192.0.2.4\ne IN A 192.0.2.5\n", "", 0)
	for name, want := range map[string]uint32{"a": 3600, "b": 172800, "c": 691200, "d": 0, "e": 300} {
		if got := rrset(t, z, name+".example.com.", dns.TypeA).TTL; got != want {
			t.Errorf("%s: TTL %d, want %d", name, got, want)
		}
	}
}

func TestOmittedTTLUsesTheLastOneWhenThereIsNoTTLDirective(t *testing.T) {
	z := mustLoad(t, "$ORIGIN example.com.\n@ 600 IN SOA ns1 admin 1 1 1 1 1\n@ IN NS ns1\nwww A 192.0.2.1\n", "", 0)
	if got := rrset(t, z, "www.example.com.", dns.TypeA).TTL; got != 600 {
		t.Fatalf("TTL %d", got)
	}
}

func TestTXTStringsQuotesEscapesAndCommentCharacters(t *testing.T) {
	z := mustLoad(t, head+`t1 TXT "v=spf1 -all" "second ; not a comment"
t2 TXT bare
t3 TXT "say \"hi\" \\ done" "tab\009end" ""
t4 TXT "(not a paren)"
`, "", 0)
	cases := map[string][]string{
		"t1": {"v=spf1 -all", "second ; not a comment"},
		"t2": {"bare"},
		"t3": {`say "hi" \ done`, "tab\tend", ""},
		"t4": {"(not a paren)"},
	}
	for name, want := range cases {
		var got []string
		for _, s := range rrset(t, z, name+".example.com.", dns.TypeTXT).Rdata[0].(dns.TXT).Strings {
			got = append(got, string(s))
		}
		if !slices.Equal(got, want) {
			t.Errorf("%s: %q, want %q", name, got, want)
		}
	}
}

func TestCaseIsKeptAndLookupIgnoresIt(t *testing.T) {
	z := mustLoad(t, head+"WwW A 192.0.2.1\n", "", 0)
	if got := rrset(t, z, "www.example.com.", dns.TypeA).Name.String(); got != "WwW.example.com." {
		t.Fatalf("name %s", got)
	}
}

func TestDuplicateValuesMergeAndTypesShareAnOwner(t *testing.T) {
	z := mustLoad(t, head+"www A 192.0.2.1\nwww A 192.0.2.1\nwww TXT hello\n", "", 0)
	if n := len(rrset(t, z, "www.example.com.", dns.TypeA).Rdata); n != 1 {
		t.Errorf("%d values", n)
	}
	var types []uint16
	for _, rs := range z.RRsetsAt(mustName(t, "www.example.com.")) {
		types = append(types, rs.Type)
	}
	slices.Sort(types)
	if !slices.Equal(types, []uint16{dns.TypeA, dns.TypeTXT}) {
		t.Errorf("types %v", types)
	}
}

func TestLowerCaseKeywordsBlankLinesAndCRLF(t *testing.T) {
	z := mustLoad(t, strings.ReplaceAll(head, "\n", "\r\n")+"\r\n\r\nwww in a 192.0.2.1\r\n", "", 0)
	rrset(t, z, "www.example.com.", dns.TypeA)
}

func TestEscapedNames(t *testing.T) {
	z := mustLoad(t, head+`a\.b A 192.0.2.1`+"\n"+`sp\032ace A 192.0.2.2`+"\n", "", 0)
	if got := string(rrset(t, z, `a\.b.example.com.`, dns.TypeA).Name.Labels()[0]); got != "a.b" {
		t.Errorf("label %q", got)
	}
	if got := string(rrset(t, z, `sp\032ace.example.com.`, dns.TypeA).Name.Labels()[0]); got != "sp ace" {
		t.Errorf("label %q", got)
	}
}

func TestEmptyNonTerminalFromADeepName(t *testing.T) {
	z := mustLoad(t, head+"a.b.c A 192.0.2.1\n", "", 0)
	if !z.NameExists(mustName(t, "b.c.example.com.")) {
		t.Fatal("b.c.example.com. does not exist")
	}
}

func TestRoundTripThroughFormat(t *testing.T) {
	z := mustLoad(t, head+`www A 192.0.2.1
www A 192.0.2.2
v6 300 AAAA 2001:db8::1
alias CNAME www
@ MX 10 mail
@ MX 20 mail2.example.net.
t TXT "a b" "quote\" and \\ and \010 newline"
Mixed.Case 60 A 192.0.2.7
`, "", 0)
	again := mustLoad(t, Format(z), "", z.Version)
	if !again.Apex.Equal(z.Apex) || again.RecordCount() != z.RecordCount() {
		t.Fatalf("apex %s, %d records", again.Apex, again.RecordCount())
	}
	for _, rs := range z.RRsets() {
		twin := again.RRset(rs.Name, rs.Type)
		if twin == nil || twin.TTL != rs.TTL || !rdataEqual(twin.Rdata, rs.Rdata) || twin.Name.String() != rs.Name.String() {
			t.Errorf("%s type %d did not come back", rs.Name, rs.Type)
		}
	}
	if Format(again) != Format(z) {
		t.Errorf("the text changed:\n%s\n%s", Format(z), Format(again))
	}
}

// Two replicas that hold the same version may have reached it by a different path (the log or a snapshot): they must give the same text.
func TestTheTextDoesNotDependOnTheOrderTheZoneWasBuiltIn(t *testing.T) {
	lines := []string{"www A 192.0.2.1", "b.www AAAA 2001:db8::1", "mail A 192.0.2.9", `www TXT "x"`, "alias CNAME www", "a.b.c A 192.0.2.3"}
	forward := Format(mustLoad(t, head+strings.Join(lines, "\n")+"\n", "", 0))
	slices.Reverse(lines)
	backward := Format(mustLoad(t, head+strings.Join(lines, "\n")+"\n", "", 0))
	if forward != backward {
		t.Fatalf("different texts:\n%s\n%s", forward, backward)
	}
	if got := strings.Fields(strings.Split(forward, "\n")[1])[3]; got != "SOA" {
		t.Fatalf("second line has %s", got)
	}
}

func TestFormatPutsTheSOAFirst(t *testing.T) {
	lines := strings.Split(Format(mustLoad(t, head+"www A 192.0.2.1\n", "", 0)), "\n")
	if lines[0] != "$ORIGIN example.com." || !strings.Contains(lines[1], " SOA ") {
		t.Fatalf("%q", lines[:2])
	}
}

// --- RejectTest -------------------------------------------------------------------------------------------------------------------------

func check(t *testing.T, text, code string, line int, origin string) *Error {
	t.Helper()
	err := mustFail(t, text, origin)
	if err.Code != code {
		t.Errorf("code %s, want %s (%v)", err.Code, code, err)
	}
	if line > 0 && !strings.Contains(err.Detail, "line "+strconv.Itoa(line)) {
		t.Errorf("%q does not name line %d", err.Detail, line)
	}
	return err
}

func TestZoneRulesFromR15(t *testing.T) {
	check(t, head+"www CNAME other\nwww A 192.0.2.1\n", "cname_conflict", 0, "")
	check(t, head+"@ CNAME other\n", "apex_cname", 0, "")
	check(t, head+"sub NS ns.sub\n", "ns_below_apex", 0, "")
	check(t, head+"*.wild A 192.0.2.1\n", "wildcard_name", 0, "")
	check(t, head+"a.other.org. A 192.0.2.1\n", "name_outside_zone", 0, "")
	check(t, "$ORIGIN example.com.\n$TTL 60\n@ NS ns1\n", "soa_invalid", 0, "")
	check(t, "$ORIGIN example.com.\n$TTL 60\n@ SOA ns1 admin 1 1 1 1 1\n", "last_apex_ns", 0, "")
	check(t, head+"other.example.com. SOA ns1 admin 1 1 1 1 1\n", "soa_invalid", 0, "")
}

func TestRecordsOfOneSetMustShareATTL(t *testing.T) {
	err := check(t, head+"www 60 A 192.0.2.1\nwww 120 A 192.0.2.2\n", "ttl_mismatch", 6, "")
	if !strings.Contains(err.Detail, "line 6 gave 60") {
		t.Errorf("%q", err.Detail)
	}
}

func TestTTLProblems(t *testing.T) {
	check(t, "$ORIGIN example.com.\n@ SOA ns1 admin 1 1 1 1 1\n", "missing_ttl", 2, "")
	check(t, head+"www 2147483648 A 192.0.2.1\n", "invalid_ttl", 6, "")
	check(t, "$TTL 2147483648\n", "invalid_ttl", 1, "")
}

func TestUnsupportedContent(t *testing.T) {
	check(t, head+"x PTR y\n", "invalid_rdata", 6, "")
	check(t, head+"x LOC 1 2 3\n", "invalid_rdata", 6, "")
	check(t, head+"x CH A 192.0.2.1\n", "invalid_rdata", 6, "")
	check(t, head+"$INCLUDE other.zone\n", "parse_error", 6, "")
	check(t, head+"$GENERATE 1-3 h$ A 192.0.2.$\n", "parse_error", 6, "")
}

func TestBadSyntaxCarriesTheLineNumber(t *testing.T) {
	cases := []struct{ tail, expected string }{
		{"x A 192.0.2.256\n", "bad IPv4"},
		{"x A 192.0.2\n", "bad IPv4"},
		{"x A 192.0.2.01x\n", "bad IPv4"},
		{"x AAAA 2001:db8::g\n", "bad IPv6"},
		{"x AAAA fe80::1%eth0\n", "bad IPv6"},
		{"x A\n", "needs 1 fields"},
		{"x MX ten mail\n", "bad MX preference"},
		{"x MX 70000 mail\n", "bad MX preference"},
		{"x TXT\n", "at least one string"},
		{"x TXT \"open\n", "unterminated"},
		{"x TXT bad\\9\n", `bad \DDD`},
		{"x (A 192.0.2.1\n", "unclosed"},
		{"x A 192.0.2.1 )\n", "unmatched"},
		{"x\n", "without a type"},
		{"x 60\n", "without a type"},
		{"$TTL\n", "$TTL needs"},
		{"$ORIGIN\n", "$ORIGIN needs"},
		{"x A 192.0.2.1 extra\n", "needs 1 fields"},
	}
	for _, c := range cases {
		t.Run(c.tail, func(t *testing.T) {
			err := check(t, head+c.tail, "parse_error", 6, "")
			if !strings.Contains(err.Detail, c.expected) {
				t.Errorf("%q does not say %q", err.Detail, c.expected)
			}
		})
	}
}

func TestOwnerAndOriginProblems(t *testing.T) {
	check(t, "  A 192.0.2.1\n", "parse_error", 1, "")
	check(t, "@ 60 SOA ns1 admin 1 1 1 1 1\n", "no_origin", 1, "")
	check(t, "www 60 A 192.0.2.1\n", "no_origin", 1, "")
	check(t, head, "parse_error", 0, "bad..name")
	check(t, head+strings.Repeat("a", 64)+" A 192.0.2.1\n", "parse_error", 6, "")
}

func TestEmptyAndCommentOnlyText(t *testing.T) {
	check(t, "", "soa_invalid", 0, "")
	check(t, "; nothing here\n\n   \n", "soa_invalid", 0, "")
}

func TestAFailureReturnsNoZone(t *testing.T) {
	z, err := Load(head+"x PTR y\n", "", 0)
	if z != nil || err == nil {
		t.Fatalf("zone %v, error %v", z, err)
	}
}

// --- TextFormHelpersTest: the pieces the administrative interface uses to read and write one name or one value as text ---------------

var helperOrigin = func() *dns.Name { n, _ := dns.ParseName("example.com."); return &n }()

func mustRdata(t *testing.T, rtype uint16, text string) dns.Rdata {
	t.Helper()
	rd, err := ParseRdataText(rtype, text, helperOrigin)
	if err != nil {
		t.Fatalf("ParseRdataText(%d, %q): %v", rtype, text, err)
	}
	return rd
}

func TestTypesByMnemonicInAnyCase(t *testing.T) {
	var numbers []uint16
	for _, m := range []string{"A", "aaaa", "Ns", "CNAME", "soa", "MX", "txt"} {
		n, ok := TypeNumber(m)
		if !ok {
			t.Fatalf("TypeNumber(%q)", m)
		}
		numbers = append(numbers, n)
	}
	if !slices.Equal(numbers, []uint16{1, 28, 2, 5, 6, 15, 16}) {
		t.Errorf("numbers %v", numbers)
	}
	var names []string
	for _, n := range numbers {
		name, _ := TypeName(n)
		names = append(names, name)
	}
	if !slices.Equal(names, []string{"A", "AAAA", "NS", "CNAME", "SOA", "MX", "TXT"}) {
		t.Errorf("names %v", names)
	}
	for _, bad := range []string{"PTR", "", "ANY"} {
		if _, ok := TypeNumber(bad); ok {
			t.Errorf("TypeNumber(%q) is a type", bad)
		}
	}
	if _, ok := TypeName(12); ok {
		t.Error("TypeName(12) is a name")
	}
}

func TestTimes(t *testing.T) {
	var got []uint64
	for _, v := range []any{int64(0), int64(300), "300", "1h", "1h30m", "1w"} {
		s, ok := ParseTime(v)
		if !ok {
			t.Fatalf("ParseTime(%v)", v)
		}
		got = append(got, s)
	}
	if !slices.Equal(got, []uint64{0, 300, 300, 3600, 5400, 604800}) {
		t.Errorf("%v", got)
	}
	for _, bad := range []any{int64(-1), true, false, 1.5, "soon", "", nil, []any{}, "1x"} {
		if _, ok := ParseTime(bad); ok {
			t.Errorf("ParseTime(%#v) is a time", bad)
		}
	}
}

func TestNamesRelativeToTheOrigin(t *testing.T) {
	for _, c := range [][2]string{{"www", "www.example.com."}, {"@", "example.com."}, {"a.b.org.", "a.b.org."}, {".", "."},
		{`a\.b`, `a\.b.example.com.`}} {
		name, err := ParseNameText(c[0], helperOrigin)
		if err != nil || name.String() != c[1] {
			t.Errorf("ParseNameText(%q) = %s, %v", c[0], name, err)
		}
	}
	for _, bad := range []string{"a..b", ""} {
		if _, err := ParseNameText(bad, helperOrigin); err == nil {
			t.Errorf("ParseNameText(%q) took it", bad)
		}
	}
	if _, err := ParseNameText("www", nil); err == nil {
		t.Error("a relative name needs an origin")
	}
}

func TestRdataAsTextRoundTripsWithFormatRdata(t *testing.T) {
	cases := map[uint16][]string{
		1: {"192.0.2.1"}, 28: {"2001:db8::1", "::1"}, 2: {"ns1.example.com."}, 5: {"www.example.com."}, 15: {"10 mail.example.com."},
		16: {`"hello"`, `"a b" "c;d" "e\"f"`}, 6: {"ns1.example.com. h.example.com. 1 3600 600 86400 120"},
	}
	for rtype, texts := range cases {
		for _, text := range texts {
			value := mustRdata(t, rtype, text)
			if again := mustRdata(t, rtype, FormatRdata(rtype, value)); !dns.RdataEqual(again, value) {
				t.Errorf("%d %q came back as %v", rtype, text, again)
			}
		}
	}
}

func TestRelativeNamesInsideRdataUseTheOrigin(t *testing.T) {
	if got := FormatRdata(15, mustRdata(t, 15, "10 mail")); got != "10 mail.example.com." {
		t.Errorf("%q", got)
	}
	if got := FormatRdata(2, mustRdata(t, 2, "ns1")); got != "ns1.example.com." {
		t.Errorf("%q", got)
	}
}

func TestRdataThatIsNotOneValueIsRefused(t *testing.T) {
	cases := []struct {
		rtype uint16
		text  string
	}{{1, "10.0.0"}, {1, "10.0.0.1 10.0.0.2"}, {1, ""}, {1, "10.0.0.1\n10.0.0.2"}, {15, "x mail"}, {16, ""}, {28, "fe80::1%eth0"},
		{6, "ns1 h 1"}}
	for _, c := range cases {
		if rd, err := ParseRdataText(c.rtype, c.text, helperOrigin); rd != nil || err == nil || err.Error() == "" {
			t.Errorf("ParseRdataText(%d, %q) = %v, %v", c.rtype, c.text, rd, err)
		}
	}
}

// --- NameTextRoundTripTest --------------------------------------------------------------------------------------------------------------
// The text of a name is what the interface and the zone files carry, so reading it back must give the same name, even with the
// characters that mean something in a master file (; ( ) " @ $).

func TestNamesWithSpecialCharactersRoundTripThroughTheTextOfRdata(t *testing.T) {
	rng := rand.New(rand.NewPCG(5, 5))
	origin, _ := dns.ParseName("example.test.")
	alphabet := []byte("ab;()\"@$\\. \t\x00\x7f\xffAZ*-_")
	checked := 0
	for range 3000 {
		labels := make([][]byte, 1+rng.IntN(3))
		for i := range labels {
			labels[i] = make([]byte, 1+rng.IntN(5))
			for j := range labels[i] {
				labels[i][j] = alphabet[rng.IntN(len(alphabet))]
			}
		}
		name, err := dns.MakeName(labels)
		if err != nil {
			continue
		}
		for _, c := range []struct {
			rtype uint16
			rd    dns.Rdata
		}{{dns.TypeCNAME, dns.NameData{Name: name}}, {dns.TypeMX, dns.MX{Preference: 5, Exchange: name}}} {
			text := FormatRdata(c.rtype, c.rd)
			back, err := ParseRdataText(c.rtype, text, &origin)
			if err != nil || !dns.RdataEqual(back, c.rd) {
				t.Fatalf("%q came back as %v, %v", text, back, err)
			}
			checked++
		}
	}
	if checked <= 4000 {
		t.Fatalf("only %d checked", checked)
	}
}

func TestAZoneWithSuchANameIsWrittenAndReadBack(t *testing.T) {
	z := mustLoad(t, `$ORIGIN example.test.
$TTL 60
@ SOA ns1 admin 1 1 1 1 1
@ NS ns1
ns1 A 192.0.2.1
weird\;one CNAME target\(x\)
target\(x\) A 192.0.2.2
`, "", 0)
	if again := mustLoad(t, Format(z), "", 0); again.DigestSum() != z.DigestSum() {
		t.Fatal("the digest changed")
	}
}

// --- only for the port ------------------------------------------------------------------------------------------------------------------

func TestTheGoldenZoneLoads(t *testing.T) {
	text, err := golden.Read("example.test.zone")
	if err != nil {
		t.Fatal(err)
	}
	z := mustLoad(t, string(text), "", 0)
	if again := mustLoad(t, Format(z), "", 0); again.DigestSum() != z.DigestSum() {
		t.Fatal("the digest changed")
	}
}

func TestIPv6AsPythonReadsAndWritesIt(t *testing.T) {
	good := map[string]string{
		"::":                       "::",
		"::1":                      "::1",
		"1::":                      "1::",
		"2001:DB8::1":              "2001:db8::1",
		"2001:0db8:0:0:0:0:0:1":    "2001:db8::1",
		"1:0:0:2:0:0:0:3":          "1:0:0:2::3",
		"1:0:0:2:0:0:3:4":          "1::2:0:0:3:4", // a tie: the first run
		"1:2:3:4:5:6:7:8":          "1:2:3:4:5:6:7:8",
		"1:0:3:4:5:6:7:8":          "1:0:3:4:5:6:7:8",  // one zero hextet stays
		"::ffff:192.0.2.1":         "::ffff:192.0.2.1", // IPv4-mapped: RFC 5952 section 5
		"::ffff:c000:201":          "::ffff:192.0.2.1",
		"0:0:0:0:0:ffff:ffff:ffff": "::ffff:255.255.255.255",
		"::ffff:0:0":               "::ffff:0.0.0.0",
		"::1.2.3.4":                "::102:304", // not mapped
		"::ffff:0:1.2.3.4":         "::ffff:0:102:304",
		"::fffe:1.2.3.4":           "::fffe:102:304",
		"1::ffff:1.2.3.4":          "1::ffff:102:304",
		"1:2:3:4:5:6:192.0.2.1":    "1:2:3:4:5:6:c000:201",
		"::1:2:3:4:5:6:7":          "0:1:2:3:4:5:6:7",
		"1:2:3:4:5:6:7::":          "1:2:3:4:5:6:7:0",
		"0:0:0:0:0:0:0:0":          "::",
		"fFfF:0:0:0:0:0:0:0":       "ffff::",
		"0000:0000:0000:0000::1":   "::1",
		"::0.0.0.0":                "::",
		"1:2:3:4:5:6:255.255.0.0":  "1:2:3:4:5:6:ffff:0",
	}
	for text, want := range good {
		rd, err := ParseRdataText(dns.TypeAAAA, text, nil)
		if err != nil {
			t.Errorf("%q: %v", text, err)
			continue
		}
		if got := FormatRdata(dns.TypeAAAA, rd); got != want {
			t.Errorf("%q written as %q, want %q", text, got, want)
		}
	}
	for _, bad := range []string{"", ":", "::::", "1:2", "1::2::3", ":1::2", "1::2:", "1:2:3:4:5:6:7:8:9", "1:2:3:4:5:6:7", "12345::",
		"::g", "::+1", "::-1", "::0x1", "::1_0", "1:2:3:4:5:6:7::8", "::1.2.3", "::1.2.3.04", "::256.0.0.0", "1.2.3.4", "::1.2.3.4:5",
		"fe80::1%eth0", "::1/64", " ::1"} {
		if rd, err := ParseRdataText(dns.TypeAAAA, `"`+bad+`"`, nil); err == nil {
			t.Errorf("%q read as %v", bad, rd)
		}
	}
}

func TestNumbersPast64BitsAreTooLarge(t *testing.T) {
	check(t, head+"x 99999999999999999999 A 192.0.2.1\n", "invalid_ttl", 6, "")
	check(t, head+"x 99999999999999999999w A 192.0.2.1\n", "invalid_ttl", 6, "")
	check(t, head+"$TTL 18446744073709551616\n", "invalid_ttl", 6, "")
	check(t, head+"x MX 99999999999999999999 mail\n", "parse_error", 6, "")
	check(t, head+"x 999999999999999999999 A 192.0.2.1\n", "invalid_rdata", 6, "") // 21 digits: not a time, so it is the type
	if s, ok := ParseTime("99999999999999999999w"); !ok || s != saturated {
		t.Errorf("ParseTime gave %d, %v", s, ok)
	}
}

func TestTimesWithUnitsTakeASCIIDigitsOnly(t *testing.T) {
	arabicThree := string(rune(0x0663))
	if _, ok := ParseTime(arabicThree + "h"); ok {
		t.Error("an Arabic-Indic digit was read as a number")
	}
}

func TestTextThatIsNotUTF8IsRefusedAtItsLine(t *testing.T) {
	err := check(t, head+"x TXT \"\xff\"\n", "parse_error", 6, "")
	if !strings.Contains(err.Detail, "UTF-8") {
		t.Errorf("%q", err.Detail)
	}
}

// FuzzLoad looks for text that makes the reader panic, and for a zone that Format writes in a way Load reads differently.
func FuzzLoad(f *testing.F) {
	f.Add(head + "www A 192.0.2.1\nv6 AAAA ::ffff:1.2.3.4\nt TXT \"a\\\"b\" \\255\n")
	f.Add(head + "x (MX 10\n mail) ; c\n  IN 1h CNAME a\\.b\n")
	f.Add("$ORIGIN .\n$TTL 1\n@ SOA @ @ 1 1 1 1 1\n@ NS a\n")
	f.Fuzz(func(t *testing.T, text string) {
		for _, rtype := range []uint16{dns.TypeA, dns.TypeAAAA, dns.TypeNS, dns.TypeMX, dns.TypeSOA, dns.TypeTXT} {
			if rd, err := ParseRdataText(rtype, text, helperOrigin); err == nil {
				if again, err := ParseRdataText(rtype, FormatRdata(rtype, rd), helperOrigin); err != nil || !dns.RdataEqual(again, rd) {
					t.Fatalf("type %d: %q came back as %v, %v", rtype, FormatRdata(rtype, rd), again, err)
				}
			}
		}
		z, err := Load(text, "example.com.", 0)
		if err != nil {
			return
		}
		again, err := Load(Format(z), "", 0)
		if err != nil || again.DigestSum() != z.DigestSum() {
			t.Fatalf("the written zone came back as %v\n%s", err, Format(z))
		}
	})
}
