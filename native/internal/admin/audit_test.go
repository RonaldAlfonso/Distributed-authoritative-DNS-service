package admin

// The audit record and its hash chain (C7; DS-03 section 8.5; test plan SEC-10). Translated from tests/test_audit.py, one test for one
// test.

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	"p18/internal/canonical"
)

func auditEntry(number int, changes ...func(*AuditEntry)) AuditEntry {
	e := AuditEntry{
		TimeMs: 1_700_000_000_000 + int64(number), Node: "n0", Remote: "127.0.0.1", Method: "POST", Path: "/v1/ops", Status: 200,
		Outcome: "accepted", Key: ptr("alice-1"), Principal: ptr("alice"), OpID: ptr("r" + strconv.Itoa(number)), Kind: ptr("put_rrset"),
		Zone: ptr("example.com."), Code: ptr("applied"), Version: u64(uint64(number)), Index: u64(uint64(number)),
	}
	for _, change := range changes {
		change(&e)
	}
	return e
}

func record(t testing.TB, e AuditEntry, seq uint64, prev string) []byte {
	t.Helper()
	line, err := EncodeRecord(e, seq, prev)
	if err != nil {
		t.Fatal(err)
	}
	return line
}

// auditChain is count records as a writer leaves them, and their lines.
func auditChain(t testing.TB, count int) ([]byte, [][]byte) {
	t.Helper()
	var lines [][]byte
	prev := ""
	for number := 1; number <= count; number++ {
		line := record(t, auditEntry(number), uint64(number), prev)
		lines = append(lines, line)
		prev = LineHash(line)
	}
	return bytes.Join(lines, nil), lines
}

// editedLine is the same line with fields changed, still in canonical form, as a careful editor would leave it.
func editedLine(t testing.TB, line []byte, fields map[string]any) []byte {
	t.Helper()
	value, err := canonical.Decode(bytes.TrimRight(line, "\n"))
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range fields {
		value.(map[string]any)[k] = v
	}
	return append(canonical.MustEncode(value), '\n')
}

func join(lines ...[]byte) []byte { return bytes.Join(lines, nil) }

func TestARecordIsOneLineOfCanonicalJSONWithTheFieldsOfDS03(t *testing.T) {
	line := record(t, auditEntry(1), 1, "")
	if !bytes.HasSuffix(line, []byte("\n")) || bytes.Count(line, []byte("\n")) != 1 {
		t.Fatalf("%q", line)
	}
	var value map[string]any
	if err := json.Unmarshal(line, &value); err != nil {
		t.Fatal(err)
	}
	request, _ := json.Marshal(value["request"])
	if string(request) != `{"id":"r1","kind":"put_rrset","method":"POST","path":"/v1/ops","zone":"example.com."}` {
		t.Error(string(request))
	}
	if value["seq"] != 1.0 || value["prev"] != nil || value["principal"] != "alice" || value["outcome"] != "accepted" {
		t.Error(value)
	}
	if again := record(t, auditEntry(1), 1, ""); !bytes.Equal(line, again) {
		t.Error("the same record gives the same bytes")
	}
	want := `{"code":"applied","index":1,"key":"alice-1","node":"n0","outcome":"accepted","prev":null,"principal":"alice","remote":"127.0.0.1",` +
		`"request":{"id":"r1","kind":"put_rrset","method":"POST","path":"/v1/ops","zone":"example.com."},"seq":1,"status":200,` +
		`"time_ms":1700000000001,"version":1}` + "\n"
	if string(line) != want {
		t.Errorf("%s", line)
	}
}

func TestARequestWithLineFeedsStillMakesOneLine(t *testing.T) {
	line := record(t, auditEntry(1, func(e *AuditEntry) { e.Path, e.Outcome, e.Status = "/v1/ops\n{\"seq\":9}\n", "refused", 401 }), 1, "")
	if bytes.Count(line, []byte("\n")) != 1 {
		t.Errorf("%q", line)
	}
	if report := CheckChain(line); report.Broken != 0 {
		t.Error(report)
	}
}

func TestALongPathIsCut(t *testing.T) {
	line := record(t, auditEntry(1, func(e *AuditEntry) { e.Path, e.Outcome, e.Status = "/"+strings.Repeat("x", 5000), "refused", 401 }), 1, "")
	var value struct{ Request struct{ Path string } }
	if err := json.Unmarshal(line, &value); err != nil {
		t.Fatal(err)
	}
	if len(value.Request.Path) != MaxAuditPath+3 || !strings.HasSuffix(value.Request.Path, "...") {
		t.Error(value.Request.Path)
	}
	// The length is counted in characters, as Python counts it, and a character is never cut in two.
	line = record(t, auditEntry(1, func(e *AuditEntry) { e.Path = strings.Repeat("\u00e9", MaxAuditPath+1) }), 1, "")
	if err := json.Unmarshal(line, &value); err != nil {
		t.Fatal(err)
	}
	if value.Request.Path != strings.Repeat("\u00e9", MaxAuditPath)+"..." {
		t.Error(value.Request.Path)
	}
	line = record(t, auditEntry(1, func(e *AuditEntry) { e.Path = strings.Repeat("\u00e9", MaxAuditPath) }), 1, "")
	if err := json.Unmarshal(line, &value); err != nil || value.Request.Path != strings.Repeat("\u00e9", MaxAuditPath) {
		t.Error(value.Request.Path, err)
	}
}

func TestAnUnknownOutcomeIsAMistakeOfTheCaller(t *testing.T) {
	_, err := EncodeRecord(auditEntry(1, func(e *AuditEntry) { e.Outcome = "maybe" }), 1, "")
	if err == nil || err.Error() != "unknown outcome 'maybe'" {
		t.Error(err)
	}
	if _, err := EncodeRecord(auditEntry(1, func(e *AuditEntry) { e.Node = "\xff" }), 1, ""); err == nil {
		t.Error("a text that is not UTF-8 is refused")
	}
}

func TestAnUntouchedFileIsWhole(t *testing.T) {
	data, _ := auditChain(t, 5)
	if report := CheckChain(data); report != (AuditReport{Records: 5}) {
		t.Error(report)
	}
	if report := CheckChain(nil); report != (AuditReport{}) {
		t.Error(report)
	}
}

func TestAChangedRecordBreaksTheChainAtTheNextLine(t *testing.T) {
	// SEC-10: someone changes who made record 3.
	_, lines := auditChain(t, 5)
	lines[2] = editedLine(t, lines[2], map[string]any{"principal": "mallory"})
	report := CheckChain(join(lines...))
	if report.Records != 3 || report.Broken != 4 || !strings.Contains(report.Reason, "prev is not the hash of line 3") {
		t.Error(report)
	}
}

func TestAChangedFirstRecordShowsAtLineTwo(t *testing.T) {
	_, lines := auditChain(t, 3)
	lines[0] = editedLine(t, lines[0], map[string]any{"outcome": "rejected"})
	if report := CheckChain(join(lines...)); report.Broken != 2 {
		t.Error(report)
	}
}

func TestARemovedRecordBreaksTheChainWhereItWas(t *testing.T) {
	_, lines := auditChain(t, 5)
	report := CheckChain(join(append(append([][]byte{}, lines[:2]...), lines[3:]...)...))
	if report.Broken != 3 || !strings.Contains(report.Reason, "seq 4 where 3 was due") {
		t.Error(report)
	}
}

func TestAnInsertedOrReorderedRecordBreaksTheChain(t *testing.T) {
	_, lines := auditChain(t, 5)
	if report := CheckChain(join(lines[0], lines[1], lines[3], lines[2], lines[4])); report.Broken != 3 {
		t.Error(report)
	}
	forged := record(t, auditEntry(9, func(e *AuditEntry) { e.Principal = ptr("mallory") }), 3, LineHash(lines[1])) // fits after line 2
	report := CheckChain(join(lines[0], lines[1], forged, lines[2], lines[3], lines[4]))
	if report.Broken != 4 { // but the old line 3 no longer fits after it
		t.Error(report)
	}
}

func TestRecordsRemovedFromTheStartAreSeen(t *testing.T) {
	_, lines := auditChain(t, 5)
	report := CheckChain(join(lines[2:]...))
	if report.Broken != 1 || !strings.Contains(report.Reason, "removed from the start") {
		t.Error(report)
	}
	renumbered := editedLine(t, lines[2], map[string]any{"seq": int64(1)})
	if report := CheckChain(renumbered); !strings.Contains(report.Reason, "first record has a prev") {
		t.Error(report)
	}
	report = CheckChain(join(editedLine(t, lines[0], map[string]any{"seq": true}), lines[1])) // true is 1 in Python, but not a seq
	if report.Broken != 1 || !strings.Contains(report.Reason, "first record has seq True") {
		t.Error(report)
	}
}

func TestALineThatIsNotARecordBreaksTheChain(t *testing.T) {
	_, lines := auditChain(t, 3)
	cases := map[string][]byte{
		"canonical JSON":  []byte("{\"seq\": 2}\n"),
		"fields":          editedLine(t, lines[1], map[string]any{"extra": int64(1)}),
		"request fields":  editedLine(t, lines[1], map[string]any{"request": map[string]any{"method": "GET"}}),
		"unknown outcome": editedLine(t, lines[1], map[string]any{"outcome": "maybe"}),
		"seq":             editedLine(t, lines[1], map[string]any{"seq": true}),
	}
	for words, line := range cases {
		report := CheckChain(join(lines[0], line, lines[2]))
		if report.Broken != 2 || !strings.Contains(report.Reason, words) {
			t.Errorf("%s: %+v", words, report)
		}
	}
}

// The messages are those of Python, word for word, with the values quoted as Python quotes them.
func TestTheReasonsReadAsInPython(t *testing.T) {
	_, lines := auditChain(t, 3)
	for want, line := range map[string][]byte{
		"not a record in canonical JSON: not in canonical form":       []byte("{\"seq\": 2}\n"),
		"not a record: the fields are not those of DS-03 8.5":         []byte("[1]\n"),
		"not a record: the request fields are not those of DS-03 8.5": editedLine(t, lines[1], map[string]any{"request": "GET"}),
		"unknown outcome None":     editedLine(t, lines[1], map[string]any{"outcome": nil}),
		"unknown outcome ['read']": editedLine(t, lines[1], map[string]any{"outcome": []any{"read"}}),
		"seq 'two' where 2 was due: a record was removed or inserted before this one": editedLine(t, lines[1], map[string]any{"seq": "two"}),
		"seq 0 where 2 was due: a record was removed or inserted before this one":     editedLine(t, lines[1], map[string]any{"seq": int64(0)}),
		"prev is not the hash of line 1: that line was changed, or a line was removed or inserted": editedLine(t, lines[1],
			map[string]any{"prev": []any{}}),
	} {
		if report := CheckChain(join(lines[0], line, lines[2])); report.Reason != want || report.Broken != 2 || report.Records != 1 {
			t.Errorf("%q: %+v", want, report)
		}
	}
	if report := CheckChain(editedLine(t, lines[0], map[string]any{"seq": int64(2)})); report.Reason !=
		"the first record has seq 2, not 1: records were removed from the start" {
		t.Error(report)
	}
}

func TestWhatAnUnsignedChainCannotShow(t *testing.T) {
	// The limits written in DS-03 8.5: the end of the file has no witness after it.
	_, lines := auditChain(t, 5)
	if report := CheckChain(join(lines[:3]...)); report.Broken != 0 { // the last two records removed
		t.Error(report)
	}
	last := editedLine(t, lines[4], map[string]any{"principal": "mallory"})
	if report := CheckChain(join(lines[0], lines[1], lines[2], lines[3], last)); report.Broken != 0 {
		t.Error(report)
	}
}

func TestATornLastLineIsReportedApartFromABreak(t *testing.T) {
	data, lines := auditChain(t, 3)
	if report := CheckChain(join(data, lines[0][:20])); report != (AuditReport{Records: 3, Torn: true}) {
		t.Error(report)
	}
}

func TestAWriterGoesOnAfterTheLastWholeRecord(t *testing.T) {
	data, lines := auditChain(t, 4)
	if tail := ReadTail(data); tail != (AuditTail{5, LineHash(lines[3]), len(data)}) {
		t.Error(tail)
	}
	if tail := ReadTail(nil); tail != (AuditTail{1, "", 0}) {
		t.Error(tail)
	}
}

func TestATornLineIsLeftOutSoTheWriterCutsIt(t *testing.T) {
	data, lines := auditChain(t, 2)
	if tail := ReadTail(join(data, []byte(`{"seq":3,"ti`))); tail != (AuditTail{3, LineHash(lines[1]), len(data)}) {
		t.Error(tail)
	}
	if tail := ReadTail(lines[0][:len(lines[0])-1]); tail != (AuditTail{1, "", 0}) { // one record, its line feed never written
		t.Error(tail)
	}
}

func TestRecordsWrittenAfterARestartContinueTheChain(t *testing.T) {
	data, _ := auditChain(t, 3)
	tail := ReadTail(join(data, []byte(`{"torn`)))
	more := join(data[:tail.Size], record(t, auditEntry(4), tail.Seq, tail.Prev))
	if report := CheckChain(more); report.Records != 4 || report.Broken != 0 {
		t.Error(report)
	}
}

func TestADamagedLastLineStillLetsTheNodeGoOn(t *testing.T) {
	data, _ := auditChain(t, 3)
	damaged := join(data, []byte("not a record\n"))
	if tail := ReadTail(damaged); tail.Seq != 5 || tail.Size != len(damaged) { // numbered by its place; the tool reports it
		t.Error(tail)
	}
	if report := CheckChain(damaged); report.Broken != 4 {
		t.Error(report)
	}
}

// A last line whose seq is the largest integer gives a next seq that no record can hold: the writer refuses it, as Python does.
func TestTheNextSeqAfterTheLargestIsRefused(t *testing.T) {
	line := record(t, auditEntry(1), 1<<63-1, "")
	tail := ReadTail(line)
	if tail.Seq != 1<<63 {
		t.Fatal(tail)
	}
	if _, err := EncodeRecord(auditEntry(2), tail.Seq, tail.Prev); err == nil || err.Error() != "$.seq: integer outside the signed 64-bit range" {
		t.Error(err)
	}
}

func FuzzCheckChain(f *testing.F) {
	data, _ := auditChain(f, 3)
	f.Add(data)
	f.Add([]byte("{\"seq\":1}\n\n"))
	f.Fuzz(func(t *testing.T, data []byte) {
		report := CheckChain(data)
		lines := bytes.Count(data, []byte("\n"))
		if report.Records > lines || report.Broken != 0 && report.Broken != report.Records+1 || report.Torn != !bytes.HasSuffix(data, []byte("\n")) &&
			len(data) > 0 {
			t.Fatalf("%q: %+v", data, report)
		}
		tail := ReadTail(data)
		if tail.Size > len(data) || tail.Seq < 1 {
			t.Fatalf("%q: %+v", data, tail)
		}
	})
}
