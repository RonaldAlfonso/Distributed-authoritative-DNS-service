package zone

// Replays tests/golden/masterfile-cases.jsonl.gz: what masterfile.py did with seeded zone files and single values (most of them damaged on
// purpose, so that the refusals are compared as well as the values). Every case must give the same result here, error texts included.
// See tests/golden/build_masterfile_cases.py.

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/hex"
	"fmt"
	"strconv"
	"testing"

	"p18/internal/canonical"
	"p18/internal/dns"
	"p18/internal/golden"
)

func casesNameJSON(n dns.Name) []any {
	out := []any{}
	for _, label := range n.Labels() {
		out = append(out, hex.EncodeToString(label))
	}
	return out
}

func casesRdataJSON(rd dns.Rdata) []any {
	switch v := rd.(type) {
	case dns.A:
		return []any{"A", hex.EncodeToString(v.Address)}
	case dns.AAAA:
		return []any{"AAAA", hex.EncodeToString(v.Address)}
	case dns.NameData:
		return []any{"NameData", casesNameJSON(v.Name)}
	case dns.MX:
		return []any{"MX", int64(v.Preference), casesNameJSON(v.Exchange)}
	case dns.SOA:
		return []any{"SOA", casesNameJSON(v.Mname), casesNameJSON(v.Rname), int64(v.Serial), int64(v.Refresh), int64(v.Retry),
			int64(v.Expire), int64(v.Minimum)}
	case dns.TXT:
		strs := []any{}
		for _, s := range v.Strings {
			strs = append(strs, hex.EncodeToString(s))
		}
		return []any{"TXT", strs}
	}
	panic(fmt.Sprintf("unexpected rdata %T", rd))
}

// casesOrigin is the origin of a case: null for none, else a name that must parse.
func casesOrigin(c map[string]any) *dns.Name {
	text, ok := c["origin"].(string)
	if !ok {
		return nil
	}
	name, err := dns.ParseName(text)
	if err != nil {
		panic("bad origin in the cases: " + text)
	}
	return &name
}

// replay runs one case and returns what the port gives, in the form the file holds: {"ok": ...} or {"error": ...}.
func replay(c map[string]any) map[string]any {
	text, _ := c["text"].(string)
	switch c["op"] {
	case "load":
		origin, _ := c["origin"].(string)
		z, err := Load(text, origin, uint64(c["version"].(int64)))
		if err != nil {
			return map[string]any{"error": []any{err.Code, err.Detail}}
		}
		rrsets := []any{}
		for _, rs := range z.RRsets() {
			values := []any{}
			for _, rd := range rs.Rdata {
				values = append(values, casesRdataJSON(rd))
			}
			rrsets = append(rrsets, []any{rs.Name.String(), int64(rs.Type), int64(rs.TTL), values})
		}
		sum := z.DigestSum()
		return map[string]any{"ok": map[string]any{"text": Format(z), "sum": hex.EncodeToString(sum[:]), "records": int64(z.RecordCount()),
			"rrsets": rrsets}}
	case "rdata":
		rtype := uint16(c["type"].(int64))
		rd, err := ParseRdataText(rtype, text, casesOrigin(c))
		if err != nil {
			return map[string]any{"error": err.Error()}
		}
		return map[string]any{"ok": []any{casesRdataJSON(rd), FormatRdata(rtype, rd)}}
	case "name":
		name, err := ParseNameText(text, casesOrigin(c))
		if err != nil {
			return map[string]any{"error": err.Error()}
		}
		return map[string]any{"ok": []any{casesNameJSON(name), name.String()}}
	case "time":
		seconds, ok := ParseTime(c["value"])
		if !ok {
			return map[string]any{"ok": nil}
		}
		return map[string]any{"ok": strconv.FormatUint(seconds, 10)}
	case "type":
		rtype, ok := TypeNumber(text)
		if !ok {
			return map[string]any{"ok": nil}
		}
		return map[string]any{"ok": int64(rtype)}
	case "aaaa":
		address, err := hex.DecodeString(c["hex"].(string))
		if err != nil {
			panic(err)
		}
		return map[string]any{"ok": FormatRdata(dns.TypeAAAA, dns.AAAA{Address: address})}
	}
	panic(fmt.Sprintf("unknown case %v", c["op"]))
}

func TestMasterfileCasesFromPython(t *testing.T) {
	data, err := golden.Read("masterfile-cases.jsonl.gz")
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
	for line := 1; scanner.Scan(); line++ {
		value, err := canonical.Parse(scanner.Bytes())
		if err != nil {
			t.Fatalf("line %d: %v", line, err)
		}
		c := value.(map[string]any)
		want := map[string]any{}
		for _, key := range []string{"ok", "error"} {
			if v, ok := c[key]; ok {
				want[key] = v
			}
		}
		got := replay(c)
		counts[c["op"].(string)]++
		if !bytes.Equal(canonical.MustEncode(got), canonical.MustEncode(want)) {
			failures++
			if failures <= 10 {
				t.Errorf("line %d: %s %q\n python: %s\n     go: %s", line, c["op"], c["text"], canonical.MustEncode(want), canonical.MustEncode(got))
			}
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	if failures > 0 {
		t.Fatalf("%d cases differ", failures)
	}
	for _, op := range []string{"load", "rdata", "name", "time", "type", "aaaa"} {
		if counts[op] == 0 {
			t.Errorf("no %s cases", op)
		}
	}
	t.Logf("cases: %v", counts)
}
