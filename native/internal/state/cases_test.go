package state

// Replays tests/golden/core-cases.jsonl.gz: what the Python core did with seeded inputs (names, DNS messages, rdata, operations, runs of
// the state machine and snapshots). Every case must give the same result here. See tests/golden/build_core_cases.py.

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"

	"p18/internal/canonical"
	"p18/internal/dns"
	"p18/internal/golden"
	"p18/internal/ops"
)

func nameJSON(n dns.Name) []any {
	out := []any{}
	for _, label := range n.Labels() {
		out = append(out, hex.EncodeToString(label))
	}
	return out
}

func rdataJSON(rd dns.Rdata) []any {
	switch v := rd.(type) {
	case dns.A:
		return []any{"A", hex.EncodeToString(v.Address)}
	case dns.AAAA:
		return []any{"AAAA", hex.EncodeToString(v.Address)}
	case dns.NameData:
		return []any{"NameData", nameJSON(v.Name)}
	case dns.MX:
		return []any{"MX", int64(v.Preference), nameJSON(v.Exchange)}
	case dns.SOA:
		return []any{"SOA", nameJSON(v.Mname), nameJSON(v.Rname), int64(v.Serial), int64(v.Refresh), int64(v.Retry), int64(v.Expire),
			int64(v.Minimum)}
	case dns.TXT:
		strings := []any{}
		for _, s := range v.Strings {
			strings = append(strings, hex.EncodeToString(s))
		}
		return []any{"TXT", strings}
	case dns.Raw:
		return []any{"Raw", hex.EncodeToString(v.Data)}
	}
	panic("unknown rdata")
}

func messageJSON(m *dns.Message) map[string]any {
	h := m.Header
	records := func(section []dns.ResourceRecord) []any {
		out := []any{}
		for _, r := range section {
			out = append(out, []any{nameJSON(r.Name), int64(r.Type), int64(r.Class), int64(r.TTL), rdataJSON(r.Data)})
		}
		return out
	}
	questions := []any{}
	for _, q := range m.Questions {
		questions = append(questions, []any{nameJSON(q.Name), int64(q.Qtype), int64(q.Qclass)})
	}
	return map[string]any{
		"h": []any{int64(h.ID), h.QR, int64(h.Opcode), h.AA, h.TC, h.RD, h.RA, int64(h.Z), int64(h.Rcode)},
		"q": questions, "an": records(m.Answers), "ns": records(m.Authority), "ar": records(m.Additional),
	}
}

// same compares two JSON values by their canonical bytes.
func same(a, b any) bool { return bytes.Equal(canonical.MustEncode(a), canonical.MustEncode(b)) }

// sameError compares the text of two errors. The one exception is JSON that cannot be parsed at all: Python quotes the message of its
// parser there, which no other parser writes, so only the start, "not JSON", must agree.
func sameError(python string, err error) bool {
	if err == nil {
		return false
	}
	if strings.HasPrefix(python, "not JSON") {
		return strings.HasPrefix(err.Error(), "not JSON")
	}
	return python == err.Error()
}

func outcomeJSON(o *Outcome) any {
	if o == nil {
		return nil
	}
	var version any
	if o.HasVersion {
		version = o.Version
	}
	return []any{o.Accepted, o.Code, version, o.Index, o.Detail, o.Duplicate}
}

// sameOutcome compares outcomes; the detail of an entry whose bytes are not JSON goes through sameError.
func sameOutcome(python any, o *Outcome) bool {
	p, ok := python.([]any)
	if !ok || o == nil {
		return python == nil && o == nil
	}
	mine := outcomeJSON(o).([]any)
	detail, _ := p[4].(string)
	if o.Code == "malformed" && strings.HasPrefix(detail, "not JSON") {
		mine[4] = p[4]
		return same(p, mine) && strings.HasPrefix(o.Detail, "not JSON")
	}
	return same(p, mine)
}

func digestsJSON(ds []ZoneDigest) []any {
	out := []any{}
	for _, d := range ds {
		out = append(out, []any{d.Zone, d.Version, d.Hash})
	}
	return out
}

func sha(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func payload(c map[string]any) []byte {
	if text, ok := c["text"].(string); ok {
		return []byte(text)
	}
	data, _ := hex.DecodeString(c["hex"].(string))
	return data
}

func check(c map[string]any) error {
	pyErr, failed := c["error"].(string)
	switch c["op"] {
	case "name":
		n, err := dns.ParseName(c["text"].(string))
		if failed {
			if !sameError(pyErr, err) {
				return fmt.Errorf("error %q, Go says %v", pyErr, err)
			}
			return nil
		}
		if err != nil || !same(c["ok"], []any{n.String(), nameJSON(n)}) {
			return fmt.Errorf("got %v %v", n, err)
		}
	case "wire":
		data, _ := hex.DecodeString(c["hex"].(string))
		m, err := dns.DecodeMessage(data)
		if failed {
			if !sameError(pyErr, err) {
				return fmt.Errorf("error %q, Go says %v", pyErr, err)
			}
			return nil
		}
		if err != nil || !same(c["ok"], messageJSON(m)) {
			return fmt.Errorf("decoded differently: %v", err)
		}
		for _, way := range []struct {
			field    string
			compress bool
		}{{"compressed", true}, {"plain", false}} {
			want := c[way.field].(map[string]any)
			out, err := dns.EncodeMessage(m, way.compress)
			if e, bad := want["error"].(string); bad {
				if !sameError(e, err) {
					return fmt.Errorf("%s: error %q, Go says %v", way.field, e, err)
				}
				continue
			}
			text := hex.EncodeToString(out)
			if bytes.Equal(out, data) {
				text = "same"
			}
			if err != nil || want["ok"] != text {
				return fmt.Errorf("%s: %v %v", way.field, text, err)
			}
		}
	case "rdata":
		data, _ := hex.DecodeString(c["hex"].(string))
		rtype := uint16(c["type"].(int64))
		rd, err := dns.DecodeRdata(rtype, data)
		if failed {
			if !sameError(pyErr, err) {
				return fmt.Errorf("error %q, Go says %v", pyErr, err)
			}
			return nil
		}
		if err != nil || !same(c["ok"], rdataJSON(rd)) {
			return fmt.Errorf("got %v %v", rd, err)
		}
		if want, ok := c["canonical"].(string); ok && hex.EncodeToString(dns.CanonicalRdata(rtype, rd)) != want {
			return fmt.Errorf("canonical form differs")
		}
	case "op":
		raw, err := canonical.Decode([]byte(c["json"].(string)))
		if err != nil {
			return err
		}
		op, err := ops.FromJSON(raw)
		if failed {
			if !sameError(pyErr, err) {
				return fmt.Errorf("error %q, Go says %v", pyErr, err)
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("refused: %v", err)
		}
		if string(ops.Encode(op)) != c["ok"] || ops.Digest(op) != c["digest"] {
			return fmt.Errorf("normalized to %s", ops.Encode(op))
		}
	case "state":
		s := New(int(c["cap"].(int64)), int(c["max_zones"].(int64)))
		outcomes, digests := c["outcomes"].([]any), c["digests"].([]any)
		for i, e := range c["entries"].([]any) {
			var data []byte
			if text, ok := e.(string); ok {
				data = []byte(text)
			}
			o, err := s.Apply(uint64(i+1), CommandFromBytes(data))
			if err != nil {
				return err
			}
			if !sameOutcome(outcomes[i], o) {
				return fmt.Errorf("entry %d: outcome %v, Go gives %v", i+1, outcomes[i], outcomeJSON(o))
			}
			if !same(digests[i], digestsJSON(s.Digests())) {
				return fmt.Errorf("entry %d: digests %v, Go gives %v", i+1, digests[i], digestsJSON(s.Digests()))
			}
		}
		body := s.SnapshotBody()
		if sha(body) != c["snapshot_sha256"] || int64(len(body)) != c["snapshot_length"] || int64(s.DedupSize()) != c["dedup"] {
			return fmt.Errorf("the snapshot differs: %d octets", len(body))
		}
		back, err := FromSnapshot(body, s.DedupCap(), s.maxZones)
		if err != nil || !bytes.Equal(back.SnapshotBody(), body) || !same(digestsJSON(back.Digests()), digestsJSON(s.Digests())) {
			return fmt.Errorf("the snapshot does not read back: %v", err)
		}
	case "snapshot":
		s, err := FromSnapshot(payload(c), Cap, MaxZones)
		if failed {
			if !sameError(pyErr, err) {
				return fmt.Errorf("error %q, Go says %v", pyErr, err)
			}
			return nil
		}
		if err != nil || sha(s.SnapshotBody()) != c["ok"] {
			return fmt.Errorf("restored differently: %v", err)
		}
	default:
		return fmt.Errorf("unknown case %v", c["op"])
	}
	if failed {
		return fmt.Errorf("Python refused it: %s", pyErr)
	}
	return nil
}

func TestTheCoreGivesWhatPythonGives(t *testing.T) {
	data, err := golden.Read("core-cases.jsonl.gz")
	if err != nil {
		t.Fatal(err)
	}
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(gz)
	scanner.Buffer(make([]byte, 1<<20), 64<<20)
	counts, failures := map[string]int{}, 0
	for line := 1; scanner.Scan(); line++ {
		raw, err := canonical.Parse(scanner.Bytes())
		if err != nil {
			t.Fatalf("line %d: %v", line, err)
		}
		c := raw.(map[string]any)
		counts[c["op"].(string)]++
		if err := check(c); err != nil {
			failures++
			if failures <= 15 {
				text := scanner.Text()
				t.Errorf("line %d (%s): %v\n  case: %.300s", line, c["op"], err, text)
			}
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	if failures > 0 {
		t.Fatalf("%d cases differ", failures)
	}
	if counts["state"] < 30 || counts["wire"] < 1000 || counts["op"] < 1000 || counts["snapshot"] < 100 {
		t.Fatalf("too few cases: %v", counts)
	}
	t.Logf("cases: %v", counts)
}
