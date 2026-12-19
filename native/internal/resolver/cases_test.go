package resolver

// Replays tests/golden/resolver-cases.jsonl.gz: the bytes resolver.py answered to seeded queries (clean ones, noisy ones, damaged ones
// and random bytes) asked of views in every regime. Every response must be the same here, byte for byte. See
// tests/golden/build_resolver_cases.py.

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/hex"
	"testing"

	"p18/internal/canonical"
	"p18/internal/dns"
	"p18/internal/golden"
	"p18/internal/node"
	"p18/internal/zone"
)

func casesHex(t *testing.T, value any) []byte {
	t.Helper()
	text, ok := value.(string)
	if !ok {
		return nil // null: no response
	}
	data, err := hex.DecodeString(text)
	if err != nil {
		t.Fatal(err)
	}
	if data == nil {
		data = []byte{}
	}
	return data
}

func TestResolverCasesFromPython(t *testing.T) {
	data, err := golden.Read("resolver-cases.jsonl.gz")
	if err != nil {
		t.Fatal(err)
	}
	reader, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(nil, 1<<24)
	zones := map[string]*zone.Zone{}
	views := map[string]*node.View{}
	counts := map[string]int{}
	failures := 0
	for line := 1; scanner.Scan(); line++ {
		value, err := canonical.Parse(scanner.Bytes())
		if err != nil {
			t.Fatalf("line %d: %v", line, err)
		}
		c := value.(map[string]any)
		op := c["op"].(string)
		counts[op]++
		var got []byte
		switch op {
		case "zone":
			z, zerr := zone.Load(c["text"].(string), "", 0)
			if zerr != nil {
				t.Fatalf("line %d: zone %s: %v", line, c["id"], zerr)
			}
			zones[c["id"].(string)] = z
			continue
		case "view":
			v := &node.View{Zones: map[string]*zone.Zone{}, Divergent: map[string]dns.Name{},
				FreshUntil: float64(c["fresh_until"].(int64)), LastCurrent: float64(c["last_current"].(int64)),
				StaleWindowMs: float64(c["window"].(int64)), Starting: c["starting"].(bool)}
			for _, id := range c["zones"].([]any) {
				z := zones[id.(string)]
				v.Zones[z.Apex.Key()] = z
			}
			for _, text := range c["divergent"].([]any) {
				name, err := dns.ParseName(text.(string))
				if err != nil {
					t.Fatal(err)
				}
				v.Divergent[name.Key()] = name
			}
			views[c["id"].(string)] = v
			continue
		case "resolve":
			got = Resolve(views[c["view"].(string)], float64(c["now"].(int64)), casesHex(t, c["query"]), c["udp"].(bool))
		case "refused":
			got = Refused(casesHex(t, c["query"]))
		default:
			t.Fatalf("line %d: unknown op %s", line, op)
		}
		want := casesHex(t, c["response"])
		if (got == nil) != (want == nil) || !bytes.Equal(got, want) {
			failures++
			if failures <= 10 {
				t.Errorf("line %d: %s of %s\n python: %x\n     go: %x", line, op, c["query"], want, got)
			}
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	if failures > 0 {
		t.Fatalf("%d cases differ", failures)
	}
	if counts["resolve"] < 5000 || counts["refused"] == 0 {
		t.Errorf("cases: %v", counts)
	}
	t.Logf("cases: %v", counts)
}
