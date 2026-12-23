package admin

// Replays tests/golden/admin-cases.jsonl.gz: what admin.py, auth.py, audit.py and httpwire.py did with seeded inputs (most of them
// damaged on purpose, so that the refusals are compared as well as the values). Every case must give the same result here, error texts
// included, except where a case is loose: then the error must start with the prefix it gives, at the same stage. See
// tests/golden/build_admin_cases.py.

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/hex"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"testing"

	"p18/internal/canonical"
	"p18/internal/golden"
	"p18/internal/ops"
	"p18/internal/zone"
)

func caseHex(c map[string]any, field string) []byte {
	data, err := hex.DecodeString(c[field].(string))
	if err != nil {
		panic(err)
	}
	return data
}

func caseText(value any) *string {
	if text, ok := value.(string); ok {
		return &text
	}
	return nil
}

func caseCount(value any) *uint64 {
	text, ok := value.(string)
	if !ok {
		return nil
	}
	n, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		panic(err)
	}
	return &n
}

func caseHeaders(value any) [][2]string {
	var out [][2]string
	for _, pair := range value.([]any) {
		p := pair.([]any)
		out = append(out, [2]string{p[0].(string), p[1].(string)})
	}
	return out
}

func orNull(text string) any {
	if text == "" {
		return nil
	}
	return text
}

func headersJSON(h Headers) []any {
	out := []any{}
	for _, pair := range h.Items() {
		out = append(out, []any{pair[0], pair[1]})
	}
	return out
}

func lengthJSON(n int64, ok bool) any {
	if !ok {
		return nil
	}
	return n
}

func keysJSON(keys *Keys) map[string]any {
	out := []any{}
	for _, id := range keys.KeyIDs() {
		key, _ := keys.Lookup(id)
		grants := []any{}
		for _, grant := range key.Identity.Grants {
			zoneText := EveryZone
			if !grant.Every {
				zoneText = grant.Zone.String()
			}
			allow := []string{}
			for permission := range grant.Allow {
				allow = append(allow, permission)
			}
			sort.Strings(allow)
			grants = append(grants, []any{zoneText, allow})
		}
		out = append(out, []any{id, hex.EncodeToString(key.Secret), key.Identity.Principal, grants})
	}
	return map[string]any{"keys": out, "text": keys.String()}
}

// replayCase runs one case and returns what the port gives, in the form the file holds: {"ok": ...} or {"error": ...}.
func replayCase(t testing.TB, c map[string]any, keyFiles map[string]*Keys) map[string]any {
	switch c["op"] {
	case "request":
		value, err := ReadRequestJSON([]byte(c["body"].(string)))
		if err != nil {
			return map[string]any{"error": []any{"json", err.Error()}}
		}
		request, err := ParseRequest(value)
		if err != nil {
			return map[string]any{"error": []any{"request", err.Error()}}
		}
		permission, apex := Required(request.Op)
		return map[string]any{"ok": map[string]any{"id": request.OpID, "op": OperationText(request.Op), "encoded": string(ops.Encode(request.Op)),
			"required": []any{permission, apex.String()}}}
	case "keys":
		keys, err := ReadKeys([]byte(c["text"].(string)))
		if err != nil {
			return map[string]any{"error": err.Error()}
		}
		return map[string]any{"ok": keysJSON(keys)}
	case "auth":
		text := c["keys"].(string)
		keys, ok := keyFiles[text]
		if !ok {
			var err error
			if keys, err = ReadKeys([]byte(text)); err != nil {
				t.Fatal(err)
			}
			keyFiles[text] = keys
		}
		request := Signed{Method: c["method"].(string), Target: c["target"].(string), KeyID: caseText(c["key"]), Time: caseText(c["time"]),
			Signature: caseText(c["signature"]), Body: caseHex(c, "body")}
		verdict := Authenticate(keys, request, float64(c["now_ms"].(int64))/1000, int(c["max_body"].(int64)))
		var principal any
		if verdict.Identity != nil {
			principal = verdict.Identity.Principal
		}
		return map[string]any{"ok": []any{orNull(verdict.Code), verdict.Reason, orNull(verdict.KeyID), principal, orNull(verdict.Signature)}}
	case "request_head":
		head, problem := ParseRequestHead(caseHex(c, "hex"))
		if problem != nil {
			return map[string]any{"error": []any{problem.Status, problem.Reason}}
		}
		return map[string]any{"ok": []any{head.Method, head.Target, head.Version, headersJSON(head.Headers), lengthJSON(head.ContentLength())}}
	case "response_head":
		head, problem := ParseResponseHead(caseHex(c, "hex"))
		if problem != nil {
			return map[string]any{"error": []any{problem.Status, problem.Reason}}
		}
		return map[string]any{"ok": []any{head.Status, head.Reason, headersJSON(head.Headers), lengthJSON(head.ContentLength())}}
	case "encode_response":
		data := EncodeResponse(int(c["status"].(int64)), caseHeaders(c["headers"]), caseHex(c, "body"))
		return map[string]any{"ok": hex.EncodeToString(data)}
	case "encode_request":
		data := EncodeRequest(c["method"].(string), c["target"].(string), c["host"].(string), caseHeaders(c["headers"]), caseHex(c, "body"))
		return map[string]any{"ok": hex.EncodeToString(data)}
	case "record":
		e := c["entry"].(map[string]any)
		entry := AuditEntry{
			TimeMs: e["time_ms"].(int64), Node: e["node"].(string), Remote: e["remote"].(string), Method: e["method"].(string),
			Path: e["path"].(string), Status: int(e["status"].(int64)), Outcome: e["outcome"].(string), Key: caseText(e["key"]),
			Principal: caseText(e["principal"]), OpID: caseText(e["op_id"]), Kind: caseText(e["kind"]), Zone: caseText(e["zone"]),
			Code: caseText(e["code"]), Version: caseCount(e["version"]), Index: caseCount(e["index"]),
		}
		prev, _ := c["prev"].(string)
		line, err := EncodeRecord(entry, *caseCount(c["seq"]), prev)
		if err != nil {
			return map[string]any{"error": err.Error()}
		}
		return map[string]any{"ok": string(line)}
	case "audit":
		data := caseHex(c, "hex")
		report, tail := CheckChain(data), ReadTail(data)
		var broken any
		if report.Broken != 0 {
			broken = report.Broken
		}
		return map[string]any{"ok": map[string]any{"chain": []any{report.Records, broken, report.Reason, report.Torn},
			"tail": []any{strconv.FormatUint(tail.Seq, 10), orNull(tail.Prev), tail.Size}}}
	case "zone":
		z, err := zone.Load(c["text"].(string), "", uint64(c["version"].(int64)))
		if err != nil {
			t.Fatalf("%s: %v", c["text"], err)
		}
		return map[string]any{"ok": ZoneJSON(z, c["regime"].(string))}
	}
	panic(fmt.Sprintf("unknown case %v", c["op"]))
}

// looseMatch is whether got matches want for a loose case: the same stage (and, for an audit file, every other field), with an error
// text that starts with the prefix.
func looseMatch(c map[string]any, want, got map[string]any) bool {
	prefix := c["loose"].(string)
	switch c["op"] {
	case "request":
		w, wok := want["error"].([]any)
		g, gok := got["error"].([]any)
		return wok && gok && w[0] == g[0] && strings.HasPrefix(g[1].(string), prefix)
	case "keys":
		g, ok := got["error"].(string)
		return ok && strings.HasPrefix(g, prefix)
	case "audit":
		w, g := want["ok"].(map[string]any), got["ok"].(map[string]any)
		wc, gc := w["chain"].([]any), g["chain"].([]any)
		if !strings.HasPrefix(gc[2].(string), prefix) {
			return false
		}
		wc, gc = append([]any{}, wc...), append([]any{}, gc...)
		wc[2], gc[2] = nil, nil
		return bytes.Equal(canonical.MustEncode(map[string]any{"chain": wc, "tail": w["tail"]}),
			canonical.MustEncode(map[string]any{"chain": gc, "tail": g["tail"]}))
	}
	return false
}

func TestAdminCasesFromPython(t *testing.T) {
	data, err := golden.Read("admin-cases.jsonl.gz")
	if err != nil {
		t.Fatal(err)
	}
	reader, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(nil, 1<<24)
	counts, keyFiles := map[string]int{}, map[string]*Keys{}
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
		got := replayCase(t, c, keyFiles)
		counts[c["op"].(string)]++
		same := bytes.Equal(canonical.MustEncode(got), canonical.MustEncode(want))
		if _, loose := c["loose"]; loose && !same {
			same = looseMatch(c, want, got)
		}
		if !same {
			failures++
			if failures <= 10 {
				t.Errorf("line %d: %s\n python: %s\n     go: %s", line, c["op"], canonical.MustEncode(want), canonical.MustEncode(got))
			}
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	if failures > 0 {
		t.Fatalf("%d cases differ", failures)
	}
	for _, op := range []string{"request", "keys", "auth", "request_head", "response_head", "encode_response", "encode_request", "record",
		"audit", "zone"} {
		if counts[op] == 0 {
			t.Errorf("no %s cases", op)
		}
	}
	t.Logf("cases: %v", counts)
}
