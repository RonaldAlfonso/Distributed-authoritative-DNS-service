package store

// Replays tests/golden/store-traces.jsonl.gz: runs of the Python store with crashes, damaged files and recoveries, and damaged copies of
// the files read as each format. Every step must give the same result and leave the same bytes in every file. See
// tests/golden/build_store_traces.py.

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"testing"

	"p18/internal/canonical"
	"p18/internal/golden"
	"p18/internal/memfs"
	"p18/internal/raft"
)

func short(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])[:16]
}

func filesOf(f *memfs.Files) map[string]any {
	out := map[string]any{}
	paths, _ := f.List("")
	for _, p := range paths {
		data, _, _ := f.Read(p)
		out[p] = short(data)
	}
	return out
}

func entryJSON(e raft.Entry) []any {
	if e.Command == nil {
		return []any{e.Term, nil}
	}
	return []any{e.Term, string(e.Command)}
}

func entriesOf(raw []any) []raft.Entry {
	out := []raft.Entry{}
	for _, r := range raw {
		pair := r.([]any)
		e := raft.Entry{Term: uint64(pair[0].(int64))}
		if text, ok := pair[1].(string); ok {
			e.Command = []byte(text)
		}
		out = append(out, e)
	}
	return out
}

func orNil[T any](v T, ok bool) any {
	if !ok {
		return nil
	}
	return v
}

func recoveredJSON(r *Recovered, err error) (map[string]any, error) {
	if err != nil {
		var serr *Error
		if !errors.As(err, &serr) {
			return nil, err
		}
		return map[string]any{"error": []any{serr.Code, serr.Detail}}, nil
	}
	log := []any{}
	for _, e := range r.Restored.Log {
		log = append(log, entryJSON(e))
	}
	var snap any
	if r.Snapshot != nil {
		snap = []any{r.Snapshot.Index, r.Snapshot.Term, string(r.Snapshot.State)}
	}
	m := r.Store.Meta()
	notes := []any{}
	for _, n := range r.Notes {
		notes = append(notes, n)
	}
	return map[string]any{
		"term": r.Restored.Term, "vote": orNil(r.Restored.VotedFor, r.Restored.VotedFor != ""), "log": log, "applied": r.Restored.Applied,
		"base": r.Restored.Base, "base_term": orNil(r.Restored.BaseTerm, r.Restored.HasBaseTerm), "snapshot": snap,
		"last_current_ms": orNil(r.LastCurrentMs, r.HasLastCurrentMs), "notes": notes, "meta": []any{m.Node, m.Group, m.Joining, m.BootMs},
	}, nil
}

func same(a, b any) bool { return bytes.Equal(canonical.MustEncode(a), canonical.MustEncode(b)) }

// sameError compares error texts. Text that is not JSON at all is described by each parser in its own words: only the start, "not JSON",
// must agree there.
func sameError(python string, err error) bool {
	if err == nil {
		return false
	}
	if i := strings.Index(python, "not JSON"); i >= 0 {
		return strings.HasPrefix(err.Error(), python[:i+len("not JSON")])
	}
	return python == err.Error()
}

func replayRun(run map[string]any) error {
	files := memfs.New()
	segmentSize := run["segment_size"].(int64)
	var s *Store
	for n, raw := range run["steps"].([]any) {
		step := raw.(map[string]any)
		var err error
		var returned any
		switch step["do"] {
		case "recover":
			meta := Meta{Node: step["node"].(string), Group: step["group"].(string)}
			r, rerr := Recover(files, meta, segmentSize, step["joining"].(bool))
			got, ferr := recoveredJSON(r, rerr)
			if ferr != nil {
				return fmt.Errorf("step %d: %v", n, ferr)
			}
			want := step["result"].(map[string]any)
			if e, bad := want["error"].([]any); bad && strings.Contains(e[1].(string), "not JSON") {
				if g, _ := got["error"].([]any); g == nil || g[0] != e[0] || !sameError(e[1].(string), errors.New(g[1].(string))) {
					return fmt.Errorf("step %d: recover gave %v, Python %v", n, got, want)
				}
			} else if !same(got, want) {
				return fmt.Errorf("step %d: recover gave\n  %s\nPython\n  %s", n, canonical.MustEncode(got), canonical.MustEncode(want))
			}
			s = nil
			if rerr == nil {
				s = r.Store
			}
		case "hard":
			vote, _ := step["vote"].(string)
			err = s.SaveHardState(uint64(step["term"].(int64)), vote)
		case "suffix":
			from := step["from"].(int64)
			err = s.ReplaceLogSuffix(uint64(from), entriesOf(step["entries"].([]any)))
		case "snapshot":
			err = s.SaveSnapshot(Snapshot{uint64(step["index"].(int64)), uint64(step["term"].(int64)), []byte(step["state"].(string))})
		case "install":
			err = s.InstallSnapshot(Snapshot{uint64(step["index"].(int64)), uint64(step["term"].(int64)), []byte(step["state"].(string))})
		case "compact":
			var removed int
			removed, err = s.Compact(uint64(step["keep_from"].(int64)))
			returned = int64(removed)
		case "hint":
			err = s.SaveHint(Hint{uint64(step["last_current_ms"].(int64)), uint64(step["commit"].(int64))})
		case "meta":
			err = s.UpdateMeta(step["joining"].(bool), uint64(step["boot"].(int64)))
		case "crash":
			kept := step["keep"].(map[string]any)
			files.Crash(func(path string, pending int) int {
				if k, ok := kept[path].(int64); ok {
					return int(k)
				}
				return 0
			})
		case "damage":
			if set, ok := step["set"].(map[string]any); ok {
				var data []byte
				if h, ok := set["hex"].(string); ok {
					data, _ = hex.DecodeString(h)
					if data == nil {
						data = []byte{}
					}
				}
				files.Set(set["path"].(string), data)
			}
		case "wipe":
			files = memfs.New()
		default:
			return fmt.Errorf("step %d: unknown step %v", n, step["do"])
		}
		if want, failed := step["error"].(string); failed {
			if !sameError(want, err) {
				return fmt.Errorf("step %d (%s): Python refused with %q, Go says %v", n, step["do"], want, err)
			}
		} else if err != nil {
			return fmt.Errorf("step %d (%s): %v", n, step["do"], err)
		}
		if want, ok := step["returned"]; ok && !same(want, returned) {
			return fmt.Errorf("step %d (%s): returned %v, Python %v", n, step["do"], returned, want)
		}
		if got := filesOf(files); !same(got, step["files"]) {
			return fmt.Errorf("step %d (%s): files\n  %v\nPython\n  %v", n, step["do"], got, step["files"])
		}
	}
	return nil
}

func checkDecode(c map[string]any) error {
	data, _ := hex.DecodeString(c["hex"].(string))
	scan := ReadRecords(data)
	records := []any{}
	for _, r := range scan.Records {
		records = append(records, []any{r.Offset, short(r.Payload)})
	}
	if !same(records, c["records"]) || scan.End != c["end"].(int64) || scan.Tail.String() != c["tail"] {
		return fmt.Errorf("records %v end %d tail %s", records, scan.End, scan.Tail)
	}
	path := c["path"].(string)
	switch {
	case strings.HasPrefix(path, "log/"):
		got := []any{}
		for _, r := range scan.Records {
			index, e, err := DecodeEntry(r.Payload)
			if err != nil {
				got = append(got, []any{err.Code, err.Detail})
			} else {
				got = append(got, []any{index, entryJSON(e)})
			}
		}
		for i, want := range c["entries"].([]any) {
			w := want.([]any)
			if detail, ok := w[1].(string); ok && strings.Contains(detail, "not JSON") {
				g := got[i].([]any)
				if g[0] != w[0] || !sameError(detail, errors.New(g[1].(string))) {
					return fmt.Errorf("entry %d: %v, Python %v", i, g, w)
				}
				got[i] = want
			}
		}
		if !same(got, c["entries"]) {
			return fmt.Errorf("entries %v, Python %v", got, c["entries"])
		}
	case strings.HasPrefix(path, "snapshots/"):
		snap, err := DecodeSnapshot(data)
		var got any = []any{snap.Index, snap.Term, string(snap.State)}
		if err != nil {
			got = []any{err.Code, err.Detail}
			if w := c["snapshot"].([]any); strings.Contains(fmt.Sprint(w[1]), "not JSON") && sameError(w[1].(string), err) {
				got = w
			}
		}
		if !same(got, c["snapshot"]) {
			return fmt.Errorf("snapshot %v, Python %v", got, c["snapshot"])
		}
	case path == MetaPath:
		m, err := DecodeMeta(data)
		var got any = []any{m.Node, m.Group, m.Joining, m.BootMs}
		if err != nil {
			got = []any{err.Code, err.Detail}
		}
		if !same(got, c["meta"]) {
			return fmt.Errorf("meta %v, Python %v", got, c["meta"])
		}
	case path == HintPath:
		var got any
		if h := DecodeHint(data, true); h != nil {
			got = []any{h.LastCurrentMs, h.Commit}
		}
		if !same(got, c["hint"]) {
			return fmt.Errorf("hint %v, Python %v", got, c["hint"])
		}
	}
	return nil
}

func TestTheStoreDoesWhatThePythonStoreDid(t *testing.T) {
	data, err := golden.Read("store-traces.jsonl.gz")
	if err != nil {
		t.Fatal(err)
	}
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(gz)
	scanner.Buffer(make([]byte, 1<<20), 64<<20)
	runs, decodes, failures := 0, 0, 0
	for line := 1; scanner.Scan(); line++ {
		raw, err := canonical.Parse(scanner.Bytes())
		if err != nil {
			t.Fatal(err)
		}
		c := raw.(map[string]any)
		if c["op"] == "run" {
			runs++
			err = replayRun(c)
		} else {
			decodes++
			err = checkDecode(c)
		}
		if err != nil {
			failures++
			if failures <= 10 {
				t.Errorf("line %d (%s): %v", line, c["op"], err)
			}
		}
	}
	if failures > 0 {
		t.Fatalf("%d lines differ", failures)
	}
	if runs < 30 || decodes < 1000 {
		t.Fatalf("too few cases: %d runs, %d decodes", runs, decodes)
	}
	t.Logf("%d runs, %d decode cases", runs, decodes)
}
