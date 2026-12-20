package obs

// The tests of tests/test_jsonl_sink.py and tests/test_error_hook.py.

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestEachEventIsOneJSONLineWithItsTime(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.jsonl")
	s, err := NewFile(path)
	if err != nil {
		t.Fatal(err)
	}
	s.clock = func() float64 { return 1234.5 }
	s.Log(map[string]any{"event": "role", "node": "n1", "term": 3})
	s.Close()
	data, _ := os.ReadFile(path)
	if string(data) != `{"event":"role","node":"n1","t":1234.5,"term":3}`+"\n" {
		t.Fatalf("%q", data)
	}
}

func TestAFileThatWouldPassItsLimitIsRotatedOnce(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.jsonl")
	s, _ := NewFile(path)
	s.maxBytes = 200
	for i := 0; i < 10; i++ {
		s.Log(map[string]any{"event": "x", "pad": strings.Repeat("a", 40)})
	}
	s.Close()
	now, _ := os.ReadFile(path)
	old, _ := os.ReadFile(path + ".1")
	if len(now) > 200 || len(old) == 0 || len(old) > 200 || s.Stats()["rotated"] < 1 || s.Stats()["written"] != 10 {
		t.Fatalf("now %d, old %d, %v", len(now), len(old), s.Stats())
	}
}

func TestASinkNeverFailsAndCountsWhatItLost(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.jsonl")
	s, _ := NewFile(path)
	s.Close()
	s.Log(map[string]any{"event": "after the close"})
	s.Log(map[string]any{"event": "a value JSON cannot write", "v": func() {}})
	if s.Stats()["write_errors"] != 2 {
		t.Fatal(s.Stats())
	}
	var stream bytes.Buffer
	st := NewStream(&stream)
	st.Log(map[string]any{"event": "e"})
	var line map[string]any
	if json.Unmarshal(stream.Bytes(), &line) != nil || line["event"] != "e" {
		t.Fatal(stream.String())
	}
	m := NewMemory()
	m.maxRecs = 3
	for i := 0; i < 5; i++ {
		m.Log(map[string]any{"i": i})
	}
	if r := m.Records(); len(r) != 3 || r[0]["i"] != 2 {
		t.Fatal(r)
	}
}

func TestTheReporterWritesAtMostItsBudgetASecondAndSaysHowManyItLeftOut(t *testing.T) {
	m := NewMemory()
	r := NewReporter(m, "n1")
	now := time.Unix(100, 0)
	r.clock = func() time.Time { return now }
	for i := 0; i < BudgetPerSecond+5; i++ {
		r.Report("dns.udp_worker", errors.New("boom"))
	}
	now = now.Add(time.Second)
	r.Report("dns.udp_worker", errors.New("again"))
	records := m.Records()
	reported, suppressed := r.Counts()
	last := records[len(records)-1]
	if len(records) != BudgetPerSecond+1 || reported != BudgetPerSecond+1 || suppressed != 5 || last["left_out"] != 5 || last["where"] != "dns.udp_worker" {
		t.Fatal(len(records), reported, suppressed, last)
	}
	Report(func(string, error) { panic("a hook that panics") }, "x", errors.New("y")) // changes nothing
	Report(nil, "x", errors.New("y"))
}
