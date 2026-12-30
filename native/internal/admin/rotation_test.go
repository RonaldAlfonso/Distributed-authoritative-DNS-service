package admin

// The names of the audit files and the check of the files of one node, against tests/golden/audit-rotation.json (built by
// tests/golden/build_audit_rotation.py from src/p18/core/audit.py).

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	"p18/internal/golden"
)

type rotationCases struct {
	Names  [][2]any
	Checks []struct {
		ID       string
		Segments [][2]any
		Loose    string
		Report   struct {
			Records    int
			Start      uint64
			BrokenFile *string `json:"broken_file"`
			BrokenLine *int    `json:"broken_line"`
			Reason     string
			Torn       bool
		}
	}
}

func readRotationCases(t *testing.T) rotationCases {
	t.Helper()
	data, err := golden.Read("audit-rotation.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases rotationCases
	decoder := json.NewDecoder(strings.NewReader(string(data)))
	decoder.UseNumber() // a seq can be 2^64-1, more than a float64 holds exactly
	if err := decoder.Decode(&cases); err != nil {
		t.Fatal(err)
	}
	return cases
}

func TestGoldenSegmentNames(t *testing.T) {
	cases := readRotationCases(t)
	if len(cases.Names) < 10 {
		t.Fatalf("%d names", len(cases.Names))
	}
	for _, c := range cases.Names {
		name := c[0].(string)
		first, ok := SegmentFirst(name)
		if c[1] == nil {
			if ok {
				t.Errorf("%q: %d, want not an audit file", name, first)
			}
			continue
		}
		want := c[1].(json.Number).String()
		if !ok || want != strconv.FormatUint(first, 10) {
			t.Errorf("%q: %d %v, want %s", name, first, ok, want)
		}
		if SegmentName(first) != name {
			t.Errorf("%d: named %q, want %q", first, SegmentName(first), name)
		}
	}
}

func TestGoldenCheckSegments(t *testing.T) {
	cases := readRotationCases(t)
	if len(cases.Checks) < 15 {
		t.Fatalf("%d checks", len(cases.Checks))
	}
	for _, c := range cases.Checks {
		var segments []Segment
		for _, s := range c.Segments {
			first, err := s[0].(json.Number).Int64()
			if err != nil {
				t.Fatal(err)
			}
			segments = append(segments, Segment{First: uint64(first), Data: []byte(s[1].(string))})
		}
		want := SegmentsReport{Records: c.Report.Records, Start: c.Report.Start, Reason: c.Report.Reason, Torn: c.Report.Torn}
		if c.Report.BrokenFile != nil {
			want.BrokenFile, want.BrokenLine = *c.Report.BrokenFile, *c.Report.BrokenLine
		}
		got := CheckSegments(segments)
		if c.Loose != "" {
			if !strings.HasPrefix(got.Reason, c.Loose) {
				t.Errorf("%s: reason %q, want it to start with %q", c.ID, got.Reason, c.Loose)
			}
			got.Reason, want.Reason = "", ""
		}
		if got != want {
			t.Errorf("%s: %+v, want %+v", c.ID, got, want)
		}
	}
}
