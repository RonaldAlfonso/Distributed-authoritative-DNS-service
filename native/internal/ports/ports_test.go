package ports

import "testing"

// The same cases as the path rule of src/p18/ports/filestore.py.
func TestIsValidPath(t *testing.T) {
	good := []string{"hardstate", "log/00000000000000000001.seg", "snap/a.tmp"}
	bad := []string{"", "/abs", "a//b", "a/", "./a", "a/../b", "..", "a\x00b"}
	for _, p := range good {
		if !IsValidPath(p) {
			t.Errorf("%q should be valid", p)
		}
	}
	for _, p := range bad {
		if IsValidPath(p) {
			t.Errorf("%q should be refused", p)
		}
	}
}

var _ Sink = NullSink{}
