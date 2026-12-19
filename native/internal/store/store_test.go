package store

// What the traces cannot show: the fixed bytes of tests/test_store.py, a length above the limit, and the order of the calls that change
// files, which decides what a crash in the middle of a call leaves.

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math/rand"
	"reflect"
	"testing"

	"p18/internal/memfs"
	"p18/internal/ports"
	"p18/internal/raft"
)

func TestTheFixedBytesOfThePythonTests(t *testing.T) {
	for payload, want := range map[string]string{"": "000000002144df1c", `{"i":1,"t":1}`: "0000000dc06ed9437b2269223a312c2274223a317d"} {
		got, _ := EncodeRecord([]byte(payload))
		if hex.EncodeToString(got) != want {
			t.Fatalf("record of %q: %x", payload, got)
		}
	}
	noop, _ := EncodeEntry(5, raft.Entry{Term: 2})
	op, _ := EncodeEntry(7, raft.Entry{Term: 2, Command: []byte(`{"at":1,"id":"x","op":{},"p":"admin"}`)})
	if string(noop) != `{"i":5,"k":"noop","t":2}` || string(op) != `{"at":1,"i":7,"id":"x","k":"op","op":{},"p":"admin","t":2}` {
		t.Fatalf("%s %s", noop, op)
	}
}

func TestALengthAboveTheLimitIsDamageInTheMiddle(t *testing.T) {
	good, _ := EncodeRecord([]byte(`{"i":1,"t":1}`))
	big := make([]byte, MaxPayload+1)
	bad := binary.BigEndian.AppendUint32(nil, MaxPayload+1)
	bad = binary.BigEndian.AppendUint32(bad, crcOf(bad, big)) // a good CRC: only the limit refuses it
	data := append(append(append([]byte{}, good...), bad...), big...)
	data = append(data, good...)
	if scan := ReadRecords(data); len(scan.Records) != 1 || scan.Tail != Damaged {
		t.Fatalf("%d records, tail %v", len(scan.Records), scan.Tail)
	}
	if _, err := EncodeRecord(make([]byte, MaxPayload+1)); err == nil || err.Code != "too_large" {
		t.Fatal(err)
	}
}

// recorder is a FileStore that writes down the calls that change files.
type recorder struct {
	*memfs.Files
	calls []string
}

func (r *recorder) note(name, path string)          { r.calls = append(r.calls, name+" "+path) }
func (r *recorder) Append(p string, d []byte) error { r.note("append", p); return r.Files.Append(p, d) }
func (r *recorder) Flush(p string) error            { r.note("flush", p); return r.Files.Flush(p) }
func (r *recorder) Remove(p string) error           { r.note("remove", p); return r.Files.Remove(p) }
func (r *recorder) Truncate(p string, n int64) error {
	r.note("truncate", p)
	return r.Files.Truncate(p, n)
}

func ops(count int, first uint64) []raft.Entry {
	out := make([]raft.Entry, count)
	for k := range out {
		out[k] = raft.Entry{Term: 1, Command: []byte(fmt.Sprintf(`{"c":%d}`, first+uint64(k)))}
	}
	return out
}

func openOn(t *testing.T, files ports.FileStore) *Store {
	t.Helper()
	r, err := Recover(files, Meta{Node: "n1", Group: "g1"}, 100, false)
	if err != nil {
		t.Fatal(err)
	}
	return r.Store
}

func TestLaterSegmentsAreRemovedFromTheLastOneBackwards(t *testing.T) {
	rec := &recorder{Files: memfs.New()}
	s := openOn(t, rec)
	s.SaveHardState(1, "")
	s.ReplaceLogSuffix(1, ops(10, 1))
	rec.calls = nil
	s.ReplaceLogSuffix(2, nil)
	want := []string{"remove " + SegmentPath(10), "remove " + SegmentPath(7), "remove " + SegmentPath(4), "truncate " + SegmentPath(1),
		"flush " + SegmentPath(1)}
	if !reflect.DeepEqual(rec.calls, want) {
		t.Fatal(rec.calls)
	}
}

func TestASegmentIsFlushedBeforeTheNextOneIsWritten(t *testing.T) {
	rec := &recorder{Files: memfs.New()}
	s := openOn(t, rec)
	s.SaveHardState(1, "")
	s.ReplaceLogSuffix(1, ops(10, 1))
	rec.calls = nil
	s.ReplaceLogSuffix(11, ops(5, 11))
	a, b := SegmentPath(10), SegmentPath(13)
	want := []string{"append " + a, "append " + a, "flush " + a, "append " + b, "append " + b, "append " + b, "flush " + b}
	if !reflect.DeepEqual(rec.calls, want) {
		t.Fatal(rec.calls)
	}
}

// Random calls like the ones Raft makes, a power cut after each one, and a reopen: nothing a call returned is lost.
func TestNothingACallReturnedIsLostInACrash(t *testing.T) {
	for seed := int64(0); seed < 20; seed++ {
		rng := rand.New(rand.NewSource(seed))
		files := memfs.New()
		s := openOn(t, files)
		s.SaveHardState(1, "")
		term, vote := uint64(1), ""
		var log []raft.Entry
		for step := 0; step < 150; step++ {
			if rng.Float64() < 0.2 {
				term += uint64(rng.Intn(2))
				vote = []string{"", "n1", "n2"}[rng.Intn(3)]
				if err := s.SaveHardState(term, vote); err != nil {
					t.Fatal(err)
				}
			} else {
				start := uint64(max(1, len(log)-6) + rng.Intn(len(log)+2-max(1, len(log)-6)))
				fresh := make([]raft.Entry, rng.Intn(6))
				for k := range fresh {
					fresh[k] = raft.Entry{Term: term, Command: []byte(fmt.Sprintf(`{"c":%d}`, step*10+k))}
				}
				if err := s.ReplaceLogSuffix(start, fresh); err != nil {
					t.Fatal(err)
				}
				log = append(append([]raft.Entry{}, log[:start-1]...), fresh...)
			}
			files.Crash(nil)
			r, err := Recover(files, Meta{Node: "n1", Group: "g1"}, 100, false)
			if err != nil {
				t.Fatal(err)
			}
			s = r.Store
			if r.Restored.Term != term || r.Restored.VotedFor != vote || !sameLog(r.Restored.Log, log) {
				t.Fatalf("seed %d step %d: read back term %d vote %q and %d entries", seed, step, r.Restored.Term, r.Restored.VotedFor,
					len(r.Restored.Log))
			}
		}
	}
}

func sameLog(a, b []raft.Entry) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !a[i].Equal(b[i]) {
			return false
		}
	}
	return true
}
