package adminhttp

// The audit file cut in segments (DS-03 8.5). Port of the writer part of tests/test_audit_rotation.py, and the replay of the runs of
// tests/golden/audit-rotation.json: the same records, sizes and reopenings must leave the same bytes in the same files as the Python writer.

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"

	"p18/internal/admin"
	"p18/internal/fsstore"
	"p18/internal/golden"
	"p18/internal/memfs"
	"p18/internal/ports"
)

// rotLine is longer than every record of these tests; rotMax holds three of them, so every file holds three records.
var (
	rotLine = func() int64 {
		line, _ := admin.EncodeRecord(readEntry(10), 10, "abababababababababababababababababababababababababababababababab")
		return int64(len(line))
	}()
	rotMax = 3*rotLine + rotLine/4
)

func openSized(t testing.TB, files ports.FileStore, maxBytes int64, keep int) *AuditLog {
	t.Helper()
	log, err := OpenAuditLogSized(files, "n0", nil, maxBytes, keep)
	if err != nil {
		t.Fatal(err)
	}
	return log
}

func writeReads(t testing.TB, log *AuditLog, start, count int) {
	t.Helper()
	for number := start; number < start+count; number++ {
		if seq := mustWrite(t, log, readEntry(int64(number)), false); seq != uint64(number) {
			t.Fatalf("record %d got seq %d", number, seq)
		}
	}
}

func auditFiles(t testing.TB, files ports.FileStore) []string {
	t.Helper()
	names, err := files.List(AuditPath)
	if err != nil {
		t.Fatal(err)
	}
	return names
}

func segmentsOf(t testing.TB, files ports.FileStore) []admin.Segment {
	t.Helper()
	var out []admin.Segment
	for _, name := range auditFiles(t, files) {
		if first, ok := admin.SegmentFirst(name); ok {
			data, _, err := files.Read(name)
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, admin.Segment{First: first, Data: data})
		}
	}
	return out
}

func wantSegments(t testing.TB, files ports.FileStore, want admin.SegmentsReport) {
	t.Helper()
	if got := admin.CheckSegments(segmentsOf(t, files)); got != want {
		t.Fatalf("check: %+v, want %+v", got, want)
	}
}

func wantFiles(t testing.TB, files ports.FileStore, want ...string) {
	t.Helper()
	if got := auditFiles(t, files); !slices.Equal(got, want) {
		t.Fatalf("files %v, want %v", got, want)
	}
}

func TestRotationARecordThatWouldPassTheSizeStartsANewFileAndTheChainGoesOn(t *testing.T) {
	files := memfs.New()
	writeReads(t, openSized(t, files, rotMax, 3), 1, 7)
	wantFiles(t, files, "audit.log", "audit.log.4", "audit.log.7")
	for _, segment := range segmentsOf(t, files) {
		if int64(len(segment.Data)) > rotMax {
			t.Fatalf("file %d holds %d bytes, more than %d", segment.First, len(segment.Data), rotMax)
		}
	}
	wantSegments(t, files, admin.SegmentsReport{Records: 7, Start: 1})
}

func TestRotationOneRecordLargerThanTheSizeHasAFileOfItsOwn(t *testing.T) {
	files := memfs.New()
	writeReads(t, openSized(t, files, rotLine/2, 8), 1, 3)
	wantFiles(t, files, "audit.log", "audit.log.2", "audit.log.3")
}

func TestRotationTheOldestFilesBeyondKeepAreRemoved(t *testing.T) {
	files := memfs.New()
	writeReads(t, openSized(t, files, rotMax, 3), 1, 13)
	wantFiles(t, files, "audit.log.10", "audit.log.13", "audit.log.7")
	wantSegments(t, files, admin.SegmentsReport{Records: 7, Start: 7})
}

func TestRotationAReopenedNodeGoesOnInItsNewestFile(t *testing.T) {
	files := memfs.New()
	writeReads(t, openSized(t, files, rotMax, 3), 1, 5)
	writeReads(t, openSized(t, files, rotMax, 3), 6, 4)
	wantFiles(t, files, "audit.log", "audit.log.4", "audit.log.7")
	wantSegments(t, files, admin.SegmentsReport{Records: 9, Start: 1})
}

func TestRotationATornLineInTheNewestFileIsCutAndSaid(t *testing.T) {
	files := memfs.New()
	writeReads(t, openSized(t, files, rotMax, 3), 1, 5)
	whole, _, _ := files.Read("audit.log.4")
	_ = files.Append("audit.log.4", []byte(`{"torn`))
	again := openSized(t, files, rotMax, 3)
	if want := []string{fmt.Sprintf("cut a torn last line off audit.log.4 at offset %d", len(whole))}; !slices.Equal(again.Notes(), want) {
		t.Fatalf("notes %q, want %q", again.Notes(), want)
	}
	writeReads(t, again, 6, 1)
	wantSegments(t, files, admin.SegmentsReport{Records: 6, Start: 1})
}

func TestRotationANewFileWithNothingWholeInItTakesTheChainFromTheFileBefore(t *testing.T) {
	for _, crumbs := range []string{`{"seq":4,"to`, ""} { // a crash in the first record of a new file, or before it
		files := memfs.New()
		writeReads(t, openSized(t, files, rotMax, 3), 1, 3)
		_ = files.Append("audit.log.4", []byte(crumbs))
		writeReads(t, openSized(t, files, rotMax, 3), 4, 2)
		wantSegments(t, files, admin.SegmentsReport{Records: 5, Start: 1})
	}
}

func TestRotationTheFileLeftIsFlushedAndSoIsTheFirstRecordOfTheNewOne(t *testing.T) {
	files := newCalls()
	writeReads(t, openSized(t, files, rotMax, 3), 1, 4)
	if want := []string{"append", "append", "append", "flush", "append", "flush"}; !slices.Equal(files.log, want) {
		t.Fatalf("calls %v, want %v", files.log, want)
	}
	files.Crash(nil)
	wantSegments(t, files, admin.SegmentsReport{Records: 4, Start: 1})
}

func TestRotationTheBoundsMustMakeSense(t *testing.T) {
	for _, bounds := range [][2]int64{{0, 3}, {rotMax, 1}} {
		if _, err := OpenAuditLogSized(memfs.New(), "n0", nil, bounds[0], int(bounds[1])); err == nil {
			t.Errorf("max %d keep %d: opened", bounds[0], bounds[1])
		}
	}
}

func TestRotationOnARealDisk(t *testing.T) {
	root := t.TempDir()
	open := func() *fsstore.Store {
		store, err := fsstore.Open(root)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		return store
	}
	writeReads(t, openSized(t, open(), rotMax, 3), 1, 8)
	again := open()
	writeReads(t, openSized(t, again, rotMax, 3), 9, 3)
	wantFiles(t, again, "audit.log.10", "audit.log.4", "audit.log.7")
	wantSegments(t, again, admin.SegmentsReport{Records: 8, Start: 4})
}

// --- a failure at each step of a change of file -------------------------------------------------------------------------------------

func threeWritten(t *testing.T) (*calls, *AuditLog) {
	files := newCalls()
	log := openSized(t, files, rotMax, 3)
	writeReads(t, log, 1, 3)
	return files, log
}

func goesOn(t *testing.T, files ports.FileStore, log *AuditLog, start, count int) {
	t.Helper()
	writeReads(t, log, start, count)
	wantSegments(t, files, admin.SegmentsReport{Records: start + count - 1, Start: 1})
}

func TestRotationTheFlushOfTheFileLeftFails(t *testing.T) {
	files, log := threeWritten(t)
	files.failFlush = true
	if _, err := log.Write(readEntry(4), false); err == nil {
		t.Fatal("the write went through")
	}
	wantFiles(t, files, "audit.log") // the new file was not begun
	goesOn(t, files, log, 4, 3)
}

func TestRotationTheFirstAppendOfTheNewFileIsCutShort(t *testing.T) {
	files, log := threeWritten(t)
	if err := log.Flush(); err != nil {
		t.Fatal(err)
	}
	files.cutAppend = true
	if _, err := log.Write(readEntry(4), false); err == nil {
		t.Fatal("the write went through")
	}
	wantFiles(t, files, "audit.log") // the file with half a record is removed, as if never made
	goesOn(t, files, log, 4, 3)
	goesOn(t, files, openSized(t, files, rotMax, 3), 7, 2)
}

func TestRotationTheFirstFlushOfTheNewFileFails(t *testing.T) {
	files, log := threeWritten(t)
	if err := log.Flush(); err != nil {
		t.Fatal(err)
	}
	files.failFlush = true
	if _, err := log.Write(readEntry(4), false); err == nil {
		t.Fatal("the write went through")
	}
	goesOn(t, files, log, 4, 1)
}

// refusing is a disk that refuses the first removal.
type refusing struct {
	*memfs.Files
	refused []string
}

func (r *refusing) Remove(path string) error {
	if len(r.refused) == 0 {
		r.refused = append(r.refused, path)
		return errors.New("permission denied")
	}
	return r.Files.Remove(path)
}

func TestRotationAFileThatCannotBeRemovedIsKeptAndTriedAgain(t *testing.T) {
	files := &refusing{Files: memfs.New()}
	log := openSized(t, files, rotMax, 3)
	writeReads(t, log, 1, 10) // the files 1, 4, 7: then 10 makes four, and 1 cannot go
	if !slices.Equal(files.refused, []string{"audit.log"}) {
		t.Fatalf("refused %v", files.refused)
	}
	wantFiles(t, files, "audit.log", "audit.log.10", "audit.log.4", "audit.log.7")
	writeReads(t, log, 11, 3) // 13: the next change of file removes both
	wantFiles(t, files, "audit.log.10", "audit.log.13", "audit.log.7")
	wantSegments(t, files, admin.SegmentsReport{Records: 7, Start: 7})
}

// --- tests/golden/audit-rotation.json ----------------------------------------------------------------------------------------------

type rotationGolden struct {
	Entries []struct {
		TimeMs                           int64 `json:"time_ms"`
		Node, Remote, Method, Path       string
		Status                           int
		Outcome                          string
		Key, Principal, Kind, Zone, Code *string
		Version, Index                   *uint64
		OpID                             *string `json:"op_id"`
	}
	Runs []struct {
		ID         string
		MaxBytes   int64 `json:"max_bytes"`
		Keep       int
		Reopen     []int
		Durable    []bool
		Seqs       []uint64
		Files      map[string]string
		AfterCrash map[string]string `json:"after_crash"`
	}
}

func filesMap(t testing.TB, files ports.FileStore) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, segment := range segmentsOf(t, files) {
		out[admin.SegmentName(segment.First)] = string(segment.Data)
	}
	return out
}

func TestRotationRunsFromPython(t *testing.T) {
	data, err := golden.Read("audit-rotation.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases rotationGolden
	if err := json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases.Runs) != 6 {
		t.Fatalf("%d runs, want 6", len(cases.Runs))
	}
	entries := make([]admin.AuditEntry, len(cases.Entries))
	for i, e := range cases.Entries {
		entries[i] = admin.AuditEntry{TimeMs: e.TimeMs, Node: e.Node, Remote: e.Remote, Method: e.Method, Path: e.Path, Status: e.Status,
			Outcome: e.Outcome, Key: e.Key, Principal: e.Principal, OpID: e.OpID, Kind: e.Kind, Zone: e.Zone, Code: e.Code,
			Version: e.Version, Index: e.Index}
	}
	for _, run := range cases.Runs {
		t.Run(run.ID, func(t *testing.T) {
			files := memfs.New()
			log := openSized(t, files, run.MaxBytes, run.Keep)
			var seqs []uint64
			for i, durable := range run.Durable {
				seqs = append(seqs, mustWrite(t, log, entries[i], durable))
				if slices.Contains(run.Reopen, i+1) {
					log = openSized(t, files, run.MaxBytes, run.Keep)
				}
			}
			if !slices.Equal(seqs, run.Seqs) {
				t.Errorf("seqs %v, want %v", seqs, run.Seqs)
			}
			if got := filesMap(t, files); !maps.Equal(got, run.Files) {
				t.Errorf("files %v, want %v", slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(run.Files)))
			}
			files.Crash(nil)
			if got := filesMap(t, files); !maps.Equal(got, run.AfterCrash) {
				t.Errorf("after a crash %v, want %v", slices.Sorted(maps.Keys(got)), slices.Sorted(maps.Keys(run.AfterCrash)))
			}
		})
	}
}
