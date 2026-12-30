package fsstore

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"p18/internal/memfs"
	"p18/internal/ports"
	"p18/internal/raft"
	"p18/internal/store"
)

// --- what every FileStore does: the store in memory and this one ------------------------------------

func contract(t *testing.T, make func(t *testing.T) ports.FileStore) {
	read := func(s ports.FileStore, p string) string {
		data, ok, err := s.Read(p)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			return "<missing>"
		}
		return string(data)
	}
	t.Run("a missing file reads as missing", func(t *testing.T) {
		if got := read(make(t), "hardstate"); got != "<missing>" {
			t.Fatal(got)
		}
	})
	t.Run("append creates the file and adds at the end", func(t *testing.T) {
		s := make(t)
		s.Append("log/1.seg", []byte("ab"))
		s.Append("log/1.seg", []byte("cd"))
		if got := read(s, "log/1.seg"); got != "abcd" {
			t.Fatal(got)
		}
		s.Append("audit.log", nil)
		if got := read(s, "audit.log"); got != "" {
			t.Fatal("an empty append makes an empty file:", got)
		}
	})
	t.Run("replace sets the whole content", func(t *testing.T) {
		s := make(t)
		s.Append("hardstate", []byte("old content"))
		s.Replace("hardstate", []byte("new"))
		if got := read(s, "hardstate"); got != "new" {
			t.Fatal(got)
		}
	})
	t.Run("truncate cuts the file and refuses beyond its end", func(t *testing.T) {
		s := make(t)
		s.Append("log/1.seg", []byte("abcdef"))
		s.Truncate("log/1.seg", 2)
		if got := read(s, "log/1.seg"); got != "ab" {
			t.Fatal(got)
		}
		if s.Truncate("log/1.seg", 3) == nil || s.Truncate("log/2.seg", 0) == nil {
			t.Fatal("a truncate beyond the end or of a missing file was accepted")
		}
	})
	t.Run("remove deletes and ignores a missing file; flush of a missing file does nothing", func(t *testing.T) {
		s := make(t)
		s.Append("snapshots/7.snap", []byte("x"))
		if s.Remove("snapshots/7.snap") != nil || s.Remove("snapshots/7.snap") != nil || s.Flush("hint") != nil {
			t.Fatal("an error")
		}
		if read(s, "snapshots/7.snap") != "<missing>" || read(s, "hint") != "<missing>" {
			t.Fatal("still there")
		}
	})
	t.Run("list returns matching files sorted and no directories", func(t *testing.T) {
		s := make(t)
		for _, p := range []string{"log/2.seg", "hardstate", "log/1.seg", "snapshots/7.snap"} {
			s.Append(p, []byte("x"))
		}
		all, _ := s.List("")
		logs, _ := s.List("log/")
		if !reflect.DeepEqual(all, []string{"hardstate", "log/1.seg", "log/2.seg", "snapshots/7.snap"}) ||
			!reflect.DeepEqual(logs, []string{"log/1.seg", "log/2.seg"}) {
			t.Fatal(all, logs)
		}
		s.Remove("snapshots/7.snap")
		if left, _ := s.List("snapshots/"); len(left) != 0 {
			t.Fatal(left)
		}
	})
	t.Run("invalid paths are refused", func(t *testing.T) {
		s := make(t)
		for _, p := range []string{"", "/hardstate", "log/", "log//1.seg", "./hardstate", "log/../meta", "hard\x00state"} {
			if s.Append(p, []byte("x")) == nil {
				t.Fatalf("%q was accepted", p)
			}
		}
	})
	t.Run("read tail returns the end of the file and where it starts", func(t *testing.T) {
		s := make(t).(interface {
			ports.FileStore
			ReadTail(string, int64) (int64, []byte, bool, error)
		})
		s.Append("audit.log", []byte("0123456789"))
		offset, data, ok, _ := s.ReadTail("audit.log", 4)
		whole, all, _, _ := s.ReadTail("audit.log", 100)
		_, _, missing, _ := s.ReadTail("nothing", 4)
		if offset != 6 || string(data) != "6789" || !ok || whole != 0 || string(all) != "0123456789" || missing {
			t.Fatal(offset, string(data), whole, string(all), missing)
		}
	})
}

func onDisk(t *testing.T) *Store {
	s, err := Open(filepath.Join(t.TempDir(), "node"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestTheContractInMemory(t *testing.T) {
	contract(t, func(*testing.T) ports.FileStore { return memfs.New() })
}

func TestTheContractOnDisk(t *testing.T) {
	contract(t, func(t *testing.T) ports.FileStore { return onDisk(t) })
}

// --- this store ---------------------------------------------------------------------------------------

func TestFilesAreRealAndAnotherStoreReadsThem(t *testing.T) {
	s := onDisk(t)
	s.Append("log/1.seg", []byte("entry"))
	s.Flush("log/1.seg")
	s.Replace("hardstate", []byte("term"))
	other, _ := Open(s.root)
	defer other.Close()
	if data, ok, _ := other.Read("log/1.seg"); !ok || string(data) != "entry" {
		t.Fatal("not on the disk")
	}
	if list, _ := other.List(""); !reflect.DeepEqual(list, []string{"hardstate", "log/1.seg"}) {
		t.Fatal("replace left a .tmp file:", list)
	}
	os.WriteFile(filepath.Join(s.root, "meta.tmp"), []byte("half"), 0o644)
	if list, _ := other.List(""); !reflect.DeepEqual(list, []string{"hardstate", "log/1.seg", "meta.tmp"}) {
		t.Fatal("a .tmp file left by a crash must be listed so recovery can delete it:", list)
	}
	os.MkdirAll(filepath.Join(s.root, "snapshots", "dir"), 0o755)
	if _, ok, err := other.Read("snapshots/dir"); ok || err != nil {
		t.Fatal("a directory is not a file")
	}
	if other.Flush("snapshots/dir") != nil || other.Remove("snapshots/dir") != nil || other.Truncate("snapshots/dir", 0) == nil {
		t.Fatal("a directory is not a file")
	}
	if info, err := os.Stat(filepath.Join(s.root, "snapshots", "dir")); err != nil || !info.IsDir() {
		t.Fatal("remove deleted a directory")
	}
}

// syncs records what is synced, as paths relative to the root.
func syncs(t *testing.T, root string) *[]string {
	var mu sync.Mutex
	var got []string
	realFile, realDir := syncFile, syncDir
	rel := func(p string) string {
		r, _ := filepath.Rel(root, p)
		return filepath.ToSlash(r)
	}
	syncFile = func(f *os.File) error {
		mu.Lock()
		got = append(got, rel(f.Name()))
		mu.Unlock()
		return realFile(f)
	}
	syncDir = func(d string) error {
		mu.Lock()
		got = append(got, rel(d))
		mu.Unlock()
		return realDir(d)
	}
	t.Cleanup(func() { syncFile, syncDir = realFile, realDir })
	return &got
}

func TestWhatIsSyncedAndWhen(t *testing.T) {
	s := onDisk(t)
	got := syncs(t, s.root)
	s.Append("log/1.seg", []byte("entry1"))
	if len(*got) != 0 {
		t.Fatal("append alone synced", *got)
	}
	s.Flush("log/1.seg")
	if !reflect.DeepEqual(*got, []string{"log/1.seg", "log", "."}) {
		t.Fatal("the first flush syncs the file and its directories:", *got)
	}
	*got = nil
	s.Append("log/1.seg", []byte("entry2"))
	s.Flush("log/1.seg")
	if !reflect.DeepEqual(*got, []string{"log/1.seg"}) {
		t.Fatal(*got)
	}
	again, _ := Open(s.root) // a new process does not know the directories were synced
	defer again.Close()
	*got = nil
	again.Append("log/1.seg", []byte("entry3"))
	again.Flush("log/1.seg")
	if !reflect.DeepEqual(*got, []string{"log/1.seg", "log", "."}) {
		t.Fatal(*got)
	}
	*got = nil
	s.Replace("hardstate", []byte("term 3"))
	if !reflect.DeepEqual(*got, []string{"hardstate.tmp", "."}) {
		t.Fatal("replace syncs the new content before the rename and the directory after:", *got)
	}
	*got = nil
	s.Remove("log/1.seg")
	if !reflect.DeepEqual(*got, []string{"log"}) {
		t.Fatal("remove syncs the directory:", *got)
	}
}

func TestTheDescriptorThatWroteIsTheOneThatSyncs(t *testing.T) {
	s := onDisk(t)
	s.Append("log/1.seg", []byte("entry1"))
	first := s.handles["log/1.seg"].file
	s.Flush("log/1.seg")
	s.Append("log/1.seg", []byte("entry2"))
	s.Flush("log/1.seg")
	if s.handles["log/1.seg"].file != first {
		t.Fatal("the file was opened again")
	}
	if data, _, _ := s.Read("log/1.seg"); string(data) != "entry1entry2" {
		t.Fatal(string(data))
	}
}

func TestManyFilesNeverHoldMoreDescriptorsThanTheBound(t *testing.T) {
	s := onDisk(t)
	got := syncs(t, s.root)
	for n := 0; n < 5*MaxOpen; n++ {
		s.Append(fmt.Sprintf("log/%d.seg", n), []byte("x"))
		if s.OpenDescriptors() > MaxOpen {
			t.Fatal(s.OpenDescriptors())
		}
	}
	if len(*got) != 4*MaxOpen {
		t.Fatal("each descriptor closed to make room is synced first:", len(*got))
	}
	s.Close()
	if s.OpenDescriptors() != 0 {
		t.Fatal("close kept descriptors")
	}
}

func TestTheLeastRecentlyUsedDescriptorIsTheOneClosed(t *testing.T) {
	s := onDisk(t)
	for n := 0; n < MaxOpen; n++ {
		s.Append(fmt.Sprintf("log/%d.seg", n), []byte("x"))
	}
	s.Append("log/0.seg", []byte("y")) // the first file is in use again, so the second is the one that goes
	got := syncs(t, s.root)
	s.Append("log/new.seg", []byte("z"))
	if !reflect.DeepEqual(*got, []string{"log/1.seg"}) || s.handles["log/1.seg"] != nil || s.handles["log/0.seg"] == nil {
		t.Fatal(*got)
	}
}

func TestAppendsAfterATruncateAReplaceAndARemove(t *testing.T) {
	s := onDisk(t)
	s.Append("log/1.seg", []byte("abcdef"))
	s.Truncate("log/1.seg", 2)
	s.Append("log/1.seg", []byte("XY"))
	s.Append("hardstate", []byte("old"))
	s.Replace("hardstate", []byte("new"))
	s.Append("hardstate", []byte("!"))
	s.Append("log/2.seg", []byte("first"))
	s.Remove("log/2.seg")
	s.Append("log/2.seg", []byte("second"))
	for path, want := range map[string]string{"log/1.seg": "abXY", "hardstate": "new!", "log/2.seg": "second"} {
		if data, _, _ := s.Read(path); string(data) != want {
			t.Fatalf("%s: %q", path, data)
		}
	}
}

func TestGoroutinesWritingMoreFilesThanTheBoundLoseNothing(t *testing.T) {
	s := onDisk(t)
	files, perFile, writers := 3*MaxOpen, 40, 6
	var wg sync.WaitGroup
	errs := make(chan error, writers)
	for first := 0; first < writers; first++ {
		wg.Add(1)
		go func(first int) {
			defer wg.Done()
			for n := 0; n < perFile; n++ {
				for number := first; number < files; number += writers {
					path := fmt.Sprintf("log/%d.seg", number)
					if err := s.Append(path, []byte(fmt.Sprintf("%d:%d\n", number, n))); err != nil {
						errs <- err
						return
					}
					if n%10 == 0 {
						if err := s.Flush(path); err != nil {
							errs <- err
							return
						}
					}
				}
			}
		}(first)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	for number := 0; number < files; number++ {
		data, _, _ := s.Read(fmt.Sprintf("log/%d.seg", number))
		lines := strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
		for n, line := range lines {
			if line != fmt.Sprintf("%d:%d", number, n) {
				t.Fatalf("file %d line %d: %q", number, n, line)
			}
		}
		if len(lines) != perFile {
			t.Fatalf("file %d has %d lines", number, len(lines))
		}
	}
}

// The store of C6 on the real disk: what one process wrote, the next one recovers.
func TestTheStoreWritesAndRecoversOnTheRealDisk(t *testing.T) {
	root := filepath.Join(t.TempDir(), "n1")
	files, _ := Open(root)
	meta := store.Meta{Node: "n1", Group: "g1"}
	r, err := store.Recover(files, meta, 100, false)
	if err != nil {
		t.Fatal(err)
	}
	s := r.Store
	s.SaveHardState(3, "n2")
	var log []raft.Entry
	for i := 0; i < 12; i++ {
		log = append(log, raft.Entry{Term: 3, Command: []byte(fmt.Sprintf(`{"c":%d}`, i))})
	}
	if err := s.ReplaceLogSuffix(1, log); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveSnapshot(store.Snapshot{Index: 5, Term: 3, State: []byte(`{"zones":[]}`)}); err != nil {
		t.Fatal(err)
	}
	s.SaveHint(store.Hint{LastCurrentMs: 1700000000000, Commit: 9})
	files.Close()

	again, _ := Open(root)
	defer again.Close()
	r, err = store.Recover(again, meta, 100, false)
	if err != nil {
		t.Fatal(err)
	}
	if r.Restored.Term != 3 || r.Restored.VotedFor != "n2" || len(r.Restored.Log) != 12 || r.Restored.Applied != 9 || r.Snapshot.Index != 5 {
		t.Fatalf("%+v", r.Restored)
	}
	segments, _ := again.List("log/")
	if len(segments) < 2 {
		t.Fatal("the small segment size did not split the log:", segments)
	}
}

func TestListWalksOnlyTheFolderOfThePrefixAndFindsTheSameFiles(t *testing.T) {
	s := onDisk(t)
	for _, path := range []string{"hardstate", "log/1.seg", "log/9.seg", "logbook", "snap/5.snap", "snap/7.snap.tmp", "deep/a/b/c"} {
		if err := s.Append(path, []byte("x")); err != nil {
			t.Fatal(err)
		}
	}
	cases := map[string][]string{
		"":         {"deep/a/b/c", "hardstate", "log/1.seg", "log/9.seg", "logbook", "snap/5.snap", "snap/7.snap.tmp"},
		"log":      {"log/1.seg", "log/9.seg", "logbook"},
		"log/":     {"log/1.seg", "log/9.seg"},
		"log/9":    {"log/9.seg"},
		"snap/":    {"snap/5.snap", "snap/7.snap.tmp"},
		"deep/a/":  {"deep/a/b/c"},
		"missing/": nil,
	}
	for prefix, want := range cases {
		if got, err := s.List(prefix); err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("List(%q) = %v, %v; want %v", prefix, got, err, want)
		}
	}
}
