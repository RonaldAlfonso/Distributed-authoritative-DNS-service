package faults

// The tests of tests/test_faults.py and tests/test_filefaults.py that do not need a group of nodes (those are in the runtime and the
// process tests).

import (
	"strings"
	"sync"
	"testing"
	"time"

	"p18/internal/memfs"
	"p18/internal/raft"
	"p18/internal/store"
)

type recorder struct {
	mu   sync.Mutex
	sent []string
}

func (r *recorder) Send(dst string, frame []byte) {
	r.mu.Lock()
	r.sent = append(r.sent, dst+":"+string(frame))
	r.mu.Unlock()
}

func (r *recorder) all() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string{}, r.sent...)
}

func setup(seed int64) (*Faults, *Transport, *recorder) {
	inner := &recorder{}
	f := New(func() float64 { return float64(time.Now().UnixNano()) / 1e6 }, seed)
	return f, f.WrapTransport(inner), inner
}

func cmd(f *Faults, c map[string]any) map[string]any { return f.Apply(c, nil) }

func TestFramesGoThroughUntilAPeerIsBlockedAndThenTheOthersStillDo(t *testing.T) {
	f, net, inner := setup(1)
	net.Send("n2", []byte("a"))
	cmd(f, map[string]any{"do": "block", "peers": []any{"n2"}})
	net.Send("n2", []byte("b"))
	net.Send("n3", []byte("c"))
	cmd(f, map[string]any{"do": "heal"})
	net.Send("n2", []byte("d"))
	if got := strings.Join(inner.all(), ","); got != "n2:a,n3:c,n2:d" {
		t.Fatal(got)
	}
}

func TestLossDropsAboutTheRateAndTheSameSeedDropsTheSameFrames(t *testing.T) {
	run := func(seed int64) []string {
		f, net, inner := setup(seed)
		cmd(f, map[string]any{"do": "loss", "rate": 0.3})
		for i := 0; i < 1000; i++ {
			net.Send("n2", []byte{byte(i), byte(i >> 8)})
		}
		return inner.all()
	}
	a, b := run(7), run(7)
	if len(a) < 620 || len(a) > 780 || strings.Join(a, "") != strings.Join(b, "") {
		t.Fatal(len(a), len(b))
	}
}

func TestDuplicatesAndDelaysArriveAndCanReorder(t *testing.T) {
	f, net, inner := setup(3)
	cmd(f, map[string]any{"do": "duplicate", "rate": 1.0})
	net.Send("n2", []byte("x"))
	if len(inner.all()) != 2 {
		t.Fatal(inner.all())
	}
	f, net, inner = setup(3)
	cmd(f, map[string]any{"do": "delay", "min": 0, "max": 80})
	for i := 0; i < 20; i++ {
		net.Send("n2", []byte{byte('a' + i)})
	}
	time.Sleep(200 * time.Millisecond)
	got := inner.all()
	ordered := true
	for i := 1; i < len(got); i++ {
		ordered = ordered && got[i-1] < got[i]
	}
	if len(got) != 20 || ordered {
		t.Fatalf("%d frames, in order %v", len(got), ordered)
	}
}

func TestAPausedNodeSendsNothing(t *testing.T) {
	f, net, inner := setup(1)
	cmd(f, map[string]any{"do": "pause"})
	net.Send("n2", []byte("x"))
	cmd(f, map[string]any{"do": "resume"})
	net.Send("n2", []byte("y"))
	if got := inner.all(); len(got) != 1 || got[0] != "n2:y" {
		t.Fatal(got)
	}
}

func TestAClockThatDriftsDoesNotJump(t *testing.T) {
	now := 1000.0
	c := NewDriftClock(func() float64 { return now })
	now = 2000
	if c.Now() != 2000 {
		t.Fatal(c.Now())
	}
	c.SetRate(2)
	if c.Now() != 2000 {
		t.Fatal("the clock jumped when its rate changed")
	}
	now = 2500
	if c.Now() != 3000 {
		t.Fatal(c.Now())
	}
	c.SetRate(0.5)
	now = 3500
	if c.Now() != 3500 {
		t.Fatal(c.Now())
	}
}

func TestABadCommandSaysWhyAndChangesNothingAndResetRemovesEveryFault(t *testing.T) {
	f, _, _ := setup(1)
	for _, c := range []map[string]any{{"do": "nope"}, {"do": "loss", "rate": 2}, {"do": "delay", "min": 50, "max": 10},
		{"do": "drift", "rate": 3}, {"do": "block", "peers": "n2"}, {"do": "corrupt", "zone": "a."}, {"do": "crash_at", "point": "x"}} {
		if out := cmd(f, c); out["ok"] != false || out["error"] == "" {
			t.Fatalf("%v: %v", c, out)
		}
	}
	if s := f.State(); s["loss"] != 0.0 || len(s["blocked"].([]string)) != 0 {
		t.Fatal(s)
	}
	f.AttachFiles(NewFiles(memfs.New(), nil))
	cmd(f, map[string]any{"do": "loss", "rate": 0.5})
	cmd(f, map[string]any{"do": "drift", "rate": 1.5})
	cmd(f, map[string]any{"do": "pause"})
	cmd(f, map[string]any{"do": "crash_at", "point": "before_log_flush"})
	out := cmd(f, map[string]any{"do": "reset"})
	if out["ok"] != true || out["loss"] != 0.0 || out["drift"] != 1.0 || out["paused"] != false || out["armed"] != nil {
		t.Fatal(out)
	}
}

// --- the disk ---------------------------------------------------------------------------------------

func TestBeforeAFlushTheAppendedBytesAreLostAndAfterItTheyStay(t *testing.T) {
	for _, c := range []struct {
		point string
		kept  string
	}{{"before_log_flush", ""}, {"after_log_flush", "entry"}} {
		mem := memfs.New()
		var trapped string
		files := NewFiles(mem, func(p string) { trapped = p; mem.Crash(nil) })
		files.CrashAt(c.point, 1)
		files.Append("log/1.seg", []byte("entry"))
		files.Flush("log/1.seg")
		data, _, _ := mem.Read("log/1.seg")
		if trapped != c.point || string(data) != c.kept {
			t.Fatalf("%s: trapped %q, kept %q", c.point, trapped, data)
		}
	}
}

func TestTheNthTimeAndOnlyForThePathOfThePoint(t *testing.T) {
	count := 0
	files := NewFiles(memfs.New(), func(string) { count++ })
	files.CrashAt("before_hardstate", 2)
	files.Replace("hint", []byte("x")) // another path
	files.Replace("hardstate", []byte("1"))
	if count != 0 {
		t.Fatal("went off too early")
	}
	files.Replace("hardstate", []byte("2"))
	files.Replace("hardstate", []byte("3")) // it went off once and is disarmed
	if count != 1 || files.Armed() != "" {
		t.Fatal(count)
	}
	if files.CrashAt("nowhere", 1) == nil || files.CrashAt("after_snapshot", 0) == nil {
		t.Fatal("a bad point or count was taken")
	}
}

func TestAfterThatManyWritesEveryWriteFailsAndReadsDoNot(t *testing.T) {
	files := NewFiles(memfs.New(), nil)
	files.Append("log/1.seg", []byte("a"))
	files.FailAfter(2)
	if files.Append("log/1.seg", []byte("b")) != nil || files.Flush("log/1.seg") != nil {
		t.Fatal("failed too early")
	}
	for _, err := range []error{files.Append("log/1.seg", []byte("c")), files.Replace("hint", nil), files.Remove("x"), files.Truncate("log/1.seg", 0)} {
		if err == nil || !strings.Contains(err.Error(), "injected disk failure") {
			t.Fatal(err)
		}
	}
	if data, _, err := files.Read("log/1.seg"); err != nil || string(data) != "ab" {
		t.Fatal("a read failed or lost data:", string(data), err)
	}
}

func TestASlowDiskSlowsFlushAndReplaceOnly(t *testing.T) {
	files := NewFiles(memfs.New(), nil)
	files.Slow(60)
	start := time.Now()
	files.Append("a", []byte("x"))
	files.Read("a")
	quick := time.Since(start)
	files.Flush("a")
	files.Replace("b", []byte("y"))
	if quick > 30*time.Millisecond || time.Since(start) < 120*time.Millisecond {
		t.Fatal(quick, time.Since(start))
	}
	if files.Slow(20_000) == nil || files.FailAfter(-1) == nil {
		t.Fatal("bad values were taken")
	}
}

// The store on a disk that dies at a point: what was written before the trap is read back, what was not is gone.
func TestAVoteCutBeforeItIsRecordedIsForgottenAndAfterItIsKept(t *testing.T) {
	for _, c := range []struct {
		point string
		term  uint64
	}{{"before_hardstate", 1}, {"after_hardstate", 2}} {
		mem := memfs.New()
		cut := false
		files := NewFiles(mem, func(string) { cut = true; panic("power cut") })
		rec, err := store.Recover(files, store.Meta{Node: "n1", Group: "g"}, store.SegmentSize, false)
		if err != nil {
			t.Fatal(err)
		}
		rec.Store.SaveHardState(1, "n1")
		files.CrashAt(c.point, 1)
		func() {
			defer func() { recover() }()
			rec.Store.SaveHardState(2, "n2")
		}()
		mem.Crash(nil)
		again, err := store.Recover(mem, store.Meta{Node: "n1", Group: "g"}, store.SegmentSize, false)
		if err != nil || !cut || again.Restored.Term != c.term {
			t.Fatalf("%s: term %d, %v", c.point, again.Restored.Term, err)
		}
	}
	_ = raft.Leader
}

func TestTheMeteredDiskCountsAndTimesFlushesAndReplaces(t *testing.T) {
	m := NewMetered(memfs.New())
	m.Append("a", []byte("x"))
	m.Flush("a")
	m.Replace("b", []byte("y"))
	m.Replace("b", []byte("z"))
	got := m.Metrics()
	if got["flushes"] != int64(1) || got["replaces"] != int64(2) {
		t.Fatal(got)
	}
	if data, _, _ := m.Read("b"); string(data) != "z" {
		t.Fatal("the metered disk did not pass the calls on")
	}
}
