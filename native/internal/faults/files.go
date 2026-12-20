package faults

// Faults of the disk of one node: a wrapper around a FileStore (docs/testing/test-plan.md section 7, SC-07 and SC-09). Port of
// src/p18/adapters/filefaults.py.
//
// Armed, it stops the node at a named point of what the node writes, as a power cut would; unarmed it only counts and passes every call
// on. The points that are file writes:
//
//	before_log_flush   an entry was appended to the log and the flush that makes it durable has not happened
//	after_log_flush    the entry is durable and the node has not yet told anyone
//	before_hardstate   the node is about to record its term or its vote
//	after_hardstate    the term or the vote is recorded and the answer that depends on it has not gone
//	before_snapshot    a snapshot is about to be written
//	after_snapshot     the snapshot is written and the old ones are not deleted yet
//
// FailAfter(n) makes every write fail after n of them (the node stops and says why), and Slow(ms) makes every flush and replace take ms
// longer. What the trap does is OnTrap, called with the name of the point: the node process ends as if killed.

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"p18/internal/ports"
)

type point struct{ op, when, prefix string }

var Points = map[string]point{
	"before_log_flush": {"flush", "before", "log/"},
	"after_log_flush":  {"flush", "after", "log/"},
	"before_hardstate": {"replace", "before", "hardstate"},
	"after_hardstate":  {"replace", "after", "hardstate"},
	"before_snapshot":  {"replace", "before", "snapshots/"},
	"after_snapshot":   {"replace", "after", "snapshots/"},
}

func pointNames() string {
	names := make([]string, 0, len(Points))
	for name := range Points {
		names = append(names, name)
	}
	sort.Strings(names)
	return strings.Join(names, ", ")
}

// Files is the FileStore of a node with a trap in front of it.
type Files struct {
	inner   ports.FileStore
	OnTrap  func(point string)
	mu      sync.Mutex
	armed   string
	left    int
	failing int // writes left before the disk fails; -1: it does not
	failed  bool
	slowMs  float64
	calls   map[string]int64
	trapped []string
}

func NewFiles(inner ports.FileStore, onTrap func(string)) *Files {
	return &Files{inner: inner, OnTrap: onTrap, failing: -1, calls: map[string]int64{}}
}

var _ ports.FileStore = (*Files)(nil)

// CrashAt goes off the nth time the node reaches the point from now on.
func (f *Files) CrashAt(name string, nth float64) error {
	if _, ok := Points[name]; !ok {
		return fmt.Errorf("a crash point is one of %s", pointNames())
	}
	if nth < 1 || nth != float64(int(nth)) {
		return errors.New("nth is a positive number")
	}
	f.mu.Lock()
	f.armed, f.left = name, int(nth)
	f.mu.Unlock()
	return nil
}

// FailAfter makes every write fail after that many more: a disk that is full or gone.
func (f *Files) FailAfter(writes float64) error {
	if writes < 0 || writes != float64(int(writes)) {
		return errors.New("writes is a number from 0")
	}
	f.mu.Lock()
	f.failing, f.failed = int(writes), false
	f.mu.Unlock()
	return nil
}

// Slow makes every flush and every replace take ms more milliseconds, in real time. 0 puts it right.
func (f *Files) Slow(ms float64) error {
	if ms < 0 || ms > 10_000 {
		return errors.New("ms is from 0 to 10000")
	}
	f.mu.Lock()
	f.slowMs = ms
	f.mu.Unlock()
	return nil
}

func (f *Files) Disarm() {
	f.mu.Lock()
	f.armed, f.failing, f.failed, f.slowMs = "", -1, false, 0
	f.mu.Unlock()
}

// Armed is the point the trap waits at, or "".
func (f *Files) Armed() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.armed
}

// Trapped is the points at which a trap went off.
func (f *Files) Trapped() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string{}, f.trapped...)
}

// write counts a write and fails it if the disk has failed. Called before the write is made.
func (f *Files) write(op string) error {
	f.mu.Lock()
	f.calls[op]++
	if f.failing >= 0 {
		if f.failing == 0 {
			f.failed = true
			f.mu.Unlock()
			return fmt.Errorf("injected disk failure: the %s did not happen: %w", op, syscall.EIO)
		}
		f.failing--
	}
	slow := f.slowMs
	f.mu.Unlock()
	if slow > 0 && (op == "flush" || op == "replace") {
		time.Sleep(time.Duration(slow * float64(time.Millisecond)))
	}
	return nil
}

func (f *Files) reached(op, when, path string) {
	f.mu.Lock()
	if f.armed == "" {
		f.mu.Unlock()
		return
	}
	p := Points[f.armed]
	if p.op != op || p.when != when || !strings.HasPrefix(path, p.prefix) {
		f.mu.Unlock()
		return
	}
	f.left--
	if f.left > 0 {
		f.mu.Unlock()
		return
	}
	name := f.armed
	f.armed = ""
	f.trapped = append(f.trapped, name)
	trap := f.OnTrap
	f.mu.Unlock()
	if trap != nil {
		trap(name)
	}
}

func (f *Files) Read(path string) ([]byte, bool, error) { return f.inner.Read(path) }
func (f *Files) List(prefix string) ([]string, error)   { return f.inner.List(prefix) }

func (f *Files) Append(path string, data []byte) error {
	if err := f.write("append"); err != nil {
		return err
	}
	return f.inner.Append(path, data)
}

func (f *Files) Flush(path string) error {
	if err := f.write("flush"); err != nil {
		return err
	}
	f.reached("flush", "before", path)
	if err := f.inner.Flush(path); err != nil {
		return err
	}
	f.reached("flush", "after", path)
	return nil
}

func (f *Files) Replace(path string, data []byte) error {
	if err := f.write("replace"); err != nil {
		return err
	}
	f.reached("replace", "before", path)
	if err := f.inner.Replace(path, data); err != nil {
		return err
	}
	f.reached("replace", "after", path)
	return nil
}

func (f *Files) Remove(path string) error {
	if err := f.write("remove"); err != nil {
		return err
	}
	return f.inner.Remove(path)
}

func (f *Files) Truncate(path string, size int64) error {
	if err := f.write("truncate"); err != nil {
		return err
	}
	return f.inner.Truncate(path, size)
}

// Close closes the files beneath, if they hold descriptors.
func (f *Files) Close() error {
	if c, ok := f.inner.(interface{ Close() error }); ok {
		return c.Close()
	}
	return nil
}

// Metered times the calls that make data durable (flush and replace), for the metrics of the test plan (TS-01 8.1). Put it outermost,
// so that what it measures is what the node waited for, a slow disk of the fault wrapper included.
type Metered struct {
	ports.FileStore
	mu     sync.Mutex
	timing map[string]*[3]float64 // count, total ms, longest ms
}

func NewMetered(inner ports.FileStore) *Metered {
	return &Metered{FileStore: inner, timing: map[string]*[3]float64{"flush": {}, "replace": {}}}
}

func (m *Metered) timed(op string, call func() error) error {
	started := time.Now()
	err := call()
	ms := float64(time.Since(started).Microseconds()) / 1000
	m.mu.Lock()
	t := m.timing[op]
	t[0]++
	t[1] += ms
	t[2] = max(t[2], ms)
	m.mu.Unlock()
	return err
}

func (m *Metered) Flush(path string) error {
	return m.timed("flush", func() error { return m.FileStore.Flush(path) })
}

func (m *Metered) Replace(path string, data []byte) error {
	return m.timed("replace", func() error { return m.FileStore.Replace(path, data) })
}

func (m *Metered) Close() error {
	if c, ok := m.FileStore.(interface{ Close() error }); ok {
		return c.Close()
	}
	return nil
}

// Metrics is how many fsyncs there were and how long they took.
func (m *Metered) Metrics() map[string]any {
	m.mu.Lock()
	defer m.mu.Unlock()
	f, r := m.timing["flush"], m.timing["replace"]
	return map[string]any{"flushes": int64(f[0]), "flush_ms_total": f[1], "flush_ms_max": f[2], "replaces": int64(r[0]),
		"replace_ms_total": r[1], "replace_ms_max": r[2]}
}
