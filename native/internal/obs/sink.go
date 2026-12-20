package obs

// A Sink that writes the events of a node as JSON lines (requirement R10; docs/testing/test-plan.md section 8.1). Port of
// src/p18/adapters/jsonl_sink.py.
//
// Each event becomes one line with the time t added. Metrics are not written line by line, which would be a line per frame: they are
// added up in Totals, and the node's own counters are what a test reads. Without a path the events stay in memory in Records.
//
//   - It writes synchronously: Log encodes the line and writes it on the goroutine that called it, under one lock. It does not fsync: the
//     events are for finding out what happened, and a power cut may lose the last ones.
//   - It is bounded. A file that would pass MaxBytes (64 MiB) is renamed to <path>.1, replacing any older one, and a new file is started.
//     A stream that cannot be measured (a pipe or a terminal, such as the standard output docker logs reads) is never rotated. In memory,
//     the newest MaxRecords events are kept.
//   - It never fails. An event that cannot be written is counted in write_errors and lost: a disk that fails costs events, not the node.

import (
	"encoding/json"
	"io"
	"os"
	"sync"
	"time"
)

const (
	MaxBytes   = 64 * 1024 * 1024
	MaxRecords = 100_000
)

// WallMs is the wall clock in milliseconds, the t of an event.
func WallMs() float64 { return float64(time.Now().UnixNano()) / 1e6 }

type Sink struct {
	mu       sync.Mutex
	clock    func() float64
	path     string
	file     *os.File
	stream   io.Writer // a stream with no position, written and never rotated
	size     int64
	maxBytes int64
	records  []map[string]any
	maxRecs  int
	totals   map[string]float64
	written  int64
	errors   int64
	rotated  int64
	closed   bool
}

// NewFile is a sink that appends to the file at path.
func NewFile(path string) (*Sink, error) {
	s := &Sink{clock: WallMs, path: path, maxBytes: MaxBytes, totals: map[string]float64{}}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	s.file = f
	if info, err := f.Stat(); err == nil {
		s.size = info.Size()
	}
	return s, nil
}

// NewStream is a sink that writes to w, a stream that is never rotated (the standard output).
func NewStream(w io.Writer) *Sink {
	return &Sink{clock: WallMs, stream: w, totals: map[string]float64{}}
}

// NewMemory is a sink that keeps the newest events in memory.
func NewMemory() *Sink {
	return &Sink{clock: WallMs, maxRecs: MaxRecords, totals: map[string]float64{}}
}

func (s *Sink) Log(record map[string]any) {
	line := make(map[string]any, len(record)+1)
	for k, v := range record {
		line[k] = v
	}
	line["t"] = s.clock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil && s.stream == nil && s.path == "" {
		s.records = append(s.records, line)
		if len(s.records) > s.maxRecs {
			s.records = s.records[len(s.records)-s.maxRecs:]
		}
		s.written++
		return
	}
	data, err := json.Marshal(line) // keys in order, as json.dumps(sort_keys=True)
	if err != nil {
		s.errors++
		return
	}
	data = append(data, '\n')
	if err := s.write(data); err != nil {
		s.errors++
		return
	}
	s.written++
}

func (s *Sink) write(data []byte) error {
	if s.closed {
		return os.ErrClosed
	}
	if s.stream != nil {
		_, err := s.stream.Write(data)
		return err
	}
	if s.file == nil { // an earlier rotation could not open the new file: try again
		f, err := os.OpenFile(s.path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
		if err != nil {
			return err
		}
		s.file, s.size = f, 0
		if info, err := f.Stat(); err == nil {
			s.size = info.Size()
		}
	}
	if s.size > 0 && s.size+int64(len(data)) > s.maxBytes {
		s.rotate()
		if s.file == nil {
			return os.ErrClosed
		}
	}
	n, err := s.file.Write(data)
	s.size += int64(n)
	return err
}

// rotate renames the file to <path>.1 and starts a new one. If the rename fails the old file goes on and the failure is counted.
func (s *Sink) rotate() {
	s.file.Close()
	s.file = nil
	if err := os.Rename(s.path, s.path+".1"); err != nil {
		s.errors++
	} else {
		s.rotated++
	}
	s.size = 0
	if f, err := os.OpenFile(s.path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644); err == nil {
		s.file = f
	}
}

func (s *Sink) Metric(name string, value float64, _ map[string]string) {
	s.mu.Lock()
	s.totals[name] += value
	s.mu.Unlock()
}

// Records is a copy of the events kept in memory.
func (s *Sink) Records() []map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]map[string]any{}, s.records...)
}

// Stats is written (events written), write_errors (events lost) and rotated.
func (s *Sink) Stats() map[string]int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return map[string]int64{"written": s.written, "write_errors": s.errors, "rotated": s.rotated}
}

func (s *Sink) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	if s.file != nil {
		if err := s.file.Close(); err != nil {
			s.errors++
		}
		s.file = nil
	}
}

// Tee sends every record to each of its sinks.
type Tee []interface {
	Log(map[string]any)
	Metric(string, float64, map[string]string)
}

func (t Tee) Log(record map[string]any) {
	for _, s := range t {
		s.Log(record)
	}
}

func (t Tee) Metric(name string, value float64, labels map[string]string) {
	for _, s := range t {
		s.Metric(name, value, labels)
	}
}
