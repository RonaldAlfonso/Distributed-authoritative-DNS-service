// Package ports holds the interfaces the core uses to reach the outside: the transport, the files of a node, the durable state of
// Raft and the sink of events. Port of src/p18/ports. Same rules as the core: interfaces and values only, no network, disk or clock.
package ports

import "strings"

// Transport sends a frame to a peer (architecture section 3.1). Send is best effort: the frame may be dropped, delayed, duplicated or
// reordered, and the call never blocks and never fails. There is no reply and no retry at this level, because the protocol resends its
// state every heartbeat. Frames arrive at a node as events, not as the result of a call.
type Transport interface {
	Send(dst string, frame []byte)
}

// TmpSuffix is the suffix under which Replace writes the new content before the rename. Recovery deletes such files.
const TmpSuffix = ".tmp"

// FileStore is the port for the files of one node (architecture section 3.1). The store (C6) reads and writes the data directory only
// through it.
//
// Paths are relative to the data directory and use "/" between parts, for example "hardstate" or "log/00000000000000000001.seg". A
// part is never empty, "." or "..". Directories are created as needed.
//
// Durability (DS-03 6.3, 6.5). What Append and Truncate do may be lost in a crash until Flush returns for that file. Replace and Remove
// are durable when they return. After a crash, a file that was never flushed may be missing, and bytes appended after the last flush may
// be partly present (a torn write). A crash in the middle of Replace may leave the new content under the name plus TmpSuffix.
//
// Errors. A missing file is a value: Read returns ok false. An input or output failure is an error, and a node that cannot trust its disk
// stops (P7).
type FileStore interface {
	Read(path string) (data []byte, ok bool, err error)
	Append(path string, data []byte) error
	Flush(path string) error
	Replace(path string, data []byte) error
	List(prefix string) ([]string, error)
	Remove(path string) error
	Truncate(path string, size int64) error
}

// IsValidPath is the path rule of FileStore. Every implementation refuses the paths for which it is false.
func IsValidPath(path string) bool {
	if path == "" || strings.ContainsRune(path, 0) {
		return false
	}
	for _, part := range strings.Split(path, "/") {
		if part == "" || part == "." || part == ".." {
			return false
		}
	}
	return true
}

// RaftStorage is the durable storage of the persistent state of one node (ADR 0001 section 4.3). Raft writes only through it. Every
// call is synchronous and durable when it returns: the core calls it before it sends any message that depends on the data. Reading the
// state back after a restart is the recovery of DS-03 section 6.5, done before Raft exists. E is the type of a log entry.
type RaftStorage[E any] interface {
	SaveHardState(term uint64, votedFor string) error
	ReplaceLogSuffix(fromIndex uint64, entries []E) error
}

// RandomMs returns an integer in [low, high], used for the election timeout.
type RandomMs func(low, high int64) int64

// ApplyEntry is called once per committed entry after the applied index of the recovery, in index order.
type ApplyEntry[E any] func(index uint64, entry E)

// Sink receives what happens inside a node (requirement R10). A sink never blocks and never fails: the core hands it records and moves
// on.
type Sink interface {
	// Log is a structured event: at least "event" (a short name) and "node".
	Log(record map[string]any)
	// Metric is one observation. Counters are sent as increments of 1 and gauges as their current value.
	Metric(name string, value float64, labels map[string]string)
}

// NullSink drops everything.
type NullSink struct{}

func (NullSink) Log(map[string]any)                        {}
func (NullSink) Metric(string, float64, map[string]string) {}
