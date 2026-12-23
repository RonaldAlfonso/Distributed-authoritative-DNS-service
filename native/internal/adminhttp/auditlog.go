package adminhttp

// The audit file of one node, audit.log, written through the node's FileStore (DS-03 8.5). Port of src/p18/adapters/audit_log.py.
//
// Write appends one record and, for a record that must be, flushes it before it returns: the endpoint answers only once the record is
// durable, so a power cut right after an answer keeps its record. The endpoint answers requests on several goroutines, so one lock makes
// each record take the next seq and the hash of the record before it.
//
// Reads are made durable lazily. The record of a read that was answered (Write(entry, false)) is appended and not flushed: a poller that
// reads the status every few milliseconds doubled the cost of a write, since every request paid an fsync on the disk of the Raft log.
// Such a record becomes durable with the next flush of the file (any record written durable flushes everything before it), or at the
// first Write of any record after flushAfter has passed since the oldest record that is not flushed, or when Flush is called (the runtime
// does it when it stops). There is no timer: a node that has no requests has nothing to flush. What a power cut can lose is the read
// records of the last second, and nothing else; a process that is killed loses nothing, since the bytes are already in the page cache.
//
// When the node starts, the writer goes on from the last whole record (admin.ReadTail). A last line with no line feed is a write that a
// crash interrupted before the answer, so it is cut off, and a note says so. The rest of the file is not judged here: a broken chain does
// not stop a node, and audit_check reports it. Only the last auditTailBytes of the file are read to find the tail, if the FileStore has
// ReadTail, so a start does not cost the length of the file; the whole file is read when the end does not tell enough (a last line that is
// damaged, or a file that is all one line).

import (
	"bytes"
	"errors"
	"fmt"
	"sync"
	"time"

	"p18/internal/admin"
	"p18/internal/canonical"
	"p18/internal/ports"
)

const (
	AuditPath      = "audit.log"
	auditTailBytes = 64 * 1024 // how much of the end of the file is read to find where to go on
	flushAfter     = time.Second
)

// errAuditBroken is the error of every write after a write failed and the file could not be cut back to its last whole record.
var errAuditBroken = errors.New("the audit file is not in a state to be written")

// tailReader is a FileStore that can read the end of a file without reading all of it (fsstore and memfs can).
type tailReader interface {
	ReadTail(path string, size int64) (offset int64, data []byte, ok bool, err error)
}

// AuditLog is the audit file. Make it with OpenAuditLog.
type AuditLog struct {
	files ports.FileStore
	node  string
	clock func() time.Time // a monotonic clock, for the delay of the lazy flush
	notes []string

	mu             sync.Mutex
	seq            uint64
	prev           string
	size           int64 // the bytes of whole records: where the file is cut back to when a write fails
	broken         bool
	unflushed      bool      // a record was appended and not flushed...
	unflushedSince time.Time // ...at this time, the oldest of them
}

// OpenAuditLog opens the file on files for the node node. It fails with what the FileStore fails with: a node that cannot keep its audit
// file must not take administrative requests. clock is nil for time.Now.
func OpenAuditLog(files ports.FileStore, node string, clock func() time.Time) (*AuditLog, error) {
	if clock == nil {
		clock = time.Now
	}
	tail, sizeOnDisk, err := findTail(files)
	if err != nil {
		return nil, err
	}
	var notes []string
	if int64(tail.Size) < sizeOnDisk {
		if err := files.Truncate(AuditPath, int64(tail.Size)); err != nil {
			return nil, err
		}
		if err := files.Flush(AuditPath); err != nil {
			return nil, err
		}
		notes = append(notes, fmt.Sprintf("cut a torn last line off %s at offset %d", AuditPath, tail.Size))
	}
	return &AuditLog{files: files, node: node, clock: clock, notes: notes, seq: tail.Seq, prev: tail.Prev, size: int64(tail.Size)}, nil
}

// Node is the node whose records these are.
func (a *AuditLog) Node() string { return a.node }

// Notes are what opening repaired, for the node to log.
func (a *AuditLog) Notes() []string { return append([]string(nil), a.notes...) }

// findTail is the tail and the size of the file, the tail's Size counted from the start of the file. It reads the end of the file when
// the store can, and the whole file when that does not tell enough.
func findTail(files ports.FileStore) (admin.AuditTail, int64, error) {
	if reader, ok := files.(tailReader); ok {
		offset, data, found, err := reader.ReadTail(AuditPath, auditTailBytes)
		if err != nil {
			return admin.AuditTail{}, 0, err
		}
		if !found {
			return admin.ReadTail(nil), 0, nil
		}
		if offset == 0 {
			return admin.ReadTail(data), int64(len(data)), nil // the buffer is the whole file
		}
		// The buffer is the end of a longer file and starts anywhere in a line: leave out that first part-line, so that what is left starts
		// at a line boundary, as ReadTail needs.
		skip := bytes.IndexByte(data, '\n') + 1
		whole := data[skip:]
		tail := admin.ReadTail(whole)
		if skip > 0 && tail.Size > 0 && lastLineHasSeq(whole, tail.Size) {
			return admin.AuditTail{Seq: tail.Seq, Prev: tail.Prev, Size: int(offset) + skip + tail.Size}, offset + int64(len(data)), nil
		}
	}
	data, _, err := files.Read(AuditPath)
	if err != nil {
		return admin.AuditTail{}, 0, err
	}
	return admin.ReadTail(data), int64(len(data)), nil
}

// lastLineHasSeq is whether the last whole line of data[:size] is a record with a seq. ReadTail numbers the record after a damaged last
// line by counting the lines of the buffer, which is only right when the buffer is the whole file, so a buffer that is the end of the
// file is not used then.
func lastLineHasSeq(data []byte, size int) bool {
	start := bytes.LastIndexByte(data[:size-1], '\n') + 1
	value, err := canonical.Decode(bytes.TrimRight(data[start:size], "\n"))
	record, ok := value.(map[string]any)
	if err != nil || !ok {
		return false
	}
	seq, ok := record["seq"].(int64)
	return ok && seq >= 1
}

// Write appends the record of one request and returns its seq. With durable the record is flushed before this returns, and so is every
// record before it. Without it the record is only appended, and a later flush makes it durable: see the comment at the top.
func (a *AuditLog) Write(entry admin.AuditEntry, durable bool) (uint64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.broken { // the file could not be put back to its last whole record: no answer may go out without a record, so none goes out
		return 0, errAuditBroken
	}
	line, err := admin.EncodeRecord(entry, a.seq, a.prev)
	if err != nil {
		return 0, err
	}
	if err := a.appendLine(line, durable); err != nil {
		// The line may be in the file whole (a flush that failed) or in part (an append cut short). Either way it has no place in the
		// chain: the next record would reuse its seq or be glued to its end, and audit_check would report tampering where there was a full
		// disk. Cut the file back to the last whole record; if that fails too, stop writing rather than go on.
		if a.files.Truncate(AuditPath, a.size) == nil && a.files.Flush(AuditPath) == nil {
			a.unflushed = false
		} else {
			a.broken = true
		}
		return 0, err
	}
	seq := a.seq
	a.seq, a.prev = a.seq+1, admin.LineHash(line)
	a.size += int64(len(line))
	return seq, nil
}

func (a *AuditLog) appendLine(line []byte, durable bool) error {
	if err := a.files.Append(AuditPath, line); err != nil {
		return err
	}
	if durable || a.overdue() {
		if err := a.files.Flush(AuditPath); err != nil {
			return err
		}
		a.unflushed = false
	} else if !a.unflushed {
		a.unflushed, a.unflushedSince = true, a.clock()
	}
	return nil
}

// Flush makes durable every record written so far. It does nothing if they all are.
func (a *AuditLog) Flush() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.unflushed || a.broken {
		return nil
	}
	if err := a.files.Flush(AuditPath); err != nil {
		return err
	}
	a.unflushed = false
	return nil
}

// overdue is whether the oldest record that was not flushed has waited flushAfter: the write in progress then flushes it too.
func (a *AuditLog) overdue() bool {
	return a.unflushed && a.clock().Sub(a.unflushedSince) >= flushAfter
}
