package admin

// The audit record of the administrative interface (component C7; DS-03 section 8.5). Port of src/p18/core/audit.py.
//
// Each node writes one record for every administrative request it handles, refused and unauthenticated ones included, before it
// answers. The file, audit.log, has one record per line: canonical JSON, which escapes every line feed inside a text, so a line is always
// exactly one record, whatever a request held. The fields:
//
//	seq, time_ms     the number of the record (1, 2, ...) and the node's wall clock in milliseconds
//	node, remote     the node, and the address the request came from
//	key, principal   the key ID the request claimed, and the identity if its signature was right (else null)
//	request          method, path, and the operation's id, kind and zone when it was a write that could be read
//	status           the HTTP status of the answer
//	outcome, code    accepted, rejected or unknown for a write the node took; refused for any refusal; read for a read that was
//	                 answered. The code of the answer, if it had one
//	version, index   for an accepted or rejected write
//	prev             the SHA-256 of the previous line, in lowercase hexadecimal; null for the first record
//
// prev chains the records. CheckChain walks the file and reports where the chain first breaks: a line that was changed, removed or
// inserted shows at the next line, whose prev or seq no longer fits. The chain is not signed, so it shows a casual change, not one by
// someone who controls the node and rebuilds it (DS-03 8.5). Two changes it cannot show at all: removing whole records from the end,
// and changing the last record, which has no next line to witness it.
//
// A last line with no line feed is a write that a crash interrupted. Since the record of a write is flushed before the answer, that
// request was never answered, so the writer cuts the line off when the node starts (ReadTail). ReadTail is given the end of the file or
// all of it, and in both cases the buffer must start at a line boundary.
//
// Pure functions: the endpoint (A4) gathers the fields, and the file goes through the file store port.

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"unicode/utf8"

	"p18/internal/canonical"
)

// AuditOutcomes are the outcomes a record can have.
var AuditOutcomes = []string{"accepted", "rejected", "unknown", "refused", "read"}

// MaxAuditPath is the longest path a record keeps: a longer one is cut, so a request cannot make the audit file grow by its own size.
const MaxAuditPath = 256

var (
	auditFields = []string{"seq", "time_ms", "node", "remote", "key", "principal", "request", "status", "outcome", "code", "version", "index",
		"prev"}
	requestFields = []string{"method", "path", "id", "kind", "zone"}
)

// AuditEntry is what the endpoint knows about one request and its answer. EncodeRecord adds seq and prev. A nil pointer is null in the
// record.
type AuditEntry struct {
	TimeMs                     int64
	Node, Remote, Method, Path string
	Status                     int
	Outcome                    string
	Key, Principal, OpID, Kind *string
	Zone, Code                 *string
	Version, Index             *uint64
}

func outcomeKnown(outcome any) bool {
	for _, known := range AuditOutcomes {
		if outcome == known {
			return true
		}
	}
	return false
}

func orNil[T any](p *T) any {
	if p == nil {
		return nil
	}
	return *p
}

// cut is the path as a record keeps it: its first MaxAuditPath characters (code points, as Python counts them) and "..." when it is
// longer.
func cut(path string) string {
	if utf8.RuneCountInString(path) <= MaxAuditPath {
		return path
	}
	runes := []rune(path)
	return string(runes[:MaxAuditPath]) + "..."
}

// EncodeRecord is one line of the file, with its line feed. prev is the hash of the line before, or "" for the first record, which has
// none. The error is for an entry the endpoint should never make: an unknown outcome, or a text that is not UTF-8.
func EncodeRecord(entry AuditEntry, seq uint64, prev string) ([]byte, error) {
	if !outcomeKnown(entry.Outcome) {
		return nil, errors.New("unknown outcome " + canonical.Repr(entry.Outcome))
	}
	var prevValue any
	if prev != "" {
		prevValue = prev
	}
	record := map[string]any{
		"seq": seq, "time_ms": entry.TimeMs, "node": entry.Node, "remote": entry.Remote,
		"key": orNil(entry.Key), "principal": orNil(entry.Principal),
		"request": map[string]any{"method": entry.Method, "path": cut(entry.Path), "id": orNil(entry.OpID), "kind": orNil(entry.Kind),
			"zone": orNil(entry.Zone)},
		"status": entry.Status, "outcome": entry.Outcome, "code": orNil(entry.Code),
		"version": orNil(entry.Version), "index": orNil(entry.Index), "prev": prevValue,
	}
	data, err := canonical.Encode(record)
	if err != nil {
		return nil, err
	}
	return append(data, '\n'), nil
}

// LineHash is the SHA-256 of one line without its line feed: what the next record's prev holds.
func LineHash(line []byte) string {
	sum := sha256.Sum256(bytes.TrimRight(line, "\n"))
	return hex.EncodeToString(sum[:])
}

// AuditTail is where a writer goes on after a restart: the seq and the prev of the next record ("" for none), and the bytes of whole
// lines. Anything after Size is a torn line to cut off.
type AuditTail struct {
	Seq  uint64
	Prev string
	Size int
}

// ReadTail is where to go on writing after the records in data. It reads only the last whole line, so a node starts whatever the rest of
// the file holds; CheckChain is the tool that judges the file.
func ReadTail(data []byte) AuditTail {
	size := bytes.LastIndexByte(data, '\n') + 1
	if size == 0 {
		return AuditTail{1, "", 0}
	}
	start := bytes.LastIndexByte(data[:size-1], '\n') + 1
	last := data[start:size]
	var seq int64
	value, err := canonical.Decode(bytes.TrimRight(last, "\n"))
	if record, ok := value.(map[string]any); err == nil && ok && isCount(record["seq"]) {
		seq = record["seq"].(int64)
	} else {
		seq = int64(bytes.Count(data[:size], []byte("\n"))) // a damaged last line: number the next one by its place
	}
	return AuditTail{uint64(seq) + 1, LineHash(last), size}
}

// AuditReport is what CheckChain found: the whole lines read before the chain broke (or all of them), the 1-based line where it first
// breaks (0 for none) and why, and whether the last line has no line feed, a write that a crash interrupted.
type AuditReport struct {
	Records int
	Broken  int
	Reason  string
	Torn    bool
}

// CheckChain walks the whole file and reports the first place where the chain breaks [DS-03 8.5; test plan SEC-10].
func CheckChain(data []byte) AuditReport {
	lines := bytes.Split(data, []byte("\n"))
	torn := len(lines[len(lines)-1]) > 0
	whole := lines[:len(lines)-1]
	prev := ""
	for i, line := range whole {
		number := i + 1
		if problem := lineProblem(line, number, prev); problem != "" {
			return AuditReport{number - 1, number, problem, torn}
		}
		prev = LineHash(line)
	}
	return AuditReport{len(whole), 0, "", torn}
}

func sameKeys(value map[string]any, fields []string) bool {
	if len(value) != len(fields) {
		return false
	}
	for _, field := range fields {
		if _, ok := value[field]; !ok {
			return false
		}
	}
	return true
}

func lineProblem(line []byte, number int, prev string) string {
	value, err := canonical.Decode(line)
	if err != nil {
		return "not a record in canonical JSON: " + err.Error()
	}
	record, ok := value.(map[string]any)
	if !ok || !sameKeys(record, auditFields) {
		return "not a record: the fields are not those of DS-03 8.5"
	}
	if request, ok := record["request"].(map[string]any); !ok || !sameKeys(request, requestFields) {
		return "not a record: the request fields are not those of DS-03 8.5"
	}
	if !outcomeKnown(record["outcome"]) {
		return "unknown outcome " + canonical.Repr(record["outcome"])
	}
	if seq := record["seq"]; !isCount(seq) || seq.(int64) != int64(number) {
		if number == 1 {
			return fmt.Sprintf("the first record has seq %s, not 1: records were removed from the start", canonical.Repr(seq))
		}
		return fmt.Sprintf("seq %s where %d was due: a record was removed or inserted before this one", canonical.Repr(seq), number)
	}
	var want any
	if prev != "" {
		want = prev
	}
	if record["prev"] != want {
		if number == 1 {
			return "the first record has a prev: records were removed from the start"
		}
		return fmt.Sprintf("prev is not the hash of line %d: that line was changed, or a line was removed or inserted", number-1)
	}
	return ""
}

// isCount is whether a decoded value is an integer of at least 1. A bool is not one, though Python counts true as 1.
func isCount(value any) bool {
	n, ok := value.(int64)
	return ok && n >= 1
}
