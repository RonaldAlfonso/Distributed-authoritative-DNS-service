package store

// The on-disk formats of DS-03 section 6. Port of the first part of src/p18/core/store.py.
//
// Every file of a node except snapshots is a sequence of records (DS-03 6.2):
//
//	length   4 bytes, big-endian   size of the payload, at most MaxPayload
//	crc      4 bytes, big-endian   CRC-32 (IEEE) of the length bytes and the payload
//	payload  length bytes          canonical JSON
//
// The CRC covers the length, so a damaged length is detected, and a length above MaxPayload is treated as damage without allocating
// anything.
//
// The payload of a log entry is one JSON object (DS-03 4.4): the fields of the command, which the node writes (id, p, at, op), plus the
// index i, the term t and the kind k that the store adds. A no-op entry has only i, t and k.
//
// A snapshot is not a record (DS-03 6.2):
//
//	magic    8 bytes               "P18SNAP1"
//	length   8 bytes, big-endian   size of the body
//	body     length bytes          canonical JSON
//	digest   32 bytes              SHA-256 of everything before it
//
// The body is the state the node writes plus the index and term of the last entry it includes, which the store adds.

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"sort"
	"strings"

	"p18/internal/canonical"
	"p18/internal/raft"
)

const (
	HeaderSize = 8
	MaxPayload = 1024*1024 + 4*1024 // one log entry (1 MiB) plus room for its fields

	kindNoop = "noop"
	kindOp   = "op"

	FormatVersion = 1 // of the files of a node; meta holds it
)

var SnapshotMagic = []byte("P18SNAP1")

const digestSize = 32

// Error is why the store refused something. Code is the stable identifier of DS-03.
type Error struct {
	Code   string
	Detail string
}

func (e *Error) Error() string {
	if e.Detail != "" {
		return e.Code + ": " + e.Detail
	}
	return e.Code
}

func serr(code, format string, args ...any) *Error { return &Error{code, fmt.Sprintf(format, args...)} }

// Tail is how the data of a file ends.
type Tail int

const (
	Clean   Tail = iota // the data ends exactly after the last whole record
	Torn                // an interrupted write: nothing valid follows the bad bytes
	Damaged             // bad bytes with a valid record after them: never truncate
)

func (t Tail) String() string { return [...]string{"clean", "torn", "damaged"}[t] }

type Record struct {
	Offset  int64 // where the record starts in the file
	Payload []byte
}

// Scan is what ReadRecords found in a file: the whole records with a good CRC from the start of the file, and the offset just after the
// last of them. The caller decides what to do with a torn tail: in the file being appended to it is truncated at End, because entries
// are acknowledged only after fsync (DS-03 6.5). In any other file a torn tail is damage too.
type Scan struct {
	Records []Record
	End     int64
	Tail    Tail
}

func crcOf(length, payload []byte) uint32 {
	return crc32.Update(crc32.ChecksumIEEE(length), crc32.IEEETable, payload)
}

// EncodeRecord frames a payload.
func EncodeRecord(payload []byte) ([]byte, *Error) {
	if len(payload) > MaxPayload {
		return nil, serr("too_large", "payload of %d bytes, the limit is %d", len(payload), MaxPayload)
	}
	out := binary.BigEndian.AppendUint32(nil, uint32(len(payload)))
	out = binary.BigEndian.AppendUint32(out, crcOf(out[:4], payload))
	return append(out, payload...), nil
}

// ReadRecords reads the records of a file.
func ReadRecords(data []byte) Scan {
	var records []Record
	offset := 0
	for offset < len(data) {
		payload, ok := recordAt(data, offset)
		if !ok {
			tail := Torn
			if validRecordAfter(data, offset+1) {
				tail = Damaged
			}
			return Scan{records, int64(offset), tail}
		}
		records = append(records, Record{int64(offset), payload})
		offset += HeaderSize + len(payload)
	}
	return Scan{records, int64(offset), Clean}
}

// recordAt is the payload of a whole record with a good CRC at offset.
func recordAt(data []byte, offset int) ([]byte, bool) {
	if len(data)-offset < HeaderSize {
		return nil, false
	}
	length := int(binary.BigEndian.Uint32(data[offset:]))
	crc := binary.BigEndian.Uint32(data[offset+4:])
	end := offset + HeaderSize + length
	if length > MaxPayload || end > len(data) {
		return nil, false
	}
	payload := data[offset+HeaderSize : end]
	if crcOf(data[offset:offset+4], payload) != crc {
		return nil, false
	}
	return payload, true
}

// validRecordAfter says whether a whole record with a good CRC starts anywhere at or after start. This tells a torn tail from damage in
// the middle: a length damaged in the middle of a file can point past its end and look like an interrupted write, and the records that
// follow show that it is not.
//
// MaxPayload is below 2^24, so the first byte of a valid record is zero, and the JSON text of payloads never contains one. A valid header
// is never all zeros (an empty payload has CRC 0x2144df1c), so inside a run of zeros a record can only start in its last 7 bytes.
func validRecordAfter(data []byte, start int) bool {
	q := start
	for {
		if q > len(data) {
			return false
		}
		k := bytes.IndexByte(data[q:], 0)
		if k < 0 {
			return false
		}
		q += k
		if len(data)-q < HeaderSize {
			return false
		}
		if allZero(data[q : q+HeaderSize]) {
			nonzero := -1
			for i := q; i < len(data); i++ {
				if data[i] != 0 {
					nonzero = i
					break
				}
			}
			if nonzero < 0 {
				return false
			}
			q = max(q+1, nonzero-HeaderSize+1)
			continue
		}
		if _, ok := recordAt(data, q); ok {
			return true
		}
		q++
	}
}

func allZero(b []byte) bool {
	for _, x := range b {
		if x != 0 {
			return false
		}
	}
	return true
}

func sortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// EncodeEntry is the payload of the record of a log entry. The command must be a canonical JSON object without the fields i, t and k. The
// node builds it, so an error here is a bug in the node.
func EncodeEntry(index uint64, e raft.Entry) ([]byte, *Error) {
	var fields map[string]any
	if e.Command == nil {
		fields = map[string]any{"k": kindNoop}
	} else {
		raw, err := canonical.Decode(e.Command)
		if err != nil {
			return nil, &Error{"bad_command", err.Error()}
		}
		command, ok := raw.(map[string]any)
		if !ok {
			return nil, &Error{"bad_command", "the command is not a JSON object"}
		}
		var clash []string
		for _, k := range []string{"i", "k", "t"} {
			if _, used := command[k]; used {
				clash = append(clash, k)
			}
		}
		if len(clash) > 0 {
			return nil, serr("bad_command", "the command uses the entry fields %s", strings.Join(clash, ", "))
		}
		fields = command
		fields["k"] = kindOp
	}
	fields["i"], fields["t"] = index, e.Term
	payload, err := canonical.Encode(fields)
	if err != nil {
		return nil, &Error{"bad_command", err.Error()}
	}
	return payload, nil
}

func positive(v any) (uint64, bool) {
	n, ok := v.(int64)
	return uint64(n), ok && n >= 1
}

func nonNegative(v any) (uint64, bool) {
	n, ok := v.(int64)
	return uint64(n), ok && n >= 0
}

// DecodeEntry is the index and the entry in the payload of a record, or why it is not a log entry.
func DecodeEntry(payload []byte) (uint64, raft.Entry, *Error) {
	raw, err := canonical.Decode(payload)
	if err != nil {
		return 0, raft.Entry{}, &Error{"bad_entry", err.Error()}
	}
	fields, ok := raw.(map[string]any)
	if !ok {
		return 0, raft.Entry{}, &Error{"bad_entry", "not a JSON object"}
	}
	index, okI := positive(fields["i"])
	term, okT := positive(fields["t"])
	kind := fields["k"]
	delete(fields, "i")
	delete(fields, "t")
	delete(fields, "k")
	if !okI || !okT {
		return 0, raft.Entry{}, &Error{"bad_entry", "the index and the term must be integers from 1"}
	}
	switch kind {
	case kindNoop:
		if len(fields) > 0 {
			return 0, raft.Entry{}, serr("bad_entry", "a no-op entry has the fields %s", strings.Join(sortedKeys(fields), ", "))
		}
		return index, raft.Entry{Term: term}, nil
	case kindOp:
		return index, raft.Entry{Term: term, Command: canonical.MustEncode(fields)}, nil
	}
	return 0, raft.Entry{}, serr("bad_entry", "unknown kind %s", canonical.Repr(kind))
}

// Snapshot is the applied state of a node at an index (DS-03 6.4). State is what the node builds, a canonical JSON object; the store
// never looks inside it.
type Snapshot struct {
	Index uint64 // the last entry the state includes
	Term  uint64 // the term of that entry
	State []byte
}

// EncodeSnapshot is the content of a snapshot file. An error here is a bug in the node.
func EncodeSnapshot(s Snapshot) ([]byte, *Error) {
	if s.Index < 1 || s.Term < 1 || s.Index > canonical.IntMax || s.Term > canonical.IntMax {
		return nil, &Error{"bad_state", "the index and the term must be integers from 1"}
	}
	raw, err := canonical.Decode(s.State)
	if err != nil {
		return nil, &Error{"bad_state", err.Error()}
	}
	state, ok := raw.(map[string]any)
	if !ok {
		return nil, &Error{"bad_state", "the state is not a JSON object"}
	}
	var clash []string
	for _, k := range []string{"index", "term"} {
		if _, used := state[k]; used {
			clash = append(clash, k)
		}
	}
	if len(clash) > 0 {
		return nil, serr("bad_state", "the state uses the snapshot fields %s", strings.Join(clash, ", "))
	}
	state["index"], state["term"] = s.Index, s.Term
	body, err := canonical.Encode(state)
	if err != nil {
		return nil, &Error{"bad_state", err.Error()}
	}
	data := append(append([]byte{}, SnapshotMagic...), binary.BigEndian.AppendUint64(nil, uint64(len(body)))...)
	data = append(data, body...)
	sum := sha256.Sum256(data)
	return append(data, sum[:]...), nil
}

// DecodeSnapshot is the snapshot in the content of a file, or why it is damaged.
func DecodeSnapshot(data []byte) (Snapshot, *Error) {
	start := len(SnapshotMagic) + 8
	if len(data) < start+digestSize || !bytes.HasPrefix(data, SnapshotMagic) {
		return Snapshot{}, &Error{"bad_snapshot", "not a snapshot"}
	}
	length := binary.BigEndian.Uint64(data[len(SnapshotMagic):])
	if length != uint64(len(data)-start-digestSize) {
		return Snapshot{}, &Error{"bad_snapshot", "the length does not match the size of the file"}
	}
	sum := sha256.Sum256(data[:len(data)-digestSize])
	if !bytes.Equal(sum[:], data[len(data)-digestSize:]) {
		return Snapshot{}, &Error{"bad_snapshot", "the SHA-256 does not match"}
	}
	raw, err := canonical.Decode(data[start : len(data)-digestSize])
	if err != nil {
		return Snapshot{}, &Error{"bad_snapshot", err.Error()}
	}
	body, ok := raw.(map[string]any)
	if !ok {
		return Snapshot{}, &Error{"bad_snapshot", "the body is not a JSON object"}
	}
	index, okI := positive(body["index"])
	term, okT := positive(body["term"])
	delete(body, "index")
	delete(body, "term")
	if !okI || !okT {
		return Snapshot{}, &Error{"bad_snapshot", "the index and the term must be integers from 1"}
	}
	return Snapshot{index, term, canonical.MustEncode(body)}, nil
}

// Hint is what a node knew when it was last current (DS-03 6.2). It is never needed for safety.
type Hint struct {
	LastCurrentMs uint64 // wall-clock time in ms of the end of the last freshness lease
	Commit        uint64 // the highest commit index the node had learned
}

func keysAre(obj map[string]any, keys ...string) bool {
	if len(obj) != len(keys) {
		return false
	}
	for _, k := range keys {
		if _, ok := obj[k]; !ok {
			return false
		}
	}
	return true
}

// DecodeHint is the hint in the file, or nil if it is missing (ok false) or damaged. A lost hint is not an error (DS-03 6.5 step 6): the
// node starts Expired, which errs toward not answering, and replays nothing until a leader announces the commit.
func DecodeHint(data []byte, ok bool) *Hint {
	obj, _ := singleRecord(data, ok).(map[string]any)
	if obj == nil || !keysAre(obj, "last_current_ms", "commit") {
		return nil
	}
	last, ok1 := nonNegative(obj["last_current_ms"])
	commit, ok2 := nonNegative(obj["commit"])
	if !ok1 || !ok2 {
		return nil
	}
	return &Hint{last, commit}
}

// Meta says whose files these are, written when the node is created and rewritten when it joins and when it starts (DS-03 6.1).
//
// Joining says that the node was created in a group that already exists, so it has not been given the state of the group yet: it must not
// vote until it has. BootMs is the highest boot number the node has used: the next start takes a larger one.
type Meta struct {
	Node    string
	Group   string
	Joining bool
	BootMs  uint64
}

// EncodeMeta is the content of the meta file. An error is a bad configuration.
func EncodeMeta(m Meta) ([]byte, error) {
	if m.Node == "" || m.Group == "" {
		return nil, fmt.Errorf("the node and the group must be names")
	}
	if m.BootMs > canonical.IntMax {
		return nil, fmt.Errorf("joining is a boolean and boot_ms a non-negative integer")
	}
	payload := canonical.MustEncode(map[string]any{"format": int64(FormatVersion), "node": m.Node, "group": m.Group, "joining": m.Joining,
		"boot": m.BootMs})
	return framed(payload), nil
}

// DecodeMeta is the owner of the files, or why they cannot be used. The format is checked first and alone, so that a later version of
// meta with other fields is reported as unknown_format and not as damage.
func DecodeMeta(data []byte) (Meta, *Error) {
	obj, _ := singleRecord(data, true).(map[string]any)
	format, okF := positive(obj["format"])
	if obj == nil || !okF {
		return Meta{}, &Error{"damaged_meta", "not a record with a format version"}
	}
	if format != FormatVersion {
		return Meta{}, serr("unknown_format", "format %d, this version reads %d", format, FormatVersion)
	}
	// The first version wrote only the node and the group: a member of a group created with it (not joining), with no boot number yet.
	if !keysAre(obj, "format", "node", "group") && !keysAre(obj, "format", "node", "group", "joining", "boot") {
		return Meta{}, &Error{"damaged_meta", "not a node and a group"}
	}
	node, ok1 := obj["node"].(string)
	group, ok2 := obj["group"].(string)
	if !ok1 || !ok2 || node == "" || group == "" {
		return Meta{}, &Error{"damaged_meta", "not a node and a group"}
	}
	joining, boot := any(false), any(int64(0))
	if v, ok := obj["joining"]; ok {
		joining = v
	}
	if v, ok := obj["boot"]; ok {
		boot = v
	}
	j, okJ := joining.(bool)
	b, okB := nonNegative(boot)
	if !okJ || !okB {
		return Meta{}, &Error{"damaged_meta", "joining and boot are a boolean and a non-negative integer"}
	}
	return Meta{node, group, j, b}, nil
}

// singleRecord is the JSON value of a file that holds one record, or nil if it is missing or damaged. These files are written with an
// atomic replace, so a torn record is damage too.
func singleRecord(data []byte, ok bool) any {
	if !ok {
		return nil
	}
	scan := ReadRecords(data)
	if scan.Tail != Clean || len(scan.Records) != 1 {
		return nil
	}
	value, err := canonical.Decode(scan.Records[0].Payload)
	if err != nil {
		return nil
	}
	return value
}

// framed is the record of a payload the store built: an error is a defect.
func framed(payload []byte) []byte {
	out, err := EncodeRecord(payload)
	if err != nil {
		panic("store: " + err.Error())
	}
	return out
}
