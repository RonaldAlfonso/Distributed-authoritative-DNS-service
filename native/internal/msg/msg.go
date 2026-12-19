package msg

// The frame and the rules of the receiver, as src/p18/core/msg.py:
//
//	offset  size  field
//	0       4     magic "P18N"
//	4       1     version = 1
//	5       1     type (1 to 8)
//	6       2     flags: bit 0 = a MAC follows the body
//	8       4     body length, unsigned, big-endian, at most MaxBody
//	12      N     body: a canonical JSON object (package canonical)
//	12+N    32    MAC, if flag bit 0: HMAC-SHA256 of the bytes before it, under the cluster key
//
// Every body starts with cluster, from, boot and seq. A frame with a wrong magic, version, length, MAC or cluster, or an unknown type,
// is dropped; a field the receiver does not know is ignored; a field it needs that is missing or of the wrong type drops the frame.
// Nothing here panics on input: every problem is a *FrameError.

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"strings"
	"unicode/utf8"

	"p18/internal/canonical"
	"p18/internal/state"
)

const (
	Magic            = "P18N"
	Version          = 1
	Header           = 12
	MACLength        = 32
	FlagMAC          = 1
	MaxBody          = 1024*1024 + 64*1024
	MaxEntries       = 64
	MaxEntriesBytes  = 1024 * 1024
	MaxDigests       = 64
	MaxSnapshotChunk = 256 * 1024
	MaxName          = 128
	MaxInt           = math.MaxInt64
)

// The type numbers of the table in architecture section 4.
const (
	TypePreVote         = 1
	TypePreVoteReply    = 2
	TypeRequestVote     = 3
	TypeVoteReply       = 4
	TypeAppendEntries   = 5
	TypeAppendReply     = 6
	TypeInstallSnapshot = 7
	TypeSnapshotReply   = 8
)

// Message is one of the eight messages of the protocol.
type Message interface {
	Type() uint8
	fields() []field
}

type PreVote struct {
	Term         uint64
	Candidate    string
	LastLogIndex uint64
	LastLogTerm  uint64
}

type PreVoteReply struct {
	Term    uint64
	ForTerm uint64
	Granted bool
}

type RequestVote struct {
	Term         uint64
	Candidate    string
	LastLogIndex uint64
	LastLogTerm  uint64
}

type VoteReply struct {
	Term    uint64
	Granted bool
}

// Entry is one log entry as it travels: its index and term, and the other fields of DS-03 4.4 (k, id, p, at, op) as canonical JSON
// values. What the command means belongs to the replicated state machine; this package checks the shape (CheckEntry) and that the state
// machine can read the operation.
type Entry struct {
	Index   uint64
	Term    uint64
	Command map[string]any
}

// Digest is the version and hash of one zone, sent by the leader so a follower can find a zone that diverged.
type Digest struct {
	Zone    string
	Version uint64
	Hash    string // SHA-256, 64 lowercase hexadecimal characters
}

type AppendEntries struct {
	Term      uint64
	Leader    string
	PrevIndex uint64
	PrevTerm  uint64
	Entries   []Entry // at most MaxEntries
	Commit    uint64
	Ready     bool   // the leader has committed an entry of its own term, so Commit is exact
	SentUs    uint64 // the leader's own time, echoed back so it can date the acknowledgement
	Digests   []Digest
}

type AppendReply struct {
	Term       uint64
	Success    bool
	MatchIndex uint64
	SentUs     uint64 // the value of the AppendEntries being answered
	Hint       uint64 // on failure: where the leader should retry
}

type InstallSnapshot struct {
	Term     uint64
	Leader   string
	Index    uint64
	SnapTerm uint64
	Total    uint64 // size of the whole snapshot in octets
	SHA256   string // of the whole snapshot, lowercase hexadecimal
	Offset   uint64
	Data     []byte // this chunk, at most MaxSnapshotChunk octets
	Done     bool
}

type SnapshotReply struct {
	Term       uint64
	Index      uint64
	NextOffset uint64
	OK         bool
}

func (PreVote) Type() uint8         { return TypePreVote }
func (PreVoteReply) Type() uint8    { return TypePreVoteReply }
func (RequestVote) Type() uint8     { return TypeRequestVote }
func (VoteReply) Type() uint8       { return TypeVoteReply }
func (AppendEntries) Type() uint8   { return TypeAppendEntries }
func (AppendReply) Type() uint8     { return TypeAppendReply }
func (InstallSnapshot) Type() uint8 { return TypeInstallSnapshot }
func (SnapshotReply) Type() uint8   { return TypeSnapshotReply }

// Envelope is a message with what the four common fields say about it.
type Envelope struct {
	Cluster string
	Sender  string
	Boot    uint64
	Seq     uint64
	Message Message
}

// FrameError says why a frame was dropped. Code is meant for a counter, Detail for a log line.
type FrameError struct {
	Code   string // bad_magic bad_version bad_length bad_mac wrong_cluster unknown_type malformed too_large
	Detail string
}

func (e *FrameError) Error() string {
	if e.Detail != "" {
		return e.Code + ": " + e.Detail
	}
	return e.Code
}

func fail(code, format string, args ...any) *FrameError {
	return &FrameError{code, fmt.Sprintf(format, args...)}
}

// --- fields ---------------------------------------------------------------------------------------

// The kinds of wire field, as _FIELDS of msg.py. u: unsigned integer, s: node name, b: boolean, h: SHA-256 in hexadecimal,
// e: entries, d: digests, x: base64 data.
type field struct {
	name string
	kind byte
	ptr  any
}

func (m *PreVote) ptrs() []field {
	return []field{{"term", 'u', &m.Term}, {"candidate", 's', &m.Candidate}, {"last_log_index", 'u', &m.LastLogIndex}, {"last_log_term", 'u', &m.LastLogTerm}}
}
func (m *PreVoteReply) ptrs() []field {
	return []field{{"term", 'u', &m.Term}, {"for_term", 'u', &m.ForTerm}, {"granted", 'b', &m.Granted}}
}
func (m *RequestVote) ptrs() []field {
	return []field{{"term", 'u', &m.Term}, {"candidate", 's', &m.Candidate}, {"last_log_index", 'u', &m.LastLogIndex}, {"last_log_term", 'u', &m.LastLogTerm}}
}
func (m *VoteReply) ptrs() []field {
	return []field{{"term", 'u', &m.Term}, {"granted", 'b', &m.Granted}}
}
func (m *AppendEntries) ptrs() []field {
	return []field{{"term", 'u', &m.Term}, {"leader", 's', &m.Leader}, {"prev_index", 'u', &m.PrevIndex}, {"prev_term", 'u', &m.PrevTerm},
		{"entries", 'e', &m.Entries}, {"commit", 'u', &m.Commit}, {"ready", 'b', &m.Ready}, {"sent_us", 'u', &m.SentUs}, {"digests", 'd', &m.Digests}}
}
func (m *AppendReply) ptrs() []field {
	return []field{{"term", 'u', &m.Term}, {"success", 'b', &m.Success}, {"match_index", 'u', &m.MatchIndex}, {"sent_us", 'u', &m.SentUs}, {"hint", 'u', &m.Hint}}
}
func (m *InstallSnapshot) ptrs() []field {
	return []field{{"term", 'u', &m.Term}, {"leader", 's', &m.Leader}, {"index", 'u', &m.Index}, {"snap_term", 'u', &m.SnapTerm},
		{"total", 'u', &m.Total}, {"sha256", 'h', &m.SHA256}, {"offset", 'u', &m.Offset}, {"data", 'x', &m.Data}, {"done", 'b', &m.Done}}
}
func (m *SnapshotReply) ptrs() []field {
	return []field{{"term", 'u', &m.Term}, {"index", 'u', &m.Index}, {"next_offset", 'u', &m.NextOffset}, {"ok", 'b', &m.OK}}
}

func (m PreVote) fields() []field         { return m.ptrs() }
func (m PreVoteReply) fields() []field    { return m.ptrs() }
func (m RequestVote) fields() []field     { return m.ptrs() }
func (m VoteReply) fields() []field       { return m.ptrs() }
func (m AppendEntries) fields() []field   { return m.ptrs() }
func (m AppendReply) fields() []field     { return m.ptrs() }
func (m InstallSnapshot) fields() []field { return m.ptrs() }
func (m SnapshotReply) fields() []field   { return m.ptrs() }

// A new empty message of each type, and the fields that may be missing on the wire.
func newMessage(kind uint8) (Message, []field) {
	switch kind {
	case TypePreVote:
		m := &PreVote{}
		return m, m.ptrs()
	case TypePreVoteReply:
		m := &PreVoteReply{}
		return m, m.ptrs()
	case TypeRequestVote:
		m := &RequestVote{}
		return m, m.ptrs()
	case TypeVoteReply:
		m := &VoteReply{}
		return m, m.ptrs()
	case TypeAppendEntries:
		m := &AppendEntries{}
		return m, m.ptrs()
	case TypeAppendReply:
		m := &AppendReply{}
		return m, m.ptrs()
	case TypeInstallSnapshot:
		m := &InstallSnapshot{}
		return m, m.ptrs()
	case TypeSnapshotReply:
		m := &SnapshotReply{}
		return m, m.ptrs()
	}
	return nil, nil
}

// deref returns the message value a decoder filled through its pointer.
func deref(m Message) Message {
	switch v := m.(type) {
	case *PreVote:
		return *v
	case *PreVoteReply:
		return *v
	case *RequestVote:
		return *v
	case *VoteReply:
		return *v
	case *AppendEntries:
		return *v
	case *AppendReply:
		return *v
	case *InstallSnapshot:
		return *v
	case *SnapshotReply:
		return *v
	}
	return m
}

func optional(kind uint8, name string) bool { return kind == TypeAppendEntries && name == "digests" }

func isUint(v uint64) bool { return v <= MaxInt }

func isName(s string) bool {
	n := utf8.RuneCountInString(s)
	return utf8.ValidString(s) && n >= 1 && n <= MaxName
}

func isHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if c := s[i]; !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

// --- entries ----------------------------------------------------------------------------------------

// checkOperation checks the operation of an "op" entry beyond its shape, as the replicated state machine reads it: an entry whose
// operation cannot be read drops the frame (msg.py, _read_field).
func checkOperation(entry map[string]any) error {
	_, _, command, err := state.EntryFromJSON(entry)
	if err != nil {
		return err
	}
	if command.Malformed != "" {
		return errors.New(command.Malformed)
	}
	return nil
}

func intField(obj map[string]any, name string) (uint64, bool) {
	v, ok := obj[name].(int64)
	return uint64(v), ok && v >= 0
}

func sameKeys(obj map[string]any, keys ...string) bool {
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

// CheckEntry reads one entry from its JSON object, with the rules of state.entry_from_json: i and t non-negative integers; a no-op has
// only i t k; an operation has exactly i t k id p at op.
func CheckEntry(raw any) (Entry, error) {
	obj, ok := raw.(map[string]any)
	if !ok {
		return Entry{}, fmt.Errorf("an entry must be an object")
	}
	index, ok := intField(obj, "i")
	if !ok {
		return Entry{}, fmt.Errorf("field i must be a non-negative integer")
	}
	term, ok := intField(obj, "t")
	if !ok {
		return Entry{}, fmt.Errorf("field t must be a non-negative integer")
	}
	switch obj["k"] {
	case "noop":
		if !sameKeys(obj, "i", "t", "k") {
			return Entry{}, fmt.Errorf("a no-op entry has only the fields i t k")
		}
	case "op":
		if !sameKeys(obj, "i", "t", "k", "id", "p", "at", "op") {
			return Entry{}, fmt.Errorf("an operation entry has the fields i t k id p at op")
		}
	default:
		return Entry{}, fmt.Errorf("unknown entry kind %s", pyRepr(obj["k"]))
	}
	command := make(map[string]any, len(obj)-2)
	for k, v := range obj {
		if k != "i" && k != "t" {
			command[k] = v
		}
	}
	return Entry{index, term, command}, nil
}

// pyRepr writes a value roughly as Python's repr does, for the detail of an error.
func pyRepr(v any) string {
	switch x := v.(type) {
	case nil:
		return "None"
	case string:
		return "'" + x + "'"
	case bool:
		if x {
			return "True"
		}
		return "False"
	}
	return fmt.Sprint(v)
}

// EntryJSON is the entry as a JSON object: the fields i t k id p at op of DS-03 4.4.
func EntryJSON(e Entry) map[string]any {
	obj := make(map[string]any, len(e.Command)+2)
	for k, v := range e.Command {
		obj[k] = v
	}
	obj["i"] = e.Index
	obj["t"] = e.Term
	return obj
}

func checkEntryToSend(e Entry) error {
	if !isUint(e.Index) || !isUint(e.Term) {
		return fmt.Errorf("an entry is (index, term, Command)")
	}
	if _, clash := e.Command["i"]; clash {
		return fmt.Errorf("an entry is (index, term, Command)")
	}
	if _, clash := e.Command["t"]; clash {
		return fmt.Errorf("an entry is (index, term, Command)")
	}
	obj := EntryJSON(e)
	if _, err := canonical.Encode(obj); err != nil {
		return fmt.Errorf("an entry is (index, term, Command)")
	}
	back, err := CheckEntry(normalize(obj))
	if err != nil {
		return fmt.Errorf("an entry is (index, term, Command)")
	}
	if back.Command["k"] == "op" {
		if err := checkOperation(normalize(obj).(map[string]any)); err != nil {
			return fmt.Errorf("an entry is (index, term, Command)")
		}
	}
	return nil
}

// normalize turns a value into what Decode would give for its bytes, so the sender checks what the receiver will see.
func normalize(v any) any {
	data, err := canonical.Encode(v)
	if err != nil {
		return nil
	}
	back, _ := canonical.Decode(data)
	return back
}

// --- encoding --------------------------------------------------------------------------------------

func fieldToJSON(f field) any {
	switch f.kind {
	case 'u':
		return *f.ptr.(*uint64)
	case 's', 'h':
		return *f.ptr.(*string)
	case 'b':
		return *f.ptr.(*bool)
	case 'e':
		entries := *f.ptr.(*[]Entry)
		out := make([]any, len(entries))
		for i, e := range entries {
			out[i] = EntryJSON(e)
		}
		return out
	case 'd':
		digests := *f.ptr.(*[]Digest)
		out := make([]any, len(digests))
		for i, d := range digests {
			out[i] = map[string]any{"zone": d.Zone, "version": d.Version, "hash": d.Hash}
		}
		return out
	case 'x':
		return base64.StdEncoding.EncodeToString(*f.ptr.(*[]byte))
	}
	return nil
}

// checkMessage is what a sender must not send. The receiver checks the same things again on what arrives.
func checkMessage(m Message) string {
	for _, f := range m.fields() {
		switch f.kind {
		case 'u':
			if !isUint(*f.ptr.(*uint64)) {
				return f.name + " must be an integer from 0 to 2^63-1"
			}
		case 's':
			if !isName(*f.ptr.(*string)) {
				return fmt.Sprintf("%s must be a node name of 1 to %d characters", f.name, MaxName)
			}
		case 'h':
			if !isHex64(*f.ptr.(*string)) {
				return f.name + " must be 64 lowercase hexadecimal characters"
			}
		case 'e':
			entries := *f.ptr.(*[]Entry)
			if len(entries) > MaxEntries {
				return fmt.Sprintf("an AppendEntries carries at most %d entries", MaxEntries)
			}
			for _, e := range entries {
				if err := checkEntryToSend(e); err != nil {
					return err.Error()
				}
			}
		case 'd':
			digests := *f.ptr.(*[]Digest)
			if len(digests) > MaxDigests {
				return fmt.Sprintf("a message carries at most %d digests", MaxDigests)
			}
			for _, d := range digests {
				if !utf8.ValidString(d.Zone) || !isUint(d.Version) || !isHex64(d.Hash) {
					return "a digest is (zone, version, hash)"
				}
			}
		case 'x':
			if len(*f.ptr.(*[]byte)) > MaxSnapshotChunk {
				return fmt.Sprintf("data is at most %d octets", MaxSnapshotChunk)
			}
		}
	}
	return ""
}

// EncodeFrame builds the frame of one message. With a key (not empty) the frame carries its MAC.
func EncodeFrame(m Message, cluster, sender string, boot, seq uint64, key []byte) ([]byte, *FrameError) {
	if m == nil {
		return nil, fail("malformed", "not a message of the protocol")
	}
	m = deref(m)
	if problem := checkMessage(m); problem != "" {
		return nil, fail("malformed", "%s", problem)
	}
	if !isName(cluster) || !isName(sender) || !isUint(boot) || !isUint(seq) {
		return nil, fail("malformed", "cluster, sender, boot and seq are required")
	}
	body := map[string]any{"cluster": cluster, "from": sender, "boot": boot, "seq": seq}
	for _, f := range m.fields() {
		body[f.name] = fieldToJSON(f)
	}
	if _, ok := m.(AppendEntries); ok {
		size, err := canonical.Encode(body["entries"])
		if err != nil || len(size) > MaxEntriesBytes {
			return nil, fail("too_large", "the entries of one message are at most %d octets", MaxEntriesBytes)
		}
	}
	data, err := canonical.Encode(body)
	if err != nil {
		return nil, fail("malformed", "%s", err)
	}
	if len(data) > MaxBody {
		return nil, fail("too_large", "a body is at most %d octets", MaxBody)
	}
	var flags uint16
	if len(key) > 0 {
		flags = FlagMAC
	}
	frame := make([]byte, Header, Header+len(data)+MACLength)
	copy(frame, Magic)
	frame[4], frame[5] = Version, m.Type()
	binary.BigEndian.PutUint16(frame[6:8], flags)
	binary.BigEndian.PutUint32(frame[8:12], uint32(len(data)))
	frame = append(frame, data...)
	if len(key) > 0 {
		mac := hmac.New(sha256.New, key)
		mac.Write(frame)
		frame = mac.Sum(frame)
	}
	return frame, nil
}

// --- decoding --------------------------------------------------------------------------------------

// TotalLength is the length of the whole frame from its first 12 octets: what a reader of a byte stream needs. ok is false if the header
// is not one of ours or its length is out of bounds.
func TotalLength(header []byte) (n int, ok bool) {
	if len(header) < Header || string(header[:4]) != Magic || header[4] != Version {
		return 0, false
	}
	length := binary.BigEndian.Uint32(header[8:12])
	if length > MaxBody {
		return 0, false
	}
	n = Header + int(length)
	if binary.BigEndian.Uint16(header[6:8])&FlagMAC != 0 {
		n += MACLength
	}
	return n, true
}

func readField(f field, value any) string {
	switch f.kind {
	case 'u':
		v, ok := value.(int64)
		if !ok || v < 0 {
			return "must be an integer from 0 to 2^63-1"
		}
		*f.ptr.(*uint64) = uint64(v)
	case 's':
		v, ok := value.(string)
		if !ok || !isName(v) {
			return "must be a node name"
		}
		*f.ptr.(*string) = v
	case 'b':
		v, ok := value.(bool)
		if !ok {
			return "must be a boolean"
		}
		*f.ptr.(*bool) = v
	case 'h':
		v, ok := value.(string)
		if !ok || !isHex64(v) {
			return "must be 64 lowercase hexadecimal characters"
		}
		*f.ptr.(*string) = v
	case 'e':
		list, ok := value.([]any)
		if !ok || len(list) > MaxEntries {
			return fmt.Sprintf("must be a list of at most %d entries", MaxEntries)
		}
		var entries []Entry
		for i, raw := range list {
			e, err := CheckEntry(raw)
			if err != nil {
				return fmt.Sprintf("entry %d: %s", i, err)
			}
			if e.Command["k"] == "op" {
				if err := checkOperation(raw.(map[string]any)); err != nil {
					return fmt.Sprintf("entry %d has an operation that cannot be read: %s", i, err)
				}
			}
			entries = append(entries, e)
		}
		*f.ptr.(*[]Entry) = entries
	case 'd':
		list, ok := value.([]any)
		if !ok || len(list) > MaxDigests {
			return fmt.Sprintf("must be a list of at most %d digests", MaxDigests)
		}
		var digests []Digest
		for _, raw := range list {
			obj, ok := raw.(map[string]any)
			zone, zok := obj["zone"].(string)
			version, vok := obj["version"].(int64)
			hash, hok := obj["hash"].(string)
			if !ok || !zok || !vok || version < 0 || !hok || !isHex64(hash) {
				return "a digest is {zone, version, hash}"
			}
			digests = append(digests, Digest{zone, uint64(version), hash})
		}
		*f.ptr.(*[]Digest) = digests
	case 'x':
		text, ok := value.(string)
		if !ok {
			return "must be a base64 string"
		}
		if strings.ContainsAny(text, "\r\n") { // Go's decoder skips them; Python's validate=True does not
			return "is not valid base64"
		}
		data, err := base64.StdEncoding.DecodeString(text)
		if err != nil {
			return "is not valid base64"
		}
		if len(data) > MaxSnapshotChunk {
			return fmt.Sprintf("is more than %d octets", MaxSnapshotChunk)
		}
		*f.ptr.(*[]byte) = data
	}
	return ""
}

// DecodeFrame reads one frame addressed to cluster. With a key (not nil) the MAC is required and checked first.
func DecodeFrame(data []byte, cluster string, key []byte) (Envelope, *FrameError) {
	if len(data) < Header {
		return Envelope{}, fail("bad_length", "shorter than the 12 octet header")
	}
	if string(data[:4]) != Magic {
		return Envelope{}, &FrameError{Code: "bad_magic"}
	}
	if data[4] != Version {
		return Envelope{}, fail("bad_version", "version %d", data[4])
	}
	kind := data[5]
	flags := binary.BigEndian.Uint16(data[6:8])
	length := binary.BigEndian.Uint32(data[8:12])
	if length > MaxBody {
		return Envelope{}, fail("bad_length", "body of %d octets", length)
	}
	hasMAC := flags&FlagMAC != 0
	expected := Header + int(length)
	if hasMAC {
		expected += MACLength
	}
	if len(data) != expected {
		return Envelope{}, fail("bad_length", "the header says %d octets, the frame has %d", expected, len(data))
	}
	if key != nil {
		if !hasMAC {
			return Envelope{}, fail("bad_mac", "a MAC is required")
		}
		mac := hmac.New(sha256.New, key)
		mac.Write(data[:len(data)-MACLength])
		if !hmac.Equal(mac.Sum(nil), data[len(data)-MACLength:]) {
			return Envelope{}, fail("bad_mac", "the MAC does not match")
		}
	} else if hasMAC {
		return Envelope{}, fail("bad_mac", "a MAC came but no key is configured")
	}
	message, fields := newMessage(kind)
	if message == nil {
		return Envelope{}, fail("unknown_type", "type %d", kind)
	}
	decoded, err := canonical.Decode(data[Header : Header+int(length)])
	if err != nil {
		return Envelope{}, fail("malformed", "%s", err)
	}
	body, ok := decoded.(map[string]any)
	if !ok {
		return Envelope{}, fail("malformed", "the body is not an object")
	}
	if got, ok := body["cluster"].(string); !ok || got != cluster {
		return Envelope{}, fail("wrong_cluster", "%s", pyRepr(body["cluster"]))
	}
	sender, sok := body["from"].(string)
	boot, bok := body["boot"].(int64)
	seq, qok := body["seq"].(int64)
	if !sok || !isName(sender) || !bok || boot < 0 || !qok || seq < 0 {
		return Envelope{}, fail("malformed", "from, boot and seq are required")
	}
	for _, f := range fields {
		value, present := body[f.name]
		if !present {
			if optional(kind, f.name) {
				continue
			}
			return Envelope{}, fail("malformed", "missing field %s", f.name)
		}
		if problem := readField(f, value); problem != "" {
			return Envelope{}, fail("malformed", "%s %s", f.name, problem)
		}
	}
	return Envelope{cluster, sender, uint64(boot), uint64(seq), deref(message)}, nil
}

// --- the sender and the receiver's memory -------------------------------------------------------------

// Sender numbers the frames of one node in one boot.
type Sender struct {
	Cluster, Node string
	Boot, Seq     uint64
	Key           []byte
}

func NewSender(cluster, node string, boot uint64, key []byte) *Sender {
	return &Sender{Cluster: cluster, Node: node, Boot: boot, Key: key}
}

// Frame builds the next frame. A frame that could not be built does not use a number.
func (s *Sender) Frame(m Message) ([]byte, *FrameError) {
	data, err := EncodeFrame(m, s.Cluster, s.Node, s.Boot, s.Seq+1, s.Key)
	if err == nil {
		s.Seq++
	}
	return data, err
}

// Verdict says what to do with a frame that decoded.
type Verdict struct {
	Process     bool // false: drop the frame
	ExtendLease bool // false: handle an AppendEntries but do not count it as a sign of life
}

// PeerTracker is what a node remembers about each sender to tell old frames from new ones.
type PeerTracker struct {
	latest map[string][2]uint64 // sender -> boot, highest seq
}

func NewPeerTracker() *PeerTracker { return &PeerTracker{latest: map[string][2]uint64{}} }

func (t *PeerTracker) Check(e Envelope) Verdict {
	seen, known := t.latest[e.Sender]
	if !known || e.Boot > seen[0] {
		t.latest[e.Sender] = [2]uint64{e.Boot, e.Seq} // a new process: its counter starts again
		return Verdict{true, true}
	}
	if e.Boot < seen[0] {
		return Verdict{false, false} // a frame from a process that has since been replaced
	}
	fresh := e.Seq > seen[1]
	if fresh {
		t.latest[e.Sender] = [2]uint64{seen[0], e.Seq}
	}
	_, isAppend := e.Message.(AppendEntries)
	return Verdict{true, fresh || !isAppend}
}
