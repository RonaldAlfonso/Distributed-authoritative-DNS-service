package state

// Log entries as bytes (DS-03 4.4). Port of the first part of src/p18/core/state.py.

import (
	"errors"
	"fmt"
	"unicode/utf8"

	"p18/internal/canonical"
	"p18/internal/ops"
)

const (
	MaxZones           = 64
	MaxIDLength        = 64
	MaxPrincipalLength = 256

	KindOp   = "op"
	KindNoop = "noop"
)

// Command is what a log entry carries besides its index and term: the fields k id p at op of DS-03 4.4.
type Command struct {
	Kind      string // KindOp or KindNoop
	OpID      string
	Principal string
	At        int64 // the leader's time in milliseconds when it received the request: for the log and the audit trail, never for the state
	Op        *ops.Operation
	Malformed string // why an operation entry could not be read; Apply rejects it
}

// Noop is the command of the entry a new leader appends.
var Noop = Command{Kind: KindNoop}

// ValidOpID says whether text is an operation ID: 1 to 64 characters from A-Z a-z 0-9 - _ (DS-03 4.1).
func ValidOpID(text string) bool {
	if len(text) < 1 || len(text) > MaxIDLength {
		return false
	}
	for i := 0; i < len(text); i++ {
		c := text[i]
		if !('A' <= c && c <= 'Z' || 'a' <= c && c <= 'z' || '0' <= c && c <= '9' || c == '-' || c == '_') {
			return false
		}
	}
	return true
}

func validPrincipal(p string) bool {
	n := utf8.RuneCountInString(p) // Python counts characters
	return n >= 1 && n <= MaxPrincipalLength
}

// MakeOperationCommand checks the fields of an operation entry and builds its command.
func MakeOperationCommand(opID, principal string, at int64, op *ops.Operation) (Command, error) {
	if !ValidOpID(opID) {
		return Command{}, fmt.Errorf("an operation ID has 1 to %d characters from A-Z a-z 0-9 - _", MaxIDLength)
	}
	if !validPrincipal(principal) {
		return Command{}, fmt.Errorf("a principal has 1 to %d characters", MaxPrincipalLength)
	}
	if at < 0 {
		return Command{}, errors.New("at must be a non-negative integer")
	}
	if op == nil {
		return Command{}, errors.New("op is not an Operation")
	}
	return Command{Kind: KindOp, OpID: opID, Principal: principal, At: at, Op: op}, nil
}

// makeFromJSON is make_operation_command with the fields as JSON values.
func makeFromJSON(id, p, at any, op *ops.Operation) (Command, error) {
	opID, ok := id.(string)
	if !ok || !ValidOpID(opID) {
		return Command{}, fmt.Errorf("an operation ID has 1 to %d characters from A-Z a-z 0-9 - _", MaxIDLength)
	}
	principal, ok := p.(string)
	if !ok || !validPrincipal(principal) {
		return Command{}, fmt.Errorf("a principal has 1 to %d characters", MaxPrincipalLength)
	}
	when, ok := at.(int64)
	if !ok || when < 0 {
		return Command{}, errors.New("at must be a non-negative integer")
	}
	return MakeOperationCommand(opID, principal, when, op)
}

// CommandToJSON is the command as a JSON value: {"k":"noop"} or the fields k id p at op.
func CommandToJSON(c Command) map[string]any {
	if c.Kind == KindNoop {
		return map[string]any{"k": KindNoop}
	}
	return map[string]any{"k": KindOp, "id": c.OpID, "p": c.Principal, "at": c.At, "op": ops.ToJSON(c.Op)}
}

// EntryToJSON is the entry as a JSON value: the fields i t k id p at op of DS-03 4.4.
func EntryToJSON(index, term uint64, c Command) map[string]any {
	out := CommandToJSON(c)
	out["i"], out["t"] = index, term
	return out
}

// EncodeEntry is the canonical bytes of a log entry: what the log file holds.
func EncodeEntry(index, term uint64, c Command) []byte {
	return canonical.MustEncode(EntryToJSON(index, term, c))
}

func nonNegative(v any) (uint64, bool) {
	n, ok := v.(int64)
	return uint64(n), ok && n >= 0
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

// EntryFromJSON reads an entry from a decoded JSON value. An entry whose operation cannot be read still comes back, with Malformed set,
// because if it is in the log every node must reject it the same way. An entry whose frame is damaged does not.
func EntryFromJSON(raw any) (index, term uint64, c Command, err error) {
	obj, ok := raw.(map[string]any)
	if !ok {
		return 0, 0, Command{}, errors.New("an entry must be an object")
	}
	for _, name := range []string{"i", "t"} {
		if _, ok := nonNegative(obj[name]); !ok {
			return 0, 0, Command{}, fmt.Errorf("field %s must be a non-negative integer", name)
		}
	}
	index, _ = nonNegative(obj["i"])
	term, _ = nonNegative(obj["t"])
	switch obj["k"] {
	case KindNoop:
		if !keysAre(obj, "i", "t", "k") {
			return 0, 0, Command{}, errors.New("a no-op entry has only the fields i t k")
		}
		return index, term, Noop, nil
	case KindOp:
	default:
		return 0, 0, Command{}, fmt.Errorf("unknown entry kind %s", canonical.Repr(obj["k"]))
	}
	if !keysAre(obj, "i", "t", "k", "id", "p", "at", "op") {
		return 0, 0, Command{}, errors.New("an operation entry has the fields i t k id p at op")
	}
	op, problem := ops.FromJSON(obj["op"])
	if problem != nil {
		id, okID := obj["id"].(string)
		p, okP := obj["p"].(string)
		at, okAt := obj["at"].(int64)
		if !(okID && okP && okAt) {
			id, p, at = "", "", 0
		}
		return index, term, Command{Kind: KindOp, OpID: id, Principal: p, At: at, Malformed: problem.Error()}, nil
	}
	c, problem = makeFromJSON(obj["id"], obj["p"], obj["at"], op)
	if problem != nil {
		return index, term, Command{Kind: KindOp, Malformed: problem.Error()}, nil
	}
	return index, term, c, nil
}

// DecodeEntry reads an entry from its canonical bytes. See EntryFromJSON.
func DecodeEntry(data []byte) (index, term uint64, c Command, err error) {
	obj, err := canonical.Decode(data)
	if err != nil {
		return 0, 0, Command{}, err
	}
	return EntryFromJSON(obj)
}

// CommandToBytes is the bytes the Raft log carries for an operation entry: the canonical JSON object {"id","p","at","op"}. Raft never
// reads them. A no-op entry carries no command at all (nil).
func CommandToBytes(c Command) []byte {
	if c.Kind != KindOp || c.Op == nil {
		panic("state: only an operation entry has command bytes")
	}
	return canonical.MustEncode(map[string]any{"id": c.OpID, "p": c.Principal, "at": c.At, "op": ops.ToJSON(c.Op)})
}

// CommandFromBytes is the command in the bytes of an entry. Bytes nobody can read give a malformed command, which every node rejects the
// same way when the entry is applied.
func CommandFromBytes(data []byte) Command {
	if data == nil {
		return Noop
	}
	fields, err := canonical.Decode(data)
	if err != nil {
		return Command{Kind: KindOp, Malformed: err.Error()}
	}
	obj, ok := fields.(map[string]any)
	if !ok || !keysAre(obj, "id", "p", "at", "op") {
		return Command{Kind: KindOp, Malformed: "a command has the fields id p at op"}
	}
	whole := map[string]any{"i": int64(0), "t": int64(0), "k": KindOp}
	for k, v := range obj {
		whole[k] = v
	}
	_, _, c, _ := EntryFromJSON(whole)
	return c
}
