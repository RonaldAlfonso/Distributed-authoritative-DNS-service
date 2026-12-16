package canonical

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	IntMin   = math.MinInt64
	IntMax   = math.MaxInt64
	MaxDepth = 64 // nesting deeper than this is refused, so that no input can exhaust the stack
)

// A decoded value is one of: nil, bool, int64, string, []any, map[string]any. Encode also takes int, uint64 (at most IntMax), []string
// and map[string]string, which are written as their JSON form.

// Encode writes value in canonical form (DS-03 5.1): keys sorted by code point, no spaces, integers only, strings in UTF-8 with only the
// escapes of the form. The error says where the problem is, as "$.op.ttl: floating-point number, only integers are allowed".
func Encode(value any) ([]byte, error) {
	if where, why, bad := check(value, 0); bad {
		return nil, fmt.Errorf("$%s: %s", where, why)
	}
	var b bytes.Buffer
	write(&b, value)
	return b.Bytes(), nil
}

// MustEncode is Encode for values built by the program itself, where an error is a defect.
func MustEncode(value any) []byte {
	data, err := Encode(value)
	if err != nil {
		panic("canonical: " + err.Error())
	}
	return data
}

// Decode reads canonical JSON. Valid JSON in any other form is an error too: the bytes must be exactly those Encode writes for the value.
func Decode(data []byte) (any, error) {
	if !utf8.Valid(data) {
		return nil, fmt.Errorf("not JSON: invalid UTF-8")
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var raw any
	if err := dec.Decode(&raw); err != nil {
		return nil, fmt.Errorf("not JSON: %v", err)
	}
	// Whitespace after the value is JSON (and then not canonical); anything else is not JSON, as for Python's json.loads.
	if rest := bytes.TrimLeft(data[dec.InputOffset():], " \t\r\n"); len(rest) > 0 {
		return nil, fmt.Errorf("not JSON: extra data after the value")
	}
	value, err := fromDecoder(raw, "")
	if err != nil {
		return nil, err
	}
	encoded, err := Encode(value)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(encoded, data) {
		return nil, fmt.Errorf("not in canonical form")
	}
	return value, nil
}

// Parse reads any JSON text into the value model of Decode, without requiring the canonical form: for input that is not canonical by
// design, such as the indented golden files. Numbers must still be integers of 64 bits.
func Parse(data []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var raw any
	if err := dec.Decode(&raw); err != nil {
		return nil, fmt.Errorf("not JSON: %v", err)
	}
	if rest := bytes.TrimLeft(data[dec.InputOffset():], " \t\r\n"); len(rest) > 0 {
		return nil, fmt.Errorf("not JSON: extra data after the value")
	}
	return fromDecoder(raw, "")
}

// fromDecoder turns what encoding/json made into the value model: numbers must be integers of 64 bits. encoding/json refuses nesting
// deeper than 10000, so the recursion is bounded.
func fromDecoder(raw any, where string) (any, error) {
	switch v := raw.(type) {
	case json.Number:
		text := string(v)
		if strings.ContainsAny(text, ".eE") {
			return nil, fmt.Errorf("$%s: floating-point number, only integers are allowed", where)
		}
		n, err := strconv.ParseInt(text, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("$%s: integer outside the signed 64-bit range", where)
		}
		return n, nil
	case []any:
		for i := range v {
			item, err := fromDecoder(v[i], where+"["+strconv.Itoa(i)+"]")
			if err != nil {
				return nil, err
			}
			v[i] = item
		}
	case map[string]any:
		for _, k := range sortedKeys(v) {
			item, err := fromDecoder(v[k], where+"."+k)
			if err != nil {
				return nil, err
			}
			v[k] = item
		}
	}
	return raw, nil
}

func isInteger(value any) (bad bool, isInt bool) {
	switch v := value.(type) {
	case int, int64, int32, uint32:
		return false, true
	case uint64:
		return v > IntMax, true
	case uint:
		return uint64(v) > IntMax, true
	}
	return false, false
}

// check mirrors canonical.py: None if the value can be written; else where and why. As in Python, the strings and integers inside a
// container are checked in its loop, so only the other values count toward the depth limit.
func check(value any, depth int) (where, why string, bad bool) {
	if depth > MaxDepth {
		return "", fmt.Sprintf("nesting deeper than %d", MaxDepth), true
	}
	if leafWhy, leaf := checkLeaf(value); leaf {
		if leafWhy != "" {
			return "", leafWhy, true
		}
		return "", "", false
	}
	switch v := value.(type) {
	case []any:
		for i, item := range v {
			if w, y, b := checkChild(item, depth); b {
				return "[" + strconv.Itoa(i) + "]" + w, y, true
			}
		}
		return "", "", false
	case []string:
		for i, item := range v {
			if !utf8.ValidString(item) {
				return "[" + strconv.Itoa(i) + "]", "invalid UTF-8 in a string", true
			}
		}
		return "", "", false
	case map[string]any:
		for _, k := range sortedKeys(v) {
			if !utf8.ValidString(k) {
				return "", "invalid UTF-8 in a key", true
			}
			if w, y, b := checkChild(v[k], depth); b {
				return "." + k + w, y, true
			}
		}
		return "", "", false
	case map[string]string:
		for _, k := range sortedStringKeys(v) {
			if !utf8.ValidString(k) {
				return "", "invalid UTF-8 in a key", true
			}
			if !utf8.ValidString(v[k]) {
				return "." + k, "invalid UTF-8 in a string", true
			}
		}
		return "", "", false
	case float32, float64:
		return "", "floating-point number, only integers are allowed", true
	case []byte:
		return "", "binary value, write it as a lowercase hexadecimal string", true
	}
	return "", fmt.Sprintf("%T is not a JSON type", value), true
}

// checkLeaf handles nil, bool, integers and strings. leaf is false for anything else.
func checkLeaf(value any) (why string, leaf bool) {
	switch v := value.(type) {
	case nil, bool:
		return "", true
	case string:
		if !utf8.ValidString(v) {
			return "invalid UTF-8 in a string", true
		}
		return "", true
	}
	if bad, ok := isInteger(value); ok {
		if bad {
			return "integer outside the signed 64-bit range", true
		}
		return "", true
	}
	return "", false
}

func checkChild(item any, depth int) (string, string, bool) {
	switch item.(type) {
	case string, int, int64, int32, uint32, uint64, uint:
		why, _ := checkLeaf(item)
		return "", why, why != ""
	}
	return check(item, depth+1)
}

func sortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys) // byte order of UTF-8 is code point order
	return keys
}

func sortedStringKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

const hexDigits = "0123456789abcdef"

func writeString(b *bytes.Buffer, s string) {
	b.WriteByte('"')
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch c {
		case '"':
			b.WriteString(`\"`)
		case '\\':
			b.WriteString(`\\`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		case '\b':
			b.WriteString(`\b`)
		case '\f':
			b.WriteString(`\f`)
		default:
			if c < 0x20 {
				b.WriteString(`\u00`)
				b.WriteByte(hexDigits[c>>4])
				b.WriteByte(hexDigits[c&0xf])
			} else {
				b.WriteByte(c)
			}
		}
	}
	b.WriteByte('"')
}

func write(b *bytes.Buffer, value any) {
	switch v := value.(type) {
	case nil:
		b.WriteString("null")
	case bool:
		if v {
			b.WriteString("true")
		} else {
			b.WriteString("false")
		}
	case int:
		b.WriteString(strconv.FormatInt(int64(v), 10))
	case int32:
		b.WriteString(strconv.FormatInt(int64(v), 10))
	case int64:
		b.WriteString(strconv.FormatInt(v, 10))
	case uint32:
		b.WriteString(strconv.FormatUint(uint64(v), 10))
	case uint64:
		b.WriteString(strconv.FormatUint(v, 10))
	case uint:
		b.WriteString(strconv.FormatUint(uint64(v), 10))
	case string:
		writeString(b, v)
	case []any:
		b.WriteByte('[')
		for i, item := range v {
			if i > 0 {
				b.WriteByte(',')
			}
			write(b, item)
		}
		b.WriteByte(']')
	case []string:
		b.WriteByte('[')
		for i, item := range v {
			if i > 0 {
				b.WriteByte(',')
			}
			writeString(b, item)
		}
		b.WriteByte(']')
	case map[string]any:
		b.WriteByte('{')
		for i, k := range sortedKeys(v) {
			if i > 0 {
				b.WriteByte(',')
			}
			writeString(b, k)
			b.WriteByte(':')
			write(b, v[k])
		}
		b.WriteByte('}')
	case map[string]string:
		b.WriteByte('{')
		for i, k := range sortedStringKeys(v) {
			if i > 0 {
				b.WriteByte(',')
			}
			writeString(b, k)
			b.WriteByte(':')
			writeString(b, v[k])
		}
		b.WriteByte('}')
	}
}
