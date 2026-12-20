package admin

// JSON as a person writes it: the file of keys, and the body of an administrative request. Python reads both with json.loads and three
// hooks that refuse what would let two readers see two different documents: a key that appears twice in one object (which value
// counts?), a number with a fraction or an exponent, and the constants NaN, Infinity and -Infinity. The words of each refusal are the
// caller's, as in Python, where the file of keys and the endpoint each have their own hooks.

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"unicode/utf8"
)

// BigInt is an integer of the text outside the 64 bits of an int64, as written. Python reads integers of any size, and the checks
// after it refuse them with their own words ("if_version must be an integer from 0 to 2^63-1"); keeping the text lets the port do the
// same.
type BigInt string

// Negative reports whether the integer is below zero.
func (b BigInt) Negative() bool { return strings.HasPrefix(string(b), "-") }

// JSONWords are the refusals of ReadJSON, by cause.
type JSONWords struct {
	Fraction  func(text string) string // a number with a fraction or an exponent, as written
	Constant  func(name string) string // NaN, Infinity or -Infinity
	Duplicate func(key string) string  // the first key that appears twice in one object
}

// maxJSONDepth bounds the nesting, as the recursion limit of Python does.
const maxJSONDepth = 1000

// ReadJSON reads JSON text into nil, bool, int64, BigInt, string, []any and map[string]any. The error is the reason alone; the caller
// says what was being read.
func ReadJSON(data []byte, words JSONWords) (any, error) {
	return readJSON(data, words, false)
}

// object is a JSON object that keeps the order of its keys, for the file of keys: Python reads it into a dict, which keeps the order of
// the text, and reports the first fault in that order.
type object struct {
	keys   []string
	values map[string]any
}

func (o *object) get(key string) (any, bool) {
	value, ok := o.values[key]
	return value, ok
}

// plain is the object as ReadJSON gives it, for Repr.
func (o *object) plain() map[string]any {
	out := make(map[string]any, len(o.values))
	for key, value := range o.values {
		out[key] = plainJSON(value)
	}
	return out
}

func plainJSON(value any) any {
	switch v := value.(type) {
	case *object:
		return v.plain()
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			out[i] = plainJSON(item)
		}
		return out
	}
	return value
}

// readJSONOrdered is ReadJSON with every object an *object.
func readJSONOrdered(data []byte, words JSONWords) (any, error) { return readJSON(data, words, true) }

func readJSON(data []byte, words JSONWords, ordered bool) (any, error) {
	if !utf8.Valid(data) {
		return nil, errors.New("the text is not UTF-8")
	}
	if escape := loneSurrogate(data); escape != "" {
		return nil, fmt.Errorf("a string holds %s, half of a surrogate pair, which UTF-8 cannot encode", escape)
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	value, err := readJSONValue(dec, data, words, ordered, 0)
	if err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errors.New("extra data after the value")
	}
	return value, nil
}

func readJSONValue(dec *json.Decoder, data []byte, words JSONWords, ordered bool, depth int) (any, error) {
	if depth > maxJSONDepth {
		return nil, fmt.Errorf("nesting deeper than %d", maxJSONDepth)
	}
	token, err := dec.Token()
	if err != nil {
		return nil, jsonSyntax(err, data, words)
	}
	switch t := token.(type) {
	case json.Delim:
		switch t {
		case '[':
			list := []any{}
			for dec.More() {
				item, err := readJSONValue(dec, data, words, ordered, depth+1)
				if err != nil {
					return nil, err
				}
				list = append(list, item)
			}
			if _, err := dec.Token(); err != nil {
				return nil, jsonSyntax(err, data, words)
			}
			return list, nil
		case '{':
			// Python's hook sees the pairs of an object when it closes, so a fault inside a value comes before a repeated key.
			var keys []string
			var values []any
			for dec.More() {
				key, err := dec.Token()
				if err != nil {
					return nil, jsonSyntax(err, data, words)
				}
				value, err := readJSONValue(dec, data, words, ordered, depth+1)
				if err != nil {
					return nil, err
				}
				keys, values = append(keys, key.(string)), append(values, value)
			}
			if _, err := dec.Token(); err != nil {
				return nil, jsonSyntax(err, data, words)
			}
			fields := make(map[string]any, len(keys))
			for i, key := range keys {
				if _, seen := fields[key]; seen {
					return nil, errors.New(words.Duplicate(key))
				}
				fields[key] = values[i]
			}
			if ordered {
				return &object{keys, fields}, nil
			}
			return fields, nil
		}
		return nil, fmt.Errorf("unexpected %q", rune(t))
	case json.Number:
		text := string(t)
		if strings.ContainsAny(text, ".eE") {
			return nil, errors.New(words.Fraction(text))
		}
		n, err := strconv.ParseInt(text, 10, 64)
		if err != nil {
			return BigInt(text), nil
		}
		return n, nil
	}
	return token, nil // string, bool or nil
}

// loneSurrogate is the first \uXXXX escape inside a string that is half of a surrogate pair with no other half, or "".
//
// JSON allows it, and the two readers differ: Python keeps it in the string, where every check after it refuses it (no name, type, ID or
// value can hold it, and an unknown field is refused anyway); encoding/json makes it U+FFFD, which a name can hold. Refusing it here
// gives the refusal Python gives, with other words.
func loneSurrogate(data []byte) string {
	surrogate := func(at int) (rune, bool) { // the escape \uXXXX at data[at:]
		if at+6 > len(data) || data[at] != '\\' || data[at+1] != 'u' {
			return 0, false
		}
		value, err := strconv.ParseUint(string(data[at+2:at+6]), 16, 16)
		return rune(value), err == nil && 0xD800 <= value && value <= 0xDFFF
	}
	inString := false
	for i := 0; i < len(data); i++ {
		switch {
		case !inString:
			inString = data[i] == '"'
		case data[i] == '"':
			inString = false
		case data[i] == '\\':
			if high, ok := surrogate(i); ok {
				if low, paired := surrogate(i + 6); high <= 0xDBFF && paired && low >= 0xDC00 {
					i += 11 // the pair, read as one character
					continue
				}
				return string(data[i : i+6])
			}
			i++ // the escaped character
		}
	}
	return ""
}

// jsonSyntax is the reason for a syntax error. Where the text holds NaN, Infinity or -Infinity, Python read a constant and its hook
// refused it; encoding/json stops at the same character with a syntax error.
func jsonSyntax(err error, data []byte, words JSONWords) error {
	var syntax *json.SyntaxError
	if errors.As(err, &syntax) {
		at := int(syntax.Offset) - 1 // the character that was refused
		switch {
		case at < 0 || at >= len(data):
		case strings.Contains(syntax.Error(), "looking for beginning of value"): // where a value starts: NaN or Infinity
			for _, name := range []string{"NaN", "Infinity"} {
				if bytes.HasPrefix(data[at:], []byte(name)) {
					return errors.New(words.Constant(name))
				}
			}
		case strings.Contains(syntax.Error(), "in numeric literal"): // -Infinity is refused at its I, after the minus sign
			if at >= 1 && bytes.HasPrefix(data[at-1:], []byte("-Infinity")) {
				return errors.New(words.Constant("-Infinity"))
			}
		}
		return errors.New(syntax.Error())
	}
	if err == io.EOF || errors.Is(err, io.ErrUnexpectedEOF) {
		return errors.New("the text ends before the value does")
	}
	return err
}
