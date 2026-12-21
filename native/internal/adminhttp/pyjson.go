package adminhttp

// The JSON of the answers, written as Python's json.dumps writes it with sort_keys=True and ensure_ascii=True: the bodies a Go node sends
// are the bytes a Python node sent, so a client, a test or a signature that was made against one reads the other the same. Three forms
// are used:
//
//	indented   json.dumps(body, sort_keys=True, indent=1)                 every answer but the body of a zone
//	compact    json.dumps(body, sort_keys=True, separators=(",", ":"))     the body of a zone, which can be large
//	spaced     json.dumps(body, sort_keys=True)                            the errors of the server itself (httpserve)
//
// Keys are sorted by code point, which is the order of their UTF-8 bytes. Every character outside printable ASCII is escaped as \uXXXX,
// in lowercase hexadecimal, with a surrogate pair above U+FFFF. A float is written as Python's repr writes it (12.0, 1e+16, NaN). The
// values are those of decoded JSON and of what the node reads: nil, bool, strings, integers and floats of any width, slices, and maps
// with string keys. Anything else is a defect of the caller, and panics (the endpoint answers 500).

import (
	"fmt"
	"math"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"
)

type jsonStyle int

const (
	styleIndented jsonStyle = iota
	styleCompact
	styleSpaced
)

func encodePy(value any, style jsonStyle) []byte {
	var b strings.Builder
	writePy(&b, value, style, 0)
	return []byte(b.String())
}

const hexDigits = "0123456789abcdef"

func writeUnit(b *strings.Builder, unit rune) {
	b.WriteString(`\u`)
	for shift := 12; shift >= 0; shift -= 4 {
		b.WriteByte(hexDigits[(unit>>shift)&0xF])
	}
}

func writePyString(b *strings.Builder, s string) {
	b.WriteByte('"')
	for _, r := range s {
		switch r {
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
			switch {
			case r >= 0x20 && r < 0x7F:
				b.WriteRune(r)
			case r > 0xFFFF:
				r -= 0x10000
				writeUnit(b, 0xD800|(r>>10)&0x3FF)
				writeUnit(b, 0xDC00|r&0x3FF)
			default:
				writeUnit(b, r) // a control character, DEL, or a character past ASCII; an invalid byte is read as U+FFFD
			}
		}
	}
	b.WriteByte('"')
}

func newline(b *strings.Builder, depth int) {
	b.WriteByte('\n')
	b.WriteString(strings.Repeat(" ", depth))
}

func writePyItems(b *strings.Builder, open, close byte, count int, style jsonStyle, depth int, item func(i int)) {
	b.WriteByte(open)
	if count == 0 {
		b.WriteByte(close)
		return
	}
	for i := 0; i < count; i++ {
		if i > 0 {
			if style == styleSpaced {
				b.WriteString(", ")
			} else {
				b.WriteByte(',')
			}
		}
		if style == styleIndented {
			newline(b, depth+1)
		}
		item(i)
	}
	if style == styleIndented {
		newline(b, depth)
	}
	b.WriteByte(close)
}

func writePy(b *strings.Builder, value any, style jsonStyle, depth int) {
	colon := ": "
	if style == styleCompact {
		colon = ":"
	}
	switch v := value.(type) {
	case nil:
		b.WriteString("null")
	case bool:
		b.WriteString(strconv.FormatBool(v))
	case string:
		writePyString(b, v)
	case int:
		b.WriteString(strconv.Itoa(v))
	case int64:
		b.WriteString(strconv.FormatInt(v, 10))
	case int32:
		b.WriteString(strconv.FormatInt(int64(v), 10))
	case uint64:
		b.WriteString(strconv.FormatUint(v, 10))
	case uint32:
		b.WriteString(strconv.FormatUint(uint64(v), 10))
	case []any:
		writePyItems(b, '[', ']', len(v), style, depth, func(i int) { writePy(b, v[i], style, depth+1) })
	case []string:
		writePyItems(b, '[', ']', len(v), style, depth, func(i int) { writePyString(b, v[i]) })
	case float64:
		b.WriteString(pyFloat(v))
	case map[string]any:
		keys := make([]string, 0, len(v))
		for k := range v {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		writePyItems(b, '{', '}', len(keys), style, depth, func(i int) {
			writePyString(b, keys[i])
			b.WriteString(colon)
			writePy(b, v[keys[i]], style, depth+1)
		})
	case map[int64]any:
		// A dict keyed by numbers: sort_keys sorts the numbers before json writes them as text, so 9 comes before 15.
		keys := make([]int64, 0, len(v))
		for k := range v {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		writePyItems(b, '{', '}', len(keys), style, depth, func(i int) {
			b.WriteString(`"` + strconv.FormatInt(keys[i], 10) + `"`)
			b.WriteString(colon)
			writePy(b, v[keys[i]], style, depth+1)
		})
	default:
		writePyReflected(b, reflect.ValueOf(value), style, depth)
	}
}

// writePyReflected writes the values the switch of writePy does not name: named types and other widths of number, slices and maps of
// other element types.
func writePyReflected(b *strings.Builder, v reflect.Value, style jsonStyle, depth int) {
	switch v.Kind() {
	case reflect.Bool:
		b.WriteString(strconv.FormatBool(v.Bool()))
	case reflect.String:
		writePyString(b, v.String())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		b.WriteString(strconv.FormatInt(v.Int(), 10))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		b.WriteString(strconv.FormatUint(v.Uint(), 10))
	case reflect.Float32, reflect.Float64:
		b.WriteString(pyFloat(v.Float()))
	case reflect.Slice, reflect.Array:
		if v.Kind() == reflect.Slice && v.IsNil() {
			b.WriteString("[]")
			return
		}
		writePyItems(b, '[', ']', v.Len(), style, depth, func(i int) { writePy(b, v.Index(i).Interface(), style, depth+1) })
	case reflect.Map:
		if v.Type().Key().Kind() != reflect.String {
			panic(fmt.Sprintf("adminhttp: %s is not a value of an answer", v.Type()))
		}
		keys := make([]string, 0, v.Len())
		for _, k := range v.MapKeys() {
			keys = append(keys, k.String())
		}
		sort.Strings(keys)
		colon := ": "
		if style == styleCompact {
			colon = ":"
		}
		writePyItems(b, '{', '}', len(keys), style, depth, func(i int) {
			writePyString(b, keys[i])
			b.WriteString(colon)
			writePy(b, v.MapIndex(reflect.ValueOf(keys[i]).Convert(v.Type().Key())).Interface(), style, depth+1)
		})
	case reflect.Pointer, reflect.Interface:
		if v.IsNil() {
			b.WriteString("null")
			return
		}
		writePy(b, v.Elem().Interface(), style, depth)
	case reflect.Invalid:
		b.WriteString("null")
	default:
		panic(fmt.Sprintf("adminhttp: %s is not a value of an answer", v.Type()))
	}
}

// pyFloat is a float as Python's json.dumps writes it: float.__repr__, the shortest text that reads back the same, in fixed notation
// from 1e-4 up to 1e16 and with an exponent outside; and NaN, Infinity and -Infinity, which are not JSON but are what Python writes.
func pyFloat(f float64) string {
	switch {
	case math.IsNaN(f):
		return "NaN"
	case math.IsInf(f, 1):
		return "Infinity"
	case math.IsInf(f, -1):
		return "-Infinity"
	}
	scientific := strconv.FormatFloat(f, 'e', -1, 64) // d.ddde+XX, the shortest digits, as Python's repr writes them
	exponent, _ := strconv.Atoi(scientific[strings.IndexByte(scientific, 'e')+1:])
	if exponent < -4 || exponent >= 16 {
		return scientific
	}
	fixed := strconv.FormatFloat(f, 'f', -1, 64)
	if !strings.ContainsAny(fixed, ".") {
		fixed += ".0"
	}
	return fixed
}

// pyDecodeReplace is bytes decoded as UTF-8 the way Python's decode("utf-8", "replace") does: each maximal part of an invalid sequence
// becomes one U+FFFD (Unicode 6.0, section 3.9), where Go would give one for each byte.
func pyDecodeReplace(data []byte) string {
	if utf8.Valid(data) {
		return string(data)
	}
	var b strings.Builder
	for i := 0; i < len(data); {
		if r, size := utf8.DecodeRune(data[i:]); r != utf8.RuneError || size > 1 {
			b.WriteRune(r)
			i += size
			continue
		}
		b.WriteRune(utf8.RuneError)
		i += invalidPrefix(data[i:])
	}
	return b.String()
}

// invalidPrefix is the length of the maximal subpart at the start of data, which does not decode: the lead byte and the continuation
// bytes that could still have made a character. At least 1.
func invalidPrefix(data []byte) int {
	lead := data[0]
	var need int
	low, high := byte(0x80), byte(0xBF)
	switch {
	case lead >= 0xC2 && lead <= 0xDF:
		need = 1
	case lead == 0xE0:
		need, low = 2, 0xA0
	case lead >= 0xE1 && lead <= 0xEC, lead == 0xEE, lead == 0xEF:
		need = 2
	case lead == 0xED:
		need, high = 2, 0x9F
	case lead == 0xF0:
		need, low = 3, 0x90
	case lead >= 0xF1 && lead <= 0xF3:
		need = 3
	case lead == 0xF4:
		need, high = 3, 0x8F
	default:
		return 1
	}
	taken := 1
	for k := 0; k < need && taken < len(data); k++ {
		c := data[taken]
		if c < low || c > high {
			break
		}
		low, high = 0x80, 0xBF
		taken++
	}
	return taken
}

// unquote is a part of a path with its %XX sequences decoded, as Python's urllib.parse.unquote does: a run of ASCII is turned into bytes
// (a % that does not start two hexadecimal digits stays as it is) and those bytes are read as UTF-8 with replacement; characters past
// ASCII are kept as they are.
func unquote(text string) string {
	if !strings.Contains(text, "%") {
		return text
	}
	var out strings.Builder
	var run []byte
	flush := func() {
		if run != nil {
			out.WriteString(pyDecodeReplace(unquoteBytes(run)))
			run = nil
		}
	}
	for _, r := range text {
		if r < 0x80 {
			run = append(run, byte(r))
			continue
		}
		flush()
		out.WriteRune(r)
	}
	flush()
	return out.String()
}

func unhexDigit(c byte) (byte, bool) {
	switch {
	case '0' <= c && c <= '9':
		return c - '0', true
	case 'a' <= c && c <= 'f':
		return c - 'a' + 10, true
	case 'A' <= c && c <= 'F':
		return c - 'A' + 10, true
	}
	return 0, false
}

func unquoteBytes(data []byte) []byte {
	out := make([]byte, 0, len(data))
	for i := 0; i < len(data); i++ {
		if data[i] == '%' && i+2 < len(data) {
			high, ok1 := unhexDigit(data[i+1])
			low, ok2 := unhexDigit(data[i+2])
			if ok1 && ok2 {
				out = append(out, high<<4|low)
				i += 2
				continue
			}
		}
		out = append(out, data[i])
	}
	return out
}
