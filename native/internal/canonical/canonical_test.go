package canonical

import (
	"bytes"
	"encoding/hex"
	"math"
	"math/rand"
	"reflect"
	"strings"
	"testing"
)

// The golden vectors of tests/test_canonical.py: the exact bytes of DS-03 5.1, the same in Python and Go.
var golden = []struct {
	value any
	data  []byte
}{
	{map[string]any{"t": int64(1), "i": int64(5), "op": map[string]any{"zone": "example.test.", "ttl": int64(300), "rdata": []any{"0a000001"}}, "ok": true, "x": nil},
		[]byte(`{"i":5,"ok":true,"op":{"rdata":["0a000001"],"ttl":300,"zone":"example.test."},"t":1,"x":null}`)},
	// Escaped: quote, backslash, the five short forms, other controls as \u00xx. Not escaped: / DEL < > &.
	{"q\"b\\s/\n\t\b\f\r\x00\x01\x1f\x7f<>&", []byte(`"q\"b\\s/\n\t\b\f\r\u0000\u0001\u001f` + "\x7f" + `<>&"`)},
	// Non-ASCII, U+2028 and characters above U+FFFF are written as their UTF-8 bytes.
	{"ñ \U0001F600", mustHex("22c3b1e280a8f09f988022")},
	// Keys sorted by code point: U+FFFF before U+1F600, unlike a sort by UTF-16 code units.
	{map[string]any{"b": int64(1), "a": int64(2), "B": int64(3), "aa": int64(4), "\u00e9": int64(5), "\uffff": int64(6), "\U0001F600": int64(7)},
		[]byte("{\"B\":3,\"a\":2,\"aa\":4,\"b\":1,\"\xc3\xa9\":5,\"\xef\xbf\xbf\":6,\"\xf0\x9f\x98\x80\":7}")},
	{[]any{int64(math.MaxInt64), int64(math.MinInt64), int64(0), int64(-1)}, []byte("[9223372036854775807,-9223372036854775808,0,-1]")},
	{[]any{}, []byte("[]")},
	{map[string]any{}, []byte("{}")},
	{"", []byte(`""`)},
	{false, []byte("false")},
}

func mustHex(s string) []byte {
	b, err := hex.DecodeString(s)
	if err != nil {
		panic(err)
	}
	return b
}

func TestGoldenVectorsEncode(t *testing.T) {
	for _, g := range golden {
		got, err := Encode(g.value)
		if err != nil || !bytes.Equal(got, g.data) {
			t.Errorf("Encode(%#v) = %q, %v; want %q", g.value, got, err, g.data)
		}
	}
}

func TestGoldenVectorsDecodeToTheirValues(t *testing.T) {
	for _, g := range golden {
		got, err := Decode(g.data)
		if err != nil || !reflect.DeepEqual(got, g.value) {
			t.Errorf("Decode(%q) = %#v, %v; want %#v", g.data, got, err, g.value)
		}
	}
}

func TestEqualValuesGiveEqualBytes(t *testing.T) {
	a := MustEncode(map[string]any{"zone": "example.test.", "op": map[string]any{"kind": "put_rrset", "ttl": 60}})
	b := MustEncode(map[string]any{"op": map[string]any{"ttl": int64(60), "kind": "put_rrset"}, "zone": "example.test."})
	if !bytes.Equal(a, b) {
		t.Fatalf("%q != %q", a, b)
	}
	if !bytes.Equal(MustEncode([]string{"a", "b"}), MustEncode([]any{"a", "b"})) {
		t.Fatal("a list of strings is a list")
	}
	if !bytes.Equal(MustEncode(map[string]string{"k": "v"}), MustEncode(map[string]any{"k": "v"})) {
		t.Fatal("a map of strings is an object")
	}
}

func TestValuesOutsideTheFormAreRefusedWithTheirPath(t *testing.T) {
	cases := map[string]struct {
		value  any
		prefix string
	}{
		"float":                    {1.0, "$: floating-point"},
		"nan":                      {math.NaN(), "$: floating-point"},
		"bytes":                    {[]byte{10, 0}, "$: binary value"},
		"a struct":                 {struct{}{}, "$: struct {} is not a JSON type"},
		"integer above 64 bits":    {uint64(math.MaxInt64) + 1, "$: integer outside"},
		"invalid UTF-8":            {"a\xff", "$: invalid UTF-8 in a string"},
		"invalid UTF-8 in a key":   {map[string]any{"\xff": 1}, "$: invalid UTF-8 in a key"},
		"nested, with its path":    {map[string]any{"op": map[string]any{"ttl": 1.5}}, "$.op.ttl: floating-point"},
		"in a list, with its path": {map[string]any{"rdata": []any{"0a", []byte{11}}}, "$.rdata[1]: binary value"},
		"an integer in a list":     {[]any{1, uint64(1) << 63}, "$[1]: integer outside"},
		"a string in an object":    {map[string]any{"k": []any{map[string]any{"s": "\xff"}}}, "$.k[0].s: invalid UTF-8 in a string"},
		"a float after fine ones":  {map[string]any{"a": []any{1, "x", nil, true, 1.5}}, "$.a[4]: floating-point"},
	}
	for name, c := range cases {
		data, err := Encode(c.value)
		if data != nil || err == nil || !strings.HasPrefix(err.Error(), c.prefix) {
			t.Errorf("%s: %q, %v; want an error starting %q", name, data, err, c.prefix)
		}
	}
}

func TestTheSameValueInAnotherFormIsRefused(t *testing.T) {
	for _, data := range []string{`{"t":1,"i":5}`, `{"i": 5}`, ` {"i":5}`, "{\"i\":5}\n", `{"i":1,"i":1}`, `-0`, `"\u00e9"`, `"\/"`, `"\u007f"`, `{"a":1,"a":2}`} {
		if _, err := Decode([]byte(data)); err == nil || err.Error() != "not in canonical form" {
			t.Errorf("Decode(%q): %v; want not in canonical form", data, err)
		}
	}
}

func TestJSONOutsideTheFormIsRefused(t *testing.T) {
	for _, data := range []string{"1.0", "1e2", "[1e3]", "NaN", "[Infinity]", "9223372036854775808", "[-9223372036854775809]", `"\ud800"`} {
		if v, err := Decode([]byte(data)); err == nil {
			t.Errorf("Decode(%q) = %#v; want an error", data, v)
		}
	}
}

func TestBadDataIsAnErrorValue(t *testing.T) {
	deep := strings.Repeat("[", 100000) + strings.Repeat("]", 100000)
	for _, data := range []string{"", "{", "[01]", "\xff", "\xef\xbb\xbf{}", `"` + "\xff" + `"`, "{} x", `{"a":`, deep} {
		if _, err := Decode([]byte(data)); err == nil || !strings.HasPrefix(err.Error(), "not JSON") {
			t.Errorf("Decode(%.12q): %v; want not JSON", data, err)
		}
	}
}

// As canonical.py: 65 nested lists are written, and much deeper nesting is refused both ways without exhausting anything.
func TestNestingIsBounded(t *testing.T) {
	nest := func(n int) any {
		var v any = []any{}
		for i := 0; i < n; i++ {
			v = []any{v}
		}
		return v
	}
	if _, err := Encode(nest(MaxDepth - 1)); err != nil {
		t.Fatal(err)
	}
	if _, err := Encode(nest(MaxDepth)); err != nil {
		t.Fatal(err)
	}
	if _, err := Encode(nest(MaxDepth + 1)); err == nil {
		t.Fatal("66 nested lists are refused, as in Python")
	}
	if _, err := Encode(nest(100000)); err == nil {
		t.Fatal("deep nesting is refused")
	}
}

func TestKeysSortByCodePointNotByUTF16(t *testing.T) {
	got := MustEncode(map[string]any{"\U0001F600": 1, "～": 2})
	if string(got) != "{\"～\":2,\"\U0001F600\":1}" {
		t.Fatalf("%q", got)
	}
}

func TestRandomValuesRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewSource(18))
	alphabet := []rune("ab\"\\\n\t\x00é <>&\U0001F600 ")
	var build func(depth int) any
	build = func(depth int) any {
		kinds := 8
		if depth >= 4 {
			kinds = 5
		}
		switch k := rng.Intn(kinds); {
		case k == 0:
			return nil
		case k == 1:
			return rng.Intn(2) == 0
		case k == 2:
			return int64(rng.Uint64())
		case k <= 4:
			var sb strings.Builder
			for i := rng.Intn(6); i > 0; i-- {
				sb.WriteRune(alphabet[rng.Intn(len(alphabet))])
			}
			return sb.String()
		case k <= 6:
			list := []any{}
			for i := rng.Intn(4); i > 0; i-- {
				list = append(list, build(depth+1))
			}
			return list
		default:
			keys := []rune("abé\U0001F600～")
			obj := map[string]any{}
			for i := rng.Intn(4); i > 0; i-- {
				var sb strings.Builder
				for j := rng.Intn(3) + 1; j > 0; j-- {
					sb.WriteRune(keys[rng.Intn(len(keys))])
				}
				obj[sb.String()] = build(depth + 1)
			}
			return obj
		}
	}
	for i := 0; i < 2000; i++ {
		value := build(0)
		data := MustEncode(value)
		back, err := Decode(data)
		if err != nil || !reflect.DeepEqual(back, value) {
			t.Fatalf("%q: %#v, %v", data, back, err)
		}
		if !bytes.Equal(MustEncode(back), data) {
			t.Fatalf("%q is not stable", data)
		}
	}
}
