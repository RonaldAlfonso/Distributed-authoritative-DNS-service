package dns

// Domain names as sequences of binary labels. Port of src/p18/core/names.py.
//
// A name is a sequence of labels of 1 to 63 octets whose wire form fits in 255 octets (RFC 1035 section 2.3.4, RFC 2181 section 11). Any
// octet is allowed in a label. Comparison is ASCII case-insensitive and the original case is kept (RFC 1035 section 2.3.3). The root name
// has no labels.

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

const (
	MaxLabelLength = 63
	MaxWireLength  = 255
)

// Fold lower-cases the ASCII letters of a label; every other octet is unchanged.
func Fold(label []byte) []byte {
	out := make([]byte, len(label))
	for i, b := range label {
		if 'A' <= b && b <= 'Z' {
			b += 32
		}
		out[i] = b
	}
	return out
}

// Name is an immutable domain name. Build it with MakeName or ParseName; the zero value is the root.
type Name struct {
	labels [][]byte
	key    string // the folded labels, each with its length before it: equal keys are equal names
}

// Root is the name with no labels.
var Root = Name{}

func newName(labels [][]byte) Name {
	var key strings.Builder
	for _, label := range labels {
		key.WriteByte(byte(len(label)))
		key.Write(Fold(label))
	}
	return Name{labels: labels, key: key.String()}
}

// Labels are the labels as written, first label first. The caller must not change them.
func (n Name) Labels() [][]byte { return n.labels }

// Key identifies the name for comparison: two names are equal when their keys are.
func (n Name) Key() string { return n.key }

func (n Name) Equal(o Name) bool { return n.key == o.key }

func (n Name) IsRoot() bool { return len(n.labels) == 0 }

// WireLength is the number of octets of the uncompressed wire form: length octets, labels and the root octet.
func (n Name) WireLength() int {
	total := 1
	for _, label := range n.labels {
		total += len(label) + 1
	}
	return total
}

// IsSubdomainOf is true if the name equals other or lies below it.
func (n Name) IsSubdomainOf(other Name) bool {
	skip := len(n.labels) - len(other.labels)
	if skip < 0 {
		return false
	}
	for i, label := range other.labels {
		if !bytes.Equal(Fold(n.labels[skip+i]), Fold(label)) {
			return false
		}
	}
	return true
}

// Parent is the name without its first label. The parent of the root is the root.
func (n Name) Parent() Name {
	if len(n.labels) == 0 {
		return n
	}
	return newName(n.labels[1:])
}

func escaped(b byte) bool { return strings.IndexByte(`.\;()"@$`, b) >= 0 }

// String is the master-file form, always ending in a dot. Unprintable octets become \DDD.
func (n Name) String() string {
	if len(n.labels) == 0 {
		return "."
	}
	var out strings.Builder
	for i, label := range n.labels {
		if i > 0 {
			out.WriteByte('.')
		}
		for _, b := range label {
			switch {
			case escaped(b): // the characters that mean something in a master file
				out.WriteByte('\\')
				out.WriteByte(b)
			case 0x21 <= b && b <= 0x7E:
				out.WriteByte(b)
			default:
				fmt.Fprintf(&out, "\\%03d", b)
			}
		}
	}
	out.WriteByte('.')
	return out.String()
}

// MakeName validates a sequence of labels and builds a name. The labels are copied.
func MakeName(labels [][]byte) (Name, error) {
	checked := make([][]byte, len(labels))
	for i, label := range labels {
		if len(label) == 0 {
			return Name{}, errors.New("empty label")
		}
		if len(label) > MaxLabelLength {
			return Name{}, fmt.Errorf("label longer than %d octets", MaxLabelLength)
		}
		checked[i] = append([]byte{}, label...)
	}
	name := newName(checked)
	if name.WireLength() > MaxWireLength {
		return Name{}, fmt.Errorf("name longer than %d octets", MaxWireLength)
	}
	return name, nil
}

func isDigit(r rune) bool { return '0' <= r && r <= '9' }

// ParseName reads the master-file form. It supports \. \\ and \DDD escapes. A trailing dot is accepted and optional: names are always
// absolute here. "." is the root. Characters outside ASCII are taken as UTF-8.
func ParseName(text string) (Name, error) {
	if text == "." {
		return Root, nil
	}
	if text == "" {
		return Name{}, errors.New("empty name")
	}
	if !utf8.ValidString(text) {
		return Name{}, errors.New("a character that cannot be encoded as UTF-8")
	}
	runes := []rune(text)
	var labels [][]byte
	var current []byte
	for i := 0; i < len(runes); {
		ch := runes[i]
		switch {
		case ch == '\\':
			if i+1 >= len(runes) {
				return Name{}, errors.New("dangling backslash")
			}
			if isDigit(runes[i+1]) {
				digits := runes[i+1 : min(i+4, len(runes))]
				if len(digits) < 3 || !isDigit(digits[0]) || !isDigit(digits[1]) || !isDigit(digits[2]) {
					return Name{}, errors.New("\\DDD escape needs three digits")
				}
				value := int(digits[0]-'0')*100 + int(digits[1]-'0')*10 + int(digits[2]-'0')
				if value > 255 {
					return Name{}, errors.New("\\DDD escape above 255")
				}
				current = append(current, byte(value))
				i += 4
			} else {
				current = utf8.AppendRune(current, runes[i+1])
				i += 2
			}
		case ch == '.':
			if len(current) == 0 {
				return Name{}, errors.New("empty label")
			}
			labels = append(labels, current)
			current = nil
			i++
		default:
			current = utf8.AppendRune(current, ch)
			i++
		}
	}
	if len(current) > 0 {
		labels = append(labels, current)
	}
	return MakeName(labels)
}
