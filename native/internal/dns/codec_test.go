package dns

import (
	"bytes"
	"testing"

	"p18/internal/golden"
)

// The golden queries and answers that decode encode back to the same bytes: the answers were written by the Python encoder with
// compression.
func TestTheGoldenMessagesEncodeBackToTheirBytes(t *testing.T) {
	vectors, err := golden.DNS()
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, v := range vectors.Vectors {
		for _, data := range [][]byte{v.Query, v.Response} {
			if data == nil {
				continue
			}
			m, err := DecodeMessage(data)
			if err != nil {
				continue // a query that is broken on purpose (DNS-21a); core-cases.jsonl.gz checks Python refuses it too
			}
			again, err := EncodeMessage(m, true)
			if err != nil || !bytes.Equal(again, data) {
				t.Fatalf("%s: encoded to other bytes: %v", v.ID, err)
			}
			count++
		}
	}
	if count < 50 {
		t.Fatalf("only %d messages", count)
	}
}

func TestANameBelowAnotherIsFoundLabelByLabel(t *testing.T) {
	for _, c := range []struct {
		name, parent string
		below        bool
	}{
		{"www.Example.TEST.", "example.test.", true},
		{"example.test.", "example.test.", true},
		{"anything.", ".", true},
		{"xexample.test.", "example.test.", false},
		{"example.test.", "www.example.test.", false},
		{"a\\.b.test.", "b.test.", false}, // one label "a.b": the bytes end alike, the labels do not
	} {
		n, _ := ParseName(c.name)
		p, _ := ParseName(c.parent)
		if n.IsSubdomainOf(p) != c.below {
			t.Errorf("%s below %s: %v", c.name, c.parent, !c.below)
		}
	}
}

// Any octets decode to a message or an error, never a panic, and a message that decodes encodes again.
func FuzzDecodeMessage(f *testing.F) {
	vectors, _ := golden.DNS()
	for _, v := range vectors.Vectors {
		f.Add([]byte(v.Query))
		if v.Response != nil {
			f.Add([]byte(v.Response))
		}
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		m, err := DecodeMessage(data)
		if err != nil {
			return
		}
		if _, err := EncodeMessage(m, true); err != nil {
			t.Fatalf("a decoded message does not encode: %v", err)
		}
		for _, rr := range m.Answers {
			if raw, err := EncodeRdata(rr.Type, rr.Data); err == nil {
				if _, err := DecodeRdata(rr.Type, raw); err != nil {
					t.Fatalf("rdata does not read back: %v", err)
				}
			}
		}
	})
}
