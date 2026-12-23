package dns

// Canonical forms of DNS data, as in RFC 4034 section 6 (docs/design/data-persistence-security.md section 5.2). Port of
// src/p18/core/dnscanon.py.
//
// Two values that mean the same thing have the same canonical bytes. The names inside NS, CNAME, MX and SOA data are lower-cased and
// nothing is compressed. The stored data of a zone keeps the case the administrator wrote; only comparisons and hashes use these forms.

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"sort"
)

// LowerName is the name with the ASCII letters of every label lower-cased.
func LowerName(name Name) Name {
	labels := make([][]byte, len(name.labels))
	for i, label := range name.labels {
		labels[i] = Fold(label)
	}
	return newName(labels)
}

// WireNameLower is the name in wire form, uncompressed, with ASCII letters lower-cased.
func WireNameLower(name Name) []byte {
	var out []byte
	for _, label := range name.labels {
		out = append(out, byte(len(label)))
		out = append(out, Fold(label)...)
	}
	return append(out, 0)
}

// CompareNames is the canonical name order (RFC 4034 section 6.1): label by label from the right, a shorter name first. It returns -1, 0
// or 1.
func CompareNames(a, b Name) int {
	i, j := len(a.labels)-1, len(b.labels)-1
	for ; i >= 0 && j >= 0; i, j = i-1, j-1 {
		if c := bytes.Compare(Fold(a.labels[i]), Fold(b.labels[j])); c != 0 {
			return c
		}
	}
	switch {
	case i < 0 && j < 0:
		return 0
	case i < 0:
		return -1
	}
	return 1
}

// CanonicalRdata is the canonical RDATA bytes. The value must already be valid for its type: an error is a defect of the caller.
func CanonicalRdata(rtype uint16, rdata Rdata) []byte {
	switch rtype {
	case TypeNS, TypeCNAME:
		if v, ok := rdata.(NameData); ok {
			rdata = NameData{LowerName(v.Name)}
		}
	case TypeMX:
		if v, ok := rdata.(MX); ok {
			rdata = MX{v.Preference, LowerName(v.Exchange)}
		}
	case TypeSOA:
		if v, ok := rdata.(SOA); ok {
			rdata = SOA{LowerName(v.Mname), LowerName(v.Rname), v.Serial, v.Refresh, v.Retry, v.Expire, v.Minimum}
		}
	}
	data, err := EncodeRdata(rtype, rdata)
	if err != nil {
		panic("dns: canonical form of a value that was not validated: " + err.Error())
	}
	return data
}

// Digest is a 256-bit unsigned integer, big-endian: the digests of record sets are added modulo 2^256.
type Digest [32]byte

// Add is a + b modulo 2^256.
func (a Digest) Add(b Digest) Digest {
	var out Digest
	carry := uint16(0)
	for i := 31; i >= 0; i-- {
		sum := uint16(a[i]) + uint16(b[i]) + carry
		out[i], carry = byte(sum), sum>>8
	}
	return out
}

// Sub is a - b modulo 2^256.
func (a Digest) Sub(b Digest) Digest {
	var out Digest
	borrow := int16(0)
	for i := 31; i >= 0; i-- {
		diff := int16(a[i]) - int16(b[i]) - borrow
		borrow = 0
		if diff < 0 {
			diff += 256
			borrow = 1
		}
		out[i] = byte(diff)
	}
	return out
}

var rrsetMagic = []byte("P18-RS1")

// RRsetDigest is the digest of one record set, so that the digests of a whole zone can be added.
//
// SHA-256 over the owner name (wire form, lower case), type, class IN, TTL and number of values, then each value as its canonical RDATA
// with a four-octet length, the values ordered as unsigned byte strings. It depends on the set alone, so a zone keeps the sum of the
// digests of its sets and a change costs two digests.
func RRsetDigest(name Name, rtype uint16, ttl uint32, rdata []Rdata) Digest {
	h := sha256.New()
	h.Write(rrsetMagic)
	h.Write(WireNameLower(name))
	var head []byte
	head = binary.BigEndian.AppendUint16(head, rtype)
	head = binary.BigEndian.AppendUint16(head, ClassIN)
	head = binary.BigEndian.AppendUint32(head, ttl)
	head = binary.BigEndian.AppendUint32(head, uint32(len(rdata)))
	h.Write(head)
	values := make([][]byte, len(rdata))
	for i, rd := range rdata {
		values[i] = CanonicalRdata(rtype, rd)
	}
	sort.Slice(values, func(i, j int) bool { return bytes.Compare(values[i], values[j]) < 0 })
	for _, value := range values {
		h.Write(binary.BigEndian.AppendUint32(nil, uint32(len(value))))
		h.Write(value)
	}
	var out Digest
	copy(out[:], h.Sum(nil))
	return out
}
