package dns

// The DNS message codec of C1. Port of src/p18/core/codec.py.
//
// It converts between wire bytes and typed messages, following RFC 1035 sections 4.1 to 4.2 and the clarifications of RFC 2181.
//
//   - Decoding never panics: DecodeMessage returns the message or an error. A decoder must understand compression pointers (RFC 1035
//     section 4.1.4). Bytes after the last section are ignored.
//   - Encoding validates its input. Names of the RFC 1035 types (NS, CNAME, SOA, PTR, MX) are compressed when compress is true.
//     Compression matches the exact labels, so every name keeps its own case on the wire (a server answers with the case of its stored
//     data, R3.6).
//   - The codec does not limit message size. Truncation belongs to the resolver and the front end.
//   - Types outside the supported set keep their RDATA as opaque bytes (Raw).
//   - Header counts are derived from the sections, so they cannot disagree.

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
)

const (
	TypeA     uint16 = 1
	TypeNS    uint16 = 2
	TypeCNAME uint16 = 5
	TypeSOA   uint16 = 6
	TypePTR   uint16 = 12
	TypeMX    uint16 = 15
	TypeTXT   uint16 = 16
	TypeAAAA  uint16 = 28
	ClassIN   uint16 = 1

	OpcodeQuery  = 0
	OpcodeNotify = 4

	RcodeNoError  = 0
	RcodeFormErr  = 1
	RcodeServFail = 2
	RcodeNXDomain = 3
	RcodeNotImp   = 4
	RcodeRefused  = 5

	HeaderLength = 12
)

type Header struct {
	ID     uint16
	QR     bool
	Opcode uint8
	AA     bool
	TC     bool
	RD     bool
	RA     bool
	Z      uint8 // the three reserved bits, kept raw
	Rcode  uint8
}

type Question struct {
	Name   Name
	Qtype  uint16
	Qclass uint16
}

// Rdata is the data of one record: A, AAAA, NameData, MX, SOA, TXT or Raw.
type Rdata interface {
	className() string
}

type A struct{ Address []byte } // 4 octets

type AAAA struct{ Address []byte } // 16 octets

// NameData is RDATA that is a single name: NS, CNAME and PTR.
type NameData struct{ Name Name }

type MX struct {
	Preference uint16
	Exchange   Name
}

type SOA struct {
	Mname, Rname                            Name
	Serial, Refresh, Retry, Expire, Minimum uint32
}

type TXT struct{ Strings [][]byte }

type Raw struct{ Data []byte }

func (A) className() string        { return "A" }
func (AAAA) className() string     { return "AAAA" }
func (NameData) className() string { return "NameData" }
func (MX) className() string       { return "MX" }
func (SOA) className() string      { return "SOA" }
func (TXT) className() string      { return "TXT" }
func (Raw) className() string      { return "Raw" }

// RdataEqual is the equality of the Python values: names compare without case, everything else octet by octet.
func RdataEqual(a, b Rdata) bool {
	switch x := a.(type) {
	case A:
		y, ok := b.(A)
		return ok && bytes.Equal(x.Address, y.Address)
	case AAAA:
		y, ok := b.(AAAA)
		return ok && bytes.Equal(x.Address, y.Address)
	case NameData:
		y, ok := b.(NameData)
		return ok && x.Name.Equal(y.Name)
	case MX:
		y, ok := b.(MX)
		return ok && x.Preference == y.Preference && x.Exchange.Equal(y.Exchange)
	case SOA:
		y, ok := b.(SOA)
		return ok && x.Mname.Equal(y.Mname) && x.Rname.Equal(y.Rname) && x.Serial == y.Serial && x.Refresh == y.Refresh &&
			x.Retry == y.Retry && x.Expire == y.Expire && x.Minimum == y.Minimum
	case TXT:
		y, ok := b.(TXT)
		if !ok || len(x.Strings) != len(y.Strings) {
			return false
		}
		for i := range x.Strings {
			if !bytes.Equal(x.Strings[i], y.Strings[i]) {
				return false
			}
		}
		return true
	case Raw:
		y, ok := b.(Raw)
		return ok && bytes.Equal(x.Data, y.Data)
	}
	return false
}

type ResourceRecord struct {
	Name  Name
	Type  uint16
	Class uint16
	TTL   uint32 // raw 32-bit value; the RFC 2181 reading of the top bit is left to the caller
	Data  Rdata
}

type Message struct {
	Header     Header
	Questions  []Question
	Answers    []ResourceRecord
	Authority  []ResourceRecord
	Additional []ResourceRecord
}

// expectedClass is the RDATA class of each supported type; any other type is Raw.
func expectedClass(rtype uint16) string {
	switch rtype {
	case TypeA:
		return "A"
	case TypeNS, TypeCNAME, TypePTR:
		return "NameData"
	case TypeSOA:
		return "SOA"
	case TypeMX:
		return "MX"
	case TypeTXT:
		return "TXT"
	case TypeAAAA:
		return "AAAA"
	}
	return "Raw"
}

// Smallest wire sizes, used to reject absurd counts before reading.
const (
	minQuestion = 5
	minRecord   = 11
)

// Compression pointers a whole message may follow: a few for each name it holds, and some to spare. A pointer that leads to another
// pointer reads no label, so the 255 octet limit does not count it, and without a bound a few thousand octets make a decoder do millions
// of hops.
const (
	PointersPerName = 8
	PointersSpare   = 64
)

// reader is a cursor over a message with a sticky error: after the first failure every read returns zero values.
type reader struct {
	data []byte
	pos  int
	err  string
	hops int // compression pointers the message may still follow, all names together
}

func (r *reader) fail(message string) {
	if r.err == "" {
		r.err = message
	}
}

func (r *reader) need(n int) bool {
	if r.err != "" {
		return false
	}
	if r.pos+n > len(r.data) {
		r.fail("message ends inside a field")
		return false
	}
	return true
}

func (r *reader) u8() uint8 {
	if !r.need(1) {
		return 0
	}
	r.pos++
	return r.data[r.pos-1]
}

func (r *reader) u16() uint16 {
	if !r.need(2) {
		return 0
	}
	r.pos += 2
	return binary.BigEndian.Uint16(r.data[r.pos-2:])
}

func (r *reader) u32() uint32 {
	if !r.need(4) {
		return 0
	}
	r.pos += 4
	return binary.BigEndian.Uint32(r.data[r.pos-4:])
}

func (r *reader) take(n int) []byte {
	if !r.need(n) {
		return nil
	}
	r.pos += n
	return append([]byte{}, r.data[r.pos-n:r.pos]...)
}

// readName reads a possibly compressed name at the cursor. Every pointer must point strictly backwards, so a chain cannot loop; how many
// a message may follow is bounded too. The cursor ends after the first pointer, or after the terminating zero octet.
func (r *reader) readName() (Name, bool) {
	if r.err != "" {
		return Name{}, false
	}
	data := r.data
	var labels [][]byte
	p, end, total := r.pos, -1, 1
	for {
		if p >= len(data) {
			r.fail("name runs past the end of the message")
			return Name{}, false
		}
		length := int(data[p])
		switch length & 0xC0 {
		case 0x00:
			if length == 0 {
				p++
				goto done
			}
			if p+1+length > len(data) {
				r.fail("label runs past the end of the message")
				return Name{}, false
			}
			total += length + 1
			if total > MaxWireLength {
				r.fail("name longer than 255 octets")
				return Name{}, false
			}
			labels = append(labels, data[p+1:p+1+length])
			p += 1 + length
		case 0xC0:
			if p+1 >= len(data) {
				r.fail("compression pointer runs past the end of the message")
				return Name{}, false
			}
			target := (length&0x3F)<<8 | int(data[p+1])
			if end < 0 {
				end = p + 2
			}
			if target >= p {
				r.fail("compression pointer does not point backwards")
				return Name{}, false
			}
			r.hops--
			if r.hops < 0 {
				r.fail("too many compression pointers")
				return Name{}, false
			}
			p = target
		default:
			r.fail("reserved label type")
			return Name{}, false
		}
	}
done:
	if end >= 0 {
		r.pos = end
	} else {
		r.pos = p
	}
	name, err := MakeName(labels)
	if err != nil {
		r.fail(err.Error())
		return Name{}, false
	}
	return name, true
}

func (r *reader) readRdata(rtype uint16, length int) (Rdata, bool) {
	end := r.pos + length
	if end > len(r.data) {
		r.fail("RDATA runs past the end of the message")
		return nil, false
	}
	var rdata Rdata
	switch rtype {
	case TypeA:
		if length != 4 {
			r.fail("A RDATA is not 4 octets")
			return nil, false
		}
		rdata = A{r.take(4)}
	case TypeAAAA:
		if length != 16 {
			r.fail("AAAA RDATA is not 16 octets")
			return nil, false
		}
		rdata = AAAA{r.take(16)}
	case TypeNS, TypeCNAME, TypePTR:
		name, ok := r.readName()
		if ok {
			rdata = NameData{name}
		}
	case TypeMX:
		preference := r.u16()
		exchange, ok := r.readName()
		if ok {
			rdata = MX{preference, exchange}
		}
	case TypeSOA:
		mname, ok1 := r.readName()
		rname, ok2 := r.readName()
		var numbers [5]uint32
		for i := range numbers {
			numbers[i] = r.u32()
		}
		if ok1 && ok2 {
			rdata = SOA{mname, rname, numbers[0], numbers[1], numbers[2], numbers[3], numbers[4]}
		}
	case TypeTXT:
		strings := [][]byte{}
		for r.err == "" && r.pos < end {
			size := int(r.u8())
			if r.pos+size > end {
				r.fail("TXT string runs past the RDATA")
				return nil, false
			}
			strings = append(strings, r.take(size))
		}
		rdata = TXT{strings}
	default:
		return Raw{r.take(length)}, true
	}
	if r.err != "" || rdata == nil {
		return nil, false
	}
	if r.pos != end {
		r.fail("RDATA length does not match its content")
		return nil, false
	}
	return rdata, true
}

func (r *reader) readRecord() (ResourceRecord, bool) {
	name, ok := r.readName()
	rtype := r.u16()
	rclass := r.u16()
	ttl := r.u32()
	length := r.u16()
	if r.err != "" || !ok {
		return ResourceRecord{}, false
	}
	rdata, ok := r.readRdata(rtype, int(length))
	if !ok {
		return ResourceRecord{}, false
	}
	return ResourceRecord{name, rtype, rclass, ttl, rdata}, true
}

func orDefault(err, fallback string) error {
	if err != "" {
		return errors.New(err)
	}
	return errors.New(fallback)
}

// DecodeMessage decodes a wire message.
func DecodeMessage(data []byte) (*Message, error) {
	if len(data) < HeaderLength {
		return nil, errors.New("message shorter than the 12 octet header")
	}
	r := &reader{data: data}
	id := r.u16()
	flags := r.u16()
	qd, an, ns, ar := int(r.u16()), int(r.u16()), int(r.u16()), int(r.u16())
	r.hops = PointersSpare + PointersPerName*(qd+an+ns+ar)
	header := Header{
		ID: id, QR: flags>>15&1 == 1, Opcode: uint8(flags >> 11 & 0xF), AA: flags>>10&1 == 1, TC: flags>>9&1 == 1,
		RD: flags>>8&1 == 1, RA: flags>>7&1 == 1, Z: uint8(flags >> 4 & 0x7), Rcode: uint8(flags & 0xF),
	}
	if qd*minQuestion+(an+ns+ar)*minRecord > len(data)-HeaderLength {
		return nil, errors.New("section counts exceed the message size")
	}
	m := &Message{Header: header}
	for i := 0; i < qd; i++ {
		name, ok := r.readName()
		qtype := r.u16()
		qclass := r.u16()
		if r.err != "" || !ok {
			return nil, orDefault(r.err, "bad question")
		}
		m.Questions = append(m.Questions, Question{name, qtype, qclass})
	}
	for _, section := range []struct {
		count int
		into  *[]ResourceRecord
	}{{an, &m.Answers}, {ns, &m.Authority}, {ar, &m.Additional}} {
		for i := 0; i < section.count; i++ {
			record, ok := r.readRecord()
			if !ok {
				return nil, orDefault(r.err, "bad resource record")
			}
			*section.into = append(*section.into, record)
		}
	}
	return m, nil
}

type writer struct {
	buf      []byte
	offsets  map[string]int // exact labels of a name suffix -> where it was written
	compress bool
	err      string
}

func (w *writer) fail(message string) {
	if w.err == "" {
		w.err = message
	}
}

func (w *writer) u8(v uint8)   { w.buf = append(w.buf, v) }
func (w *writer) u16(v uint16) { w.buf = binary.BigEndian.AppendUint16(w.buf, v) }
func (w *writer) u32(v uint32) { w.buf = binary.BigEndian.AppendUint32(w.buf, v) }

// exactKey is the labels as written, each with its length: compression matches them exactly, so a name keeps its own case.
func exactKey(labels [][]byte) string {
	var b []byte
	for _, label := range labels {
		b = append(b, byte(len(label)))
		b = append(b, label...)
	}
	return string(b)
}

func (w *writer) name(name Name, compress bool) {
	labels := name.labels
	for i := range labels {
		if compress && w.compress {
			suffix := exactKey(labels[i:])
			if offset, ok := w.offsets[suffix]; ok {
				w.u16(0xC000 | uint16(offset))
				return
			}
			if len(w.buf) < 0x4000 {
				w.offsets[suffix] = len(w.buf)
			}
		}
		w.u8(uint8(len(labels[i])))
		w.buf = append(w.buf, labels[i]...)
	}
	w.u8(0)
}

func (w *writer) rdata(rtype uint16, rdata Rdata) {
	expected := expectedClass(rtype)
	if rdata == nil || rdata.className() != expected {
		w.fail(fmt.Sprintf("RDATA of type %d must be %s", rtype, expected))
		return
	}
	switch v := rdata.(type) {
	case A:
		if len(v.Address) != 4 {
			w.fail("A address is not 4 octets")
		}
		w.buf = append(w.buf, v.Address...)
	case AAAA:
		if len(v.Address) != 16 {
			w.fail("AAAA address is not 16 octets")
		}
		w.buf = append(w.buf, v.Address...)
	case NameData:
		w.name(v.Name, true)
	case MX:
		w.u16(v.Preference)
		w.name(v.Exchange, true)
	case SOA:
		w.name(v.Mname, true)
		w.name(v.Rname, true)
		for _, number := range []uint32{v.Serial, v.Refresh, v.Retry, v.Expire, v.Minimum} {
			w.u32(number)
		}
	case TXT:
		for _, text := range v.Strings {
			if len(text) > 255 {
				w.fail("TXT string longer than 255 octets")
				return
			}
			w.u8(uint8(len(text)))
			w.buf = append(w.buf, text...)
		}
	case Raw:
		w.buf = append(w.buf, v.Data...)
	}
}

func (w *writer) record(record ResourceRecord) {
	w.name(record.Name, true)
	w.u16(record.Type)
	w.u16(record.Class)
	w.u32(record.TTL)
	lengthAt := len(w.buf)
	w.u16(0)
	start := len(w.buf)
	w.rdata(record.Type, record.Data)
	length := len(w.buf) - start
	if length > 0xFFFF {
		w.fail("RDATA longer than 65535 octets")
		return
	}
	binary.BigEndian.PutUint16(w.buf[lengthAt:], uint16(length))
}

// EncodeMessage encodes a message.
func EncodeMessage(m *Message, compress bool) ([]byte, error) {
	w := &writer{offsets: map[string]int{}, compress: compress}
	h := m.Header
	if h.Opcode > 0xF {
		return nil, errors.New("opcode does not fit in 4 bits")
	}
	if h.Z > 0x7 {
		return nil, errors.New("z does not fit in 3 bits")
	}
	if h.Rcode > 0xF {
		return nil, errors.New("rcode does not fit in 4 bits")
	}
	counts := []int{len(m.Questions), len(m.Answers), len(m.Authority), len(m.Additional)}
	for _, count := range counts {
		if count > 0xFFFF {
			return nil, fmt.Errorf("value %d does not fit in 16 bits", count)
		}
	}
	flags := uint16(b2u(h.QR))<<15 | uint16(h.Opcode)<<11 | uint16(b2u(h.AA))<<10 | uint16(b2u(h.TC))<<9 | uint16(b2u(h.RD))<<8 |
		uint16(b2u(h.RA))<<7 | uint16(h.Z)<<4 | uint16(h.Rcode)
	w.u16(h.ID)
	w.u16(flags)
	for _, count := range counts {
		w.u16(uint16(count))
	}
	for _, q := range m.Questions {
		w.name(q.Name, true)
		w.u16(q.Qtype)
		w.u16(q.Qclass)
	}
	for _, section := range [][]ResourceRecord{m.Answers, m.Authority, m.Additional} {
		for _, record := range section {
			w.record(record)
		}
	}
	if w.err != "" {
		return nil, errors.New(w.err)
	}
	return w.buf, nil
}

func b2u(b bool) uint8 {
	if b {
		return 1
	}
	return 0
}

// EncodeRdata is the RDATA of one record in wire form, with no name compression: the form that is stored and hashed.
func EncodeRdata(rtype uint16, rdata Rdata) ([]byte, error) {
	w := &writer{offsets: map[string]int{}}
	w.rdata(rtype, rdata)
	if w.err != "" {
		return nil, errors.New(w.err)
	}
	return w.buf, nil
}

// DecodeRdata is the inverse of EncodeRdata. Compressed names and any other form that EncodeRdata would not write are refused.
func DecodeRdata(rtype uint16, data []byte) (Rdata, error) {
	r := &reader{data: data}
	rdata, ok := r.readRdata(rtype, len(data))
	if !ok || r.err != "" {
		return nil, orDefault(r.err, "bad RDATA")
	}
	again, err := EncodeRdata(rtype, rdata)
	if err != nil || !bytes.Equal(again, data) {
		return nil, errors.New("RDATA is not in the uncompressed form")
	}
	return rdata, nil
}
