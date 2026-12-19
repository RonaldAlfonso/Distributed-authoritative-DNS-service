package resolver

// The authoritative resolver. Port of src/p18/core/resolver.py.
//
// Resolve is a pure function of a published view, the time and the bytes of a query. It returns the bytes of the response, or nil when
// the right answer is to say nothing (a datagram too short to hold a header, or one that is itself a response). It never panics on any
// input, and it gives the bytes Python gives: tests/golden/vectors.json and tests/golden/resolver-cases.jsonl.gz hold them.
//
// What it answers (RQ-01 R3, standards survey B1 to B21):
//
//   - The nearest hosted zone of the query name is the one that answers. Names outside every hosted zone get REFUSED. A name with data
//     gets the whole record set, a name without data of the type gets NOERROR with no answer, and a name that does not exist gets
//     NXDOMAIN, both with the zone SOA in the authority section (its TTL is the smaller of the SOA TTL and its MINIMUM, RFC 2308). A name
//     that only has names below it exists (RFC 8020).
//   - A CNAME is followed inside the zones this node hosts. A loop, or a chain longer than MaxCNAMEChain, is SERVFAIL. QTYPE CNAME and
//     ANY do not follow.
//   - NS and MX answers bring the addresses of their targets in the additional section when this node hosts them.
//   - RD is copied and RA is cleared. The reserved header bits (AD, CD) are accepted and cleared. Opcodes other than QUERY get NOTIMP,
//     classes other than IN get REFUSED, zone transfers get REFUSED, and a message that cannot be read gets FORMERR.
//   - Minimal EDNS(0) (RFC 6891): one OPT record is answered with an OPT of version 0, unknown options and the DO bit are ignored, a
//     second OPT or a damaged one is FORMERR, and a version above 0 is BADVERS.
//   - Over TCP a response is limited to 65 535 octets, the most its length prefix can say, and is cut down like a UDP one.
//   - Over UDP a response is limited to 512 octets, or to the size the client announced, between 512 and EDNSPayload. Additional
//     records go first. If an answer record set still does not fit, TC is set and whole record sets are removed from the end.
//   - The regime of the view decides whether the node may answer from its data (docs/design/semantics.md section 6): Starting is
//     SERVFAIL, Expired is SERVFAIL for hosted names and REFUSED for others, a divergent zone is SERVFAIL, and Fresh and Stale answer.
//     Extended errors (RFC 8914) are added only when the query carried an OPT record.

import (
	"encoding/binary"
	"slices"

	"p18/internal/dns"
	"p18/internal/node"
	"p18/internal/zone"
)

const (
	TypeOPT  uint16 = 41
	TypeIXFR uint16 = 251
	TypeAXFR uint16 = 252
	TypeANY  uint16 = 255

	RcodeBadVers = 16

	MinUDPSize    = 512
	EDNSPayload   = 1232  // the size this server announces and the most it sends over UDP [proposal]
	MaxTCPSize    = 65535 // a reply over TCP has a two-octet length in front of it: nothing larger can be sent, so it is cut like a UDP one
	MaxCNAMEChain = 16

	EDEOther            = 0
	EDENotReady         = 14
	EDENotAuthoritative = 20
	EDEInvalidData      = 24

	edeOption = 15
	noLimit   = 0 // the size limit of a reply that is never cut down
)

// extendedError is an extended DNS error (RFC 8914): an info code and a text.
type extendedError struct {
	code uint16
	text string
}

// reply is what the resolver decided, before it is written and cut down to size.
type reply struct {
	rcode      int // may be above 15: the upper bits go to the OPT record
	aa         bool
	answer     []*zone.RRset
	authority  []*zone.RRset
	additional []*zone.RRset
	ede        *extendedError
}

type edns struct {
	payload uint16 // the class field of the OPT record
	version uint8
}

// request is what the response repeats of the query.
type request struct {
	id        uint16
	opcode    uint8
	rd        bool
	questions []dns.Question // the question when there is exactly one, else none
	edns      *edns
}

// optionsWellFormed checks that the options of an OPT record are whole: a code, a length, and that many octets, to the end.
func optionsWellFormed(data []byte) bool {
	pos := 0
	for pos < len(data) {
		if pos+4 > len(data) {
			return false
		}
		pos += 4 + int(binary.BigEndian.Uint16(data[pos+2:pos+4]))
	}
	return pos == len(data)
}

// optRecord is the OPT record of the response, or nil when the query had none.
func optRecord(e *edns, r *reply) *dns.ResourceRecord {
	if e == nil {
		return nil
	}
	options := []byte{}
	if r.ede != nil {
		body := binary.BigEndian.AppendUint16(nil, r.ede.code)
		body = append(body, r.ede.text...)
		options = binary.BigEndian.AppendUint16(options, edeOption)
		options = binary.BigEndian.AppendUint16(options, uint16(len(body)))
		options = append(options, body...)
	}
	extended := uint32(r.rcode >> 4)
	return &dns.ResourceRecord{Name: dns.Root, Type: TypeOPT, Class: EDNSPayload, TTL: extended << 24, Data: dns.Raw{Data: options}}
}

func flatten(sets []*zone.RRset) []dns.ResourceRecord {
	var out []dns.ResourceRecord
	for _, rs := range sets {
		out = append(out, rs.Records()...)
	}
	return out
}

// render writes the reply with the given sections. ok is false if the message cannot be encoded.
func render(req *request, r *reply, answer, authority, additional []*zone.RRset, tc bool) ([]byte, bool) {
	extra := flatten(additional)
	if opt := optRecord(req.edns, r); opt != nil {
		extra = append(extra, *opt)
	}
	message := &dns.Message{
		Header:     dns.Header{ID: req.id, QR: true, Opcode: req.opcode, AA: r.aa, TC: tc, RD: req.rd, Rcode: uint8(r.rcode & 0xF)},
		Questions:  req.questions,
		Answers:    flatten(answer),
		Authority:  flatten(authority),
		Additional: extra,
	}
	wire, err := dns.EncodeMessage(message, true)
	return wire, err == nil
}

// fit renders the reply and, when there is a limit, cuts it down to it: additional records first, then answer sets.
func fit(req *request, r *reply, limit int) []byte {
	answer := slices.Clone(r.answer)
	wire, ok := render(req, r, answer, r.authority, r.additional, false)
	if !ok {
		return simple(req.id, req.opcode, req.rd, dns.RcodeServFail)
	}
	if limit == noLimit || len(wire) <= limit {
		return wire
	}
	if len(r.additional) > 0 {
		if shorter, ok := render(req, r, answer, r.authority, nil, false); ok && len(shorter) <= limit {
			return shorter
		}
	}
	for {
		shorter, ok := render(req, r, answer, nil, nil, true)
		if !ok {
			return simple(req.id, req.opcode, req.rd, dns.RcodeServFail)
		}
		if len(shorter) <= limit || len(answer) == 0 {
			return shorter
		}
		answer = answer[:len(answer)-1]
	}
}

// simple is a header-only response, for messages from which nothing else can be read.
func simple(id uint16, opcode uint8, rd bool, rcode int) []byte {
	flags := uint16(1)<<15 | uint16(opcode)<<11 | uint16(rcode)
	if rd {
		flags |= 1 << 8
	}
	out := make([]byte, dns.HeaderLength)
	binary.BigEndian.PutUint16(out[0:], id)
	binary.BigEndian.PutUint16(out[2:], flags)
	return out
}

// Refused is a header-only REFUSED for a datagram the node has no room to process (R3.12). It reads only the header, and returns nil for
// a datagram that is too short or is itself a response.
func Refused(query []byte) []byte {
	if len(query) < dns.HeaderLength || query[2]&0x80 != 0 {
		return nil
	}
	flags := binary.BigEndian.Uint16(query[2:4])
	return simple(binary.BigEndian.Uint16(query[0:2]), uint8(flags>>11&0xF), flags>>8&1 == 1, dns.RcodeRefused)
}

// findZone is the nearest hosted zone of a name: the zone of the name itself or of the closest name above it.
func findZone(zones map[string]*zone.Zone, name dns.Name) *zone.Zone {
	for n := name; ; n = n.Parent() {
		if z := zones[n.Key()]; z != nil {
			return z
		}
		if n.IsRoot() {
			return nil
		}
	}
}

// soaForAuthority is the SOA of a negative answer, with the TTL of RFC 2308: the smaller of its own and its MINIMUM.
func soaForAuthority(z *zone.Zone) *zone.RRset {
	soa := z.SOA()
	return &zone.RRset{Name: soa.Name, Type: soa.Type, TTL: min(soa.TTL, soa.Rdata[0].(dns.SOA).Minimum), Rdata: soa.Rdata}
}

// sameRRset is the equality of Python's frozen dataclass: the same owner (without case), type, TTL and values.
func sameRRset(a, b *zone.RRset) bool {
	return a == b || a.Name.Equal(b.Name) && a.Type == b.Type && a.TTL == b.TTL && slices.EqualFunc(a.Rdata, b.Rdata, dns.RdataEqual)
}

func containsRRset(sets []*zone.RRset, rs *zone.RRset) bool {
	return slices.ContainsFunc(sets, func(other *zone.RRset) bool { return sameRRset(other, rs) })
}

// addressSets is the addresses of the NS and MX targets that this node hosts, without repeats.
func addressSets(zones map[string]*zone.Zone, divergent map[string]dns.Name, rrsets []*zone.RRset) []*zone.RRset {
	var found []*zone.RRset
	for _, rs := range rrsets {
		if rs.Type != dns.TypeNS && rs.Type != dns.TypeMX {
			continue
		}
		for _, rd := range rs.Rdata {
			var target dns.Name
			if rs.Type == dns.TypeNS {
				target = rd.(dns.NameData).Name
			} else {
				target = rd.(dns.MX).Exchange
			}
			z := findZone(zones, target)
			if z == nil {
				continue
			}
			if _, bad := divergent[z.Apex.Key()]; bad {
				continue
			}
			for _, rtype := range []uint16{dns.TypeA, dns.TypeAAAA} {
				if candidate := z.RRset(target, rtype); candidate != nil && !containsRRset(found, candidate) && !containsRRset(rrsets, candidate) {
					found = append(found, candidate)
				}
			}
		}
	}
	return found
}

func answerFromZones(zones map[string]*zone.Zone, divergent map[string]dns.Name, z *zone.Zone, qname dns.Name, qtype uint16) *reply {
	var answer []*zone.RRset
	seen := map[string]bool{} // owners whose CNAME the chain has taken, by key
	name := qname
	for {
		if !z.NameExists(name) {
			return &reply{rcode: dns.RcodeNXDomain, aa: true, answer: answer, authority: []*zone.RRset{soaForAuthority(z)}}
		}
		here := map[uint16]*zone.RRset{}
		for _, rs := range z.RRsetsAt(name) {
			here[rs.Type] = rs
		}
		if cname := here[dns.TypeCNAME]; cname != nil && qtype != dns.TypeCNAME && qtype != TypeANY {
			answer = append(answer, cname)
			seen[name.Key()] = true
			target := cname.Rdata[0].(dns.NameData).Name
			next := findZone(zones, target)
			if len(seen) > MaxCNAMEChain || seen[target.Key()] {
				return &reply{rcode: dns.RcodeServFail, ede: &extendedError{EDEOther, "CNAME loop"}}
			}
			if next == nil {
				return &reply{rcode: dns.RcodeNoError, aa: true, answer: answer, additional: addressSets(zones, divergent, answer)}
			}
			if _, bad := divergent[next.Apex.Key()]; bad {
				return &reply{rcode: dns.RcodeNoError, aa: true, answer: answer, additional: addressSets(zones, divergent, answer)}
			}
			name, z = target, next
			continue
		}
		var matches []*zone.RRset
		if qtype == TypeANY {
			// By type: the order a replica built its zone in is not the answer's business.
			types := make([]uint16, 0, len(here))
			for t := range here {
				types = append(types, t)
			}
			slices.Sort(types)
			for _, t := range types {
				matches = append(matches, here[t])
			}
		} else if match := here[qtype]; match != nil {
			matches = []*zone.RRset{match}
		}
		answer = append(answer, matches...)
		if len(matches) > 0 {
			return &reply{rcode: dns.RcodeNoError, aa: true, answer: answer, additional: addressSets(zones, divergent, answer)}
		}
		return &reply{rcode: dns.RcodeNoError, aa: true, answer: answer, authority: []*zone.RRset{soaForAuthority(z)}}
	}
}

// regimeReply is the answer the regime forces, or nil if the node may answer from its data.
func regimeReply(view *node.View, state node.Regime, z *zone.Zone) *reply {
	if state == node.Starting {
		return &reply{rcode: dns.RcodeServFail, ede: &extendedError{EDENotReady, "node is starting"}}
	}
	if z == nil {
		return &reply{rcode: dns.RcodeRefused, ede: &extendedError{EDENotAuthoritative, "not authoritative for this name"}}
	}
	if _, divergent := view.Divergent[z.Apex.Key()]; state == node.Expired || divergent {
		return &reply{rcode: dns.RcodeServFail, ede: &extendedError{EDEInvalidData, "zone data is not current"}}
	}
	return nil
}

// Resolve answers one query at the time nowMs of the node's clock. udp selects the size limit of the transport. A nil result means the
// query gets no response at all.
func Resolve(view *node.View, nowMs float64, query []byte, udp bool) []byte {
	return resolve(view, nowMs, query, udp, MaxTCPSize)
}

// resolve is Resolve with the TCP limit as a parameter, so that a test can lower it.
func resolve(view *node.View, nowMs float64, query []byte, udp bool, tcpLimit int) []byte {
	if len(query) < dns.HeaderLength {
		return nil
	}
	id := binary.BigEndian.Uint16(query[0:2])
	flags := binary.BigEndian.Uint16(query[2:4])
	if flags&0x8000 != 0 {
		return nil // a response, not a query: never answer it
	}
	opcode := uint8(flags >> 11 & 0xF)
	rd := flags>>8&1 == 1
	message, err := dns.DecodeMessage(query)
	if err != nil {
		if opcode != dns.OpcodeQuery {
			return simple(id, opcode, rd, dns.RcodeNotImp)
		}
		return simple(id, opcode, rd, dns.RcodeFormErr)
	}
	req := &request{id: id, opcode: opcode, rd: rd}
	if len(message.Questions) == 1 {
		req.questions = message.Questions
	}

	var opts []dns.ResourceRecord
	for _, r := range message.Additional {
		if r.Type == TypeOPT {
			opts = append(opts, r)
		}
	}
	if len(opts) > 0 {
		opt := opts[0]
		raw, isRaw := opt.Data.(dns.Raw)
		if len(opts) > 1 || !opt.Name.IsRoot() || !isRaw || !optionsWellFormed(raw.Data) {
			return fit(req, &reply{rcode: dns.RcodeFormErr}, noLimit) // no OPT, but the question is echoed so the client can match it
		}
		req.edns = &edns{payload: opt.Class, version: uint8(opt.TTL >> 16)}
	}
	if req.edns != nil && req.edns.version > 0 {
		return fit(req, &reply{rcode: RcodeBadVers}, noLimit)
	}
	if opcode != dns.OpcodeQuery {
		return fit(req, &reply{rcode: dns.RcodeNotImp}, noLimit)
	}
	if len(message.Questions) != 1 {
		return simple(id, opcode, rd, dns.RcodeFormErr)
	}

	question := message.Questions[0]
	if question.Qtype == TypeOPT {
		return fit(req, &reply{rcode: dns.RcodeFormErr}, noLimit)
	}
	limit := tcpLimit
	if udp {
		limit = MinUDPSize
		if req.edns != nil {
			limit = min(max(int(req.edns.payload), MinUDPSize), EDNSPayload)
		}
	}
	if question.Qclass != dns.ClassIN || question.Qtype == TypeAXFR || question.Qtype == TypeIXFR {
		return fit(req, &reply{rcode: dns.RcodeRefused}, limit)
	}

	z := findZone(view.Zones, question.Name)
	if forced := regimeReply(view, view.RegimeAt(nowMs), z); forced != nil {
		return fit(req, forced, limit)
	}
	return fit(req, answerFromZones(view.Zones, view.Divergent, z, question.Name, question.Qtype), limit)
}
