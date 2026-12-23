package zone

// The zone model of C2. Port of src/p18/core/zone.py.
//
// A zone is an immutable value: a name (the apex), a version, and record sets keyed by owner name and type. A change builds a new value
// that shares the record sets it did not touch, so a reader holding the old value never sees a partial change (R5.3). The caller
// publishes the new value by replacing one reference.
//
// The validity rules are those of docs/design/data-persistence-security.md section 2.2. Every constructor validates the whole result and
// returns the value or a *Error. The same input gives the same result on every node.
//
// Record sets have one TTL, no duplicate values, and class IN. Order of values is kept as written but carries no meaning.

import (
	"fmt"

	"p18/internal/dns"
)

// SupportedTypes are the record types a zone may hold. PTR and the rest are out of scope (RQ-01 section 5).
var SupportedTypes = []uint16{dns.TypeA, dns.TypeNS, dns.TypeCNAME, dns.TypeSOA, dns.TypeMX, dns.TypeTXT, dns.TypeAAAA}

// Limits [proposal of DS-03 section 2.3].
const (
	MaxRecordsPerZone = 10_000
	MaxValuesPerRRset = 64
	// The octets of rdata in one record set: far inside the 16-bit RDLENGTH and the TCP length prefix of a reply, so that anything the
	// apply function accepts can be hashed, snapshotted and answered.
	MaxRRsetRdataOctets = 16_384
	MaxTTL              = 1<<31 - 1 // RFC 2181 section 8
)

// Supported says whether a zone may hold records of type rtype.
func Supported(rtype int64) bool {
	for _, t := range SupportedTypes {
		if int64(t) == rtype {
			return true
		}
	}
	return false
}

// Error is why a zone or a record set was refused. Code is the stable identifier of DS-03.
type Error struct {
	Code   string
	Detail string
}

func (e *Error) Error() string {
	if e.Detail != "" {
		return e.Code + ": " + e.Detail
	}
	return e.Code
}

func zerr(code, format string, args ...any) *Error { return &Error{code, fmt.Sprintf(format, args...)} }

// RRset is records with the same owner name and type, all with one TTL. Build it with MakeRRset; do not change it afterwards.
type RRset struct {
	Name  dns.Name
	Type  uint16
	TTL   uint32
	Rdata []dns.Rdata
}

// Records is the set as codec records, ready for a message section.
func (rs *RRset) Records() []dns.ResourceRecord {
	out := make([]dns.ResourceRecord, len(rs.Rdata))
	for i, rd := range rs.Rdata {
		out[i] = dns.ResourceRecord{Name: rs.Name, Type: rs.Type, Class: dns.ClassIN, TTL: rs.TTL, Data: rd}
	}
	return out
}

func (rs *RRset) digest() dns.Digest { return dns.RRsetDigest(rs.Name, rs.Type, rs.TTL, rs.Rdata) }

func className(rtype uint16) string {
	switch rtype {
	case dns.TypeA:
		return "A"
	case dns.TypeAAAA:
		return "AAAA"
	case dns.TypeNS, dns.TypeCNAME:
		return "NameData"
	case dns.TypeMX:
		return "MX"
	case dns.TypeSOA:
		return "SOA"
	}
	return "TXT"
}

func checkRdata(rtype uint16, rd dns.Rdata) string {
	expected := className(rtype)
	if rd == nil || !sameClass(rd, expected) {
		return "rdata is not " + expected
	}
	switch v := rd.(type) {
	case dns.A:
		if len(v.Address) != 4 {
			return "A address must have 4 octets"
		}
	case dns.AAAA:
		if len(v.Address) != 16 {
			return "AAAA address must have 16 octets"
		}
	case dns.TXT:
		if len(v.Strings) == 0 {
			return "TXT needs at least one string"
		}
		for _, s := range v.Strings {
			if len(s) > 255 {
				return "TXT string longer than 255 octets"
			}
		}
	}
	return ""
}

func sameClass(rd dns.Rdata, expected string) bool {
	switch rd.(type) {
	case dns.A:
		return expected == "A"
	case dns.AAAA:
		return expected == "AAAA"
	case dns.NameData:
		return expected == "NameData"
	case dns.MX:
		return expected == "MX"
	case dns.SOA:
		return expected == "SOA"
	case dns.TXT:
		return expected == "TXT"
	}
	return false
}

// checkRRset applies the rules about one record set alone. rtype and ttl are as the caller gave them, before they are known to fit.
func checkRRset(name dns.Name, rtype, ttl int64, rdata []dns.Rdata) *Error {
	where := fmt.Sprintf("%s type %d", name, rtype)
	if !Supported(rtype) {
		return zerr("invalid_rdata", "%s: type not supported", where)
	}
	if ttl < 0 || ttl > MaxTTL {
		return zerr("invalid_ttl", "%s: TTL must be between 0 and %d", where, MaxTTL)
	}
	if len(rdata) == 0 {
		return zerr("invalid_rdata", "%s: empty record set", where)
	}
	if len(rdata) > MaxValuesPerRRset {
		return zerr("limit_exceeded", "%s: more than %d values", where, MaxValuesPerRRset)
	}
	t := uint16(rtype)
	if (t == dns.TypeCNAME || t == dns.TypeSOA) && len(rdata) != 1 {
		code := "soa_invalid"
		if t == dns.TypeCNAME {
			code = "cname_conflict"
		}
		return zerr(code, "%s: exactly one value is allowed", where)
	}
	octets := 0
	for _, rd := range rdata {
		if problem := checkRdata(t, rd); problem != "" {
			return zerr("invalid_rdata", "%s: %s", where, problem)
		}
		wire, err := dns.EncodeRdata(t, rd)
		if err != nil {
			return zerr("invalid_rdata", "%s: %s", where, err)
		}
		octets += len(wire)
	}
	if octets > MaxRRsetRdataOctets {
		return zerr("limit_exceeded", "%s: %d octets of rdata, more than %d", where, octets, MaxRRsetRdataOctets)
	}
	return nil
}

// MakeRRset validates the values, drops duplicates (the first spelling wins) and builds a record set.
func MakeRRset(name dns.Name, rtype, ttl int64, rdata []dns.Rdata) (*RRset, *Error) {
	var unique []dns.Rdata
	for _, rd := range rdata {
		seen := false
		for _, u := range unique {
			if dns.RdataEqual(u, rd) {
				seen = true
				break
			}
		}
		if !seen {
			unique = append(unique, rd)
		}
	}
	if err := checkRRset(name, rtype, ttl, unique); err != nil {
		return nil, err
	}
	return &RRset{name, uint16(rtype), uint32(ttl), unique}, nil
}

func (rs *RRset) check() *Error { return checkRRset(rs.Name, int64(rs.Type), int64(rs.TTL), rs.Rdata) }

func hasWildcardLabel(name dns.Name) bool {
	for _, label := range name.Labels() {
		if len(label) == 1 && label[0] == '*' {
			return true
		}
	}
	return false
}

// placementError applies the rules that look at one record set alone: where its owner may be and what NS may be.
func placementError(apex dns.Name, rs *RRset) *Error {
	if !rs.Name.IsSubdomainOf(apex) {
		return zerr("name_outside_zone", "%s is not inside %s", rs.Name, apex)
	}
	if hasWildcardLabel(rs.Name) {
		return zerr("wildcard_name", "%s: wildcard owner names are not supported", rs.Name)
	}
	if rs.Type == dns.TypeNS && !rs.Name.Equal(apex) {
		return zerr("ns_below_apex", "%s: delegations are not supported", rs.Name)
	}
	if rs.Type == dns.TypeSOA && !rs.Name.Equal(apex) { // a zone has one SOA, at its apex (R1.5)
		return zerr("soa_invalid", "%s: the SOA belongs to the apex", rs.Name)
	}
	return nil
}

// above calls fn for the names above an owner, up to and including the apex (RFC 8020: they exist, with no data).
func above(apex, owner dns.Name, fn func(dns.Name)) {
	node := owner
	for !node.Equal(apex) && !node.IsRoot() {
		node = node.Parent()
		fn(node)
	}
}

// owner is what one owner name holds: its record sets, in the order their types were first written.
type owner struct {
	name  dns.Name
	types []uint16
	sets  map[uint16]*RRset
}

func (o *owner) has(rtype uint16) bool { _, ok := o.sets[rtype]; return ok }

func (o *owner) with(rs *RRset) *owner {
	out := &owner{name: o.name, types: o.types, sets: make(map[uint16]*RRset, len(o.sets)+1)}
	for t, s := range o.sets {
		out.sets[t] = s
	}
	if !o.has(rs.Type) {
		out.types = append(append([]uint16{}, o.types...), rs.Type)
	}
	out.sets[rs.Type] = rs
	return out
}

func (o *owner) without(rtype uint16) *owner {
	out := &owner{name: o.name, sets: make(map[uint16]*RRset, len(o.sets))}
	for _, t := range o.types {
		if t != rtype {
			out.types = append(out.types, t)
			out.sets[t] = o.sets[t]
		}
	}
	return out
}

// nameError applies the rules about what one owner name holds: a CNAME is alone, and not at the apex.
func nameError(apex dns.Name, o *owner) *Error {
	if o.has(dns.TypeCNAME) {
		if o.name.Equal(apex) {
			return &Error{"apex_cname", "the apex cannot have a CNAME"}
		}
		if len(o.types) > 1 {
			return zerr("cname_conflict", "%s has a CNAME and other data", o.name)
		}
	}
	return nil
}

// Zone is an immutable zone. Build it with Make; change it with WithRRset, WithoutRRset and WithVersion.
type Zone struct {
	Apex    dns.Name
	Version uint64
	owners  map[string]*owner // by Name.Key
	order   []string          // owner keys in the order the owners were first written
	count   int               // records
	sets    int               // record sets
	sum     dns.Digest        // the digests of the record sets, added modulo 2^256
	above   map[string]int    // names above an owner (empty non-terminals and their ancestors), with how many owners lie below them
}

func (z *Zone) RecordCount() int { return z.count }
func (z *Zone) RRsetCount() int  { return z.sets }

// DigestSum is the sum of the digests of the record sets: what the zone hash is made of, kept up to date by every change.
func (z *Zone) DigestSum() dns.Digest { return z.sum }

func (z *Zone) SOA() *RRset { return z.owners[z.Apex.Key()].sets[dns.TypeSOA] }

// RRset is the record set of an owner and type, or nil.
func (z *Zone) RRset(name dns.Name, rtype uint16) *RRset {
	if o := z.owners[name.Key()]; o != nil {
		return o.sets[rtype]
	}
	return nil
}

// RRsetsAt is the record sets of an owner name, in the order their types were first written. Empty if there is none.
func (z *Zone) RRsetsAt(name dns.Name) []*RRset {
	o := z.owners[name.Key()]
	if o == nil {
		return nil
	}
	out := make([]*RRset, len(o.types))
	for i, t := range o.types {
		out[i] = o.sets[t]
	}
	return out
}

// RRsets is every record set, grouped by owner in the order the owners were first written.
func (z *Zone) RRsets() []*RRset {
	out := make([]*RRset, 0, z.sets)
	for _, key := range z.order {
		o := z.owners[key]
		for _, t := range o.types {
			out = append(out, o.sets[t])
		}
	}
	return out
}

// NameExists is true if the name owns a record set or lies above one (an empty non-terminal, RFC 8020).
func (z *Zone) NameExists(name dns.Name) bool {
	if _, ok := z.owners[name.Key()]; ok {
		return true
	}
	return z.above[name.Key()] > 0
}

func (z *Zone) copy() *Zone {
	out := *z
	return &out
}

func (z *Zone) WithVersion(version uint64) *Zone {
	out := z.copy()
	out.Version = version
	return out
}

func copyOwners(m map[string]*owner) map[string]*owner {
	out := make(map[string]*owner, len(m)+1)
	for k, v := range m {
		out[k] = v
	}
	return out
}

func (z *Zone) aboveChanged(name dns.Name, delta int) map[string]int {
	out := make(map[string]int, len(z.above)+4)
	for k, v := range z.above {
		out[k] = v
	}
	above(z.Apex, name, func(n dns.Name) {
		out[n.Key()] += delta
		if out[n.Key()] == 0 {
			delete(out, n.Key())
		}
	})
	return out
}

// WithRRset adds the record set or replaces the one with the same owner and type.
//
// Only what the change can break is checked, because the zone before it was valid: the new set, the record count, and the other data at
// the same owner. The result is the one Make would accept or refuse, with the same error.
func (z *Zone) WithRRset(rs *RRset) (*Zone, *Error) {
	if err := rs.check(); err != nil {
		return nil, err
	}
	if err := placementError(z.Apex, rs); err != nil {
		return nil, err
	}
	key := rs.Name.Key()
	old := z.owners[key]
	var replaced *RRset
	if old != nil {
		replaced = old.sets[rs.Type]
	} else {
		old = &owner{name: rs.Name, sets: map[uint16]*RRset{}}
	}
	count := z.count + len(rs.Rdata)
	if replaced != nil {
		count -= len(replaced.Rdata)
	}
	if count > MaxRecordsPerZone {
		return nil, zerr("limit_exceeded", "more than %d records in a zone", MaxRecordsPerZone)
	}
	types := old.with(rs)
	if err := nameError(z.Apex, types); err != nil {
		return nil, err
	}
	out := z.copy()
	out.owners = copyOwners(z.owners)
	out.owners[key] = types
	if _, existed := z.owners[key]; !existed {
		out.order = append(append([]string{}, z.order...), key)
		out.above = z.aboveChanged(rs.Name, 1)
	}
	out.sum = z.sum.Add(rs.digest())
	out.sets = z.sets + 1
	if replaced != nil {
		out.sum = out.sum.Sub(replaced.digest())
		out.sets = z.sets
	}
	out.count = count
	return out, nil
}

// ApexError applies the rules about the apex, which a finished change must satisfy: it has its SOA and at least one NS.
func (z *Zone) ApexError() *Error {
	o := z.owners[z.Apex.Key()]
	if o == nil || !o.has(dns.TypeSOA) {
		return &Error{"soa_invalid", "the apex has no SOA record"}
	}
	if !o.has(dns.TypeNS) {
		return &Error{"last_apex_ns", "the apex has no NS record"}
	}
	return nil
}

// WithoutRRset removes a record set. The result must still be a valid zone, unless transient: a step of a batch, whose invariants are
// those of the zone it ends with (ApexError), because nobody sees the zone in between.
func (z *Zone) WithoutRRset(name dns.Name, rtype uint16, transient bool) (*Zone, *Error) {
	key := name.Key()
	old := z.owners[key]
	var removed *RRset
	if old != nil {
		removed = old.sets[rtype]
	}
	if removed == nil {
		return nil, zerr("no_such_rrset", "%s type %d", name, rtype)
	}
	if !transient && name.Equal(z.Apex) && rtype == dns.TypeSOA {
		return nil, &Error{"soa_invalid", "the apex has no SOA record"}
	}
	if !transient && name.Equal(z.Apex) && rtype == dns.TypeNS {
		return nil, &Error{"last_apex_ns", "the apex has no NS record"}
	}
	types := old.without(rtype)
	out := z.copy()
	out.owners = copyOwners(z.owners)
	if len(types.types) > 0 {
		out.owners[key] = types
	} else {
		delete(out.owners, key)
		out.order = make([]string, 0, len(z.order)-1)
		for _, k := range z.order {
			if k != key {
				out.order = append(out.order, k)
			}
		}
		out.above = z.aboveChanged(old.name, -1)
	}
	out.sum = z.sum.Sub(removed.digest())
	out.count = z.count - len(removed.Rdata)
	out.sets = z.sets - 1
	return out, nil
}

// Make checks every validity rule and builds a zone from record sets.
func Make(apex dns.Name, rrsets []*RRset, version uint64) (*Zone, *Error) {
	z := &Zone{Apex: apex, Version: version, owners: map[string]*owner{}, above: map[string]int{}}
	for _, rs := range rrsets {
		if err := rs.check(); err != nil {
			return nil, err
		}
		if err := placementError(apex, rs); err != nil {
			return nil, err
		}
		key := rs.Name.Key()
		o := z.owners[key]
		if o == nil {
			o = &owner{name: rs.Name, sets: map[uint16]*RRset{}}
			z.owners[key] = o
			z.order = append(z.order, key)
			above(apex, rs.Name, func(n dns.Name) { z.above[n.Key()]++ })
		}
		if o.has(rs.Type) {
			return nil, zerr("duplicate_rrset", "%s type %d", rs.Name, rs.Type)
		}
		o.types = append(o.types, rs.Type)
		o.sets[rs.Type] = rs
		z.count += len(rs.Rdata)
		z.sets++
		z.sum = z.sum.Add(rs.digest())
		if z.count > MaxRecordsPerZone {
			return nil, zerr("limit_exceeded", "more than %d records in a zone", MaxRecordsPerZone)
		}
	}
	for _, key := range z.order {
		if err := nameError(apex, z.owners[key]); err != nil {
			return nil, err
		}
	}
	if err := z.ApexError(); err != nil {
		return nil, err
	}
	return z, nil
}
