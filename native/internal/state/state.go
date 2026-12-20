package state

// The replicated state machine: how a node applies log entries (docs/design/data-persistence-security.md sections 2 to 4). Port of
// src/p18/core/state.py.
//
// Every node applies the same committed entries in the same order and reaches the same zones, the same deduplication table and the same
// hashes. That holds because Apply uses nothing but the entry and the state: no clock, no randomness, no input or output.
//
//   - The version of a zone is the index of the last entry that changed it. The SOA serial that nodes publish is that index modulo 2^32,
//     and an SOA serial sent by the administrator is ignored (section 3). An entry that changes nothing leaves both as they were.
//   - An operation fails as a whole. A batch either changes the zone once or is rejected and says which item broke it. A rejected entry
//     is still a committed entry: every node rejects it with the same code.
//   - The deduplication table is part of the state. An ID applied twice with the same principal and content gives the first outcome
//     again. The same ID with other content is rejected with id_reused.
//
// Apply returns an error only when it is called out of order, which is a bug of the caller. A damaged entry is not a bug of the caller:
// it is rejected as malformed.

import (
	"fmt"
	"sort"

	"p18/internal/dns"
	"p18/internal/ops"
	"p18/internal/zone"
)

const serialMask = 0xFFFFFFFF

// Outcome is the result of applying one operation entry.
type Outcome struct {
	Accepted   bool
	Code       string // "applied" or "no_change" when accepted, else the rejection code of DS-03 2.2
	Version    uint64 // the version of the zone after the entry, when HasVersion: the zone still exists
	HasVersion bool
	Index      uint64 // the log index this outcome belongs to (the first one for a duplicate)
	Detail     string // for a batch, which item failed
	Duplicate  bool   // the ID had been applied before: this is the recorded outcome
}

func rejected(code string, index uint64, detail string) Outcome {
	return Outcome{Code: code, Index: index, Detail: detail}
}

func accepted(code string, version uint64, hasVersion bool, index uint64) Outcome {
	return Outcome{Accepted: true, Code: code, Version: version, HasVersion: hasVersion, Index: index}
}

// Generation names the zones of a state as they are now: it changes whenever they do, and two different sets of zones never have the
// same one, even across states. Compare generations with ==.
type Generation *struct{ _ byte }

func newGeneration() Generation { return &struct{ _ byte }{} }

// ZoneDigest is the (zone, version, hash) of one zone: what a leader sends in its heartbeats.
type ZoneDigest struct {
	Zone    string
	Version uint64
	Hash    string
}

// State is the zones and the deduplication table of one node, changed only by Apply.
type State struct {
	zones       map[string]*zone.Zone // by apex key; replaced, never changed, so a map handed out stays as it was
	maxZones    int
	dedup       *Table
	LastApplied uint64
	Generation  Generation
	digests     []ZoneDigest
	digestsOf   Generation
}

func New(cap, maxZones int) *State {
	return &State{zones: map[string]*zone.Zone{}, maxZones: maxZones, dedup: NewTable(cap), Generation: newGeneration()}
}

// Zones is the zones by apex key. It never changes afterwards: a later change builds a new map. The caller must not change it.
func (s *State) Zones() map[string]*zone.Zone { return s.zones }

// Zone is the zone with this apex, or nil.
func (s *State) Zone(apex dns.Name) *zone.Zone { return s.zones[apex.Key()] }

// NewGeneration says that the zones changed.
func (s *State) NewGeneration() { s.Generation = newGeneration() }

func (s *State) Lookup(id string) (Record, bool) { return s.dedup.Get(id) }
func (s *State) DedupSize() int                  { return s.dedup.Len() }
func (s *State) DedupCap() int                   { return s.dedup.Cap() }

// DedupItems are the remembered IDs and their records in the order applied: what a snapshot of the table holds.
func (s *State) DedupItems() []IDRecord { return s.dedup.Items() }

// sortedZones is the zones in canonical name order.
func sortedZones(zones map[string]*zone.Zone) []*zone.Zone {
	out := make([]*zone.Zone, 0, len(zones))
	for _, z := range zones {
		out = append(out, z)
	}
	sort.Slice(out, func(i, j int) bool { return dns.CompareNames(out[i].Apex, out[j].Apex) < 0 })
	return out
}

// Digests is (zone, version, hash) for every zone, in canonical name order. Built again only after the zones changed.
func (s *State) Digests() []ZoneDigest {
	if s.digests == nil || s.digestsOf != s.Generation {
		out := []ZoneDigest{}
		for _, z := range sortedZones(s.zones) {
			out = append(out, ZoneDigest{z.Apex.String(), z.Version, zone.HashHex(z)})
		}
		s.digests, s.digestsOf = out, s.Generation
	}
	return append([]ZoneDigest{}, s.digests...)
}

// Apply applies the next committed entry. The outcome is nil for a no-op entry.
func (s *State) Apply(index uint64, c Command) (*Outcome, error) {
	if index != s.LastApplied+1 {
		return nil, fmt.Errorf("entries must be applied in order: expected %d, got %d", s.LastApplied+1, index)
	}
	s.LastApplied = index
	if c.Kind == KindNoop {
		return nil, nil
	}
	if c.Malformed != "" || c.Op == nil {
		out := rejected("malformed", index, c.Malformed)
		return &out, nil
	}
	digest := ops.Digest(c.Op)
	if seen, ok := s.dedup.Get(c.OpID); ok {
		if seen.Principal == c.Principal && seen.Digest == digest {
			return &Outcome{Accepted: seen.Accepted, Code: seen.Code, Version: seen.Version, HasVersion: seen.HasVersion, Index: seen.Index,
				Duplicate: true}, nil
		}
		out := rejected("id_reused", index, "")
		return &out, nil
	}
	out := s.executeTotal(c.Op, index)
	s.dedup.Add(c.OpID, Record{c.Principal, digest, out.Accepted, out.Code, out.Version, out.HasVersion, index})
	return &out, nil
}

// executeTotal applies an operation so that an entry which is already committed can never stop the node.
//
// Every node applies the same entry to the same state, so a panic raised by a defect in execute is raised on every node: if it stopped
// them, one entry would stop the whole group, and a restart would replay it and stop it again. The entry is committed and cannot be
// removed, so it is given an outcome, the same on every node: it is rejected, nothing changes, and the code internal_error says what
// happened. execute builds the new zone before it replaces the old one, so a panic leaves the state as it was.
func (s *State) executeTotal(op *ops.Operation, index uint64) (out Outcome) {
	defer func() {
		if r := recover(); r != nil {
			out = rejected("internal_error", index, fmt.Sprint(r))
		}
	}()
	return s.execute(op, index)
}

type failure struct{ code, detail string }

func fail(err *zone.Error) *failure { return &failure{err.Code, err.Detail} }

func (s *State) execute(op *ops.Operation, index uint64) Outcome {
	out, f := s.executeOrFail(op, index)
	if f != nil {
		return rejected(f.code, index, f.detail)
	}
	return out
}

func (s *State) executeOrFail(op *ops.Operation, index uint64) (Outcome, *failure) {
	if op.Kind == ops.CreateZone {
		return s.create(op, index)
	}
	z := s.zones[op.Zone.Key()]
	if z == nil {
		return Outcome{}, &failure{"no_such_zone", op.Zone.String()}
	}
	if op.HasIfVersion && z.Version != op.IfVersion {
		return Outcome{}, &failure{"version_mismatch", fmt.Sprintf("the zone is at version %d", z.Version)}
	}
	if op.Kind == ops.DeleteZone {
		s.replaceZones(func(zones map[string]*zone.Zone) { delete(zones, op.Zone.Key()) })
		return accepted("applied", 0, false, index), nil
	}
	working := z
	batch := op.Kind == ops.Batch
	for position, item := range op.Items {
		var err *zone.Error
		switch it := item.(type) {
		case ops.Put:
			working, err = put(working, it)
		case ops.Delete:
			working, err = working.WithoutRRset(it.Name, it.Type, batch)
		}
		if err != nil {
			detail := err.Detail
			if batch {
				detail = fmt.Sprintf("item %d: %s", position, err.Detail)
			}
			return Outcome{}, &failure{err.Code, detail}
		}
	}
	if batch { // a batch is one change: what must hold is the zone it ends with
		if err := working.ApexError(); err != nil {
			return Outcome{}, &failure{err.Code, "the batch leaves the zone invalid: " + err.Detail}
		}
	}
	if unchanged(z, working, op.Items) {
		return accepted("no_change", z.Version, true, index), nil
	}
	stamped, err := stamp(working, index)
	if err != nil {
		return Outcome{}, fail(err)
	}
	s.replaceZones(func(zones map[string]*zone.Zone) { zones[op.Zone.Key()] = stamped })
	return accepted("applied", index, true, index), nil
}

func put(z *zone.Zone, item ops.Put) (*zone.Zone, *zone.Error) {
	rrset, err := zone.MakeRRset(item.Name, int64(item.Type), int64(item.TTL), item.Rdata)
	if err != nil {
		return nil, err
	}
	if existing := z.RRset(item.Name, item.Type); existing != nil && sameRRset(existing, rrset) {
		return z, nil
	}
	return z.WithRRset(rrset)
}

// sameRRset is equality as data. The SOA serial is derived, so it does not count.
func sameRRset(a, b *zone.RRset) bool {
	if a.Type != b.Type || a.TTL != b.TTL || len(a.Rdata) != len(b.Rdata) {
		return false
	}
	if a.Type == dns.TypeSOA {
		x, y := a.Rdata[0].(dns.SOA), b.Rdata[0].(dns.SOA)
		x.Serial, y.Serial = 0, 0
		return dns.RdataEqual(x, y)
	}
	set := func(rs *zone.RRset) map[string]bool {
		out := map[string]bool{}
		for _, v := range rs.Rdata {
			out[string(dns.CanonicalRdata(rs.Type, v))] = true
		}
		return out
	}
	sa, sb := set(a), set(b)
	if len(sa) != len(sb) {
		return false
	}
	for k := range sa {
		if !sb[k] {
			return false
		}
	}
	return true
}

// unchanged is true if every record set the operation touched is as it was. The rest of the zone cannot have changed.
func unchanged(old, next *zone.Zone, items []ops.Item) bool {
	for _, item := range items {
		var name dns.Name
		var rtype uint16
		switch it := item.(type) {
		case ops.Put:
			name, rtype = it.Name, it.Type
		case ops.Delete:
			name, rtype = it.Name, it.Type
		}
		before, after := old.RRset(name, rtype), next.RRset(name, rtype)
		if (before == nil) != (after == nil) || (before != nil && !sameRRset(before, after)) {
			return false
		}
	}
	return true
}

// stamp gives a changed zone its version and the serial derived from it.
func stamp(z *zone.Zone, index uint64) (*zone.Zone, *zone.Error) {
	soa := z.SOA()
	data := soa.Rdata[0].(dns.SOA)
	data.Serial = uint32(index & serialMask)
	stamped, err := zone.MakeRRset(soa.Name, int64(dns.TypeSOA), int64(soa.TTL), []dns.Rdata{data})
	if err != nil {
		return nil, err
	}
	changed, err := z.WithRRset(stamped)
	if err != nil {
		return nil, err
	}
	return changed.WithVersion(index), nil
}

func (s *State) create(op *ops.Operation, index uint64) (Outcome, *failure) {
	if s.zones[op.Zone.Key()] != nil {
		return Outcome{}, &failure{"zone_exists", op.Zone.String()}
	}
	if len(s.zones) >= s.maxZones {
		return Outcome{}, &failure{"limit_exceeded", fmt.Sprintf("a group has at most %d zones", s.maxZones)}
	}
	soaData := op.SOA
	soaData.Serial = uint32(index & serialMask)
	soa, err := zone.MakeRRset(op.Zone, int64(dns.TypeSOA), int64(op.SOATTL), []dns.Rdata{soaData})
	if err != nil {
		return Outcome{}, fail(err)
	}
	values := make([]dns.Rdata, len(op.NS))
	for i, n := range op.NS {
		values[i] = dns.NameData{Name: n}
	}
	ns, err := zone.MakeRRset(op.Zone, int64(dns.TypeNS), int64(op.NSTTL), values)
	if err != nil {
		return Outcome{}, fail(err)
	}
	z, err := zone.Make(op.Zone, []*zone.RRset{soa, ns}, index)
	if err != nil {
		return Outcome{}, fail(err)
	}
	s.replaceZones(func(zones map[string]*zone.Zone) { zones[op.Zone.Key()] = z })
	return accepted("applied", index, true, index), nil
}

// replaceZones copies, changes and swaps, so a map handed out by Zones is never altered.
func (s *State) replaceZones(change func(map[string]*zone.Zone)) {
	next := make(map[string]*zone.Zone, len(s.zones)+1)
	for k, v := range s.zones {
		next[k] = v
	}
	change(next)
	s.zones = next
	s.NewGeneration()
}

// ReplaceZoneForFaults puts z in place of the zone with its apex, without a new version and without the log: what a bad disk or a bug
// could do. It is for fault injection only (adapters/faults.py, corrupt_record): the divergence check must find what it does.
func (s *State) ReplaceZoneForFaults(z *zone.Zone) {
	s.replaceZones(func(zones map[string]*zone.Zone) { zones[z.Apex.Key()] = z })
}
