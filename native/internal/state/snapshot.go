package state

// Snapshots of the state (DS-03 6.4). Port of the last part of src/p18/core/state.py.

import (
	"errors"
	"fmt"
	"sort"

	"p18/internal/canonical"
	"p18/internal/dns"
	"p18/internal/ops"
	"p18/internal/zone"
)

// SnapshotVersion 2: no clock_hi and no time in the deduplication records (the table is cut by log index only).
const SnapshotVersion = 2

// Capture is what a snapshot is made from: the index, the zones and the deduplication records at one moment. Zones and records are
// immutable values, so a capture copies references and no data, and it can be written on another goroutine while the state goes on.
type Capture struct {
	LastApplied uint64
	Zones       map[string]*zone.Zone
	Dedup       []IDRecord
}

// Capture is the state as it is now.
func (s *State) Capture() Capture { return Capture{s.LastApplied, s.zones, s.dedup.Items()} }

// Body is the snapshot body: see SnapshotBody.
func (c Capture) Body() []byte {
	zones := []any{}
	for _, z := range sortedZones(c.Zones) {
		rrsets := z.RRsets()
		sort.SliceStable(rrsets, func(i, j int) bool {
			if c := dns.CompareNames(rrsets[i].Name, rrsets[j].Name); c != 0 {
				return c < 0
			}
			return rrsets[i].Type < rrsets[j].Type
		})
		sets := make([]any, len(rrsets))
		for i, rs := range rrsets {
			values := make([]any, len(rs.Rdata))
			for k, v := range rs.Rdata {
				values[k] = ops.RdataToHex(rs.Type, v)
			}
			sets[i] = map[string]any{"name": rs.Name.String(), "type": int64(rs.Type), "ttl": int64(rs.TTL), "rdata": values}
		}
		zones = append(zones, map[string]any{"zone": z.Apex.String(), "version": z.Version, "hash": zone.HashHex(z), "rrsets": sets})
	}
	dedup := make([]any, len(c.Dedup))
	for i, item := range c.Dedup {
		r := item.Record
		var version any
		if r.HasVersion {
			version = r.Version
		}
		dedup[i] = map[string]any{"id": item.ID, "p": r.Principal, "digest": r.Digest, "accepted": r.Accepted, "code": r.Code,
			"version": version, "index": r.Index}
	}
	return canonical.MustEncode(map[string]any{"version": int64(SnapshotVersion), "last_applied": c.LastApplied, "zones": zones,
		"dedup": dedup})
}

// SnapshotBody is the whole state as canonical JSON: what C6 wraps in the snapshot envelope (DS-03 6.4). It is deterministic: zones and
// record sets are in canonical order and the deduplication table in the order its entries were applied, so two nodes at the same index
// write the same bytes.
func (s *State) SnapshotBody() []byte { return s.Capture().Body() }

// FromSnapshot rebuilds a state from SnapshotBody. Everything is checked: the form, every zone against the rules of DS-03 2.2, the
// serial against the version, and the hash of every zone against the hash the snapshot carries.
func FromSnapshot(data []byte, cap, maxZones int) (*State, error) {
	raw, err := canonical.Decode(data)
	if err != nil {
		return nil, err
	}
	body, ok := raw.(map[string]any)
	if !ok || !keysAre(body, "version", "last_applied", "zones", "dedup") {
		return nil, errors.New("a snapshot body has the fields version last_applied zones dedup")
	}
	if v, ok := body["version"].(int64); !ok || v != SnapshotVersion {
		return nil, fmt.Errorf("snapshot version %s is not supported", canonical.Repr(body["version"]))
	}
	lastApplied, ok := nonNegative(body["last_applied"])
	if !ok {
		return nil, errors.New("last_applied is a non-negative integer")
	}
	rawZones, ok1 := body["zones"].([]any)
	rawDedup, ok2 := body["dedup"].([]any)
	if !ok1 || !ok2 {
		return nil, errors.New("zones and dedup are lists")
	}
	if len(rawZones) > maxZones {
		return nil, fmt.Errorf("a snapshot has at most %d zones", maxZones)
	}
	s := New(cap, maxZones)
	zones := map[string]*zone.Zone{}
	for _, r := range rawZones {
		z, err := zoneFromJSON(r, lastApplied)
		if err != nil {
			return nil, err
		}
		if zones[z.Apex.Key()] != nil {
			return nil, fmt.Errorf("zone %s appears twice", z.Apex)
		}
		zones[z.Apex.Key()] = z
	}
	for _, r := range rawDedup {
		id, record, err := dedupFromJSON(r, lastApplied)
		if err != nil {
			return nil, err
		}
		if !s.dedup.Add(id, record) {
			return nil, fmt.Errorf("operation ID %s appears twice", id)
		}
	}
	s.zones, s.LastApplied = zones, lastApplied
	return s, nil
}

func zoneFromJSON(raw any, lastApplied uint64) (*zone.Zone, error) {
	obj, ok := raw.(map[string]any)
	if !ok || !keysAre(obj, "zone", "version", "hash", "rrsets") {
		return nil, errors.New("a zone has the fields zone version hash rrsets")
	}
	text, ok := obj["zone"].(string)
	if !ok {
		return nil, errors.New("zone: a zone name is a string")
	}
	apex, err := dns.ParseName(text)
	if err != nil {
		return nil, fmt.Errorf("zone: %s", err)
	}
	version, ok := nonNegative(obj["version"])
	if !ok || version < 1 || version > lastApplied {
		return nil, fmt.Errorf("zone %s: the version must be between 1 and last_applied", apex)
	}
	items, ok := obj["rrsets"].([]any)
	if !ok {
		return nil, fmt.Errorf("zone %s: rrsets is a list", apex)
	}
	var rrsets []*zone.RRset
	for _, item := range items {
		set, ok := item.(map[string]any)
		if !ok || !keysAre(set, "name", "type", "ttl", "rdata") {
			return nil, fmt.Errorf("zone %s: a record set has the fields name type ttl rdata", apex)
		}
		nameText, ok := set["name"].(string)
		if !ok {
			return nil, fmt.Errorf("zone %s: a name is a string", apex)
		}
		name, err := dns.ParseName(nameText)
		if err != nil {
			return nil, fmt.Errorf("zone %s: %s", apex, err)
		}
		rtype, okType := set["type"].(int64)
		texts, okList := set["rdata"].([]any)
		if !okType || !okList {
			return nil, fmt.Errorf("zone %s: bad record set", apex)
		}
		values := make([]dns.Rdata, 0, len(texts))
		for _, t := range texts {
			value, err := ops.RdataFromHex(rtype, t)
			if err != nil {
				return nil, fmt.Errorf("zone %s: %s", apex, err)
			}
			values = append(values, value)
		}
		ttl, err := ttlOf(set["ttl"], name, rtype)
		if err != nil {
			return nil, fmt.Errorf("zone %s: %s", apex, err)
		}
		rrset, zerr := zone.MakeRRset(name, rtype, ttl, values)
		if zerr != nil {
			return nil, fmt.Errorf("zone %s: %s", apex, zerr)
		}
		if len(rrset.Rdata) != len(values) {
			return nil, fmt.Errorf("zone %s: a record set has repeated values", apex)
		}
		rrsets = append(rrsets, rrset)
	}
	z, zerr := zone.Make(apex, rrsets, version)
	if zerr != nil {
		return nil, fmt.Errorf("zone %s: %s", apex, zerr)
	}
	if uint64(z.SOA().Rdata[0].(dns.SOA).Serial) != version&serialMask {
		return nil, fmt.Errorf("zone %s: the SOA serial is not derived from the version", apex)
	}
	if hash, _ := obj["hash"].(string); zone.HashHex(z) != hash {
		return nil, fmt.Errorf("zone %s: the hash does not match its content", apex)
	}
	return z, nil
}

// ttlOf reads the TTL of a record set as Python does: an integer, where true and false count as 1 and 0. Anything else is refused the way
// make_rrset refuses it.
func ttlOf(v any, name dns.Name, rtype int64) (int64, error) {
	switch x := v.(type) {
	case int64:
		return x, nil
	case bool:
		if x {
			return 1, nil
		}
		return 0, nil
	}
	if !zone.Supported(rtype) {
		return 0, &zone.Error{Code: "invalid_rdata", Detail: fmt.Sprintf("%s type %d: type not supported", name, rtype)}
	}
	return 0, &zone.Error{Code: "invalid_ttl", Detail: fmt.Sprintf("%s type %d: TTL must be between 0 and %d", name, rtype, zone.MaxTTL)}
}

func lowerHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if c := s[i]; !('0' <= c && c <= '9' || 'a' <= c && c <= 'f') {
			return false
		}
	}
	return true
}

func dedupFromJSON(raw any, lastApplied uint64) (string, Record, error) {
	obj, ok := raw.(map[string]any)
	if !ok || !keysAre(obj, "id", "p", "digest", "accepted", "code", "version", "index") {
		return "", Record{}, errors.New("a deduplication record has the fields id p digest accepted code version index")
	}
	id, ok := obj["id"].(string)
	if !ok || !ValidOpID(id) {
		return "", Record{}, errors.New("a deduplication record has a bad operation ID")
	}
	p, ok := obj["p"].(string)
	if !ok || !validPrincipal(p) {
		return "", Record{}, errors.New("a deduplication record has a bad principal")
	}
	digest, ok := obj["digest"].(string)
	if !ok || !lowerHex64(digest) {
		return "", Record{}, errors.New("a deduplication record has a bad digest")
	}
	acc, ok1 := obj["accepted"].(bool)
	code, ok2 := obj["code"].(string)
	if !ok1 || !ok2 {
		return "", Record{}, errors.New("a deduplication record has a bad outcome")
	}
	record := Record{Principal: p, Digest: digest, Accepted: acc, Code: code}
	if obj["version"] != nil {
		v, ok := nonNegative(obj["version"])
		if !ok {
			return "", Record{}, errors.New("a deduplication record has a bad version")
		}
		record.Version, record.HasVersion = v, true
	}
	index, ok := nonNegative(obj["index"])
	if !ok || index < 1 || index > lastApplied {
		return "", Record{}, errors.New("a deduplication record has a bad index")
	}
	record.Index = index
	return id, record, nil
}
