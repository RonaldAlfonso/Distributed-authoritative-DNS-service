package ops

// Administrative operations as typed, normalized values (docs/design/data-persistence-security.md section 4).
//
// An operation is built from typed data, never from text, and it is normalized, so two requests that mean the same thing give the same
// bytes and the same digest:
//
//   - record values are de-duplicated and ordered by their canonical bytes (names are compared in lower case, and the first spelling
//     written is the one kept);
//   - the serial of an SOA value is set to 0, because the serial of a zone is derived from the log index (section 3);
//   - the NS names of a new zone are de-duplicated and ordered the same way.
//
// The rules that depend on the current state of a zone are checked when the operation is applied, because only then is the state known
// and the same on every node. An error from Make* or FromJSON is a malformed request, refused before anything is appended.
//
// JSON form (canonical, ToJSON): kind, zone as text, if_version only when present, and the fields of the kind. Rdata is lowercase
// hexadecimal of the wire form without compression. Names are text with \DDD escapes.

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"sort"

	"p18/internal/canonical"
	"p18/internal/dns"
	"p18/internal/zone"
)

const (
	CreateZone  = "create_zone"
	DeleteZone  = "delete_zone"
	PutRRset    = "put_rrset"
	DeleteRRset = "delete_rrset"
	Batch       = "batch"

	MaxBatchItems = 100
	MaxInt64      = math.MaxInt64
)

var kinds = []string{CreateZone, DeleteZone, PutRRset, DeleteRRset, Batch}

// Item is one change of a record set: a Put or a Delete.
type Item interface{ isItem() }

// Put replaces the record set (name, type) with these values, or creates it.
type Put struct {
	Name  dns.Name
	Type  uint16
	TTL   uint32
	Rdata []dns.Rdata
}

// Delete removes the record set (name, type).
type Delete struct {
	Name dns.Name
	Type uint16
}

func (Put) isItem()    {}
func (Delete) isItem() {}

type Operation struct {
	Kind         string
	Zone         dns.Name
	IfVersion    uint64
	HasIfVersion bool
	SOA          dns.SOA    // create_zone
	SOATTL       uint32     // create_zone
	NS           []dns.Name // create_zone: names of the apex NS set
	NSTTL        uint32     // create_zone
	Items        []Item     // put_rrset and delete_rrset: one item. batch: the items in order
}

// --- construction -----------------------------------------------------------------------------------

func isInt(v any) (int64, bool) {
	n, ok := v.(int64)
	return n, ok
}

func checkVersion(ifVersion any) (uint64, bool, error) {
	if ifVersion == nil {
		return 0, false, nil
	}
	if n, ok := isInt(ifVersion); ok && n >= 0 {
		return uint64(n), true, nil
	}
	return 0, false, errors.New("if_version must be an integer from 0 to 2^63-1")
}

// normalizeValues de-duplicates and orders the values of a record set by canonical bytes; the first spelling wins.
func normalizeValues(rtype uint16, rdata []dns.Rdata) []dns.Rdata {
	keyed := map[string]dns.Rdata{}
	var keys []string
	for _, value := range rdata {
		key := string(dns.CanonicalRdata(rtype, value))
		if _, seen := keyed[key]; !seen {
			keyed[key] = value
			keys = append(keys, key)
		}
	}
	sort.Strings(keys) // byte order: the order of Python's bytes
	out := make([]dns.Rdata, len(keys))
	for i, key := range keys {
		out[i] = keyed[key]
	}
	return out
}

func noSerial(rtype uint16, rdata []dns.Rdata) []dns.Rdata {
	if rtype != dns.TypeSOA {
		return rdata
	}
	out := make([]dns.Rdata, len(rdata))
	for i, value := range rdata {
		soa := value.(dns.SOA)
		soa.Serial = 0
		out[i] = soa
	}
	return out
}

// makePut is make_put of ops.py, with rtype and ttl as JSON values: their checks come in the order Python makes them.
func makePut(name dns.Name, rtype, ttl any, rdata []dns.Rdata) (Put, error) {
	t, ok := isInt(rtype)
	if !ok || !zone.Supported(t) {
		return Put{}, fmt.Errorf("type %s is not supported", canonical.Repr(rtype))
	}
	l, ok := isInt(ttl)
	if !ok {
		return Put{}, errors.New("ttl must be an integer")
	}
	rrset, err := zone.MakeRRset(name, t, l, rdata)
	if err != nil {
		return Put{}, err
	}
	return Put{name, rrset.Type, rrset.TTL, noSerial(rrset.Type, normalizeValues(rrset.Type, rrset.Rdata))}, nil
}

func MakePut(name dns.Name, rtype uint16, ttl int64, rdata []dns.Rdata) (Put, error) {
	return makePut(name, int64(rtype), ttl, rdata)
}

func makeDelete(name dns.Name, rtype any) (Delete, error) {
	t, ok := isInt(rtype)
	if !ok || !zone.Supported(t) {
		return Delete{}, fmt.Errorf("type %s is not supported", canonical.Repr(rtype))
	}
	return Delete{name, uint16(t)}, nil
}

func MakeDelete(name dns.Name, rtype uint16) (Delete, error) { return makeDelete(name, int64(rtype)) }

func makeCreateZone(apex dns.Name, soa dns.SOA, soaTTL any, ns []dns.Name, nsTTL any) (*Operation, error) {
	putSOA, err := makePut(apex, int64(dns.TypeSOA), soaTTL, []dns.Rdata{soa})
	if err != nil {
		return nil, errors.New("soa: " + err.Error())
	}
	if len(ns) == 0 {
		return nil, errors.New("a zone needs at least one NS name")
	}
	values := make([]dns.Rdata, len(ns))
	for i, n := range ns {
		values[i] = dns.NameData{Name: n}
	}
	putNS, err := makePut(apex, int64(dns.TypeNS), nsTTL, values)
	if err != nil {
		return nil, errors.New("ns: " + err.Error())
	}
	names := make([]dns.Name, len(putNS.Rdata))
	for i, v := range putNS.Rdata {
		names[i] = v.(dns.NameData).Name
	}
	return &Operation{Kind: CreateZone, Zone: apex, SOA: putSOA.Rdata[0].(dns.SOA), SOATTL: putSOA.TTL, NS: names, NSTTL: putNS.TTL}, nil
}

func MakeCreateZone(apex dns.Name, soa dns.SOA, soaTTL int64, ns []dns.Name, nsTTL int64) (*Operation, error) {
	return makeCreateZone(apex, soa, soaTTL, ns, nsTTL)
}

func withVersion(op *Operation, ifVersion any) (*Operation, error) {
	v, has, err := checkVersion(ifVersion)
	if err != nil {
		return nil, err
	}
	op.IfVersion, op.HasIfVersion = v, has
	return op, nil
}

// version is how the exported constructors take if_version: nil for none.
func version(v *uint64) any {
	if v == nil {
		return nil
	}
	if *v > MaxInt64 {
		return "too large"
	}
	return int64(*v)
}

func MakeDeleteZone(apex dns.Name, ifVersion *uint64) (*Operation, error) {
	return withVersion(&Operation{Kind: DeleteZone, Zone: apex}, version(ifVersion))
}

func MakePutRRset(apex dns.Name, put Put, ifVersion *uint64) (*Operation, error) {
	return withVersion(&Operation{Kind: PutRRset, Zone: apex, Items: []Item{put}}, version(ifVersion))
}

func MakeDeleteRRset(apex dns.Name, del Delete, ifVersion *uint64) (*Operation, error) {
	return withVersion(&Operation{Kind: DeleteRRset, Zone: apex, Items: []Item{del}}, version(ifVersion))
}

func makeBatch(apex dns.Name, items []Item, ifVersion any) (*Operation, error) {
	if len(items) == 0 {
		return nil, errors.New("a batch needs at least one item")
	}
	if len(items) > MaxBatchItems {
		return nil, fmt.Errorf("a batch has at most %d items", MaxBatchItems)
	}
	return withVersion(&Operation{Kind: Batch, Zone: apex, Items: append([]Item{}, items...)}, ifVersion)
}

func MakeBatch(apex dns.Name, items []Item, ifVersion *uint64) (*Operation, error) {
	return makeBatch(apex, items, version(ifVersion))
}

// --- JSON -------------------------------------------------------------------------------------------

func hexOf(rtype uint16, rdata dns.Rdata) string {
	data, err := dns.EncodeRdata(rtype, rdata)
	if err != nil {
		panic("ops: a value that was not validated: " + err.Error())
	}
	return hex.EncodeToString(data)
}

// RdataToHex is the wire form of one value, without compression, in lowercase hexadecimal: how rdata is stored.
func RdataToHex(rtype uint16, rdata dns.Rdata) string { return hexOf(rtype, rdata) }

// RdataFromHex is the inverse of RdataToHex. Uppercase, odd lengths and compressed names are refused. A type outside 0 to 65535 is read
// as opaque data, as Python does for any type it does not know.
func RdataFromHex(rtype int64, text any) (dns.Rdata, error) {
	s, ok := text.(string)
	if !ok || !lowerHex(s) {
		return nil, errors.New("rdata must be lowercase hexadecimal")
	}
	data, _ := hex.DecodeString(s)
	if rtype < 0 || rtype > 0xFFFF {
		rtype = 0
	}
	return dns.DecodeRdata(uint16(rtype), data)
}

func lowerHex(s string) bool {
	if len(s)%2 != 0 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !('0' <= c && c <= '9' || 'a' <= c && c <= 'f') {
			return false
		}
	}
	return true
}

func itemToJSON(item Item) map[string]any {
	switch v := item.(type) {
	case Put:
		values := make([]any, len(v.Rdata))
		for i, rd := range v.Rdata {
			values[i] = hexOf(v.Type, rd)
		}
		return map[string]any{"kind": PutRRset, "name": v.Name.String(), "type": int64(v.Type), "ttl": int64(v.TTL), "rdata": values}
	case Delete:
		return map[string]any{"kind": DeleteRRset, "name": v.Name.String(), "type": int64(v.Type)}
	}
	panic("ops: unknown item")
}

// ToJSON is the normalized operation as a JSON value for canonical.Encode.
func ToJSON(op *Operation) map[string]any {
	out := map[string]any{"kind": op.Kind, "zone": op.Zone.String()}
	if op.HasIfVersion {
		out["if_version"] = int64(op.IfVersion)
	}
	switch op.Kind {
	case CreateZone:
		ns := make([]any, len(op.NS))
		for i, n := range op.NS {
			ns[i] = n.String()
		}
		out["soa"], out["soa_ttl"], out["ns"], out["ns_ttl"] = hexOf(dns.TypeSOA, op.SOA), int64(op.SOATTL), ns, int64(op.NSTTL)
	case PutRRset, DeleteRRset:
		for k, v := range itemToJSON(op.Items[0]) {
			if k != "kind" {
				out[k] = v
			}
		}
	case Batch:
		items := make([]any, len(op.Items))
		for i, item := range op.Items {
			items[i] = itemToJSON(item)
		}
		out["items"] = items
	}
	return out
}

// Encode is the canonical JSON bytes of the operation: what the log entry holds.
func Encode(op *Operation) []byte { return canonical.MustEncode(ToJSON(op)) }

// Digest is SHA-256 of the canonical JSON of the normalized operation, in lowercase hexadecimal. It does not include the operation ID or
// the principal, so a retry of the same request has the same digest.
func Digest(op *Operation) string {
	sum := sha256.Sum256(Encode(op))
	return hex.EncodeToString(sum[:])
}

func nameOf(text any) (dns.Name, error) {
	s, ok := text.(string)
	if !ok {
		return dns.Name{}, errors.New("a name must be a string")
	}
	return dns.ParseName(s)
}

func exact(obj map[string]any, required []string, optional ...string) error {
	var missing, extra []string
	for _, k := range required {
		if _, ok := obj[k]; !ok {
			missing = append(missing, k)
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		return errors.New("missing field " + missing[0])
	}
	allowed := map[string]bool{}
	for _, k := range append(append([]string{}, required...), optional...) {
		allowed[k] = true
	}
	for k := range obj {
		if !allowed[k] {
			extra = append(extra, k)
		}
	}
	if len(extra) > 0 {
		sort.Strings(extra)
		return errors.New("unknown field " + extra[0])
	}
	return nil
}

func itemFromJSON(raw any) (Item, error) {
	obj, ok := raw.(map[string]any)
	if !ok {
		return nil, errors.New("an item must be an object")
	}
	switch kind := obj["kind"]; kind {
	case PutRRset:
		if err := exact(obj, []string{"kind", "name", "type", "ttl", "rdata"}); err != nil {
			return nil, err
		}
		name, err := nameOf(obj["name"])
		if err != nil {
			return nil, err
		}
		t, ok := isInt(obj["type"])
		if !ok || !zone.Supported(t) {
			return nil, fmt.Errorf("type %s is not supported", canonical.Repr(obj["type"]))
		}
		texts, ok := obj["rdata"].([]any)
		if !ok || len(texts) < 1 || len(texts) > zone.MaxValuesPerRRset {
			return nil, fmt.Errorf("rdata must be a list of 1 to %d values", zone.MaxValuesPerRRset)
		}
		values := make([]dns.Rdata, len(texts))
		for i, text := range texts {
			value, err := RdataFromHex(t, text)
			if err != nil {
				return nil, err
			}
			values[i] = value
		}
		put, err := makePut(name, t, obj["ttl"], values)
		if err != nil {
			return nil, err
		}
		return put, nil
	case DeleteRRset:
		if err := exact(obj, []string{"kind", "name", "type"}); err != nil {
			return nil, err
		}
		name, err := nameOf(obj["name"])
		if err != nil {
			return nil, err
		}
		del, err := makeDelete(name, obj["type"])
		if err != nil {
			return nil, err
		}
		return del, nil
	default:
		return nil, fmt.Errorf("unknown item kind %s", canonical.Repr(kind))
	}
}

// FromJSON builds an operation from a decoded JSON value. The result is normalized, whatever the order of the input.
func FromJSON(raw any) (*Operation, error) {
	obj, ok := raw.(map[string]any)
	if !ok {
		return nil, errors.New("an operation must be an object")
	}
	kind, _ := obj["kind"].(string)
	known := false
	for _, k := range kinds {
		known = known || k == kind
	}
	if !known {
		return nil, fmt.Errorf("unknown kind %s", canonical.Repr(obj["kind"]))
	}
	apex, err := nameOf(obj["zone"])
	if err != nil {
		return nil, errors.New("zone: " + err.Error())
	}
	ifVersion := obj["if_version"]
	switch kind {
	case CreateZone:
		if err := exact(obj, []string{"kind", "zone", "soa", "soa_ttl", "ns", "ns_ttl"}); err != nil {
			return nil, err
		}
		soa, err := RdataFromHex(int64(dns.TypeSOA), obj["soa"])
		if err != nil {
			return nil, errors.New("soa: " + err.Error())
		}
		texts, ok := obj["ns"].([]any)
		if !ok {
			return nil, errors.New("ns must be a list")
		}
		names := make([]dns.Name, len(texts))
		for i, text := range texts {
			if names[i], err = nameOf(text); err != nil {
				return nil, errors.New("ns: " + err.Error())
			}
		}
		return makeCreateZone(apex, soa.(dns.SOA), obj["soa_ttl"], names, obj["ns_ttl"])
	case DeleteZone:
		if err := exact(obj, []string{"kind", "zone"}, "if_version"); err != nil {
			return nil, err
		}
		return withVersion(&Operation{Kind: DeleteZone, Zone: apex}, ifVersion)
	case PutRRset, DeleteRRset:
		fields := []string{"kind", "zone", "name", "type"}
		if kind == PutRRset {
			fields = append(fields, "ttl", "rdata")
		}
		if err := exact(obj, fields, "if_version"); err != nil {
			return nil, err
		}
		inner := map[string]any{}
		for k, v := range obj {
			if k != "zone" && k != "if_version" {
				inner[k] = v
			}
		}
		item, err := itemFromJSON(inner)
		if err != nil {
			return nil, err
		}
		return withVersion(&Operation{Kind: kind, Zone: apex, Items: []Item{item}}, ifVersion)
	}
	if err := exact(obj, []string{"kind", "zone", "items"}, "if_version"); err != nil {
		return nil, err
	}
	raws, ok := obj["items"].([]any)
	if !ok {
		return nil, errors.New("items must be a list")
	}
	var items []Item
	for _, r := range raws {
		item, err := itemFromJSON(r)
		if err != nil {
			return nil, fmt.Errorf("item %d: %s", len(items), err)
		}
		items = append(items, item)
	}
	return makeBatch(apex, items, ifVersion)
}

// Decode parses the canonical bytes of an operation.
func Decode(data []byte) (*Operation, error) {
	obj, err := canonical.Decode(data)
	if err != nil {
		return nil, err
	}
	return FromJSON(obj)
}

// Equal says whether two operations are the same normalized value.
func Equal(a, b *Operation) bool { return bytes.Equal(Encode(a), Encode(b)) }
