package admin

// Who may administer the zones: signed requests, identities, keys and grants (C7; DS-03 sections 8.2 to 8.4). Port of
// src/p18/core/auth.py.
//
// Signed requests. Every administrative request carries three headers: the key ID, the time in seconds, and an HMAC-SHA256 under the key
// of five lines (StringToSign): the method, the path and query, the time, the key ID and the SHA-256 of the body. Authenticate checks a
// request in the order of DS-03 8.2: the size of the body, a known key ID, the signature (compared in constant time), then the time,
// which must be within 300 seconds of the node's clock. Every field has one form only and none can hold a line feed, so two requests
// never give the same signed text. The answer carries ResponseSignature, an HMAC of the request signature, the status and the hash of the
// answer, so an old answer cannot pass for the answer to a new request. A replay inside the window is the business of the operation ID
// (DS-03 8.4), not of this file.
//
// Identities. Every node reads the same file, admin-keys.json, written by hand by whoever runs the group:
//
//	{"format": 1,
//	 "identities": [
//	   {"principal": "alice",
//	    "keys": {"alice-2026-11": "<64 lowercase hexadecimal digits: 32 random bytes>"},
//	    "grants": [{"zone": "example.com.", "allow": ["read", "write"]},
//	               {"zone": "*", "allow": ["read"]}]}]}
//
// An identity is the principal written into the log entries it makes. It may hold more than one key, so a key can be replaced without a
// pause. A key ID names exactly one key in the whole file, and no secret appears twice: two identities that shared a secret could sign as
// each other. A grant names one zone, or * for every zone, and a set of independent permissions:
//
//	read         GET requests for the zone; status and the lists need read on some zone
//	write        put_rrset, delete_rrset and batch in the zone
//	zone_admin   create_zone and delete_zone for the zone
//
// A grant on a zone covers that zone only, not the zones below it. The file is refused as a whole when anything in it is wrong, with the
// place of the first fault, so that a typing mistake never leaves a node with other permissions than the operator meant. Pure functions:
// the caller reads the file and the clock.

import (
	"container/list"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"p18/internal/canonical"
	"p18/internal/dns"
	"p18/internal/ops"
)

const (
	HeaderKey               = "X-P18-Key"
	HeaderTime              = "X-P18-Time"
	HeaderSignature         = "X-P18-Signature"
	HeaderResponseSignature = "X-P18-Response-Signature"
	TimeWindowS             = 300 // F of DS-03 8.4, the tolerance RFC 8945 recommends

	TooLarge        = "too_large"
	Unauthenticated = "unauthenticated"
	BadTime         = "bad_time"
	RateLimited     = "rate_limited"

	FailuresAllowed = 20   // DS-03 8.6: after this many failed authentications from one address in a window...
	FailureWindowS  = 60   // ...of one minute...
	BlockS          = 60   // ...the address gets rate_limited for one minute, with no signature checked
	MaxAddresses    = 4096 // addresses watched at once, so that many addresses cannot make the table grow without end

	FormatVersion = 1
	SecretBytes   = 32

	Read       = "read"
	Write      = "write"
	ZoneAdmin  = "zone_admin"
	EveryZone  = "*"
	maxIDChars = 64
)

// Permissions are the permissions of a grant, in the order the error messages name them.
var Permissions = []string{Read, Write, ZoneAdmin}

// --- the forms of the fields --------------------------------------------------------------------------------------------------------

func isUpper(c byte) bool { return 'A' <= c && c <= 'Z' }
func isDigit(c byte) bool { return '0' <= c && c <= '9' }
func isHex(c byte) bool   { return isDigit(c) || 'a' <= c && c <= 'f' }

// ValidID is whether text may be a principal or a key ID: 1 to 64 characters from A-Z a-z 0-9 - _ (those of an operation ID, DS-03 4.1).
func ValidID(text string) bool {
	if len(text) < 1 || len(text) > maxIDChars {
		return false
	}
	for i := 0; i < len(text); i++ {
		c := text[i]
		if !(isUpper(c) || 'a' <= c && c <= 'z' || isDigit(c) || c == '-' || c == '_') {
			return false
		}
	}
	return true
}

func validMethod(text string) bool {
	if len(text) < 1 || len(text) > 16 {
		return false
	}
	for i := 0; i < len(text); i++ {
		if !isUpper(text[i]) {
			return false
		}
	}
	return true
}

// validTarget: the path and query as sent, printable ASCII with no space, starting with /.
func validTarget(text string) bool {
	if !strings.HasPrefix(text, "/") {
		return false
	}
	for i := 0; i < len(text); i++ {
		if text[i] < '!' || text[i] > '~' {
			return false
		}
	}
	return true
}

// validTime: whole seconds since the Unix epoch, with no leading zero, at most 12 digits.
func validTime(text string) bool {
	if text == "0" {
		return true
	}
	if len(text) < 1 || len(text) > 12 || text[0] == '0' {
		return false
	}
	for i := 0; i < len(text); i++ {
		if !isDigit(text[i]) {
			return false
		}
	}
	return true
}

func lowerHex(text string, digits int) bool {
	if len(text) != digits {
		return false
	}
	for i := 0; i < len(text); i++ {
		if !isHex(text[i]) {
			return false
		}
	}
	return true
}

func formProblem(method, target, timeText, keyID string) string {
	switch {
	case !validMethod(method):
		return "the method is not 1 to 16 capital letters"
	case !validTarget(target):
		return "the path is not printable ASCII that starts with /"
	case !validTime(timeText):
		return "the time is not whole seconds with no leading zero"
	case !ValidID(keyID):
		return "the key ID is not 1 to 64 characters from A-Z a-z 0-9 - _"
	}
	return ""
}

// --- signed requests (DS-03 8.2, 8.4) -----------------------------------------------------------------------------------------------

// Verdict is what Authenticate found. Code is empty when the request may go on, else its refusal (DS-03 7.1). Reason says which check
// failed, for the audit and the node's log; the client gets only the code.
type Verdict struct {
	Code      string
	Reason    string
	KeyID     string    // the key ID the request claimed, when it is well formed
	Identity  *Identity // who signed: set when the signature is right, even if the time is not
	Signature string    // the request signature, when right: what the response signature covers
}

// Signed is a request as Authenticate checks it. A header that was not sent is nil.
type Signed struct {
	Method, Target         string
	KeyID, Time, Signature *string
	Body                   []byte
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func hmacHex(secret, text []byte) string {
	mac := hmac.New(sha256.New, secret)
	mac.Write(text)
	return hex.EncodeToString(mac.Sum(nil))
}

// StringToSign is the text an administrator signs [DS-03 8.2]: five lines joined by a line feed.
//
//	METHOD \n path-and-query \n time \n key-id \n hex(SHA-256(body))
//
// The fields must have the form Authenticate checks.
func StringToSign(method, target, timeText, keyID string, body []byte) []byte {
	return []byte(strings.Join([]string{method, target, timeText, keyID, sha256Hex(body)}, "\n"))
}

// RequestSignature is the value of the X-P18-Signature header: the HMAC-SHA256 of StringToSign, in lowercase hexadecimal. For a client:
// a field that Authenticate would refuse is a mistake of the caller, and an error.
func RequestSignature(secret []byte, method, target, timeText, keyID string, body []byte) (string, error) {
	if problem := formProblem(method, target, timeText, keyID); problem != "" {
		return "", errors.New(problem)
	}
	return hmacHex(secret, StringToSign(method, target, timeText, keyID, body)), nil
}

// ResponseSignature is the value of the X-P18-Response-Signature header [DS-03 8.2]: the HMAC-SHA256 under the same key of
//
//	request signature \n status \n hex(SHA-256(answer body))
//
// It ties the answer to the one request it answers.
func ResponseSignature(secret []byte, signature string, status int, body []byte) string {
	return hmacHex(secret, []byte(signature+"\n"+strconv.Itoa(status)+"\n"+sha256Hex(body)))
}

// Authenticate makes the checks of DS-03 8.2 and 8.4 on one request, in order: the size of the body, a known key ID, the signature, and
// the time against nowS, the node's wall clock in seconds. A request that fails before its signature is right is unauthenticated,
// whatever the cause, so it learns nothing about the keys. Only a request signed with a right key learns that its time is off (bad_time).
func Authenticate(keys *Keys, request Signed, nowS float64, maxBody int) Verdict {
	if len(request.Body) > maxBody {
		return Verdict{Code: TooLarge, Reason: fmt.Sprintf("the body has %d bytes, more than %d", len(request.Body), maxBody)}
	}
	if verdict, refused := HeadVerdict(keys, request); refused {
		return verdict
	}
	claimed := *request.KeyID
	keyID, timeText, signature := *request.KeyID, *request.Time, *request.Signature
	key, _ := keys.Lookup(keyID)
	expected := hmacHex(key.Secret, StringToSign(request.Method, request.Target, timeText, keyID, request.Body))
	if !hmac.Equal([]byte(expected), []byte(signature)) {
		return Verdict{Code: Unauthenticated, Reason: "wrong signature", KeyID: claimed}
	}
	sent, _ := strconv.ParseInt(timeText, 10, 64) // at most 12 digits: checked by HeadVerdict
	skew := int64(nowS) - sent                    // both in whole seconds, as the header is
	if skew > TimeWindowS || skew < -TimeWindowS {
		return Verdict{Code: BadTime, Reason: fmt.Sprintf("the time is %d s off, more than %d", skew, TimeWindowS), KeyID: claimed,
			Identity: key.Identity, Signature: signature}
	}
	return Verdict{KeyID: claimed, Identity: key.Identity, Signature: signature}
}

// HeadVerdict runs the checks of Authenticate that need only the head of the request: the three headers are there, they are well formed,
// and the key is known. When one fails, refused is true and the verdict is the one Authenticate gives, whatever the body; the endpoint
// then answers without reading the body, so a client that cannot sign cannot hold a worker by sending its body slowly.
func HeadVerdict(keys *Keys, request Signed) (verdict Verdict, refused bool) {
	claimed := ""
	if request.KeyID != nil && ValidID(*request.KeyID) {
		claimed = *request.KeyID
	}
	for _, header := range []struct {
		name  string
		value *string
	}{{HeaderKey, request.KeyID}, {HeaderTime, request.Time}, {HeaderSignature, request.Signature}} {
		if header.value == nil {
			return Verdict{Code: Unauthenticated, Reason: "no " + header.name + " header", KeyID: claimed}, true
		}
	}
	keyID, timeText, signature := *request.KeyID, *request.Time, *request.Signature
	problem := formProblem(request.Method, request.Target, timeText, keyID)
	if problem == "" && !lowerHex(signature, 2*sha256.Size) {
		problem = "the signature is not 64 lowercase hexadecimal digits"
	}
	if problem != "" {
		return Verdict{Code: Unauthenticated, Reason: problem, KeyID: claimed}, true
	}
	if _, found := keys.Lookup(keyID); !found {
		return Verdict{Code: Unauthenticated, Reason: "unknown key ID", KeyID: claimed}, true
	}
	return Verdict{}, false
}

// --- limits on failed requests (DS-03 8.6) ------------------------------------------------------------------------------------------

// ordered is a map that remembers the order its keys were added in, as a Python dict: setting a key that is there keeps its place.
type ordered[V any] struct {
	order *list.List // of *entry[V], oldest first
	index map[string]*list.Element
}

type entry[V any] struct {
	key   string
	value V
}

func newOrdered[V any]() *ordered[V] {
	return &ordered[V]{order: list.New(), index: map[string]*list.Element{}}
}

func (m *ordered[V]) get(key string) (V, bool) {
	if element, ok := m.index[key]; ok {
		return element.Value.(*entry[V]).value, true
	}
	var zero V
	return zero, false
}

func (m *ordered[V]) set(key string, value V) {
	if element, ok := m.index[key]; ok {
		element.Value.(*entry[V]).value = value
		return
	}
	m.index[key] = m.order.PushBack(&entry[V]{key, value})
}

func (m *ordered[V]) remove(key string) {
	if element, ok := m.index[key]; ok {
		m.order.Remove(element)
		delete(m.index, key)
	}
}

func (m *ordered[V]) length() int { return len(m.index) }

// firstKey is the key added longest ago.
func (m *ordered[V]) firstKey() string { return m.order.Front().Value.(*entry[V]).key }

// keysWhere are the keys whose value passes keep, oldest first.
func (m *ordered[V]) keysWhere(keep func(V) bool) []string {
	var out []string
	for element := m.order.Front(); element != nil; element = element.Next() {
		if e := element.Value.(*entry[V]); keep(e.value) {
			out = append(out, e.key)
		}
	}
	return out
}

// FailureLimit counts failed authentications per remote address [DS-03 8.6].
//
// After limit failures from one address within windowS seconds, the address is blocked for blockS seconds: the endpoint answers
// rate_limited to it at once, without reading the body or checking a signature. That bounds the cost of guessing a key and of a flood of
// bad signatures. Other addresses are not affected. When the block ends, the count starts again from zero.
//
// The time is a value given by the caller, so the rule is the same on every run. Not safe for concurrent use: the endpoint holds a lock
// around it. At most maxAddresses addresses are watched: past that, those whose failures are old are forgotten first, then the ones
// watched longest.
type FailureLimit struct {
	limit           int
	windowS, blockS float64
	max             int
	failures        *ordered[[]float64] // address -> times of its recent failures, oldest first; ordered by last failure
	blocked         *ordered[float64]   // address -> time at which its block ends
}

// NewFailureLimit makes a limit; NewFailureLimit(FailuresAllowed, FailureWindowS, BlockS, MaxAddresses) is the rule of DS-03 8.6.
func NewFailureLimit(limit int, windowS, blockS float64, maxAddresses int) *FailureLimit {
	return &FailureLimit{limit: limit, windowS: windowS, blockS: blockS, max: maxAddresses,
		failures: newOrdered[[]float64](), blocked: newOrdered[float64]()}
}

// Blocked is whether requests from address are refused now.
func (f *FailureLimit) Blocked(address string, nowS float64) bool {
	until, ok := f.blocked.get(address)
	if !ok {
		return false
	}
	if nowS < until {
		return true
	}
	f.blocked.remove(address)
	return false
}

// Failed counts one failed authentication from address. True if it blocks the address.
func (f *FailureLimit) Failed(address string, nowS float64) bool {
	old, _ := f.failures.get(address)
	f.failures.remove(address)
	var recent []float64
	for _, t := range old {
		if t > nowS-f.windowS {
			recent = append(recent, t)
		}
	}
	recent = append(recent, nowS)
	if len(recent) >= f.limit {
		f.blocked.set(address, nowS+f.blockS)
	} else {
		f.failures.set(address, recent) // added again, so the order stays that of the last failure
	}
	f.bound(nowS)
	_, blocked := f.blocked.get(address)
	return blocked
}

// Watched is how many addresses the limit remembers now.
func (f *FailureLimit) Watched() int { return f.failures.length() + f.blocked.length() }

func (f *FailureLimit) bound(nowS float64) {
	if f.Watched() <= f.max {
		return
	}
	for _, address := range f.blocked.keysWhere(func(until float64) bool { return until <= nowS }) {
		f.blocked.remove(address)
	}
	for _, address := range f.failures.keysWhere(func(times []float64) bool { return times[len(times)-1] <= nowS-f.windowS }) {
		f.failures.remove(address)
	}
	for f.Watched() > f.max && f.failures.length() > 0 {
		f.failures.remove(f.failures.firstKey()) // the address whose last failure is the oldest
	}
	for f.Watched() > f.max {
		f.blocked.remove(f.blocked.firstKey())
	}
}

// --- identities and grants (DS-03 8.3) ----------------------------------------------------------------------------------------------

// Grant is a set of permissions on one zone, or on every zone.
type Grant struct {
	Zone  dns.Name // when not Every
	Every bool
	Allow map[string]bool
}

// Identity is a principal and its grants.
type Identity struct {
	Principal string
	Grants    []Grant
}

// May is whether a grant allows permission on zone. With no zone (nil), on some zone: what the status, the list of zones and the state
// of an operation need.
func (id *Identity) May(permission string, zone *dns.Name) bool {
	for _, grant := range id.Grants {
		if grant.Allow[permission] && (grant.Every || zone == nil || grant.Zone.Equal(*zone)) {
			return true
		}
	}
	return false
}

// Key is a secret and the identity it signs for.
type Key struct {
	Secret   []byte
	Identity *Identity
}

// Keys are the identities of admin-keys.json, by key ID. Its text never shows a secret, so it can be logged.
type Keys struct{ byKey map[string]Key }

// NewKeys makes the keys from their entries, by key ID.
func NewKeys(byKey map[string]Key) *Keys {
	copied := make(map[string]Key, len(byKey))
	for id, key := range byKey {
		copied[id] = key
	}
	return &Keys{copied}
}

// Lookup is the secret and identity of a key ID, or false if no identity has it.
func (k *Keys) Lookup(keyID string) (Key, bool) {
	key, ok := k.byKey[keyID]
	return key, ok
}

// KeyIDs are the key IDs, sorted.
func (k *Keys) KeyIDs() []string {
	out := make([]string, 0, len(k.byKey))
	for id := range k.byKey {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

func (k *Keys) String() string {
	pairs := make([]string, 0, len(k.byKey))
	for _, id := range k.KeyIDs() {
		pairs = append(pairs, id+"="+k.byKey[id].Identity.Principal)
	}
	return "Keys(" + strings.Join(pairs, ", ") + ")"
}

// Required is the permission and the zone that an operation needs [DS-03 8.3].
func Required(op *ops.Operation) (string, dns.Name) {
	if op.Kind == ops.CreateZone || op.Kind == ops.DeleteZone {
		return ZoneAdmin, op.Zone
	}
	return Write, op.Zone
}

// The refusals of the file of keys, in the words of auth.py.
var keyFileWords = JSONWords{
	Fraction:  func(text string) string { return text + ": numbers are integers" },
	Constant:  func(name string) string { return name + ": numbers are integers" },
	Duplicate: func(key string) string { return "the key " + canonical.Repr(key) + " appears twice in one object" },
}

// ReadKeys reads admin-keys.json, or names its first fault.
func ReadKeys(data []byte) (*Keys, error) {
	document, err := readJSONOrdered(data, keyFileWords)
	if err != nil {
		return nil, errors.New("not JSON: " + err.Error())
	}
	top, problem := exact(document, []string{"format", "identities"}, "the file")
	if problem != "" {
		return nil, errors.New(problem)
	}
	if format, _ := top.get("format"); !isInt(format, FormatVersion) {
		return nil, fmt.Errorf("format: unknown version %s, expected %d", repr(format), FormatVersion)
	}
	raw, _ := top.get("identities")
	identities, ok := raw.([]any)
	if !ok {
		return nil, errors.New("identities: not a list")
	}
	byKey, principals, secrets := map[string]Key{}, map[string]bool{}, map[string]bool{}
	for number, raw := range identities {
		where := fmt.Sprintf("identities[%d]", number)
		identity, keys, err := readIdentity(raw, where)
		if err != nil {
			return nil, err
		}
		if principals[identity.Principal] {
			return nil, fmt.Errorf("%s.principal: %s appears twice", where, canonical.Repr(identity.Principal))
		}
		principals[identity.Principal] = true
		for _, key := range keys {
			if _, taken := byKey[key.id]; taken {
				return nil, fmt.Errorf("%s.keys: the key ID %s appears twice", where, canonical.Repr(key.id))
			}
			if secrets[string(key.secret)] {
				return nil, fmt.Errorf("%s.keys.%s: the same secret is used by another key", where, key.id)
			}
			secrets[string(key.secret)] = true
			byKey[key.id] = Key{key.secret, identity}
		}
	}
	return &Keys{byKey}, nil
}

// isInt is whether value is the JSON integer want (true is not 1 here, unlike in Python, because it is never an int64).
func isInt(value any, want int64) bool {
	n, ok := value.(int64)
	return ok && n == want
}

// repr writes a value of the JSON text as Python's repr() does.
func repr(value any) string {
	switch v := value.(type) {
	case BigInt:
		return string(v)
	case *object:
		return canonical.Repr(v.plain())
	}
	return canonical.Repr(value)
}

type namedSecret struct {
	id     string
	secret []byte
}

func readIdentity(raw any, where string) (*Identity, []namedSecret, error) {
	fields, problem := exact(raw, []string{"principal", "keys", "grants"}, where)
	if problem != "" {
		return nil, nil, errors.New(problem)
	}
	value, _ := fields.get("principal")
	principal, ok := value.(string)
	if !ok || !ValidID(principal) {
		return nil, nil, fmt.Errorf("%s.principal: 1 to 64 characters from A-Z a-z 0-9 - _", where)
	}
	value, _ = fields.get("keys")
	keyObject, ok := value.(*object)
	if !ok || len(keyObject.keys) == 0 {
		return nil, nil, fmt.Errorf("%s.keys: an object with at least one key", where)
	}
	var keys []namedSecret
	for _, id := range keyObject.keys { // in the order of the file, as Python reads a dict
		if !ValidID(id) {
			return nil, nil, fmt.Errorf("%s.keys: the key ID %s is not 1 to 64 characters from A-Z a-z 0-9 - _", where, canonical.Repr(id))
		}
		secret, ok := DecodeSecret(keyObject.values[id])
		if !ok {
			return nil, nil, fmt.Errorf("%s.keys.%s: %d lowercase hexadecimal digits", where, id, 2*SecretBytes)
		}
		keys = append(keys, namedSecret{id, secret})
	}
	value, _ = fields.get("grants")
	rawGrants, ok := value.([]any)
	if !ok {
		return nil, nil, fmt.Errorf("%s.grants: not a list", where)
	}
	grants := []Grant{}
	for number, raw := range rawGrants {
		grant, err := readGrant(raw, fmt.Sprintf("%s.grants[%d]", where, number))
		if err != nil {
			return nil, nil, err
		}
		grants = append(grants, grant)
	}
	return &Identity{principal, grants}, keys, nil
}

func readGrant(raw any, where string) (Grant, error) {
	fields, problem := exact(raw, []string{"zone", "allow"}, where)
	if problem != "" {
		return Grant{}, errors.New(problem)
	}
	text, _ := fields.get("zone")
	allow, _ := fields.get("allow")
	grant := Grant{Every: text == EveryZone, Allow: map[string]bool{}}
	if !grant.Every {
		zone, ok := text.(string)
		if !ok || !strings.HasSuffix(zone, ".") {
			return Grant{}, fmt.Errorf("%s.zone: a name with a final dot, or %s", where, canonical.Repr(EveryZone))
		}
		name, err := dns.ParseName(zone)
		if err != nil {
			return Grant{}, fmt.Errorf("%s.zone: %s", where, err)
		}
		grant.Zone = name
	}
	permissions, ok := allow.([]any)
	if !ok || len(permissions) == 0 {
		return Grant{}, fmt.Errorf("%s.allow: a list with at least one of %s", where, strings.Join(Permissions, ", "))
	}
	for _, permission := range permissions {
		text, ok := permission.(string)
		if !ok || !slices.Contains(Permissions, text) {
			return Grant{}, fmt.Errorf("%s.allow: unknown permission %s", where, repr(permission))
		}
	}
	for _, permission := range permissions {
		text := permission.(string)
		if grant.Allow[text] {
			return Grant{}, fmt.Errorf("%s.allow: a permission appears twice", where)
		}
		grant.Allow[text] = true
	}
	return grant, nil
}

// DecodeSecret is the 32 bytes of a secret written as 64 lowercase hexadecimal digits, or false if it is written otherwise.
func DecodeSecret(value any) ([]byte, bool) {
	text, ok := value.(string)
	if !ok || !lowerHex(text, 2*SecretBytes) {
		return nil, false
	}
	secret, _ := hex.DecodeString(text)
	return secret, true
}

// exact checks that value is an object with exactly the fields given, as _exact in auth.py: the missing ones and the unknown ones are
// named in sorted order.
func exact(value any, fields []string, where string) (*object, string) {
	obj, ok := value.(*object)
	if !ok {
		return nil, where + ": not an object"
	}
	var missing, unknown, faults []string
	for _, field := range fields {
		if _, ok := obj.values[field]; !ok {
			missing = append(missing, field)
		}
	}
	for key := range obj.values {
		if !slices.Contains(fields, key) {
			unknown = append(unknown, key)
		}
	}
	slices.Sort(missing)
	slices.Sort(unknown)
	if len(missing) > 0 {
		faults = append(faults, "missing "+strings.Join(missing, ", "))
	}
	if len(unknown) > 0 {
		faults = append(faults, "unknown "+strings.Join(unknown, ", "))
	}
	if len(faults) > 0 {
		return nil, where + ": " + strings.Join(faults, "; ")
	}
	return obj, ""
}
