package admin

// The tests of tests/test_auth.py, tests/test_auth_golden.py and the FailureLimitTest of tests/test_admin_rate_limit.py, one for one.

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"

	"p18/internal/dns"
	"p18/internal/golden"
)

var (
	alice1, alice2, bobKey = strings.Repeat("11", 32), strings.Repeat("22", 32), strings.Repeat("33", 32)
	keyDocument            = `{"format": 1, "identities": [
		{"principal": "alice", "keys": {"alice-1": "` + alice1 + `", "alice-2": "` + alice2 + `"},
		 "grants": [{"zone": "example.com.", "allow": ["read", "write"]}, {"zone": "*", "allow": ["read"]}]},
		{"principal": "bob", "keys": {"bob-1": "` + bobKey + `"}, "grants": [{"zone": "example.org.", "allow": ["zone_admin"]}]}]}`
)

func n(t testing.TB, text string) dns.Name {
	t.Helper()
	name, err := dns.ParseName(text)
	if err != nil {
		t.Fatalf("ParseName(%q): %v", text, err)
	}
	return name
}

func unhex(text string) []byte {
	data, err := hex.DecodeString(text)
	if err != nil {
		panic(err)
	}
	return data
}

func mustKeys(t testing.TB, data string) *Keys {
	t.Helper()
	keys, err := ReadKeys([]byte(data))
	if err != nil {
		t.Fatalf("ReadKeys: %v", err)
	}
	return keys
}

// identity is an identity with grants written as zone text (or "*") and permissions.
func identity(t testing.TB, grants ...any) *Identity {
	id := &Identity{Principal: "someone"}
	for i := 0; i < len(grants); i += 2 {
		grant := Grant{Every: grants[i] == "*", Allow: map[string]bool{}}
		if !grant.Every {
			grant.Zone = n(t, grants[i].(string))
		}
		for _, permission := range grants[i+1].([]string) {
			grant.Allow[permission] = true
		}
		id.Grants = append(id.Grants, grant)
	}
	return id
}

// --- reading the file of keys -------------------------------------------------------------------------------------------------------

func TestEachKeyIDGivesItsSecretAndItsIdentity(t *testing.T) {
	keys := mustKeys(t, keyDocument)
	if got := keys.KeyIDs(); !slices.Equal(got, []string{"alice-1", "alice-2", "bob-1"}) {
		t.Fatalf("key IDs %v", got)
	}
	first, _ := keys.Lookup("alice-1")
	if !bytes.Equal(first.Secret, unhex(alice1)) || first.Identity.Principal != "alice" {
		t.Fatalf("alice-1: %x %s", first.Secret, first.Identity.Principal)
	}
	if second, _ := keys.Lookup("alice-2"); !bytes.Equal(second.Secret, unhex(alice2)) || second.Identity != first.Identity {
		t.Fatal("alice-2: two keys, one identity")
	}
	bob, _ := keys.Lookup("bob-1")
	if grants := bob.Identity.Grants; len(grants) != 1 || grants[0].Every || !grants[0].Zone.Equal(n(t, "example.org.")) ||
		fmt.Sprint(grants[0].Allow) != "map[zone_admin:true]" {
		t.Fatalf("bob's grants %+v", grants)
	}
	if _, found := keys.Lookup("carol-1"); found {
		t.Fatal("carol-1 was found")
	}
}

func TestAFileWrittenByHandIsRead(t *testing.T) {
	var document any
	if err := json.Unmarshal([]byte(keyDocument), &document); err != nil {
		t.Fatal(err)
	}
	indented, _ := json.MarshalIndent(document, "", "  ")
	if keys := mustKeys(t, string(indented)+"\n"); len(keys.KeyIDs()) != 3 {
		t.Fatalf("%d keys", len(keys.KeyIDs()))
	}
}

func TestAFileWithNoIdentitiesLetsNobodyIn(t *testing.T) {
	if keys := mustKeys(t, `{"format": 1, "identities": []}`); len(keys.KeyIDs()) != 0 {
		t.Fatalf("key IDs %v", keys.KeyIDs())
	}
}

func TestItsTextShowsNoSecret(t *testing.T) {
	text := mustKeys(t, keyDocument).String()
	if !strings.Contains(text, "alice-1=alice") {
		t.Fatalf("text %q", text)
	}
	for _, secret := range []string{alice1, alice2, bobKey, string(unhex(alice1))} {
		if strings.Contains(text, secret) {
			t.Fatalf("text %q shows a secret", text)
		}
	}
}

// changed is the file of keys with one change made to its decoded form, written again.
func changed(t *testing.T, change func(document map[string]any)) string {
	var document map[string]any
	if err := json.Unmarshal([]byte(keyDocument), &document); err != nil {
		t.Fatal(err)
	}
	change(document)
	data, err := json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func who(document map[string]any, number int) map[string]any {
	return document["identities"].([]any)[number].(map[string]any)
}

func TestAnyFaultRefusesTheWholeFileAndSaysWhere(t *testing.T) {
	key := func(id string, value any, number int) string {
		return changed(t, func(d map[string]any) { who(d, number)["keys"].(map[string]any)[id] = value })
	}
	grant := func(number int, field string, value any) string {
		return changed(t, func(d map[string]any) { who(d, 0)["grants"].([]any)[number].(map[string]any)[field] = value })
	}
	alice := func(field string, value any) string {
		return changed(t, func(d map[string]any) { who(d, 0)[field] = value })
	}
	cases := []struct{ words, data string }{
		{"not JSON", `{"format": 1,`},
		{"not JSON", "\xff"},
		{"'format' appears twice", `{"format": 1, "format": 1, "identities": []}`},
		{"numbers are integers", `{"format": 1.0, "identities": []}`},
		{"numbers are integers", `{"format": NaN, "identities": []}`},
		{"the file: not an object", `[]`},
		{"format: unknown version 2", changed(t, func(d map[string]any) { d["format"] = 2 })},
		{"format: unknown version True", changed(t, func(d map[string]any) { d["format"] = true })},
		{"the file: missing identities", changed(t, func(d map[string]any) { delete(d, "identities") })},
		{"the file: unknown note", changed(t, func(d map[string]any) { d["note"] = "x" })},
		{"identities: not a list", changed(t, func(d map[string]any) { d["identities"] = map[string]any{} })},
		{"identities[0]: unknown note", alice("note", "x")},
		{"identities[0]: missing grants", changed(t, func(d map[string]any) { delete(who(d, 0), "grants") })},
		{"identities[0].principal: 1 to 64", alice("principal", "al ice")},
		{"identities[0].principal: 1 to 64", alice("principal", strings.Repeat("a", 65))},
		{"identities[1].principal: 'alice' appears twice", changed(t, func(d map[string]any) { who(d, 1)["principal"] = "alice" })},
		{"identities[0].keys: an object with at least one", alice("keys", map[string]any{})},
		{"identities[0].keys: an object with at least one", alice("keys", []any{alice1})},
		{"the key ID 'a b' is not", key("a b", strings.Repeat("44", 32), 0)},
		{"keys.alice-1: 64 lowercase", key("alice-1", alice1+"4", 0)},
		{"keys.alice-1: 64 lowercase", key("alice-1", strings.Repeat("ab", 31), 0)},
		{"keys.alice-1: 64 lowercase", key("alice-1", strings.Repeat("AB", 32), 0)},
		{"keys.alice-1: 64 lowercase", key("alice-1", 7, 0)},
		{"identities[1].keys: the key ID 'alice-1' appears twice", key("alice-1", strings.Repeat("44", 32), 1)},
		{"keys.bob-1: the same secret is used by another key", key("bob-1", alice2, 1)},
		{"identities[0].grants: not a list", alice("grants", map[string]any{})},
		{"grants[0]: unknown note", grant(0, "note", "x")},
		{"grants[0].zone: a name with a final dot", grant(0, "zone", "example.com")},
		{"grants[0].zone: a name with a final dot", grant(0, "zone", nil)},
		{"grants[0].zone: empty label", grant(0, "zone", "a..b.")},
		{"grants[1].allow: unknown permission 'admin'", grant(1, "allow", []any{"admin"})},
		{"grants[1].allow: a list with at least one", grant(1, "allow", []any{})},
		{"grants[1].allow: a list with at least one", grant(1, "allow", "read")},
		{"grants[1].allow: a permission appears twice", grant(1, "allow", []any{"read", "read"})},
	}
	for _, c := range cases {
		keys, err := ReadKeys([]byte(c.data))
		if keys != nil || err == nil || !strings.Contains(err.Error(), c.words) {
			t.Errorf("ReadKeys(%.60q) = %v, %v; want an error with %q", c.data, keys, err, c.words)
		}
	}
}

// Python reads the keys of an object in the order of the file and names the first fault in that order.
func TestTheFirstFaultInTheOrderOfTheFileIsNamed(t *testing.T) {
	same := strings.Repeat("44", 32)
	for data, words := range map[string]string{
		`{"format": 1, "identities": [{"principal": "p", "grants": [], "keys": {"zz": "` + same + `", "aa": "` + same + `"}}]}`:   "keys.aa: the same",
		`{"format": 1, "identities": [{"principal": "p", "grants": [], "keys": {"zz": "x", "a a": "` + same + `"}}]}`:             "keys.zz: 64",
		`{"format": 1, "identities": [{"principal": "p", "grants": [], "keys": {"b b": "` + same + `", "a a": "` + same + `"}}]}`: "'b b' is not",
	} {
		if _, err := ReadKeys([]byte(data)); err == nil || !strings.Contains(err.Error(), words) {
			t.Errorf("ReadKeys(%s): %v, want %q", data, err, words)
		}
	}
}

// --- grants -------------------------------------------------------------------------------------------------------------------------

func zoneRef(t testing.TB, text string) *dns.Name {
	name := n(t, text)
	return &name
}

func TestAGrantCoversItsOwnZoneOnly(t *testing.T) { // SEC-06
	someone := identity(t, "example.com.", []string{Write})
	if !someone.May(Write, zoneRef(t, "example.com.")) || someone.May(Write, zoneRef(t, "example.org.")) ||
		someone.May(Write, zoneRef(t, "sub.example.com.")) {
		t.Fatal("a grant on example.com. reaches another zone, or not its own")
	}
}

func TestReadDoesNotAllowAWrite(t *testing.T) { // SEC-07
	reader := identity(t, "example.com.", []string{Read})
	if !reader.May(Read, zoneRef(t, "example.com.")) || reader.May(Write, zoneRef(t, "example.com.")) ||
		reader.May(ZoneAdmin, zoneRef(t, "example.com.")) {
		t.Fatal("read allows more than read")
	}
}

func TestThePermissionsDoNotImplyEachOther(t *testing.T) {
	zone := zoneRef(t, "example.com.")
	if identity(t, "example.com.", []string{ZoneAdmin}).May(Write, zone) ||
		identity(t, "example.com.", []string{Write}).May(ZoneAdmin, zone) ||
		identity(t, "example.com.", []string{Write, ZoneAdmin}).May(Read, zone) {
		t.Fatal("a permission implies another")
	}
}

func TestAGrantOnEveryZone(t *testing.T) {
	everywhere := identity(t, "*", []string{Read})
	if !everywhere.May(Read, zoneRef(t, "example.com.")) || !everywhere.May(Read, zoneRef(t, "any.other.zone.")) ||
		everywhere.May(Write, zoneRef(t, "example.com.")) {
		t.Fatal("a grant on * is wrong")
	}
}

func TestZoneNamesAreComparedWithoutCase(t *testing.T) {
	if !identity(t, "Example.COM.", []string{Write}).May(Write, zoneRef(t, "example.com.")) {
		t.Fatal("the case of a zone name counts")
	}
}

func TestTheStatusNeedsReadOnSomeZone(t *testing.T) {
	if !identity(t, "example.com.", []string{Read}).May(Read, nil) || !identity(t, "*", []string{Read}).May(Read, nil) ||
		identity(t, "example.com.", []string{Write, ZoneAdmin}).May(Read, nil) || identity(t).May(Read, nil) {
		t.Fatal("read on some zone is wrong")
	}
}

func TestEachKindOfOperationNeedsItsPermissionOnItsZone(t *testing.T) {
	soa := map[string]any{"mname": "ns1", "rname": "hostmaster", "refresh": "1h", "retry": "10m", "expire": "1d", "minimum": int64(300)}
	cases := []struct {
		op         map[string]any
		permission string
	}{
		{map[string]any{"kind": "create_zone", "ttl": int64(300), "ns": []any{"ns1"}, "soa": soa}, ZoneAdmin},
		{map[string]any{"kind": "delete_zone"}, ZoneAdmin},
		{map[string]any{"kind": "put_rrset", "name": "www", "type": "A", "ttl": int64(300), "rdata": []any{"192.0.2.1"}}, Write},
		{map[string]any{"kind": "delete_rrset", "name": "www", "type": "A"}, Write},
		{map[string]any{"kind": "batch", "items": []any{map[string]any{"kind": "delete_rrset", "name": "www", "type": "A"}}}, Write},
	}
	for _, c := range cases {
		c.op["zone"] = "example.com."
		op, err := ParseOperation(c.op)
		if err != nil {
			t.Fatalf("%s: %v", c.op["kind"], err)
		}
		if permission, zone := Required(op); permission != c.permission || !zone.Equal(n(t, "example.com.")) {
			t.Errorf("%s needs %s on %s, want %s on example.com.", c.op["kind"], permission, zone, c.permission)
		}
	}
}

// --- signed requests ----------------------------------------------------------------------------------------------------------------

const now = 1_700_000_000

var body = []byte(`{"id":"r1","op":{"kind":"delete_zone","zone":"example.com."}}`)

func ptr(text string) *string { return &text }

type signedOptions struct {
	secret, keyID, method, target string
	time                          int64
	body                          []byte
}

// signed is a request signed as a client signs it; the options change what is signed.
func signed(t testing.TB, change ...func(*signedOptions)) Signed {
	t.Helper()
	o := signedOptions{secret: alice1, keyID: "alice-1", method: "POST", target: "/v1/ops", time: now, body: body}
	for _, c := range change {
		c(&o)
	}
	timeText := strconv.FormatInt(o.time, 10)
	signature, err := RequestSignature(unhex(o.secret), o.method, o.target, timeText, o.keyID, o.body)
	if err != nil {
		t.Fatal(err)
	}
	return Signed{Method: o.method, Target: o.target, KeyID: ptr(o.keyID), Time: ptr(timeText), Signature: ptr(signature), Body: o.body}
}

func check(keys *Keys, request Signed, nowS float64) Verdict {
	return Authenticate(keys, request, nowS, MaxRequestBytes)
}

func refused(t *testing.T, verdict Verdict, code, reason string) {
	t.Helper()
	if verdict.Code != code || verdict.Identity != nil || !strings.Contains(verdict.Reason, reason) {
		t.Errorf("verdict %+v, want %s with %q and no identity", verdict, code, reason)
	}
}

func TestASignedRequestInTimeIsLetIn(t *testing.T) {
	keys := mustKeys(t, keyDocument)
	request := signed(t)
	verdict := check(keys, request, now)
	if verdict.Code != "" || verdict.KeyID != "alice-1" || verdict.Identity.Principal != "alice" || verdict.Signature != *request.Signature {
		t.Fatalf("verdict %+v", verdict)
	}
	other := signed(t, func(o *signedOptions) { o.secret, o.keyID = alice2, "alice-2" })
	if verdict := check(keys, other, now); verdict.Identity == nil || verdict.Identity.Principal != "alice" {
		t.Fatalf("alice-2: %+v", verdict)
	}
}

func TestARequestWithNoSignatureHeadersIsUnauthenticated(t *testing.T) { // SEC-01
	keys := mustKeys(t, keyDocument)
	for header, drop := range map[string]func(*Signed){
		"X-P18-Key": func(s *Signed) { s.KeyID = nil }, "X-P18-Time": func(s *Signed) { s.Time = nil },
		"X-P18-Signature": func(s *Signed) { s.Signature = nil },
	} {
		request := signed(t)
		drop(&request)
		refused(t, check(keys, request, now), Unauthenticated, header)
	}
	none := signed(t)
	none.KeyID, none.Time, none.Signature = nil, nil, nil
	refused(t, check(keys, none, now), Unauthenticated, "no X-P18-Key")
}

func TestAWrongSignatureOrAnUnknownKeyIsUnauthenticated(t *testing.T) { // SEC-02
	keys := mustKeys(t, keyDocument)
	withAnotherKey := signed(t, func(o *signedOptions) { o.secret = alice2 })
	refused(t, check(keys, withAnotherKey, now), Unauthenticated, "wrong signature")
	asBob := signed(t)
	asBob.KeyID = ptr("bob-1")
	refused(t, check(keys, asBob, now), Unauthenticated, "wrong signature")
	unknown := check(keys, signed(t, func(o *signedOptions) { o.keyID = "carol-1" }), now)
	refused(t, unknown, Unauthenticated, "unknown key ID")
	if unknown.KeyID != "carol-1" { // what was claimed, for the audit
		t.Fatalf("claimed %q", unknown.KeyID)
	}
}

func TestAnyFieldChangedAfterSigningIsUnauthenticated(t *testing.T) { // SEC-03 for the body, and the same for every other signed field
	keys := mustKeys(t, keyDocument)
	for field, change := range map[string]func(*Signed){
		"body":   func(s *Signed) { s.Body = []byte(`{"id":"r1","op":{"kind":"delete_zone","zone":"example.org."}}`) },
		"method": func(s *Signed) { s.Method = "PUT" }, "target": func(s *Signed) { s.Target = "/v1/ops/r1" },
		"time": func(s *Signed) { s.Time = ptr(strconv.Itoa(now + 1)) }, "key_id": func(s *Signed) { s.KeyID = ptr("alice-2") },
	} {
		request := signed(t)
		change(&request)
		if verdict := check(keys, request, now); verdict.Reason != "wrong signature" {
			t.Errorf("%s changed: %+v", field, verdict)
		}
	}
}

func TestATimeTenMinutesOffIsBadTime(t *testing.T) { // SEC-04: the signature was right, so the identity is known
	keys := mustKeys(t, keyDocument)
	for _, skew := range []int64{-600, 600} {
		verdict := check(keys, signed(t, func(o *signedOptions) { o.time = now + skew }), now)
		if verdict.Code != BadTime || verdict.Identity == nil || verdict.Identity.Principal != "alice" || verdict.Signature == "" {
			t.Errorf("skew %d: %+v", skew, verdict)
		}
	}
}

func TestTheWindowIsThreeHundredSecondsEachWay(t *testing.T) {
	keys := mustKeys(t, keyDocument)
	for skew, code := range map[int64]string{-TimeWindowS: "", TimeWindowS: "", -TimeWindowS - 1: BadTime, TimeWindowS + 1: BadTime} {
		if got := check(keys, signed(t, func(o *signedOptions) { o.time = now + skew }), now).Code; got != code {
			t.Errorf("skew %d: %q, want %q", skew, got, code)
		}
	}
	if got := check(keys, signed(t), now+300.9).Code; got != "" { // the node's clock has fractions
		t.Fatalf("300.9 s: %q", got)
	}
}

func TestOnlyARightSignatureLearnsThatTheTimeIsOff(t *testing.T) {
	request := signed(t, func(o *signedOptions) { o.time = now - 600 })
	request.KeyID = ptr("bob-1")
	refused(t, check(mustKeys(t, keyDocument), request, now), Unauthenticated, "wrong signature")
}

func TestABodyOverTheLimitIsTooLargeBeforeAnythingElse(t *testing.T) { // SEC-08
	keys := mustKeys(t, keyDocument)
	big := Signed{Method: "POST", Target: "/v1/ops", Body: bytes.Repeat([]byte("x"), MaxRequestBytes+1)}
	refused(t, check(keys, big, now), TooLarge, "more than")
	if got := check(keys, signed(t, func(o *signedOptions) { o.body = bytes.Repeat([]byte("x"), MaxRequestBytes) }), now).Code; got != "" {
		t.Fatalf("a body at the limit: %q", got)
	}
}

func TestAFieldOfAnotherFormIsUnauthenticated(t *testing.T) {
	keys := mustKeys(t, keyDocument)
	signature := *signed(t).Signature
	cases := []struct {
		reason string
		set    func(*Signed, string)
		values []string
	}{
		{"the signature is not", func(s *Signed, v string) { s.Signature = &v },
			[]string{strings.ToUpper(signature), signature[:63], signature + "0", ""}},
		{"the time is not", func(s *Signed, v string) { s.Time = &v },
			[]string{"-5", "1.5", "0" + strconv.Itoa(now), " " + strconv.Itoa(now), strconv.Itoa(now) + "\n", "", strings.Repeat("1", 13)}},
		{"the key ID is not", func(s *Signed, v string) { s.KeyID = &v }, []string{"alice-1\nPOST", "", strings.Repeat("a", 65), "alice 1"}},
		{"the path is not", func(s *Signed, v string) { s.Target = v }, []string{"v1/ops", "/v1/ops x", "/v1/ops\n", "", "/v1/\u00f1"}},
		{"the method is not", func(s *Signed, v string) { s.Method = v }, []string{"post", "", "POST\n", strings.Repeat("P", 17)}},
	}
	for _, c := range cases {
		for _, value := range c.values {
			request := signed(t)
			c.set(&request, value)
			refused(t, check(keys, request, now), Unauthenticated, c.reason)
		}
	}
}

func TestAClientCannotSignAFieldOfAnotherForm(t *testing.T) { // a line feed in a field could make two requests sign the same text
	secret := unhex(alice1)
	for _, args := range [][4]string{
		{"POST", "/v1/ops", strconv.Itoa(now), "alice-1\nx"}, {"POST", "/v1/ops\nx", strconv.Itoa(now), "alice-1"},
		{"post", "/v1/ops", strconv.Itoa(now), "alice-1"}, {"POST", "/v1/ops", "-1", "alice-1"},
	} {
		if _, err := RequestSignature(secret, args[0], args[1], args[2], args[3], body); err == nil {
			t.Errorf("RequestSignature(%q) signed", args)
		}
	}
}

func TestTheAnswerSignatureCoversTheRequestTheStatusAndTheBody(t *testing.T) {
	secret := unhex(alice1)
	first, _ := RequestSignature(secret, "POST", "/v1/ops", strconv.Itoa(now), "alice-1", body)
	second, _ := RequestSignature(secret, "POST", "/v1/ops", strconv.Itoa(now+1), "alice-1", body)
	accepted := []byte(`{"status":"accepted"}`)
	answer := ResponseSignature(secret, first, 200, accepted)
	if answer != ResponseSignature(secret, first, 200, accepted) {
		t.Fatal("the same answer signs twice differently")
	}
	others := []string{ResponseSignature(secret, second, 200, accepted), ResponseSignature(secret, first, 409, accepted),
		ResponseSignature(secret, first, 200, []byte(`{"status":"rejected"}`)), ResponseSignature(unhex(alice2), first, 200, accepted)}
	seen := map[string]bool{answer: true}
	for _, other := range others {
		if seen[other] {
			t.Fatalf("two answers have the signature %s", other)
		}
		seen[other] = true
	}
}

// --- the golden signed requests (tests/golden/auth.json) ----------------------------------------------------------------------------

type authVectors struct {
	Secret  string `json:"secret"`
	Vectors []struct {
		ID, Method, Target, Time, Body string
		KeyID                          string `json:"key_id"`
		StringToSign                   string `json:"string_to_sign"`
		Signature                      string
		Answer                         struct {
			Status          int
			Body, Signature string
		}
	}
}

func readAuthVectors(t *testing.T) authVectors {
	data, err := golden.Read("auth.json")
	if err != nil {
		t.Fatal(err)
	}
	var vectors authVectors
	if err := json.Unmarshal(data, &vectors); err != nil {
		t.Fatal(err)
	}
	if len(vectors.Vectors) != 3 {
		t.Fatalf("%d vectors, want 3", len(vectors.Vectors))
	}
	return vectors
}

func TestGoldenEachRequestSignsToItsTextAndSignatureAndIsLetIn(t *testing.T) {
	vectors := readAuthVectors(t)
	secret := unhex(vectors.Secret)
	for _, v := range vectors.Vectors {
		body := []byte(v.Body)
		if got := string(StringToSign(v.Method, v.Target, v.Time, v.KeyID, body)); got != v.StringToSign {
			t.Errorf("%s: text %q, want %q", v.ID, got, v.StringToSign)
		}
		if got, err := RequestSignature(secret, v.Method, v.Target, v.Time, v.KeyID, body); err != nil || got != v.Signature {
			t.Errorf("%s: signature %s, %v; want %s", v.ID, got, err, v.Signature)
		}
		keys := NewKeys(map[string]Key{v.KeyID: {secret, &Identity{Principal: "test"}}})
		nowS, _ := strconv.ParseFloat(v.Time, 64)
		request := Signed{Method: v.Method, Target: v.Target, KeyID: ptr(v.KeyID), Time: ptr(v.Time), Signature: ptr(v.Signature), Body: body}
		if verdict := check(keys, request, nowS); verdict.Code != "" {
			t.Errorf("%s: %+v", v.ID, verdict)
		}
	}
}

func TestGoldenEachAnswerHasItsSignature(t *testing.T) {
	vectors := readAuthVectors(t)
	for _, v := range vectors.Vectors {
		if got := ResponseSignature(unhex(vectors.Secret), v.Signature, v.Answer.Status, []byte(v.Answer.Body)); got != v.Answer.Signature {
			t.Errorf("%s: %s, want %s", v.ID, got, v.Answer.Signature)
		}
	}
}

func TestGoldenOpenSSLGivesTheSameSignatures(t *testing.T) { // our HMAC and SHA-256 checked by another implementation
	if _, err := exec.LookPath("openssl"); err != nil {
		t.Skip("needs openssl")
	}
	vectors := readAuthVectors(t)
	for _, v := range vectors.Vectors {
		command := exec.Command("openssl", "dgst", "-sha256", "-mac", "HMAC", "-macopt", "hexkey:"+vectors.Secret)
		command.Stdin = strings.NewReader(v.StringToSign)
		out, err := command.Output()
		if err != nil {
			t.Fatal(err)
		}
		if fields := strings.Fields(string(out)); fields[len(fields)-1] != v.Signature {
			t.Errorf("%s: openssl %s, want %s", v.ID, fields[len(fields)-1], v.Signature)
		}
	}
}

// --- the limit on failed requests ---------------------------------------------------------------------------------------------------

const t0 = 1_700_000_000.0

func defaultLimit() *FailureLimit {
	return NewFailureLimit(FailuresAllowed, FailureWindowS, BlockS, MaxAddresses)
}

func TestTheTwentiethFailureInAMinuteBlocksTheAddressForAMinute(t *testing.T) {
	limit := defaultLimit()
	for i := range 20 {
		if got := limit.Failed("a", t0+float64(i)); got != (i == 19) {
			t.Fatalf("failure %d blocks: %v", i+1, got)
		}
	}
	if !limit.Blocked("a", t0+19) || !limit.Blocked("a", t0+19+59.9) || limit.Blocked("a", t0+19+60) {
		t.Fatal("the block is not one minute")
	}
	if limit.Failed("a", t0+80) {
		t.Fatal("the count did not start again")
	}
}

func TestTheCountStartsFromZeroAfterABlockEvenAShortOne(t *testing.T) {
	limit := NewFailureLimit(FailuresAllowed, FailureWindowS, 10, MaxAddresses) // a block shorter than the window
	for i := range 20 {
		limit.Failed("a", t0+float64(i))
	}
	if limit.Blocked("a", t0+29) || limit.Failed("a", t0+29) { // one failure after the block, not the 21st
		t.Fatal("the old failures were counted after the block")
	}
}

func TestFailuresSpreadOverMoreThanAMinuteNeverBlock(t *testing.T) {
	limit := defaultLimit()
	for i := range 100 {
		if limit.Failed("a", t0+4*float64(i)) {
			t.Fatalf("failure %d blocked", i)
		}
	}
	onTheEdge, justOver := defaultLimit(), defaultLimit()
	var last bool
	for i := range 20 {
		last = onTheEdge.Failed("b", t0+3.1*float64(i)) // 58.9 s from first to last
		if justOver.Failed("c", t0+3.2*float64(i)) {    // 60.8 s: the first one is old
			t.Fatalf("failure %d at 3.2 s blocked", i)
		}
	}
	if !last {
		t.Fatal("20 failures in 58.9 s did not block")
	}
}

func TestAnotherAddressIsNotAffected(t *testing.T) {
	limit := defaultLimit()
	for range 20 {
		limit.Failed("a", t0)
	}
	if !limit.Blocked("a", t0) || limit.Blocked("b", t0) || limit.Failed("b", t0) {
		t.Fatal("another address was affected")
	}
}

func TestTheAddressesItRemembersAreBounded(t *testing.T) {
	limit := NewFailureLimit(FailuresAllowed, FailureWindowS, BlockS, 100)
	for i := range 1000 {
		limit.Failed(fmt.Sprintf("10.0.%d.%d", i/256, i%256), t0)
	}
	if limit.Watched() != 100 || limit.Blocked("10.0.0.0", t0) { // the oldest were forgotten first
		t.Fatalf("watched %d", limit.Watched())
	}
	old := NewFailureLimit(FailuresAllowed, FailureWindowS, BlockS, 10)
	for i := range 10 {
		old.Failed(fmt.Sprintf("old-%d", i), t0)
	}
	old.Failed("new", t0+120)
	if old.Watched() != 1 { // failures older than the window go before anything recent
		t.Fatalf("watched %d, want 1", old.Watched())
	}
}
