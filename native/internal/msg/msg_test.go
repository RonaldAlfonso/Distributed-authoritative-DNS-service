package msg

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math/rand"
	"reflect"
	"strings"
	"testing"

	"p18/internal/canonical"
	"p18/internal/golden"
)

const cluster = "p18-test"

var (
	key  = []byte("0123456789abcdef0123456789abcdef")
	hash = strings.Repeat("ab", 32)
)

// entry is the entry of tests/test_msg.py: a put_rrset of one A record, as Python writes it.
func entry(index, term uint64, name string, octet int) Entry {
	return Entry{index, term, map[string]any{
		"k": "op", "id": fmt.Sprintf("req-%d", index), "p": "admin", "at": int64(1_700_000_000_000 + index),
		"op": map[string]any{"kind": "put_rrset", "zone": "example.com.", "name": name, "type": int64(1), "ttl": int64(300),
			"rdata": []any{fmt.Sprintf("0a0000%02x", octet)}},
	}}
}

func noop(index, term uint64) Entry { return Entry{index, term, map[string]any{"k": "noop"}} }

func samples() []Message {
	data := bytes.Repeat(func() []byte {
		b := make([]byte, 256)
		for i := range b {
			b[i] = byte(i)
		}
		return b
	}(), 2)
	return []Message{
		PreVote{5, "n1", 40, 4},
		PreVoteReply{5, 6, true},
		RequestVote{6, "n2", 41, 5},
		VoteReply{6, false},
		AppendEntries{6, "n2", 41, 5, []Entry{entry(42, 2, "www.example.com.", 1), noop(43, 6)}, 41, true, 1_700_000_000_123_456, []Digest{{"example.com.", 41, hash}}},
		AppendEntries{6, "n2", 43, 6, nil, 43, false, 1, nil},
		AppendReply{6, true, 43, 1_700_000_000_123_456, 0},
		InstallSnapshot{6, "n2", 40, 4, 1000, hash, 0, data, false},
		SnapshotReply{6, 40, 512, true},
	}
}

func frame(t *testing.T, m Message, seq uint64, k []byte) []byte {
	t.Helper()
	data, err := EncodeFrame(m, cluster, "n1", 1000, seq, k)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func bodyOf(t *testing.T, data []byte) map[string]any {
	t.Helper()
	v, err := canonical.Decode(data[Header : Header+int(binary.BigEndian.Uint32(data[8:12]))])
	if err != nil {
		t.Fatal(err)
	}
	return v.(map[string]any)
}

// rebuild puts an arbitrary body in a frame with a correct header, to test what the receiver does with the body.
func rebuild(body any, kind uint8) []byte {
	return rebuildRaw(canonical.MustEncode(body), kind)
}

func rebuildRaw(raw []byte, kind uint8) []byte {
	out := append([]byte(Magic), 1, kind, 0, 0, 0, 0, 0, 0)
	binary.BigEndian.PutUint32(out[8:12], uint32(len(raw)))
	return append(out, raw...)
}

func with(body map[string]any, name string, value any) map[string]any {
	out := map[string]any{}
	for k, v := range body {
		out[k] = v
	}
	if value == nil {
		delete(out, name)
	} else {
		out[name] = value
	}
	return out
}

func code(t *testing.T, data []byte, k []byte, c string) string {
	t.Helper()
	e, err := DecodeFrame(data, c, k)
	if err == nil {
		t.Fatalf("decoded %+v; want a drop", e)
	}
	return err.Code
}

// --- the golden frames, shared with Python ---------------------------------------------------------

func TestGoldenFramesDecodeToTheirBodyAndEncodeBackToTheirBytes(t *testing.T) {
	doc, err := golden.Frames()
	if err != nil {
		t.Fatal(err)
	}
	types := map[int]bool{}
	for _, v := range doc.Vectors {
		var k []byte
		if v.Key != nil {
			k, _ = hex.DecodeString(*v.Key)
		}
		e, ferr := DecodeFrame(v.Frame, doc.Cluster, k)
		if ferr != nil {
			t.Fatalf("%s: %v", v.ID, ferr)
		}
		types[v.Type] = true
		if int(v.Frame[5]) != v.Type || int(e.Message.Type()) != v.Type {
			t.Fatalf("%s: type %d", v.ID, e.Message.Type())
		}
		var body map[string]any
		want, err := canonical.Decode(canonical.MustEncode(jsonToValue(t, v.Body)))
		if err != nil {
			t.Fatal(err)
		}
		body = want.(map[string]any)
		if e.Sender != body["from"] || int64(e.Boot) != body["boot"] || int64(e.Seq) != body["seq"] {
			t.Fatalf("%s: envelope %+v", v.ID, e)
		}
		again, ferr := EncodeFrame(e.Message, doc.Cluster, e.Sender, e.Boot, e.Seq, k)
		if ferr != nil || !bytes.Equal(again, v.Frame) {
			t.Fatalf("%s: encoded again\n%x\nwant\n%x (%v)", v.ID, again, []byte(v.Frame), ferr)
		}
		if !reflect.DeepEqual(bodyOf(t, v.Frame), body) {
			t.Fatalf("%s: the body of the frame is not the body of the vector", v.ID)
		}
		if _, ferr := DecodeFrame(v.Frame, "another-cluster", k); ferr == nil {
			t.Fatalf("%s: another cluster is refused", v.ID)
		}
		if k != nil {
			if _, ferr := DecodeFrame(v.Frame, doc.Cluster, bytes.Repeat([]byte("x"), 32)); ferr == nil || ferr.Code != "bad_mac" {
				t.Fatalf("%s: a wrong key is a bad MAC: %v", v.ID, ferr)
			}
		}
	}
	if len(types) != 8 {
		t.Fatalf("every type has a vector: %v", types)
	}
}

func jsonToValue(t *testing.T, raw []byte) any {
	t.Helper()
	// The body in frames.json is plain JSON (not canonical: it is indented). Reading it through the decoder of encoding/json and then
	// writing it canonically gives the value.
	v, err := canonical.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// --- round trips ------------------------------------------------------------------------------------

func TestEveryMessageSurvivesAFrameWithAndWithoutAMAC(t *testing.T) {
	for _, k := range [][]byte{nil, key} {
		for _, m := range samples() {
			e, err := DecodeFrame(frame(t, m, 7, k), cluster, k)
			if err != nil {
				t.Fatalf("%T: %v", m, err)
			}
			want := Envelope{cluster, "n1", 1000, 7, m}
			if !reflect.DeepEqual(e, want) {
				t.Fatalf("%T:\n%#v\nwant\n%#v", m, e, want)
			}
		}
	}
}

func TestTheHeaderIsLaidOutAsSpecified(t *testing.T) {
	data := frame(t, VoteReply{6, true}, 1, nil)
	if string(data[:4]) != "P18N" || data[4] != 1 || data[5] != 4 || !bytes.Equal(data[6:8], []byte{0, 0}) {
		t.Fatalf("% x", data[:12])
	}
	if int(binary.BigEndian.Uint32(data[8:12])) != len(data)-12 {
		t.Fatal("length")
	}
	if string(data[12:]) != `{"boot":1000,"cluster":"p18-test","from":"n1","granted":true,"seq":1,"term":6}` {
		t.Fatalf("%s", data[12:])
	}
	signed := frame(t, VoteReply{6, true}, 1, key)
	if !bytes.Equal(signed[6:8], []byte{0, 1}) || len(signed) != len(data)+32 {
		t.Fatal("flag or length of a signed frame")
	}
	mac := hmac.New(sha256.New, key)
	mac.Write(signed[:len(signed)-32])
	if !bytes.Equal(mac.Sum(nil), signed[len(signed)-32:]) {
		t.Fatal("the MAC is HMAC-SHA256 of the bytes before it")
	}
}

func TestTheTypeNumbersAreThoseOfTheTable(t *testing.T) {
	var got []uint8
	for _, m := range samples() {
		got = append(got, m.Type())
	}
	if !reflect.DeepEqual(got, []uint8{1, 2, 3, 4, 5, 5, 6, 7, 8}) {
		t.Fatal(got)
	}
}

func TestTotalLengthLetsAStreamReaderCutFrames(t *testing.T) {
	for _, k := range [][]byte{nil, key} {
		data := frame(t, samples()[4], 1, k)
		if n, ok := TotalLength(data[:12]); !ok || n != len(data) {
			t.Fatal(n, ok)
		}
	}
	for _, h := range [][]byte{[]byte("short"), append([]byte("XXXX"), make([]byte, 8)...), []byte("P18N\x01\x01\x00\x00\xff\xff\xff\xff")} {
		if _, ok := TotalLength(h); ok {
			t.Fatalf("%q", h)
		}
	}
}

func TestRandomMessagesRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewSource(11))
	for i := 0; i < 300; i++ {
		var entries []Entry
		for j := rng.Intn(6); j > 0; j-- {
			entries = append(entries, entry(uint64(100+len(entries)), uint64(1+rng.Intn(8)), fmt.Sprintf("h%d.example.com.", rng.Intn(50)), 1+rng.Intn(199)))
		}
		var digests []Digest
		for j := rng.Intn(4); j > 0; j-- {
			b := make([]byte, 32)
			rng.Read(b)
			digests = append(digests, Digest{fmt.Sprintf("zone%d.test.", len(digests)), uint64(rng.Intn(1e6)), hex.EncodeToString(b)})
		}
		m := AppendEntries{uint64(1 + rng.Intn(98)), fmt.Sprintf("n%d", rng.Intn(5)), uint64(rng.Intn(1e6)), uint64(1 + rng.Intn(98)), entries,
			uint64(rng.Intn(1e6)), rng.Intn(2) == 0, uint64(rng.Int63n(1e15)), digests}
		e, err := DecodeFrame(frame(t, m, uint64(1+rng.Intn(1e6)), nil), cluster, nil)
		if err != nil || !reflect.DeepEqual(e.Message, Message(m)) {
			t.Fatalf("%v\n%#v\n%#v", err, e.Message, m)
		}
	}
}

// --- what the receiver drops -------------------------------------------------------------------------

func good(t *testing.T) []byte {
	return frame(t, AppendEntries{6, "n2", 41, 5, []Entry{entry(42, 2, "www.example.com.", 1)}, 41, true, 99, nil}, 1, nil)
}

func TestHeaderProblems(t *testing.T) {
	g := good(t)
	cases := map[string][]byte{
		"bad_length/empty":     {},
		"bad_length/11 octets": g[:11],
		"bad_magic":            append([]byte("XXXX"), g[4:]...),
		"bad_version":          append(append(append([]byte{}, g[:4]...), 2), g[5:]...),
		"bad_length/short":     g[:len(g)-1],
		"bad_length/long":      append(append([]byte{}, g...), 0),
	}
	for name, data := range cases {
		if got := code(t, data, nil, cluster); got != strings.Split(name, "/")[0] {
			t.Errorf("%s: %s", name, got)
		}
	}
	big := append([]byte{}, g...)
	binary.BigEndian.PutUint32(big[8:12], MaxBody+1)
	if got := code(t, big, nil, cluster); got != "bad_length" {
		t.Error(got)
	}
	for _, kind := range []byte{0, 9, 200} {
		data := append([]byte{}, g...)
		data[5] = kind
		if got := code(t, data, nil, cluster); got != "unknown_type" {
			t.Error(kind, got)
		}
	}
	if got := code(t, g, nil, "other"); got != "wrong_cluster" {
		t.Error(got)
	}
}

func TestMACRules(t *testing.T) {
	signed := frame(t, VoteReply{6, true}, 1, key)
	if _, err := DecodeFrame(signed, cluster, key); err != nil {
		t.Fatal(err)
	}
	flip := func(i int) []byte {
		d := append([]byte{}, signed...)
		d[i] ^= 1
		return d
	}
	clearFlag := append(append(append([]byte{}, signed[:6]...), 0, 0), signed[8:]...)
	cases := []struct {
		name string
		data []byte
		key  []byte
		want string
	}{
		{"another key", signed, []byte("another key"), "bad_mac"},
		{"a flipped MAC bit", flip(len(signed) - 1), key, "bad_mac"},
		{"a flipped body bit", flip(20), key, "bad_mac"},
		{"no MAC where one is required", frame(t, VoteReply{6, true}, 1, nil), key, "bad_mac"},
		{"a MAC but no key", signed, nil, "bad_mac"},
		{"clearing the flag and the MAC", clearFlag[:len(clearFlag)-32], key, "bad_mac"},
		{"clearing only the flag", clearFlag, key, "bad_length"},
	}
	for _, c := range cases {
		if got := code(t, c.data, c.key, cluster); got != c.want {
			t.Errorf("%s: %s, want %s", c.name, got, c.want)
		}
	}
	replay := frame(t, VoteReply{6, true}, 5, key)
	i := bytes.Index(replay, []byte(`"seq":5`)) + 6
	replay[i] = '6'
	if got := code(t, replay, key, cluster); got != "bad_mac" {
		t.Error("a changed envelope fails the MAC:", got)
	}
}

func TestTheBodyMustBeAnObjectWithTheEnvelope(t *testing.T) {
	base := bodyOf(t, frame(t, VoteReply{6, true}, 1, nil))
	for name, body := range map[string]any{
		"list": []any{}, "no from": with(base, "from", nil), "no boot": with(base, "boot", nil), "seq text": with(base, "seq", "1"),
		"boot negative": with(base, "boot", int64(-1)), "empty from": with(base, "from", ""),
	} {
		if got := code(t, rebuild(body, 4), nil, cluster); got != "malformed" {
			t.Errorf("%s: %s", name, got)
		}
	}
	if got := code(t, rebuildRaw([]byte("{x}"), 4), nil, cluster); got != "malformed" {
		t.Error(got)
	}
}

func TestFieldsThatAreMissingOrOfTheWrongType(t *testing.T) {
	for _, m := range samples() {
		data := frame(t, m, 1, nil)
		kind := data[5]
		base := bodyOf(t, data)
		for name, value := range base {
			if name == "cluster" || name == "from" || name == "boot" || name == "seq" || (kind == 5 && name == "digests") {
				continue
			}
			if got := code(t, rebuild(with(base, name, nil), kind), nil, cluster); got != "malformed" {
				t.Errorf("%T without %s: %s", m, name, got)
			}
			var wrong any = int64(5)
			switch value.(type) {
			case int64:
				wrong = "x"
			case bool:
				wrong = int64(1)
			}
			if got := code(t, rebuild(with(base, name, wrong), kind), nil, cluster); got != "malformed" {
				t.Errorf("%T with %s=%v: %s", m, name, wrong, got)
			}
		}
	}
}

func TestUnknownFieldsAreIgnoredAndDigestsAreOptional(t *testing.T) {
	m := AppendReply{6, true, 43, 77, 0}
	data := frame(t, m, 1, nil)
	body := with(with(bodyOf(t, data), "future_field", []any{int64(1)}), "another", map[string]any{"x": int64(1)})
	if e, err := DecodeFrame(rebuild(body, data[5]), cluster, nil); err != nil || !reflect.DeepEqual(e.Message, Message(m)) {
		t.Fatal(err, e)
	}
	ae := frame(t, AppendEntries{6, "n2", 43, 6, nil, 43, true, 5, nil}, 1, nil)
	e, err := DecodeFrame(rebuild(with(bodyOf(t, ae), "digests", nil), 5), cluster, nil)
	if err != nil || e.Message.(AppendEntries).Digests != nil {
		t.Fatal(err, e)
	}
}

func TestValuesOutOfRange(t *testing.T) {
	base := string(canonical.MustEncode(bodyOf(t, frame(t, AppendReply{6, true, 43, 77, 0}, 1, nil))))
	for _, wrong := range []string{`"term":-1`, `"term":9223372036854775808`, `"term":6.0`, `"term":true`, `"term":"6"`} {
		raw := strings.Replace(base, `"term":6`, wrong, 1)
		if got := code(t, rebuildRaw([]byte(raw), 6), nil, cluster); got != "malformed" {
			t.Errorf("%s: %s", wrong, got)
		}
	}
}

func TestEntriesDigestsAndSnapshotDataAreChecked(t *testing.T) {
	base := bodyOf(t, good(t))
	e := base["entries"].([]any)[0].(map[string]any)
	many := []any{}
	for i := 0; i < 65; i++ {
		many = append(many, with(e, "i", int64(i)))
	}
	digests := []any{}
	for i := 0; i < 65; i++ {
		digests = append(digests, map[string]any{"zone": fmt.Sprintf("z%d.", i), "version": int64(1), "hash": hash})
	}
	cases := map[string]map[string]any{
		"more than 64 entries":        with(base, "entries", many),
		"entry that is not an object": with(base, "entries", []any{int64(5)}),
		"entry with a bad kind":       with(base, "entries", []any{with(e, "k", "other")}),
		"entry with a negative index": with(base, "entries", []any{with(e, "i", int64(-1))}),
		"no-op with an extra field":   with(base, "entries", []any{map[string]any{"i": int64(1), "t": int64(1), "k": "noop", "id": "x"}}),
		"op without its principal":    with(base, "entries", []any{with(e, "p", nil)}),
		"digests not a list":          with(base, "digests", "x"),
		"digest with a short hash":    with(base, "digests", []any{map[string]any{"zone": "a.", "version": int64(1), "hash": "abc"}}),
		"digest with uppercase hash":  with(base, "digests", []any{map[string]any{"zone": "a.", "version": int64(1), "hash": strings.Repeat("AB", 32)}}),
		"more than 64 digests":        with(base, "digests", digests),
	}
	for name, body := range cases {
		if got := code(t, rebuild(body, 5), nil, cluster); got != "malformed" {
			t.Errorf("%s: %s", name, got)
		}
	}
	snap := bodyOf(t, frame(t, samples()[7], 1, nil))
	for name, body := range map[string]map[string]any{
		"bad base64":            with(snap, "data", "not base64!"),
		"base64 with a newline": with(snap, "data", "AAAA\nAAAA"),
		"data not text":         with(snap, "data", int64(5)),
		"short sha":             with(snap, "sha256", "ab"),
		"chunk too big":         with(snap, "data", base64.StdEncoding.EncodeToString(make([]byte, MaxSnapshotChunk+1))),
	} {
		if got := code(t, rebuild(body, 7), nil, cluster); got != "malformed" {
			t.Errorf("%s: %s", name, got)
		}
	}
}

func TestCheckOperationDropsAnEntryWhoseOperationCannotBeRead(t *testing.T) {
	defer func() { CheckOperation = nil }()
	CheckOperation = func(entry map[string]any) error {
		if op, _ := entry["op"].(map[string]any); op["name"] == nil {
			return fmt.Errorf("a put_rrset has a name")
		}
		return nil
	}
	base := bodyOf(t, good(t))
	e := base["entries"].([]any)[0].(map[string]any)
	broken := with(e, "op", map[string]any{"kind": "put_rrset", "zone": "example.com."})
	_, err := DecodeFrame(rebuild(with(base, "entries", []any{broken}), 5), cluster, nil)
	if err == nil || err.Code != "malformed" || !strings.Contains(err.Detail, "entry 0 has an operation that cannot be read") {
		t.Fatal(err)
	}
	if _, err := DecodeFrame(good(t), cluster, nil); err != nil {
		t.Fatal(err)
	}
	bad := entry(1, 1, "x.", 1)
	delete(bad.Command["op"].(map[string]any), "name")
	if _, err := EncodeFrame(AppendEntries{1, "n", 0, 0, []Entry{bad}, 0, true, 1, nil}, cluster, "n1", 1, 1, nil); err == nil {
		t.Fatal("a sender cannot build what the receiver drops")
	}
}

// --- what a sender cannot build ---------------------------------------------------------------------

func TestASenderCannotBuildWhatAReceiverWouldDrop(t *testing.T) {
	var many []Entry
	for i := 0; i < 65; i++ {
		many = append(many, entry(uint64(i+1), 2, "www.example.com.", 1))
	}
	var digests []Digest
	for i := 0; i < 65; i++ {
		digests = append(digests, Digest{fmt.Sprintf("z%d.", i), 1, hash})
	}
	cases := map[string]Message{
		"term above 2^63-1":        VoteReply{1 << 63, true},
		"empty candidate":          PreVote{1, "", 0, 0},
		"long name":                PreVote{1, strings.Repeat("n", 129), 0, 0},
		"65 entries":               AppendEntries{1, "n", 0, 0, many, 0, true, 1, nil},
		"entry of the wrong shape": AppendEntries{1, "n", 0, 0, []Entry{{1, 1, map[string]any{"k": "x"}}}, 0, true, 1, nil},
		"entry with its own i":     AppendEntries{1, "n", 0, 0, []Entry{{1, 1, map[string]any{"k": "noop", "i": int64(2)}}}, 0, true, 1, nil},
		"65 digests":               AppendEntries{1, "n", 0, 0, nil, 0, true, 1, digests},
		"bad digest":               AppendEntries{1, "n", 0, 0, nil, 0, true, 1, []Digest{{"z.", 1, "abc"}}},
		"chunk too big":            InstallSnapshot{1, "n", 1, 1, 9, hash, 0, make([]byte, MaxSnapshotChunk+1), false},
		"not a message":            nil,
	}
	for name, m := range cases {
		if data, err := EncodeFrame(m, cluster, "n1", 1, 1, nil); data != nil || err == nil {
			t.Errorf("%s: built", name)
		}
	}
	if _, err := EncodeFrame(VoteReply{1, true}, "", "n1", 1, 1, nil); err == nil {
		t.Error("an empty cluster")
	}
	if _, err := EncodeFrame(VoteReply{1, true}, cluster, "n1", 1<<63, 1, nil); err == nil {
		t.Error("a boot above 2^63-1")
	}
}

func TestTheLargestLegalMessagesFit(t *testing.T) {
	full := InstallSnapshot{1, "n", 1, 1, 1e9, hash, 0, make([]byte, MaxSnapshotChunk), true}
	data := frame(t, full, 1, key)
	if len(data) >= MaxBody {
		t.Fatal(len(data))
	}
	if e, err := DecodeFrame(data, cluster, key); err != nil || !reflect.DeepEqual(e.Message, Message(full)) {
		t.Fatal(err)
	}
	var entries []Entry
	var digests []Digest
	for i := 0; i < 64; i++ {
		entries = append(entries, entry(uint64(i+1), 2, fmt.Sprintf("h%d.example.com.", i), 1))
		digests = append(digests, Digest{fmt.Sprintf("z%d.test.", i), 1, hash})
	}
	big := AppendEntries{1, "n", 0, 0, entries, 0, true, 1, digests}
	if e, err := DecodeFrame(frame(t, big, 1, nil), cluster, nil); err != nil || !reflect.DeepEqual(e.Message, Message(big)) {
		t.Fatal(err)
	}
}

func TestTheEntriesOfOneMessageAreAtMostAMebibyte(t *testing.T) {
	var entries []Entry
	for i := 0; i < 64; i++ {
		rdata := []any{}
		for k := 0; k < 42; k++ {
			rdata = append(rdata, strings.Repeat(fmt.Sprintf("%02x", 65+k), 201))
		}
		e := entry(uint64(i+1), 1, fmt.Sprintf("t%d.example.com.", i), 1)
		e.Command["op"].(map[string]any)["rdata"] = rdata
		entries = append(entries, e)
	}
	_, err := EncodeFrame(AppendEntries{1, "n", 0, 0, entries, 0, true, 1, nil}, cluster, "n1", 1, 1, nil)
	if err == nil || err.Code != "too_large" || !strings.Contains(err.Detail, "entries") {
		t.Fatal(err)
	}
}

// --- the sender and the tracker ---------------------------------------------------------------------

func TestTheSenderNumbersFramesFromOne(t *testing.T) {
	s := NewSender(cluster, "n1", 1000, key)
	for want := uint64(1); want <= 3; want++ {
		data, _ := s.Frame(VoteReply{1, true})
		if e, _ := DecodeFrame(data, cluster, key); e.Seq != want {
			t.Fatal(e.Seq)
		}
	}
	if data, _ := s.Frame(PreVote{1, "", 0, 0}); data != nil {
		t.Fatal("built a bad message")
	}
	data, _ := s.Frame(VoteReply{1, true})
	if e, _ := DecodeFrame(data, cluster, key); e.Seq != 4 {
		t.Fatal("a failed frame used no number:", e.Seq)
	}
}

func env(seq, boot uint64, sender string, m Message) Envelope {
	if m == nil {
		m = AppendEntries{1, "n1", 0, 0, nil, 0, true, 1, nil}
	}
	return Envelope{cluster, sender, boot, seq, m}
}

func TestAHeartbeatThatIsNotNewerDoesNotExtendTheLease(t *testing.T) {
	tr := NewPeerTracker()
	for _, c := range []struct {
		seq  uint64
		want Verdict
	}{{5, Verdict{true, true}}, {6, Verdict{true, true}}, {6, Verdict{true, false}}, {5, Verdict{true, false}}, {7, Verdict{true, true}}} {
		if got := tr.Check(env(c.seq, 1000, "n1", nil)); got != c.want {
			t.Fatalf("seq %d: %+v", c.seq, got)
		}
	}
	tr.Check(env(9, 1000, "n1", nil))
	if !tr.Check(env(3, 1000, "n1", VoteReply{1, true})).Process {
		t.Fatal("other messages are always processed")
	}
}

func TestBootsAndSenders(t *testing.T) {
	tr := NewPeerTracker()
	tr.Check(env(50, 2000, "n1", nil))
	if got := tr.Check(env(51, 1000, "n1", nil)); got != (Verdict{false, false}) {
		t.Fatal(got)
	}
	if got := tr.Check(env(1, 3000, "n1", nil)); got != (Verdict{true, true}) {
		t.Fatal("a restart: its seq starts again", got)
	}
	if got := tr.Check(env(60, 2000, "n1", nil)); got != (Verdict{false, false}) {
		t.Fatal("the old process is gone for good", got)
	}
	tr.Check(env(10, 1000, "n2", nil))
	if got := tr.Check(env(1, 1000, "n3", nil)); got != (Verdict{true, true}) {
		t.Fatal("senders are independent", got)
	}
}

// --- nothing makes decode panic ---------------------------------------------------------------------

func TestNothingMakesDecodePanic(t *testing.T) {
	rng := rand.New(rand.NewSource(5))
	var frames [][]byte
	for i, m := range samples() {
		k := []byte(nil)
		if i%2 == 1 {
			k = key
		}
		frames = append(frames, frame(t, m, 1, k))
	}
	for i := 0; i < 6000; i++ {
		var data []byte
		if rng.Float64() < 0.3 {
			data = make([]byte, rng.Intn(80))
			rng.Read(data)
		} else {
			data = append([]byte{}, frames[rng.Intn(len(frames))]...)
			for j := 1 + rng.Intn(4); j > 0; j-- {
				data[rng.Intn(len(data))] = byte(rng.Intn(256))
			}
			low := len(data) - 6
			if low < 1 {
				low = 1
			}
			data = data[:low+rng.Intn(len(data)-low+1)]
		}
		for _, k := range [][]byte{nil, key} {
			e, err := DecodeFrame(data, cluster, k)
			if (err == nil) == (e.Message == nil) {
				t.Fatalf("%x: either an envelope or an error", data)
			}
			TotalLength(data)
		}
	}
}

func FuzzDecodeFrame(f *testing.F) {
	for _, m := range []Message{VoteReply{6, true}, PreVote{5, "n1", 40, 4}} {
		data, _ := EncodeFrame(m, cluster, "n1", 1, 1, nil)
		f.Add(data)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		e, err := DecodeFrame(data, cluster, nil)
		if (err == nil) == (e.Message == nil) {
			t.Fatal("either an envelope or an error")
		}
		if err == nil {
			again, ferr := EncodeFrame(e.Message, cluster, e.Sender, e.Boot, e.Seq, nil)
			if ferr != nil {
				t.Fatalf("a frame that decodes encodes again: %v", ferr)
			}
			if e2, ferr := DecodeFrame(again, cluster, nil); ferr != nil || !reflect.DeepEqual(e2, e) {
				t.Fatalf("and decodes to the same: %v", ferr)
			}
		}
	})
}
