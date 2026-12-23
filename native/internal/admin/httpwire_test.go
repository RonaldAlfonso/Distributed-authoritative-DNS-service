package admin

// The HTTP/1.0 subset of the administrative interface: plain bytes in, values out, and every refusal with its status. Translated from
// tests/test_httpwire.py, one test for one test.

import (
	"bytes"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"
)

// wireHead is a head made of lines: the strings are bytes, so "\xb2" is the byte that Python writes for the character it stands for.
func wireHead(lines ...string) []byte { return []byte(strings.Join(lines, "\r\n") + "\r\n\r\n") }

func wireOK(t testing.TB, lines ...string) *RequestHead {
	t.Helper()
	value, problem := ParseRequestHead(wireHead(lines...))
	if problem != nil || value == nil {
		t.Fatalf("%q: %+v", lines, problem)
	}
	return value
}

func wireRefused(t testing.TB, raw []byte) *Problem {
	t.Helper()
	value, problem := ParseRequestHead(raw)
	if value != nil || problem == nil {
		t.Fatalf("%q was read as %+v", raw, value)
	}
	return problem
}

func wireStatus(t testing.TB, want int, raw []byte) {
	t.Helper()
	if problem := wireRefused(t, raw); problem.Status != want {
		t.Errorf("%q: status %d, want %d (%s)", raw, problem.Status, want, problem.Reason)
	}
}

func header(h Headers, name string) string {
	value, ok := h.Get(name)
	if !ok {
		return "<none>"
	}
	return value
}

func length(n int64, ok bool) string {
	if !ok {
		return "<none>"
	}
	return strconv.FormatInt(n, 10)
}

func TestAGetAndAPostAreReadWithTheirHeadersInAnyCase(t *testing.T) {
	get := wireOK(t, "GET /v1/status HTTP/1.0", "Host: x", "X-P18-Key: root-1")
	if get.Method != "GET" || get.Target != "/v1/status" || get.Version != "HTTP/1.0" || length(get.ContentLength()) != "<none>" {
		t.Errorf("%+v", get)
	}
	if header(get.Headers, "x-p18-key") != "root-1" || header(get.Headers, "X-P18-KEY") != "root-1" {
		t.Errorf("%+v", get.Headers)
	}
	post := wireOK(t, "POST /v1/ops HTTP/1.1", "content-length: 42", "Content-Type: application/json")
	if post.Method != "POST" || post.Version != "HTTP/1.1" || length(post.ContentLength()) != "42" {
		t.Errorf("%+v", post)
	}
}

func TestTheQueryAndThePercentEncodingOfTheTargetAreKeptAsSent(t *testing.T) {
	if target := wireOK(t, "GET /v1/zones/example.com.?a=b%20c HTTP/1.0").Target; target != "/v1/zones/example.com.?a=b%20c" {
		t.Error(target)
	}
}

func TestAValueLosesTheSpacesAroundItAndKeepsTheOnesInside(t *testing.T) {
	if value := header(wireOK(t, "GET / HTTP/1.0", "X-A:   one  two \t").Headers, "x-a"); value != "one  two" {
		t.Errorf("%q", value)
	}
}

func TestAHeaderWithAnEmptyValueIsAllowed(t *testing.T) {
	if value := header(wireOK(t, "GET / HTTP/1.0", "X-Empty:").Headers, "x-empty"); value != "" {
		t.Errorf("%q", value)
	}
}

func TestTheOrderOfTheHeadersIsKept(t *testing.T) {
	var names []string
	for _, pair := range wireOK(t, "GET / HTTP/1.0", "B: 1", "A: 2", "C: 3").Headers.Items() {
		names = append(names, pair[0])
	}
	if strings.Join(names, " ") != "B A C" {
		t.Error(names)
	}
}

func TestARequestLineThatIsNotThreePartsIs400(t *testing.T) {
	for _, line := range []string{"GET /", "GET / HTTP/1.0 extra", "GET  / HTTP/1.0", " GET / HTTP/1.0", "GET / HTTP/1.0 ", "", "GET",
		"/ HTTP/1.0"} {
		wireStatus(t, 400, wireHead(line))
	}
}

func TestAMethodThatIsNotATokenOrIsTooLongIs400(t *testing.T) {
	for _, method := range []string{"G@T:", "GE T", strings.Repeat("A", 17), "GET\x01"} {
		wireStatus(t, 400, wireHead(method+" / HTTP/1.0"))
	}
	wireOK(t, strings.Repeat("A", 16)+" / HTTP/1.0")
}

func TestATargetThatIsNotAPathIs400AndOneTooLongIs414(t *testing.T) {
	for _, target := range []string{"v1/status", "*", "http://example.com/", ""} {
		wireStatus(t, 400, wireHead("GET "+target+" HTTP/1.0"))
	}
	wireStatus(t, 414, wireHead("GET /"+strings.Repeat("a", MaxTarget)+" HTTP/1.0"))
	wireOK(t, "GET /"+strings.Repeat("a", MaxTarget-1)+" HTTP/1.0")
}

func TestAVersionOtherThan10And11Is505AndOneThatIsNotHTTPIs400(t *testing.T) {
	for _, version := range []string{"HTTP/2", "HTTP/0.9", "HTTP/1.2", "HTTP/3.0"} {
		wireStatus(t, 505, wireHead("GET / "+version))
	}
	for _, version := range []string{"http/1.0", "HTTP", "FTP/1.0", "1.0"} {
		wireStatus(t, 400, wireHead("GET / "+version))
	}
}

func TestAHeaderThatIsNotNameColonValueIs400(t *testing.T) {
	for _, line := range []string{"no colon", "Name With Space: x", "Name : x", ":x", "Bad@Name: x", "\tcontinued: x", " continued: x"} {
		wireStatus(t, 400, wireHead("GET / HTTP/1.0", line))
	}
}

func TestAHeaderLineThatIsEmptyInsideTheHeadEndsNothingAndIs400(t *testing.T) {
	wireStatus(t, 400, wireHead("GET / HTTP/1.0", "A: 1", "", "B: 2"))
}

func TestARepeatedHeaderIsRefusedWhateverItsCaseBecauseASignatureIsMadeOfSomeOfThem(t *testing.T) {
	for _, second := range []string{"X-P18-Key: b", "x-p18-key: b", "X-P18-KEY: a"} {
		wireStatus(t, 400, wireHead("GET / HTTP/1.0", "X-P18-Key: a", second))
	}
}

func TestABareLineFeedABareCarriageReturnAndControlCharactersAre400(t *testing.T) {
	wireStatus(t, 400, []byte("GET / HTTP/1.0\nHost: x\r\n\r\n"))
	wireStatus(t, 400, []byte("GET / HTTP/1.0\r\nHost: x\r\n\n"))
	wireStatus(t, 400, []byte("GET / HTTP/1.0\rHost: x\r\n\r\n"))
	for _, bad := range []string{"\x00", "\x01", "\x7f", "\x1b"} {
		wireStatus(t, 400, wireHead("GET / HTTP/1.0", "X-A: a"+bad+"b"))
	}
	if value := header(wireOK(t, "GET / HTTP/1.0", "X-A: a\tb").Headers, "X-A"); value != "a\tb" {
		t.Errorf("a tab is allowed inside a value: %q", value)
	}
}

func TestAHeadThatDoesNotEndWithABlankLineIs400(t *testing.T) {
	wireStatus(t, 400, []byte("GET / HTTP/1.0\r\nHost: x\r\n"))
	wireStatus(t, 400, []byte(""))
}

func TestAHeadOverTheLimitAndTooManyHeadersAre431(t *testing.T) {
	wireStatus(t, 431, wireHead("GET / HTTP/1.0", "X-A: "+strings.Repeat("a", MaxHead)))
	many := []string{"GET / HTTP/1.0"}
	for i := 0; i <= MaxHeaders; i++ {
		many = append(many, "X-H"+strconv.Itoa(i)+": v")
	}
	wireStatus(t, 431, wireHead(many...))
	if got := wireOK(t, many[:len(many)-1]...).Headers.Len(); got != MaxHeaders {
		t.Error(got)
	}
}

func TestTransferEncodingIs501BecauseABodyInChunksIsNotSupported(t *testing.T) {
	for _, value := range []string{"chunked", "gzip, chunked", "identity"} {
		wireStatus(t, 501, wireHead("POST / HTTP/1.1", "Transfer-Encoding: "+value))
	}
}

func TestContentLengthIsDigitsAndOnlyDigits(t *testing.T) {
	// "\xb2" is the superscript two of Python's test, as Latin-1 writes it: a digit to Unicode, not to HTTP.
	for _, value := range []string{"-1", "+5", "1.5", "0x10", " ", "1 2", "abc", "\xb2", strings.Repeat("9", MaxContentLengthDigits+1), ""} {
		wireStatus(t, 400, wireHead("POST / HTTP/1.0", "Content-Length: "+value))
	}
	for _, value := range []string{"0", "7", "0007", strings.Repeat("9", MaxContentLengthDigits)} {
		want, _ := strconv.ParseInt(value, 10, 64)
		if got := length(wireOK(t, "POST / HTTP/1.0", "Content-Length: "+value).ContentLength()); got != strconv.FormatInt(want, 10) {
			t.Errorf("%s: %s", value, got)
		}
	}
}

func TestExpectIsAcceptedOnlyAs100Continue(t *testing.T) {
	wireOK(t, "POST / HTTP/1.1", "Expect: 100-continue", "Content-Length: 5")
	wireOK(t, "POST / HTTP/1.1", "Expect: 100-Continue")
	wireStatus(t, 417, wireHead("POST / HTTP/1.1", "Expect: something-else"))
}

func TestAProblemHoldsAReasonThatDoesNotRepeatWhatTheSenderWrote(t *testing.T) {
	problem := wireRefused(t, wireHead("GET /secret-path HTTP/9.9"))
	if strings.Contains(problem.Reason, "secret") || strings.Contains(problem.Reason, "9.9") {
		t.Error(problem.Reason)
	}
}

func TestTheEndOfAHeadIsFoundOrIsMinusOne(t *testing.T) {
	for text, want := range map[string]int{"GET / HTTP/1.0\r\n\r\nbody": 18, "GET / HTTP/1.0\r\n": -1, "": -1, "\r\n\r\n": 4} {
		if got := FindHeadEnd([]byte(text)); got != want {
			t.Errorf("%q: %d, want %d", text, got, want)
		}
	}
}

func TestHeadersCompareNamesWithoutCaseAndKnowWhatTheyHold(t *testing.T) {
	h := NewHeaders([][2]string{{"Content-Length", "5"}, {"X-A", "b"}})
	if !h.Has("content-length") || h.Has("x-missing") {
		t.Error(h)
	}
	if header(h, "X-a") != "b" || header(h, "nope") != "<none>" || h.Len() != 2 {
		t.Error(h)
	}
}

func TestReasonsOfTheStatusesTheInterfaceUsesAndOneItDoesNot(t *testing.T) {
	for status, text := range map[int]string{200: "OK", 401: "Unauthorized", 429: "Too Many Requests", 504: "Gateway Timeout",
		421: "Misdirected Request", 299: "Status 299"} {
		if got := Reason(status); got != text {
			t.Errorf("%d: %q", status, got)
		}
	}
}

func TestAResponseHasAStatusLineTheHeadersItsLengthAndClosesTheConnection(t *testing.T) {
	data := EncodeResponse(200, [][2]string{{"Content-Type", "application/json"}}, []byte(`{"a":1}`))
	want := "HTTP/1.0 200 OK\r\nContent-Type: application/json\r\nContent-Length: 7\r\nConnection: close\r\n\r\n{\"a\":1}"
	if string(data) != want {
		t.Errorf("%q", data)
	}
}

func TestAContentLengthThatWasGivenIsNotAddedTwice(t *testing.T) {
	data := EncodeResponse(204, [][2]string{{"content-length", "0"}}, nil)
	if bytes.Count(data, []byte("ontent-")) != 1 || bytes.Count(bytes.ToLower(data), []byte("content-length")) != 1 {
		t.Errorf("%q", data)
	}
}

func TestALineFeedInAHeaderValueCannotSplitTheResponse(t *testing.T) {
	data := EncodeResponse(200, [][2]string{{"X-A", "one\r\nSet-Cookie: stolen=1"}}, []byte("x"))
	end := FindHeadEnd(data)
	if n := bytes.Count(data[:end], []byte("\r\n")); n != 5 {
		t.Errorf("status, X-A, Content-Length, Connection and the blank line: %d", n)
	}
	parsed, problem := ParseResponseHead(data[:end])
	if problem != nil || parsed.Headers.Has("Set-Cookie") {
		t.Errorf("%+v %+v", parsed, problem)
	}
	if string(data[end:]) != "x" {
		t.Errorf("%q", data[end:])
	}
}

func TestALineFeedInAHeaderNameCannotAddAHeaderEither(t *testing.T) {
	data := EncodeResponse(200, [][2]string{{"X\r\nSet-Cookie", "v"}}, []byte("x"))
	if n := bytes.Count(data, []byte("\r\n")); n != 5 {
		t.Error(n)
	}
	if parsed, _ := ParseResponseHead(data[:FindHeadEnd(data)]); parsed != nil {
		t.Errorf("%+v", parsed)
	}
}

func TestWhatIsEncodedIsParsedBack(t *testing.T) {
	data := EncodeResponse(409, [][2]string{{"X-P18-Response-Signature", "abc"}}, []byte("{}"))
	parsed, problem := ParseResponseHead(data[:FindHeadEnd(data)])
	if problem != nil {
		t.Fatal(problem)
	}
	if parsed.Status != 409 || parsed.Reason != "Conflict" || length(parsed.ContentLength()) != "2" ||
		header(parsed.Headers, "x-p18-response-signature") != "abc" {
		t.Errorf("%+v", parsed)
	}
}

func TestAResponseHeadThatIsNotHTTPIs502AndNeverPanics(t *testing.T) {
	for _, text := range []string{"garbage", "HTTP/1.0", "HTTP/1.0 20 OK", "HTTP/1.0 abc OK", "HTTP/2 200 OK", "HTTP/1.0 600 No",
		"SSH-2.0-OpenSSH"} {
		value, problem := ParseResponseHead(wireHead(text))
		if value != nil || problem == nil || problem.Status != 502 {
			t.Errorf("%s: %+v %+v", text, value, problem)
		}
	}
	// A header that is wrong is 502 too, with the reason that says what is wrong with it.
	value, problem := ParseResponseHead(wireHead("HTTP/1.0 200 OK", "A: 1", "a: 2"))
	if value != nil || *problem != (Problem{502, "a header is repeated"}) {
		t.Errorf("%+v %+v", value, problem)
	}
}

func TestAStatusLineWithNoReasonIsRead(t *testing.T) {
	parsed, problem := ParseResponseHead(wireHead("HTTP/1.1 200"))
	if problem != nil || parsed.Status != 200 || parsed.Reason != "" {
		t.Errorf("%+v %+v", parsed, problem)
	}
}

func TestAContentLengthThatIsNotANumberInAResponseIsNone(t *testing.T) {
	parsed, _ := ParseResponseHead(wireHead("HTTP/1.0 200 OK", "Content-Length: many"))
	if got := length(parsed.ContentLength()); got != "<none>" {
		t.Error(got)
	}
}

func TestARequestHasAHostTheHeadersALengthForABodyAndClosesTheConnection(t *testing.T) {
	data := EncodeRequest("POST", "/v1/ops", "127.0.0.1:8800", [][2]string{{"X-P18-Key", "root-1"}}, []byte("{}"))
	want := "POST /v1/ops HTTP/1.0\r\nHost: 127.0.0.1:8800\r\nX-P18-Key: root-1\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}"
	if string(data) != want {
		t.Errorf("%q", data)
	}
	if bytes.Contains(EncodeRequest("GET", "/v1/status", "h:1", nil, nil), []byte("Content-Length")) {
		t.Error("a request with no body has no Content-Length")
	}
}

func TestARequestThatWasEncodedIsParsedBackToWhatItWas(t *testing.T) {
	data := EncodeRequest("POST", "/v1/ops?x=1", "h:1", [][2]string{{"X-A", "b c"}}, []byte("12345"))
	parsed, problem := ParseRequestHead(data[:FindHeadEnd(data)])
	if problem != nil {
		t.Fatal(problem)
	}
	if parsed.Method != "POST" || parsed.Target != "/v1/ops?x=1" || length(parsed.ContentLength()) != "5" ||
		header(parsed.Headers, "x-a") != "b c" || header(parsed.Headers, "host") != "h:1" {
		t.Errorf("%+v", parsed)
	}
	if string(data[FindHeadEnd(data):]) != "12345" {
		t.Errorf("%q", data)
	}
}

func TestALineFeedInAHeaderCannotAddAHeader(t *testing.T) {
	data := EncodeRequest("GET", "/a", "h", [][2]string{{"X-A", "v\r\nX-B: 1"}}, nil)
	parsed, problem := ParseRequestHead(data[:FindHeadEnd(data)])
	if problem != nil || parsed.Headers.Has("X-B") {
		t.Errorf("%+v %+v", parsed, problem)
	}
}

func TestALineFeedInTheTargetCannotMakeASecondRequest(t *testing.T) {
	data := EncodeRequest("GET", "/a\r\nGET /b", "h", nil, nil)
	if bytes.Count(data, []byte("\r\n\r\n")) != 1 || bytes.Count(data, []byte("\r\n")) != 4 {
		t.Errorf("request line, Host, Connection and the blank line: %q", data)
	}
}

// Python reads a head as Latin-1 and writes one the same way; so does this file, and a character past Latin-1 is written as ?.
func TestTheHeadIsLatin1BothWays(t *testing.T) {
	parsed := wireOK(t, "GET /caf\xe9 HTTP/1.0", "X-A: \xe9\xff")
	if parsed.Target != "/caf\u00e9" || header(parsed.Headers, "x-a") != "\u00e9\u00ff" {
		t.Errorf("%q %+v", parsed.Target, parsed.Headers)
	}
	data := EncodeResponse(200, [][2]string{{"X-A", "\u00e9\u20ac"}}, nil)
	if !bytes.Contains(data, []byte("X-A: \xe9?\r\n")) {
		t.Errorf("%q", data)
	}
	// The length of a target is counted in bytes, which are the characters of Python.
	wireOK(t, "GET /"+strings.Repeat("\xe9", MaxTarget-1)+" HTTP/1.0")
	wireStatus(t, 414, wireHead("GET /"+strings.Repeat("\xe9", MaxTarget)+" HTTP/1.0"))
}

// What arrives from a network is anything: the parser answers with a value or a problem, and never panics.

const validHead = "POST /v1/ops HTTP/1.0\r\nHost: x\r\nContent-Length: 12\r\nX-P18-Key: root-1\r\nX-P18-Time: 1700000000\r\n\r\n"

func TestRandomBytes(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 0))
	for range 2000 {
		data := make([]byte, rng.IntN(300))
		for i := range data {
			data[i] = byte(rng.IntN(256))
		}
		request, problem := ParseRequestHead(data)
		if (request == nil) == (problem == nil) {
			t.Fatalf("%q", data)
		}
		response, problem := ParseResponseHead(data)
		if (response == nil) == (problem == nil) {
			t.Fatalf("%q", data)
		}
	}
}

func TestRandomChangesToAValidHead(t *testing.T) {
	rng := rand.New(rand.NewPCG(2, 0))
	allowed := map[int]bool{400: true, 414: true, 417: true, 431: true, 501: true, 505: true}
	for range 3000 {
		data := []byte(validHead)
		for range 1 + rng.IntN(5) {
			at := rng.IntN(len(data))
			switch rng.IntN(3) {
			case 0:
				data[at] = byte(rng.IntN(256))
			case 1:
				data = append(data[:at], data[at+1:]...)
			default:
				data = append(data[:at], append([]byte{"\r\n :\t"[rng.IntN(5)]}, data[at:]...)...)
			}
		}
		value, problem := ParseRequestHead(data)
		if (value == nil) == (problem == nil) || problem != nil && !allowed[problem.Status] {
			t.Fatalf("%q: %+v %+v", data, value, problem)
		}
	}
}

func TestEveryPrefixOfAValidHeadIsIncompleteOrAProblemAndOnlyTheWholeIsARequest(t *testing.T) {
	for cut := range len(validHead) {
		if value, _ := ParseRequestHead([]byte(validHead[:cut])); value != nil {
			t.Errorf("%d: %+v", cut, value)
		}
	}
	wireOK(t, strings.TrimSuffix(validHead, "\r\n\r\n"))
}

func FuzzParseHead(f *testing.F) {
	f.Add([]byte(validHead))
	f.Add([]byte("HTTP/1.0 200 OK\r\nContent-Length: 2\r\n\r\n"))
	f.Fuzz(func(t *testing.T, data []byte) {
		request, problem := ParseRequestHead(data)
		if (request == nil) == (problem == nil) {
			t.Fatalf("%q", data)
		}
		if request != nil {
			// What was read is written back to a head that reads the same.
			again := EncodeRequest(request.Method, request.Target, "h", nil, nil)
			if back, problem := ParseRequestHead(again); problem != nil || back.Method != request.Method || back.Target != request.Target {
				t.Fatalf("%q: %q %+v", data, again, problem)
			}
		}
		response, problem := ParseResponseHead(data)
		if (response == nil) == (problem == nil) || problem != nil && problem.Status != 502 && problem.Status != 400 && problem.Status != 431 {
			t.Fatalf("%q: %+v", data, problem)
		}
	})
}
