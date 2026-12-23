package admin

// The subset of HTTP/1.0 that the administrative interface speaks (component C7; DS-03 7). Port of src/p18/core/httpwire.py.
//
// This file is the wire format only: bytes in, typed values out, and back. It opens no socket and reads no clock, so every rule below is
// tested with plain bytes; package adminhttp moves the bytes.
//
// What is spoken. One request on a connection and then the connection closes, as curl and every HTTP library do against an HTTP/1.0
// server. A request is a request line METHOD SP /target SP HTTP/1.0 (or 1.1), at most MaxHeaders header lines Name: value, a blank line,
// and a body of exactly Content-Length bytes if there is one. Lines end with CRLF.
//
// What is refused, with the status that says why, and never raised: the parser returns a value or a Problem, and the server answers the
// problem.
//
//	a request line that is not three parts, a method or header name that is not a token, a bare
//	line feed, a control character, a space before the colon, a continued header line, a repeated
//	header, a Content-Length that is not digits                                                    400
//	a target longer than MaxTarget, or that does not start with /                                   414, 400
//	a head longer than MaxHead bytes or with more than MaxHeaders headers                           431
//	Transfer-Encoding (no chunked bodies)                                                           501
//	a version other than HTTP/1.0 and HTTP/1.1                                                      505
//	Expect other than 100-continue                                                                  417
//
// A repeated header is refused instead of picking one of its values: the signature of a request is made from some of its headers, and
// two values for one of them is an ambiguity that someone could use. The body is not parsed here: the caller reads Content-Length bytes
// after the head, and decides first whether it accepts that length.
//
// Python reads a head as Latin-1, one character per byte; so does this file, and the strings it gives hold those characters in UTF-8,
// as any Go string. The lengths are counted in bytes of the head, which are the characters of Python.

import (
	"bytes"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	MaxHead                = 16 * 1024
	MaxHeaders             = 64
	MaxTarget              = 2048
	MaxContentLengthDigits = 12
)

var reasons = map[int]string{
	100: "Continue", 200: "OK", 400: "Bad Request", 401: "Unauthorized", 403: "Forbidden", 404: "Not Found", 405: "Method Not Allowed",
	408: "Request Timeout", 409: "Conflict", 411: "Length Required", 413: "Payload Too Large", 414: "URI Too Long", 417: "Expectation Failed",
	421: "Misdirected Request", 422: "Unprocessable Entity", 429: "Too Many Requests", 431: "Request Header Fields Too Large",
	500: "Internal Server Error", 501: "Not Implemented", 503: "Service Unavailable", 504: "Gateway Timeout", 505: "HTTP Version Not Supported",
}

// Problem is why bytes are not a request or a response we speak: the status to answer, and a short reason that holds nothing the sender
// wrote.
type Problem struct {
	Status int
	Reason string
}

// Headers are the headers of a message: names compare without regard to case, as HTTP says; the order of arrival is kept.
type Headers struct {
	pairs  [][2]string
	byName map[string]string
}

// NewHeaders makes headers from name and value pairs. When a name appears twice, the last value is the one Get gives.
func NewHeaders(pairs [][2]string) Headers {
	h := Headers{pairs: append([][2]string(nil), pairs...), byName: map[string]string{}}
	for _, pair := range pairs {
		h.byName[strings.ToLower(pair[0])] = pair[1]
	}
	return h
}

// Get is the value of a header, whatever the case of its name.
func (h Headers) Get(name string) (string, bool) {
	value, ok := h.byName[strings.ToLower(name)]
	return value, ok
}

// Has is whether the header is there.
func (h Headers) Has(name string) bool {
	_, ok := h.byName[strings.ToLower(name)]
	return ok
}

// Items are the name and value pairs in the order they came.
func (h Headers) Items() [][2]string { return h.pairs }

func (h Headers) Len() int { return len(h.pairs) }

// RequestHead is the head of a request. Target is as sent: path and query, still percent-encoded.
type RequestHead struct {
	Method, Target, Version string
	Headers                 Headers
}

// ContentLength is the length of the body, or false if the request has none. Already checked to be digits.
func (r *RequestHead) ContentLength() (int64, bool) {
	value, ok := r.Headers.Get("Content-Length")
	if !ok {
		return 0, false
	}
	n, _ := strconv.ParseInt(value, 10, 64)
	return n, true
}

// ResponseHead is the head of a response.
type ResponseHead struct {
	Status  int
	Reason  string
	Headers Headers
}

// ContentLength is the length of the body, or false if the response gives none that is a number.
func (r *ResponseHead) ContentLength() (int64, bool) {
	value, ok := r.Headers.Get("Content-Length")
	if !ok || !validLength(value) {
		return 0, false
	}
	n, _ := strconv.ParseInt(value, 10, 64)
	return n, true
}

// FindHeadEnd is the index just after the blank line that ends a head, or -1 if the buffer does not hold a whole head yet.
func FindHeadEnd(buffer []byte) int {
	at := bytes.Index(buffer, []byte("\r\n\r\n"))
	if at < 0 {
		return -1
	}
	return at + 4
}

// Reason is the reason phrase of a status.
func Reason(status int) string {
	if text, ok := reasons[status]; ok {
		return text
	}
	return "Status " + strconv.Itoa(status)
}

// latin1 is the text of bytes read as Latin-1, one character per byte.
func latin1(data []byte) string {
	for _, b := range data {
		if b >= utf8.RuneSelf {
			runes := make([]rune, len(data))
			for i, b := range data {
				runes[i] = rune(b)
			}
			return string(runes)
		}
	}
	return string(data)
}

// toLatin1 is text written as Latin-1; a character outside it is ?, as Python's encode("latin-1", "replace") writes it.
func toLatin1(text string) []byte {
	out := make([]byte, 0, len(text))
	for _, r := range text {
		if r > 0xFF {
			r = '?'
		}
		out = append(out, byte(r))
	}
	return out
}

func isToken(text string) bool {
	if text == "" {
		return false
	}
	for i := 0; i < len(text); i++ {
		c := text[i]
		if !('0' <= c && c <= '9' || 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || strings.IndexByte("!#$%&'*+-.^_`|~", c) >= 0) {
			return false
		}
	}
	return true
}

func validLength(text string) bool {
	if len(text) < 1 || len(text) > MaxContentLengthDigits {
		return false
	}
	for i := 0; i < len(text); i++ {
		if text[i] < '0' || text[i] > '9' {
			return false
		}
	}
	return true
}

func asciiLower(text string) string {
	out := []byte(text)
	for i, c := range out {
		if 'A' <= c && c <= 'Z' {
			out[i] = c + 'a' - 'A'
		}
	}
	return string(out)
}

// headLines are the lines of a head, the bytes up to and including the blank line, still as bytes.
func headLines(head []byte) ([][]byte, *Problem) {
	if len(head) > MaxHead {
		return nil, &Problem{431, "the head is too long"}
	}
	if !bytes.HasSuffix(head, []byte("\r\n\r\n")) {
		return nil, &Problem{400, "the head does not end with a blank line"}
	}
	joined := bytes.ReplaceAll(head, []byte("\r\n"), nil)
	if bytes.IndexByte(joined, '\n') >= 0 {
		return nil, &Problem{400, "a line ends with a bare line feed"}
	}
	if bytes.IndexByte(joined, '\r') >= 0 {
		return nil, &Problem{400, "a carriage return is not followed by a line feed"}
	}
	text := head[:len(head)-4]
	for _, c := range text {
		if c < 32 && c != '\r' && c != '\n' && c != '\t' || c == 127 {
			return nil, &Problem{400, "a control character in the head"}
		}
	}
	return bytes.Split(text, []byte("\r\n")), nil
}

func readHeaders(lines [][]byte) (Headers, *Problem) {
	var pairs [][2]string
	seen := map[string]bool{}
	for _, line := range lines {
		if len(line) == 0 || line[0] == ' ' || line[0] == '\t' {
			return Headers{}, &Problem{400, "a header line is empty or continues the one before"}
		}
		name, value, colon := bytes.Cut(line, []byte(":"))
		if !colon || !isToken(string(name)) {
			return Headers{}, &Problem{400, "a header has no name that is a token followed by a colon"}
		}
		key := strings.ToLower(string(name))
		if seen[key] {
			return Headers{}, &Problem{400, "a header is repeated"}
		}
		seen[key] = true
		pairs = append(pairs, [2]string{string(name), latin1(bytes.Trim(value, " \t"))})
		if len(pairs) > MaxHeaders {
			return Headers{}, &Problem{431, "too many headers"}
		}
	}
	return NewHeaders(pairs), nil
}

// ParseRequestHead reads the head of a request (the bytes up to and including the blank line), or says why it cannot.
func ParseRequestHead(head []byte) (*RequestHead, *Problem) {
	lines, problem := headLines(head)
	if problem != nil {
		return nil, problem
	}
	parts := bytes.Split(lines[0], []byte(" "))
	if len(parts) != 3 || len(parts[0]) == 0 || len(parts[1]) == 0 || len(parts[2]) == 0 {
		return nil, &Problem{400, "the request line is not a method, a target and a version"}
	}
	method, target, version := string(parts[0]), parts[1], string(parts[2])
	if !isToken(method) || len(method) > 16 {
		return nil, &Problem{400, "the method is not a token"}
	}
	if len(target) > MaxTarget {
		return nil, &Problem{414, "the target is too long"}
	}
	if target[0] != '/' {
		return nil, &Problem{400, "the target is not a path"}
	}
	if version != "HTTP/1.0" && version != "HTTP/1.1" {
		status := 400
		if strings.HasPrefix(version, "HTTP/") {
			status = 505
		}
		return nil, &Problem{status, "the version is not HTTP/1.0 or HTTP/1.1"}
	}
	headers, problem := readHeaders(lines[1:])
	if problem != nil {
		return nil, problem
	}
	if headers.Has("Transfer-Encoding") {
		return nil, &Problem{501, "a body in chunks is not supported: send Content-Length"}
	}
	if length, ok := headers.Get("Content-Length"); ok && !validLength(length) {
		return nil, &Problem{400, "Content-Length is not a number"}
	}
	if expect, ok := headers.Get("Expect"); ok && asciiLower(expect) != "100-continue" {
		return nil, &Problem{417, "only Expect: 100-continue is supported"}
	}
	return &RequestHead{method, latin1(target), version, headers}, nil
}

func validStatus(text []byte) bool {
	return len(text) == 3 && '1' <= text[0] && text[0] <= '5' && '0' <= text[1] && text[1] <= '9' && '0' <= text[2] && text[2] <= '9'
}

// ParseResponseHead reads the head of a response, or says why it cannot. A client uses it on what a server sent.
func ParseResponseHead(head []byte) (*ResponseHead, *Problem) {
	lines, problem := headLines(head)
	if problem != nil {
		return nil, problem
	}
	parts := bytes.SplitN(lines[0], []byte(" "), 3)
	if len(parts) < 2 || string(parts[0]) != "HTTP/1.0" && string(parts[0]) != "HTTP/1.1" || !validStatus(parts[1]) {
		return nil, &Problem{502, "the status line is not HTTP/1.x and a three-digit status"}
	}
	headers, problem := readHeaders(lines[1:])
	if problem != nil {
		return nil, &Problem{502, problem.Reason}
	}
	status, _ := strconv.Atoi(string(parts[1]))
	reason := ""
	if len(parts) == 3 {
		reason = latin1(parts[2])
	}
	return &ResponseHead{status, reason, headers}, nil
}

func clean(text string) string { return strings.NewReplacer("\r", " ", "\n", " ").Replace(text) }

func encodeHead(lines []string, headers [][2]string, body []byte, length bool) []byte {
	given := false
	for _, pair := range headers {
		lines = append(lines, clean(pair[0])+": "+clean(pair[1]))
		given = given || strings.ToLower(pair[0]) == "content-length"
	}
	if length && !given {
		lines = append(lines, "Content-Length: "+strconv.Itoa(len(body)))
	}
	lines = append(lines, "Connection: close")
	return append(toLatin1(strings.Join(lines, "\r\n")+"\r\n\r\n"), body...)
}

// EncodeResponse is a whole response: status line, the headers given plus Content-Length and Connection: close, a blank line and the
// body. A line feed in a header is made a space: what we send can never split a response in two.
func EncodeResponse(status int, headers [][2]string, body []byte) []byte {
	return encodeHead([]string{"HTTP/1.0 " + strconv.Itoa(status) + " " + Reason(status)}, headers, body, true)
}

// EncodeRequest is a whole request as a client sends it. Host, Content-Length (for a body) and Connection: close are added.
func EncodeRequest(method, target, host string, headers [][2]string, body []byte) []byte {
	return encodeHead([]string{clean(method) + " " + clean(target) + " HTTP/1.0", "Host: " + clean(host)}, headers, body, len(body) > 0)
}
