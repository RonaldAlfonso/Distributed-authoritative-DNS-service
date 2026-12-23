package adminhttp

// The HTTP server of the administrative interface, on real sockets. Port of tests/test_httpserve.py (the server; its client stays in
// Python) and tests/test_httpserve_hardening.py (clients that do not behave, an accept that fails, catch-alls).

import (
	"bytes"
	"errors"
	"io"
	"net"
	"net/http"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"p18/internal/admin"
)

func echo(request *Request) Response {
	var body []byte
	if length, ok := request.Headers.Get("Content-Length"); ok {
		n, _ := strconv.Atoi(length)
		body = request.Body.Read(n)
	}
	return Response{200, [][2]string{{"Content-Type", "text/plain"}, {"X-Seen", request.Method + " " + request.Path}}, body}
}

func okHandler(*Request) Response {
	return Response{200, [][2]string{{"Content-Type", "text/plain"}}, []byte("ok\n")}
}

func serve(t testing.TB, handler Handler, opt ServerOptions) *Server {
	t.Helper()
	server, err := NewServer("127.0.0.1", 0, handler, opt)
	if err != nil {
		t.Fatal(err)
	}
	server.Start()
	t.Cleanup(server.Stop)
	return server
}

func dial(t testing.TB, server *Server) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", server.Addr().String(), 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// readAll is what comes back until the server closes, or until the time runs out, or a reset.
func readAll(conn net.Conn, timeout time.Duration) []byte {
	_ = conn.SetReadDeadline(time.Now().Add(timeout))
	var out []byte
	chunk := make([]byte, 65536)
	for {
		n, err := conn.Read(chunk)
		out = append(out, chunk[:n]...)
		if err != nil {
			return out
		}
	}
}

// exchange sends bytes as they are and returns what comes back until the server closes.
func exchange(t testing.TB, server *Server, data []byte, shutdown bool) []byte {
	t.Helper()
	conn := dial(t, server)
	if _, err := conn.Write(data); err != nil {
		t.Fatal(err)
	}
	if shutdown {
		_ = conn.(*net.TCPConn).CloseWrite()
	}
	return readAll(conn, 5*time.Second)
}

func statusOf(answer []byte) int {
	if !bytes.HasPrefix(answer, []byte("HTTP/")) {
		return 0
	}
	fields := bytes.SplitN(answer, []byte(" "), 3)
	status, _ := strconv.Atoi(string(fields[1]))
	return status
}

type answered struct {
	status  int
	headers admin.Headers
	body    []byte
}

// call is one request with this client of the wire, and its answer.
func call(t testing.TB, server *Server, method, target string, headers [][2]string, body []byte) answered {
	t.Helper()
	answer := exchange(t, server, admin.EncodeRequest(method, target, "x", headers, body), false)
	end := admin.FindHeadEnd(answer)
	if end < 0 {
		t.Fatalf("no head in %q", answer)
	}
	head, problem := admin.ParseResponseHead(answer[:end])
	if problem != nil {
		t.Fatalf("%v in %q", problem, answer)
	}
	return answered{head.Status, head.Headers, answer[end:]}
}

func waitFor(condition func() bool, within time.Duration) bool {
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if condition() {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return condition()
}

// --- serving ------------------------------------------------------------------------------------------------------------------------

func TestServerAGetAndAPostWithABodyComeBackWithTheStatusTheHeadersAndTheBody(t *testing.T) {
	s := serve(t, echo, ServerOptions{})
	got := call(t, s, "POST", "/v1/ops?x=1", [][2]string{{"X-A", "b"}}, []byte(`{"k": "v"}`))
	if seen, _ := got.headers.Get("x-seen"); got.status != 200 || string(got.body) != `{"k": "v"}` || seen != "POST /v1/ops?x=1" {
		t.Fatal(got.status, string(got.body), seen)
	}
	got = call(t, s, "GET", "/v1/status", nil, nil)
	if seen, _ := got.headers.Get("x-seen"); got.status != 200 || len(got.body) != 0 || seen != "GET /v1/status" {
		t.Fatal(got.status, string(got.body), seen)
	}
}

func TestServerTheStandardLibraryClientReadsWhatTheServerSays(t *testing.T) {
	s := serve(t, echo, ServerOptions{})
	response, err := http.Post("http://"+s.Addr().String()+"/x", "text/plain", strings.NewReader("hello"))
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, _ := io.ReadAll(response.Body)
	if response.StatusCode != 200 || string(body) != "hello" || response.Header.Get("Content-Length") != "5" {
		t.Fatal(response.StatusCode, string(body), response.Header)
	}
}

func TestServerABodyLargerThanOneReadArrivesWhole(t *testing.T) {
	body := bytes.Repeat(func() []byte {
		b := make([]byte, 256)
		for i := range b {
			b[i] = byte(i)
		}
		return b
	}(), 2000)
	s := serve(t, echo, ServerOptions{})
	if got := call(t, s, "POST", "/", nil, body); !bytes.Equal(got.body, body) {
		t.Fatal(len(got.body))
	}
}

func TestServerAnAnswerGivenBeforeTheBodyIsReadStillReachesAClientThatIsSendingIt(t *testing.T) {
	s := serve(t, func(*Request) Response { return Response{413, nil, []byte("too big\n")} }, ServerOptions{})
	answerAndSwallow(t, s, append([]byte("POST / HTTP/1.0\r\nContent-Length: 300000\r\n\r\n"), bytes.Repeat([]byte("x"), 300000)...), 413)
}

// answerAndSwallow sends data, more than the buffers of the system hold, and checks that the answer comes with status and that the
// server swallowed the rest of what was sent instead of closing on it: closed with unread bytes, a connection is reset, and the reset can
// destroy the answer before the client reads it (and makes the client's write fail).
func answerAndSwallow(t *testing.T, s *Server, data []byte, status int) {
	t.Helper()
	conn := dial(t, s)
	written := make(chan error, 1)
	go func() {
		_, err := conn.Write(data)
		written <- err
	}()
	if answer := readAll(conn, 5*time.Second); statusOf(answer) != status {
		t.Fatalf("%q", answer)
	}
	select {
	case err := <-written:
		if err != nil {
			t.Fatal("the server closed on what it had not read:", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the write never finished")
	}
	for i := 0; i < 10; i++ { // and it is still swallowing, for a moment, what comes after the answer
		if _, err := conn.Write(bytes.Repeat([]byte("y"), 1024)); err != nil {
			t.Fatal("the server closed on what it had not read:", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestServerExpect100ContinueIsAnsweredWhenTheHandlerReadsAndNotBefore(t *testing.T) {
	s := serve(t, echo, ServerOptions{})
	conn := dial(t, s)
	_, _ = conn.Write([]byte("POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nExpect: 100-continue\r\n\r\n"))
	first := make([]byte, 100)
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	n, _ := conn.Read(first)
	if !bytes.HasPrefix(first[:n], []byte("HTTP/1.1 100 Continue\r\n\r\n")) {
		t.Fatalf("%q", first[:n])
	}
	_, _ = conn.Write([]byte("hello"))
	if out := readAll(conn, 5*time.Second); statusOf(out) != 200 || !bytes.HasSuffix(out, []byte("hello")) {
		t.Fatalf("%q", out)
	}
	refusing := serve(t, func(*Request) Response { return Response{401, nil, []byte("no\n")} }, ServerOptions{})
	out := exchange(t, refusing, []byte("POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\nExpect: 100-continue\r\n\r\n"), false)
	if bytes.Contains(out, []byte("100 Continue")) || statusOf(out) != 401 {
		t.Fatalf("%q", out)
	}
}

func TestServerABodyShorterThanItSaysGivesTheHandlerWhatCame(t *testing.T) {
	seen := make(chan []byte, 1)
	s := serve(t, func(request *Request) Response {
		seen <- request.Body.Read(10)
		return Response{Status: 200}
	}, ServerOptions{Timeout: time.Second})
	exchange(t, s, []byte("POST / HTTP/1.0\r\nContent-Length: 10\r\n\r\nabc"), true)
	if got := <-seen; string(got) != "abc" {
		t.Fatalf("%q", got)
	}
}

func TestServerThePeerAddressIsGivenToTheHandler(t *testing.T) {
	seen := make(chan string, 1)
	s := serve(t, func(request *Request) Response {
		seen <- request.Host()
		return Response{Status: 200}
	}, ServerOptions{})
	call(t, s, "GET", "/", nil, nil)
	if got := <-seen; got != "127.0.0.1" {
		t.Fatal(got)
	}
}

// --- refusals -----------------------------------------------------------------------------------------------------------------------

func TestServerWhatIsNotValidHTTPGetsTheStatusThatSaysWhyAndTheHandlerNeverRuns(t *testing.T) {
	var called atomic.Int32
	var told []int
	var mu sync.Mutex
	s := serve(t, func(*Request) Response { called.Add(1); return Response{Status: 200} }, ServerOptions{
		Refusal: func(host string, status int, reason string) error {
			mu.Lock()
			told = append(told, status)
			mu.Unlock()
			return nil
		}})
	cases := []struct {
		data   string
		status int
	}{
		{"garbage\r\n\r\n", 400}, {"GET / HTTP/2\r\n\r\n", 505}, {"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n", 501},
		{"GET / HTTP/1.0\r\nA: 1\r\nA: 2\r\n\r\n", 400}, {"GET / HTTP/1.0\nHost: x\r\n\r\n", 400},
		{"POST / HTTP/1.0\r\nContent-Length: -3\r\n\r\n", 400},
		{"GET /" + strings.Repeat("a", 3000) + " HTTP/1.0\r\n\r\n", 414}, {"POST / HTTP/1.1\r\nExpect: gold\r\n\r\n", 417},
	}
	var want []int
	for _, c := range cases {
		answer := exchange(t, s, []byte(c.data), false)
		if statusOf(answer) != c.status || !bytes.Contains(answer, []byte(`"error"`)) {
			t.Errorf("%.40q: %q", c.data, answer)
		}
		want = append(want, c.status)
	}
	if called.Load() != 0 || s.Stats()["refused"] != 8 {
		t.Fatal(called.Load(), s.Stats())
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(told, want) {
		t.Fatal(told)
	}
}

func TestServerTheErrorOfTheServerIsTheJSONPythonWrote(t *testing.T) {
	s := serve(t, okHandler, ServerOptions{})
	answer := exchange(t, s, []byte("GET / HTTP/2\r\n\r\n"), false)
	want := "{\"error\": \"the version is not HTTP/1.0 or HTTP/1.1\"}\n"
	if !bytes.HasSuffix(answer, []byte(want)) || !bytes.Contains(answer, []byte("Content-Type: application/json\r\n")) {
		t.Fatalf("%q", answer)
	}
}

func TestServerAHeadOverTheLimitIs431WithoutReadingAllOfIt(t *testing.T) {
	s := serve(t, echo, ServerOptions{})
	answerAndSwallow(t, s, append([]byte("GET / HTTP/1.0\r\nX: "), bytes.Repeat([]byte("a"), 400000)...), 431)
}

func TestServerAHeadThatNeverEndsIs408AfterTheTimeoutAndCounted(t *testing.T) {
	s := serve(t, echo, ServerOptions{Timeout: 500 * time.Millisecond})
	started := time.Now()
	conn := dial(t, s)
	_, _ = conn.Write([]byte("GET / HTT"))
	answer := readAll(conn, 5*time.Second)
	if statusOf(answer) != 408 || time.Since(started) > 2*time.Second {
		t.Fatalf("%q after %v", answer, time.Since(started))
	}
	if !waitFor(func() bool { return s.Stats()["timeouts"] == 1 }, time.Second) {
		t.Fatal(s.Stats())
	}
}

func TestServerAClientThatSendsAByteAtATimeIsCutOffAtTheSameDeadline(t *testing.T) {
	// The deadline counts from the connection, not from each read: a byte every 50 ms must not keep it alive.
	s := serve(t, echo, ServerOptions{Timeout: 600 * time.Millisecond})
	started := time.Now()
	conn := dial(t, s)
	answered := make(chan []byte, 1)
	go func() { answered <- readAll(conn, 4*time.Second) }()
	var answer []byte
	sending := append([]byte("GET / HTTP/1.0\r\nX-Slow: "), bytes.Repeat([]byte("a"), 200)...)
	for i := 0; answer == nil && time.Since(started) < 3*time.Second; i++ {
		select {
		case answer = <-answered:
		case <-time.After(50 * time.Millisecond):
			_, _ = conn.Write(sending[i%len(sending) : i%len(sending)+1])
		}
	}
	if statusOf(answer) != 408 || time.Since(started) > 1500*time.Millisecond {
		t.Fatalf("%q after %v", answer, time.Since(started))
	}
	if s.Stats()["timeouts"] != 1 {
		t.Fatal(s.Stats())
	}
}

func TestServerAConnectionThatClosesWithoutAWordIsNotAnError(t *testing.T) {
	s := serve(t, echo, ServerOptions{})
	conn, err := net.Dial("tcp", s.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()
	time.Sleep(200 * time.Millisecond)
	if s.Stats()["refused"] != 0 || s.Stats()["pending"] != 0 {
		t.Fatal(s.Stats())
	}
	if got := call(t, s, "GET", "/", nil, nil); got.status != 200 {
		t.Fatal(got.status)
	}
}

func TestServerAHandlerThatPanicsIs500AndTheWorkerServesTheNextOne(t *testing.T) {
	var failures []string
	var mu sync.Mutex
	s := serve(t, func(request *Request) Response {
		if request.Path == "/boom" {
			panic(errors.New("bug"))
		}
		return Response{200, nil, []byte("fine")}
	}, ServerOptions{Workers: 1, OnError: func(where string, failure error) {
		mu.Lock()
		failures = append(failures, where+" "+failure.Error())
		mu.Unlock()
	}})
	if got := call(t, s, "GET", "/boom", nil, nil); got.status != 500 || string(got.body) != "{\"error\": \"internal error\"}\n" {
		t.Fatal(got.status, string(got.body))
	}
	if got := call(t, s, "GET", "/ok", nil, nil); string(got.body) != "fine" {
		t.Fatal(string(got.body))
	}
	mu.Lock()
	defer mu.Unlock()
	if s.Stats()["failed_handlers"] != 1 || !slices.Equal(failures, []string{"http.handler bug"}) {
		t.Fatal(s.Stats(), failures)
	}
}

func TestServerAReplyCannotBeSplitByAHeaderValueFromTheHandler(t *testing.T) {
	s := serve(t, func(*Request) Response {
		return Response{200, [][2]string{{"X-A", "1\r\nSet-Cookie: x=1"}}, []byte("b")}
	}, ServerOptions{})
	got := call(t, s, "GET", "/", nil, nil)
	if got.headers.Has("Set-Cookie") || string(got.body) != "b" {
		t.Fatal(got.headers.Items(), string(got.body))
	}
}

// --- backpressure -------------------------------------------------------------------------------------------------------------------

func TestServerNoMoreThanTheWorkersRunAtOnceAndTheRestWaitTheirTurn(t *testing.T) {
	var running, most atomic.Int32
	s := serve(t, func(*Request) Response {
		now := running.Add(1)
		for {
			seen := most.Load()
			if now <= seen || most.CompareAndSwap(seen, now) {
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
		running.Add(-1)
		return Response{200, nil, []byte("ok")}
	}, ServerOptions{Workers: 3, QueueSize: 64})
	var group sync.WaitGroup
	statuses := make(chan int, 30)
	for i := 0; i < 30; i++ {
		group.Add(1)
		go func() {
			defer group.Done()
			conn, err := net.Dial("tcp", s.Addr().String())
			if err != nil {
				statuses <- 0
				return
			}
			defer conn.Close()
			_, _ = conn.Write([]byte("GET / HTTP/1.0\r\n\r\n"))
			statuses <- statusOf(readAll(conn, 20*time.Second))
		}()
	}
	group.Wait()
	close(statuses)
	for status := range statuses {
		if status != 200 {
			t.Fatal(status)
		}
	}
	if most.Load() > 3 || s.Stats()["served"] != 30 || s.Stats()["overloaded"] != 0 {
		t.Fatal(most.Load(), s.Stats())
	}
}

func TestServerAFullQueueGets429AtOnceAndIsCountedAndTheWaitingAreServedAfter(t *testing.T) {
	release := make(chan struct{})
	s := serve(t, func(*Request) Response {
		<-release
		return Response{200, nil, []byte("done")}
	}, ServerOptions{Workers: 1, QueueSize: 2})
	statuses := make(chan int, 8)
	for i := 0; i < 8; i++ {
		go func() {
			conn, err := net.Dial("tcp", s.Addr().String())
			if err != nil {
				statuses <- 0
				return
			}
			defer conn.Close()
			_, _ = conn.Write([]byte("GET / HTTP/1.0\r\n\r\n"))
			statuses <- statusOf(readAll(conn, 20*time.Second))
		}()
	}
	if !waitFor(func() bool { return s.Stats()["overloaded"] >= 5 }, 5*time.Second) {
		t.Fatal(s.Stats())
	}
	stats := s.Stats()
	if stats["overloaded"] != 5 || stats["in_flight"] != 1 || stats["queued"] != 2 { // one is served, two wait, five are turned away
		t.Fatal(stats)
	}
	close(release)
	var got []int
	for i := 0; i < 8; i++ {
		got = append(got, <-statuses)
	}
	slices.Sort(got)
	if !slices.Equal(got, []int{200, 200, 200, 429, 429, 429, 429, 429}) {
		t.Fatal(got)
	}
}

func TestServerTheAnswerToAFullQueueIsTheOneTheOwnerAskedFor(t *testing.T) {
	release := make(chan struct{})
	s := serve(t, func(*Request) Response {
		<-release
		return Response{Status: 200}
	}, ServerOptions{Workers: 1, QueueSize: 1, Overload: func() Response {
		return Response{503, [][2]string{{"Retry-After", "1"}}, []byte("busy")}
	}})
	defer close(release)
	blocker := func() {
		conn, err := net.Dial("tcp", s.Addr().String())
		if err == nil {
			defer conn.Close()
			_, _ = conn.Write([]byte("GET / HTTP/1.0\r\n\r\n"))
			readAll(conn, 20*time.Second)
		}
	}
	go blocker()
	waitFor(func() bool { return s.Stats()["in_flight"] == 1 }, 5*time.Second) // the first is served, so the second waits in the queue
	go blocker()
	waitFor(func() bool { return s.Stats()["queued"] == 1 }, 5*time.Second)
	got := call(t, s, "GET", "/", nil, nil)
	if retry, _ := got.headers.Get("retry-after"); got.status != 503 || string(got.body) != "busy" || retry != "1" {
		t.Fatal(got.status, string(got.body), retry)
	}
}

func TestServerManyConnectionsAtOnceUseNoMoreGoroutinesThanThePool(t *testing.T) {
	release := make(chan struct{})
	before := runtime.NumGoroutine()
	s := serve(t, func(*Request) Response {
		<-release
		return Response{Status: 200}
	}, ServerOptions{Workers: 4, QueueSize: 8})
	defer close(release)
	for i := 0; i < 60; i++ {
		conn := dial(t, s)
		_, _ = conn.Write([]byte("GET / HTTP/1.0\r\n\r\n"))
	}
	waitFor(func() bool { return s.Stats()["overloaded"] == 48 && s.Stats()["pending"] == 0 }, 5*time.Second)
	time.Sleep(100 * time.Millisecond)
	if grown := runtime.NumGoroutine() - before; grown > 4+1+2 { // the workers, the acceptor, and no more
		t.Fatalf("%d more goroutines; %v", grown, s.Stats())
	}
}

func TestServerStopClosesTheConnectionsThatWaitAndFreesThePort(t *testing.T) {
	server, err := NewServer("127.0.0.1", 0, func(*Request) Response {
		time.Sleep(300 * time.Millisecond)
		return Response{Status: 200}
	}, ServerOptions{Workers: 1, QueueSize: 4, Timeout: 2 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	server.Start()
	port := int(server.Addr().Port())
	for i := 0; i < 3; i++ {
		conn := dial(t, server)
		_, _ = conn.Write([]byte("GET / HTTP/1.0\r\n\r\n"))
	}
	idle := dial(t, server) // and one in the table of heads
	_ = idle
	time.Sleep(200 * time.Millisecond)
	started := time.Now()
	server.Stop()
	if time.Since(started) > 5*time.Second {
		t.Fatal(time.Since(started))
	}
	again, err := NewServer("127.0.0.1", port, echo, ServerOptions{}) // the port is free again
	if err != nil {
		t.Fatal(err)
	}
	again.Stop()
}

func TestServerAServerNeverStartedCanBeStoppedAndSoCanOneStoppedTwice(t *testing.T) {
	server, err := NewServer("127.0.0.1", 0, echo, ServerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	server.Stop()
	server.Stop()
	server.Start() // after Stop: does nothing
}

func TestServerANegativePoolOrQueueIsRefused(t *testing.T) {
	for _, opt := range []ServerOptions{{Workers: -1}, {QueueSize: -1}, {MaxPerAddress: -1}, {MaxPending: -1}} {
		if _, err := NewServer("127.0.0.1", 0, echo, opt); err == nil {
			t.Fatal(opt)
		}
	}
}

// --- clients that do not behave (test_httpserve_hardening.py) -----------------------------------------------------------------------

func served(t testing.TB, s *Server) bool {
	return call(t, s, "GET", "/x", nil, nil).status == 200
}

func TestServerConnectionsThatSayNothingDoNotTakeTheWorkers(t *testing.T) {
	// Eight idle connections from one address used to hold the eight workers for the whole head timeout, and a signed request got no
	// answer.
	s := serve(t, okHandler, ServerOptions{Workers: 2, QueueSize: 4, Timeout: 10 * time.Second, HeadTimeout: 5 * time.Second})
	for i := 0; i < 20; i++ { // ten times the workers
		dial(t, s)
	}
	waitFor(func() bool { return s.Stats()["pending"] >= 20 }, 2*time.Second)
	started := time.Now()
	if !served(t, s) || time.Since(started) > time.Second {
		t.Fatal("a request waited for the idle ones", time.Since(started))
	}
	if s.Stats()["pending"] < 20 {
		t.Fatal(s.Stats())
	}
}

func TestServerAnIdleConnectionIsCutOffAtTheHeadTimeoutAndItsPlaceIsFreeAgain(t *testing.T) {
	s := serve(t, okHandler, ServerOptions{Workers: 2, QueueSize: 4, HeadTimeout: 400 * time.Millisecond, MaxPerAddress: 2})
	first, second := dial(t, s), dial(t, s)
	_ = second
	waitFor(func() bool { return s.Stats()["pending"] == 2 }, 2*time.Second)
	third := dial(t, s) // over the share of the address
	if answer := readAll(third, 2*time.Second); statusOf(answer) != 429 {
		t.Fatalf("%q", answer)
	}
	if answer := readAll(first, 2*time.Second); statusOf(answer) != 408 { // the first two run out of time
		t.Fatalf("%q", answer)
	}
	waitFor(func() bool { return s.Stats()["pending"] == 0 }, 2*time.Second)
	if !served(t, s) {
		t.Fatal("the place was not given back")
	}
	if s.Stats()["pending"] != 0 || s.Stats()["refused_per_address"] != 1 {
		t.Fatal(s.Stats())
	}
}

func TestServerOneAddressCannotFillTheTableForTheOthers(t *testing.T) {
	s := serve(t, okHandler, ServerOptions{Workers: 2, QueueSize: 4, MaxPerAddress: 3, MaxPending: 10})
	for i := 0; i < 3; i++ {
		dial(t, s)
	}
	waitFor(func() bool { return s.Stats()["pending"] == 3 }, 2*time.Second)
	if answer := readAll(dial(t, s), 3*time.Second); statusOf(answer) != 429 {
		t.Fatalf("%q", answer)
	}
	if s.Stats()["refused_per_address"] != 1 {
		t.Fatal(s.Stats())
	}
}

func TestServerTheTableOfAllAddressesIsBoundedToo(t *testing.T) {
	s := serve(t, okHandler, ServerOptions{MaxPerAddress: 10, MaxPending: 2})
	dial(t, s)
	dial(t, s)
	waitFor(func() bool { return s.Stats()["pending"] == 2 }, 2*time.Second)
	if answer := readAll(dial(t, s), 3*time.Second); statusOf(answer) != 429 {
		t.Fatalf("%q", answer)
	}
}

func TestServerARequestSentAByteAtATimeIsStillServedIfItFinishesInTime(t *testing.T) {
	s := serve(t, okHandler, ServerOptions{Workers: 1, QueueSize: 2, HeadTimeout: 3 * time.Second})
	conn := dial(t, s)
	for _, b := range []byte("GET /x HTTP/1.0\r\n\r\n") {
		_, _ = conn.Write([]byte{b})
		time.Sleep(10 * time.Millisecond)
	}
	if answer := readAll(conn, 3*time.Second); statusOf(answer) != 200 {
		t.Fatalf("%q", answer)
	}
}

func TestServerAConnectionClosedInTheMiddleOfItsHeadIs400(t *testing.T) {
	var told []string
	var mu sync.Mutex
	s := serve(t, okHandler, ServerOptions{Refusal: func(host string, status int, reason string) error {
		mu.Lock()
		told = append(told, strconv.Itoa(status)+" "+reason)
		mu.Unlock()
		return nil
	}})
	if answer := exchange(t, s, []byte("GET / HTTP/1.0\r\nHost"), true); statusOf(answer) != 400 {
		t.Fatalf("%q", answer)
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(told, []string{"400 the connection closed in the middle of the head"}) {
		t.Fatal(told)
	}
}

// door is a listening socket whose Accept fails a number of times first.
type door struct {
	net.Listener
	mu     sync.Mutex
	errors []error
}

func (d *door) Accept() (net.Conn, error) {
	d.mu.Lock()
	if len(d.errors) > 0 {
		err := d.errors[0]
		d.errors = d.errors[1:]
		d.mu.Unlock()
		return nil, err
	}
	d.mu.Unlock()
	return d.Listener.Accept()
}

func TestServerAnAcceptThatFailsIsCountedAndTriedAgain(t *testing.T) {
	// The goroutine that accepts must not end on an error that will pass, or the node goes on with its port dead.
	wrapListener = func(l net.Listener) net.Listener {
		return &door{Listener: l, errors: []error{syscall.EMFILE, syscall.ENFILE, syscall.ECONNABORTED}}
	}
	defer func() { wrapListener = func(l net.Listener) net.Listener { return l } }()
	s := serve(t, okHandler, ServerOptions{})
	if !waitFor(func() bool { return s.Stats()["accept_errors"] == 3 }, 5*time.Second) || !served(t, s) {
		t.Fatal("the door stayed shut after the failures", s.Stats())
	}
}

func TestServerAClosedListenerEndsTheAcceptor(t *testing.T) {
	before := runtime.NumGoroutine()
	server, err := NewServer("127.0.0.1", 0, okHandler, ServerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	server.Start()
	server.Stop()
	if !waitFor(func() bool { return runtime.NumGoroutine() <= before }, 2*time.Second) {
		t.Fatal(runtime.NumGoroutine(), before)
	}
}

// --- the catch-alls -----------------------------------------------------------------------------------------------------------------

type reported struct {
	mu   sync.Mutex
	seen []string
}

func (r *reported) hook(where string, failure error) {
	r.mu.Lock()
	r.seen = append(r.seen, where)
	r.mu.Unlock()
}

func (r *reported) list() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.seen)
}

func TestServerAnOverloadCallbackThatPanicsDoesNotStopTheServer(t *testing.T) {
	errs := &reported{}
	var calls atomic.Int32
	s := serve(t, okHandler, ServerOptions{MaxPerAddress: 1, OnError: errs.hook, Overload: func() Response {
		calls.Add(1)
		panic("a bug in the callback")
	}})
	idle := dial(t, s)
	waitFor(func() bool { return s.Stats()["pending"] == 1 }, 3*time.Second)
	turnedAway := dial(t, s) // over the share of the address: the callback is called, and panics
	if !waitFor(func() bool { return s.Stats()["io_errors"] == 1 }, 3*time.Second) {
		t.Fatal(s.Stats())
	}
	if answer := readAll(turnedAway, 2*time.Second); len(answer) != 0 { // its connection was closed, not left open for ever
		t.Fatalf("%q", answer)
	}
	_ = idle.Close()
	waitFor(func() bool { return s.Stats()["pending"] == 0 }, 3*time.Second)
	if !served(t, s) {
		t.Fatal("the server stopped serving after the callback panicked")
	}
	if !slices.Equal(errs.list(), []string{"http.io"}) || calls.Load() != 1 {
		t.Fatal(errs.list(), calls.Load())
	}
}

func TestServerARefusalHookThatFailsIsReportedAndAReportingHookThatPanicsChangesNothing(t *testing.T) {
	s := serve(t, okHandler, ServerOptions{
		Refusal: func(string, int, string) error { return errors.New("accounting broke") },
		OnError: func(string, error) { panic("the hook of the hook") },
	})
	if answer := exchange(t, s, []byte("GET / HTTP/2.0\r\n\r\n"), false); statusOf(answer) != 505 {
		t.Fatalf("%q", answer)
	}
	if !served(t, s) || s.Stats()["failed_handlers"] != 1 {
		t.Fatal(s.Stats())
	}
	panicking := serve(t, okHandler, ServerOptions{Refusal: func(string, int, string) error { panic("accounting broke") }})
	if answer := exchange(t, panicking, []byte("GET / HTTP/2.0\r\n\r\n"), false); statusOf(answer) != 505 {
		t.Fatalf("%q", answer)
	}
	if !served(t, panicking) || panicking.Stats()["failed_handlers"] != 1 {
		t.Fatal(panicking.Stats())
	}
}
