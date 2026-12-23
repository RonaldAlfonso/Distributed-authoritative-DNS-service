package adminhttp

// A small HTTP/1.0 server with a fixed pool of workers and a bounded queue (component A4). Port of src/p18/adapters/httpserve.py.
//
// It serves the administrative interface (endpoint.go). The wire format is package admin (httpwire.go, pure); this file does the
// sockets, the goroutines and the clocks, and nothing else: it knows nothing of zones, keys or operations. Not net/http, whose server
// makes a goroutine for each request and has no bounded queue.
//
// Backpressure is the design. A connection whose head has arrived whole is put in a queue of QueueSize places, and Workers goroutines
// take them one by one. When the queue is full the connection gets Overload() (a 429 by default) at once and is closed, so the load on
// whatever is behind the handler is at most Workers requests at a time and the wait of the others is bounded. In Python a thread for
// each request let sixteen writers starve the loop of the node, which then lost its leadership (experiment EXP-6).
//
// A connection that sends nothing costs a place in a table, never a worker. Python reads the heads on one thread with a selector; here
// each connection that has not sent its whole head has a goroutine of its own that only reads it, which is the same thing in Go: it holds
// no worker, and the table bounds how many there are. It holds at most MaxPending connections, of which one address may have
// MaxPerAddress: a connection beyond either gets 429 at once. Connections that say nothing, or a byte at a time, wait in the table until
// the head timeout cuts them off, and the workers serve whoever has a request.
//
// Time is bounded everywhere. The head must arrive whole within the head timeout counted from the connection, not from each read (a
// client that sends a byte at a time is cut off the same), and the body within Timeout, counted from the first read of it. A head over
// the limits of package admin is answered with the status that says why, and the connection closes; so does a handler that panics (500).
//
// Nothing ends a goroutine, and nothing is lost. The goroutines catch every panic, count it (failed_handlers for a handler or a worker,
// io_errors for the reading of heads) and pass it to OnError(where, failure), so the counter says how many and the hook says what.

import (
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"strconv"
	"sync"
	"time"

	"p18/internal/admin"
)

const (
	Workers       = 8
	QueueSize     = 32
	Timeout       = 10 * time.Second
	HeadTimeout   = 5 * time.Second // a client that means to send a request sends its head at once; this is how long it may take
	MaxPending    = 256             // connections that have not finished their head, all addresses together
	MaxPerAddress = 32              // and of one address

	acceptFirstWait   = 50 * time.Millisecond // first and longest wait after an accept that failed
	acceptLongestWait = time.Second
	lingerFor         = 250 * time.Millisecond // how long a connection answered without reading all of it may go on sending before it is closed
	lingerBytes       = 1 << 20
	sendTimeout       = 10 * time.Second
	turnAwayTimeout   = 200 * time.Millisecond
	stopWait          = 2 * time.Second
)

// Response is what a handler answers: the status, the headers (name and value) and the body.
type Response struct {
	Status  int
	Headers [][2]string
	Body    []byte
}

// Body is the body of a request, read on demand from what came with the head and then from the connection. Only the handler decides
// whether to read it, so a body that is refused as too large is never read. If the client asked Expect: 100-continue it is told to go on
// at the first read, and not before.
type Body struct {
	conn    net.Conn // nil for a body that is all in buffer (a test's)
	buffer  []byte
	timeout time.Duration
	expect  bool
	unread  int64 // bytes the head promised that the handler has not asked for
}

// Read is the next count bytes of the body, or fewer if the peer closed or the time ran out.
func (b *Body) Read(count int) []byte {
	if count < 0 {
		panic("read(n): a body is read for the length that Content-Length says")
	}
	if b.expect && b.conn != nil {
		b.expect = false
		_ = b.conn.SetWriteDeadline(time.Now().Add(b.timeout))
		if _, err := b.conn.Write([]byte("HTTP/1.1 100 Continue\r\n\r\n")); err != nil {
			return nil
		}
	}
	deadline := time.Now().Add(b.timeout)
	chunk := make([]byte, 65536)
	for b.conn != nil && len(b.buffer) < count && time.Now().Before(deadline) {
		_ = b.conn.SetReadDeadline(deadline)
		n, err := b.conn.Read(chunk[:min(len(chunk), count-len(b.buffer))])
		b.buffer = append(b.buffer, chunk[:n]...)
		if err != nil || n == 0 { // the time is up, the peer closed, or it reset
			break
		}
	}
	take := min(count, len(b.buffer))
	data := b.buffer[:take:take]
	b.buffer = b.buffer[take:]
	b.unread = max(0, b.unread-int64(take))
	return data
}

// Request is what the handler is given: the method, the target as sent (still percent-encoded) and the version; the headers; the address
// of the peer; and the body.
type Request struct {
	Method, Path, Version string
	Headers               admin.Headers
	Remote                netip.AddrPort
	Body                  *Body
}

// Host is the address of the peer as text, as Python's client_address[0] gives it.
func (r *Request) Host() string { return r.Remote.Addr().String() }

// Handler answers one request. A handler that panics is answered 500 and counted.
type Handler func(*Request) Response

// ServerOptions are the limits and the callbacks of a server. A zero number means the default above; a negative one is refused.
type ServerOptions struct {
	Workers, QueueSize, MaxPerAddress, MaxPending int
	Timeout, HeadTimeout                          time.Duration // HeadTimeout 0 means the smaller of Timeout and HeadTimeout above
	// Overload is the answer to a connection that finds the queue full or its address over its share (default: 429, too many requests).
	Overload func() Response
	// Refusal is told of every request the server itself refuses, before the handler sees it: a head that is malformed, too long or
	// late, and a connection turned away. The handler never sees these, so this is how the owner can account for them. An error it
	// returns (an audit record that could not be written) is counted as a failed handler and reported as http.refusal.
	Refusal func(host string, status int, reason string) error
	// OnError is called for every panic a catch-all of the server caught: http.handler, http.worker, http.refusal and http.io. It is
	// called on the goroutine that caught it and must not block; one that panics is ignored.
	OnError func(where string, failure error)
}

type queued struct {
	conn       net.Conn
	remote     netip.AddrPort
	head, rest []byte
	problem    *admin.Problem
}

// Server is the HTTP server. Make it with NewServer, then Start and Stop.
type Server struct {
	handler  Handler
	opt      ServerOptions
	listener net.Listener
	queue    chan *queued
	stopping chan struct{}

	mu      sync.Mutex
	counts  map[string]int64
	pending map[net.Conn]string // connections reading their head, and the host of each
	perHost map[string]int
	stopped bool
	started bool

	stopOnce sync.Once
	done     sync.WaitGroup // the acceptor and the workers
	readers  sync.WaitGroup // the goroutines that read a head
}

// wrapListener lets a test put something between the server and its listening socket (an accept that fails, for example).
var wrapListener = func(l net.Listener) net.Listener { return l }

// NewServer binds the port and makes the server; it serves once Start is called.
func NewServer(host string, port int, handler Handler, opt ServerOptions) (*Server, error) {
	if opt.Workers < 0 || opt.QueueSize < 0 || opt.MaxPerAddress < 0 || opt.MaxPending < 0 {
		return nil, errors.New("workers, queue_size, max_per_address and max_pending are at least 1")
	}
	opt.Workers = orDefault(opt.Workers, Workers)
	opt.QueueSize = orDefault(opt.QueueSize, QueueSize)
	opt.MaxPerAddress = orDefault(opt.MaxPerAddress, MaxPerAddress)
	opt.MaxPending = orDefault(opt.MaxPending, MaxPending)
	if opt.Timeout <= 0 {
		opt.Timeout = Timeout
	}
	if opt.HeadTimeout <= 0 {
		opt.HeadTimeout = min(opt.Timeout, HeadTimeout)
	}
	if opt.Overload == nil {
		opt.Overload = func() Response {
			return Response{429, [][2]string{{"Content-Type", "application/json"}}, []byte("{\"error\": \"too many requests\"}\n")}
		}
	}
	listener, err := net.Listen("tcp", net.JoinHostPort(host, strconv.Itoa(port)))
	if err != nil {
		return nil, err
	}
	return &Server{
		handler: handler, opt: opt, listener: wrapListener(listener), queue: make(chan *queued, opt.QueueSize), stopping: make(chan struct{}),
		counts: map[string]int64{"served": 0, "overloaded": 0, "refused": 0, "timeouts": 0, "failed_handlers": 0, "in_flight": 0,
			"refused_per_address": 0, "accept_errors": 0, "pending": 0, "io_errors": 0},
		pending: map[net.Conn]string{}, perHost: map[string]int{},
	}, nil
}

func orDefault(value, fallback int) int {
	if value == 0 {
		return fallback
	}
	return value
}

// Addr is the address the server listens on.
func (s *Server) Addr() netip.AddrPort {
	return s.listener.Addr().(*net.TCPAddr).AddrPort()
}

// Start starts the workers and the acceptor.
func (s *Server) Start() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started || s.stopped {
		return
	}
	s.started = true
	s.done.Add(s.opt.Workers + 1)
	for i := 0; i < s.opt.Workers; i++ {
		go s.work()
	}
	go s.accept()
}

// Stop stops serving and releases the port. Safe on a server that was never started, and more than once. Connections that wait in the
// queue or in the table are closed, not left to the workers; a worker in the middle of a request is waited for up to two seconds.
func (s *Server) Stop() {
	s.stopOnce.Do(func() {
		close(s.stopping)
		_ = s.listener.Close()
		s.mu.Lock()
		s.stopped = true
		for conn := range s.pending {
			_ = conn.Close()
		}
		s.mu.Unlock()
		for drained := false; !drained; {
			select {
			case waiting := <-s.queue:
				_ = waiting.conn.Close()
			default:
				drained = true
			}
		}
		finished := make(chan struct{})
		go func() {
			s.done.Wait()
			s.readers.Wait()
			close(finished)
		}()
		select {
		case <-finished:
		case <-time.After(stopWait):
		}
	})
}

// Stats are the counters since start: served and refused (a request that could not be read or was not valid HTTP), overloaded (the queue
// was full), timeouts, failed_handlers, refused_per_address, accept_errors and io_errors; and now: in_flight (workers busy), pending
// (connections reading their head) and queued.
func (s *Server) Stats() map[string]int64 {
	s.mu.Lock()
	out := make(map[string]int64, len(s.counts)+1)
	for k, v := range s.counts {
		out[k] = v
	}
	s.mu.Unlock()
	out["queued"] = int64(len(s.queue))
	return out
}

func (s *Server) count(name string, amount int64) {
	s.mu.Lock()
	s.counts[name] += amount
	s.mu.Unlock()
}

// report tells OnError of a failure. Never panics: the hook is somebody else's code, and this runs inside a handler of a failure.
func (s *Server) report(where string, failure error) {
	if s.opt.OnError == nil {
		return
	}
	defer func() { _ = recover() }()
	s.opt.OnError(where, failure)
}

// panicError is what a recovered panic was, as an error.
func panicError(value any) error {
	if err, ok := value.(error); ok {
		return err
	}
	return fmt.Errorf("%v", value)
}

// --- accepting --------------------------------------------------------------------------------------------------------------------------

// accept takes the connections that come to the door until the server stops. An accept that fails for a reason that will pass (no file
// descriptors left, a connection reset before it was taken) is counted and tried again after a wait: this is the only door of the
// interface, and a goroutine that ended on the first error would leave the node running with its port dead.
func (s *Server) accept() {
	defer s.done.Done()
	failures := 0
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			if s.isStopping() || errors.Is(err, net.ErrClosed) {
				return
			}
			s.count("accept_errors", 1)
			wait := min(acceptLongestWait, acceptFirstWait<<min(failures, 8))
			failures++
			select {
			case <-s.stopping:
				return
			case <-time.After(wait):
			}
			continue
		}
		failures = 0
		s.admit(conn)
	}
}

func (s *Server) isStopping() bool {
	select {
	case <-s.stopping:
		return true
	default:
		return false
	}
}

func remoteOf(conn net.Conn) netip.AddrPort {
	if addr, ok := conn.RemoteAddr().(*net.TCPAddr); ok {
		return addr.AddrPort()
	}
	return netip.AddrPort{}
}

// admit puts a new connection in the table and starts reading its head, or turns it away when the table or the share of its address is
// full.
func (s *Server) admit(conn net.Conn) {
	remote := remoteOf(conn)
	host := remote.Addr().String()
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		_ = conn.Close()
		return
	}
	if len(s.pending) >= s.opt.MaxPending || s.perHost[host] >= s.opt.MaxPerAddress {
		s.mu.Unlock()
		s.turnAway(conn, host, "refused_per_address", "too many connections waiting to send a request")
		return
	}
	s.pending[conn] = host
	s.perHost[host]++
	s.counts["pending"] = int64(len(s.pending))
	s.readers.Add(1)
	s.mu.Unlock()
	go s.readHead(conn, remote, time.Now())
}

// leave takes a connection out of the table.
func (s *Server) leave(conn net.Conn) {
	s.mu.Lock()
	defer s.mu.Unlock()
	host, ok := s.pending[conn]
	if !ok {
		return
	}
	delete(s.pending, conn)
	if s.perHost[host] <= 1 {
		delete(s.perHost, host)
	} else {
		s.perHost[host]--
	}
	s.counts["pending"] = int64(len(s.pending))
}

// toldOf tells the owner of a refusal. Accounting must never stop the server: a hook that panics is counted and reported.
func (s *Server) toldOf(host string, status int, reason string) {
	if s.opt.Refusal == nil {
		return
	}
	defer func() {
		if r := recover(); r != nil {
			s.count("failed_handlers", 1)
			s.report("http.refusal", panicError(r))
		}
	}()
	if err := s.opt.Refusal(host, status, reason); err != nil {
		s.count("failed_handlers", 1)
		s.report("http.refusal", err)
	}
}

// turnAway answers 429 (or what the owner asked for) at once and closes, without waiting for the peer. If the callback of the owner
// panics the connection is still closed, and the panic is counted as one of the reading of heads, as Python counts it.
func (s *Server) turnAway(conn net.Conn, host, counter, reason string) {
	s.count(counter, 1)
	defer func() {
		_ = conn.Close()
		if r := recover(); r != nil {
			s.count("io_errors", 1)
			s.report("http.io", panicError(r))
		}
	}()
	s.toldOf(host, 429, reason)
	response := s.opt.Overload()
	_ = conn.SetWriteDeadline(time.Now().Add(turnAwayTimeout))
	_, _ = conn.Write(admin.EncodeResponse(response.Status, response.Headers, response.Body))
}

func isTimeout(err error) bool {
	var netErr net.Error
	return errors.Is(err, os.ErrDeadlineExceeded) || errors.As(err, &netErr) && netErr.Timeout()
}

// readHead reads the head of one connection until it is whole, too long or late, or the peer closes.
func (s *Server) readHead(conn net.Conn, remote netip.AddrPort, accepted time.Time) {
	defer s.readers.Done()
	defer func() {
		if r := recover(); r != nil {
			s.count("io_errors", 1)
			s.report("http.io", panicError(r))
			s.leave(conn)
			_ = conn.Close()
		}
	}()
	_ = conn.SetReadDeadline(accepted.Add(s.opt.HeadTimeout))
	var buffer []byte
	chunk := make([]byte, 4096)
	for {
		n, err := conn.Read(chunk)
		if n > 0 {
			buffer = append(buffer, chunk[:n]...)
			if end := admin.FindHeadEnd(buffer); end >= 0 {
				s.leave(conn)
				s.handOver(&queued{conn, remote, buffer[:end:end], buffer[end:], nil})
				return
			}
			if len(buffer) > admin.MaxHead {
				s.leave(conn)
				s.handOver(&queued{conn, remote, nil, nil, &admin.Problem{Status: 431, Reason: "the head is too long"}})
				return
			}
		}
		if err == nil {
			continue
		}
		s.leave(conn)
		switch {
		case isTimeout(err) && !s.isStopping(): // the head did not come in time: one answer, and the place is free
			s.count("timeouts", 1)
			s.handOver(&queued{conn, remote, nil, nil, &admin.Problem{Status: 408, Reason: "the head did not arrive in time"}})
		case errors.Is(err, io.EOF) && len(buffer) > 0: // the peer closed in the middle of a head: a bad one
			s.handOver(&queued{conn, remote, nil, nil, &admin.Problem{Status: 400, Reason: "the connection closed in the middle of the head"}})
		default: // closed before sending anything, reset, or closed by Stop
			_ = conn.Close()
		}
		return
	}
}

// handOver gives a connection to the workers: its head, or what is wrong with it. A full queue gets 429 at once.
func (s *Server) handOver(item *queued) {
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		_ = item.conn.Close()
		return
	}
	select {
	case s.queue <- item:
		s.mu.Unlock()
	default:
		s.mu.Unlock()
		s.turnAway(item.conn, item.remote.Addr().String(), "overloaded", "the queue is full")
	}
}

// --- a connection ---------------------------------------------------------------------------------------------------------------------

func (s *Server) work() {
	defer s.done.Done()
	for {
		select {
		case <-s.stopping:
			return
		case item := <-s.queue:
			if s.isStopping() {
				_ = item.conn.Close()
				return
			}
			s.serve(item)
		}
	}
}

func (s *Server) serve(item *queued) {
	s.count("in_flight", 1)
	defer func() {
		if r := recover(); r != nil { // a bug here must not end a worker: the pool would shrink with each one
			s.count("failed_handlers", 1)
			s.report("http.worker", panicError(r))
		}
		_ = item.conn.Close()
		s.count("in_flight", -1)
	}()
	s.connection(item)
}

func errorBody(status int, text string) []byte {
	body := append(encodePy(map[string]any{"error": text}, styleSpaced), '\n')
	return admin.EncodeResponse(status, [][2]string{{"Content-Type", "application/json"}}, body)
}

// connection serves one connection: answers what is wrong with its head, or hands its request to the handler.
func (s *Server) connection(item *queued) {
	conn, host := item.conn, item.remote.Addr().String()
	problem := item.problem
	var head *admin.RequestHead
	if problem == nil {
		head, problem = admin.ParseRequestHead(item.head)
	}
	if problem != nil {
		s.count("refused", 1)
		s.toldOf(host, problem.Status, problem.Reason)
		send(conn, errorBody(problem.Status, problem.Reason))
		if problem.Status != 408 { // a peer that stopped sending has nothing to swallow
			linger(conn)
		}
		return
	}
	declared, _ := head.ContentLength()
	_, expect := head.Headers.Get("Expect")
	body := &Body{conn: conn, buffer: item.rest, timeout: s.opt.Timeout, expect: expect, unread: declared - int64(len(item.rest))}
	request := &Request{Method: head.Method, Path: head.Target, Version: head.Version, Headers: head.Headers, Remote: item.remote, Body: body}
	response, failure := s.call(request)
	if failure != nil {
		s.count("failed_handlers", 1)
		s.report("http.handler", failure)
		send(conn, errorBody(500, "internal error"))
		linger(conn)
		return
	}
	s.count("served", 1)
	send(conn, admin.EncodeResponse(response.Status, response.Headers, response.Body))
	if body.unread > 0 { // answered before the whole body was read (too large, not authorized...)
		linger(conn)
	}
}

func (s *Server) call(request *Request) (response Response, failure error) {
	defer func() {
		if r := recover(); r != nil {
			failure = panicError(r)
		}
	}()
	return s.handler(request), nil
}

func send(conn net.Conn, data []byte) {
	_ = conn.SetWriteDeadline(time.Now().Add(sendTimeout))
	_, _ = conn.Write(data)
}

// linger closes the sending side and swallows what the peer is still sending, for a moment. A connection closed with unread bytes in it
// makes the system reset it, and the reset can destroy the answer before the peer reads it (a 431 or a 413 would then arrive as an
// error).
func linger(conn net.Conn) {
	if closer, ok := conn.(interface{ CloseWrite() error }); ok {
		if closer.CloseWrite() != nil {
			return
		}
	}
	deadline := time.Now().Add(lingerFor)
	chunk := make([]byte, 65536)
	for taken := 0; taken < lingerBytes; {
		_ = conn.SetReadDeadline(deadline)
		n, err := conn.Read(chunk)
		taken += n
		if err != nil {
			return
		}
	}
}
