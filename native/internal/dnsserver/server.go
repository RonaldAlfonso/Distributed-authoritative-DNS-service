package dnsserver

// The DNS server: UDP and TCP around the pure resolver. Port of src/p18/adapters/dns_frontend.py.
//
// Rules (docs/architecture/architecture.md section 6, requirements R3.1, R3.11, R3.12):
//
//   - UDP: one goroutine reads datagrams and puts them in a bounded queue. A pool of workers takes them, calls resolver.Resolve and
//     sends the answer from the address the query was sent to, to the source address of the query. Resolve is pure CPU work, and here
//     the workers run in parallel (in Python they contended for the interpreter lock, so it ran one), so the default is one worker per
//     CPU. When the queue is full the reader answers REFUSED at once instead of waiting, so a flood never blocks the reader or grows
//     memory.
//   - TCP: an acceptor and one goroutine per connection, at most MaxTCP (150) at once and at most MaxTCPPerAddress (16) of one address (of one /64 for IPv6);
//     further connections are closed at once (counted tcp_rejected and tcp_refused_per_address). Each message has a two-octet length.
//     A connection that has not sent its first byte within TCPFirstByte (2 s: a resolver sends at once), that stays idle, or that takes
//     longer than TCPIdle to deliver one message, is closed. A slow TCP client never delays UDP service.
//   - Nothing ends the service. An accept or a receive that fails (no descriptors left) is counted (accept_errors, recv_errors) and tried
//     again after a wait that doubles up to a second; a panic while answering is counted (internal_errors), passed to OnError and
//     answered with SERVFAIL, so the client does not wait for a reply that will never come.
//   - The query path takes the view from the view source and the time from the clock, and shares nothing else with the node (no lock,
//     AD4).
//
// Reply source (R3.11). A socket bound to one address replies from it. A socket bound to every address asks the kernel for the packet
// information of each datagram (IP_PKTINFO, IPV6_RECVPKTINFO) and sets it as the source of the reply, because otherwise the kernel picks
// the source address and on a host with several addresses it may differ from the one the query was sent to. Linux has those options
// (pktinfo_linux.go); elsewhere a wildcard socket falls back to a plain reply and Pktinfo is false.
//
// One difference from Python, from the language: a goroutine cannot fail to start, so there is no thread_start_errors.

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"p18/internal/node"
	"p18/internal/resolver"
)

const (
	UDPBuffer        = 4096 // a query is far smaller; EDNS clients rarely announce more
	QueueSize        = 1024
	MaxTCP           = 150             // connections served at once, all addresses together (the tcp-clients of BIND)
	MaxTCPPerAddress = 16              // of one address, or of one IPv6 /64: what one host, or one NAT, may hold
	TCPFirstByte     = 2 * time.Second // a resolver that opens a connection sends its query at once
	TCPIdle          = 10 * time.Second

	backoffFirst   = 50 * time.Millisecond // the first wait after an accept or a receive that failed
	backoffLongest = time.Second
	stopWait       = 2 * time.Second // how long Stop waits for the goroutines, as Python joins its threads
	rcodeServFail  = 2
)

// Options are the limits and hooks of a server. A zero field takes its default.
type Options struct {
	UDPWorkers       int // goroutines that answer datagrams; default one per CPU
	QueueSize        int // datagrams waiting for a worker; default QueueSize
	MaxTCP           int
	MaxTCPPerAddress int
	TCPFirstByte     time.Duration
	TCPIdle          time.Duration
	// Clock is the node's clock in monotonic milliseconds, the one its views are written in. Default MonotonicMs.
	Clock func() float64
	// Paused is true while the node is stopped for a test: then it answers nothing.
	Paused func() bool
	// OnError is told of every failure a goroutine caught, with where: dns.resolve_udp, dns.resolve_tcp, dns.udp_reader, dns.udp_worker,
	// dns.tcp_acceptor or dns.tcp_connection. A hook that panics changes nothing.
	OnError func(where string, failure error)
}

var processStart = time.Now()

// MonotonicMs is milliseconds of a monotonic clock since the process started.
func MonotonicMs() float64 { return float64(time.Since(processStart).Milliseconds()) }

// udpConn is what the server uses of a UDP socket; *net.UDPConn has it, and a test can wrap it.
type udpConn interface {
	ReadMsgUDPAddrPort(b, oob []byte) (n, oobn, flags int, addr netip.AddrPort, err error)
	WriteMsgUDPAddrPort(b, oob []byte, addr netip.AddrPort) (n, oobn int, err error)
	LocalAddr() net.Addr
	Close() error
}

// datagram is a query waiting for a worker, with the control message that makes its reply leave from the queried address (or nil).
type datagram struct {
	data   []byte
	addr   netip.AddrPort
	source []byte
}

// Server serves one node's view over UDP and TCP on the same port.
type Server struct {
	host       string
	port       int
	viewSource func() *node.View
	opts       Options

	udp     udpConn
	tcp     net.Listener
	v6      bool
	pktinfo bool
	addr    netip.AddrPort
	queue   chan datagram
	stop    chan struct{}
	stopped sync.Once
	wg      sync.WaitGroup

	// The counters of every query are atomic, so the workers do not wait for one another to count; the rest are in counts, under mu.
	hot     [len(hotKeys)]atomic.Int64
	byRcode [16]atomic.Int64 // the answers by the low four bits of RCODE

	mu         sync.Mutex
	counts     map[string]int64
	perAddress map[string]int // open TCP connections by address
	open       int            // open TCP connections, all addresses
	conns      map[net.Conn]struct{}

	// Test hooks: wrap the sockets before the goroutines start.
	wrapUDP func(udpConn) udpConn
	wrapTCP func(net.Listener) net.Listener
}

// New makes a server for host and port (0 for any free port). viewSource gives the view to answer from; it is called for every query.
func New(host string, port int, viewSource func() *node.View, opts Options) *Server {
	if opts.UDPWorkers <= 0 {
		opts.UDPWorkers = runtime.GOMAXPROCS(0)
	}
	if opts.QueueSize <= 0 {
		opts.QueueSize = QueueSize
	}
	if opts.MaxTCP <= 0 {
		opts.MaxTCP = MaxTCP
	}
	if opts.MaxTCPPerAddress <= 0 {
		opts.MaxTCPPerAddress = MaxTCPPerAddress
	}
	if opts.TCPFirstByte <= 0 {
		opts.TCPFirstByte = TCPFirstByte
	}
	if opts.TCPIdle <= 0 {
		opts.TCPIdle = TCPIdle
	}
	if opts.Clock == nil {
		opts.Clock = MonotonicMs
	}
	return &Server{
		host: host, port: port, viewSource: viewSource, opts: opts,
		queue: make(chan datagram, opts.QueueSize), stop: make(chan struct{}),
		counts: map[string]int64{}, perAddress: map[string]int{}, conns: map[net.Conn]struct{}{},
	}
}

func isWildcard(host string) bool { return host == "" || host == "0.0.0.0" || host == "::" }

// networks are the UDP and TCP networks of a host: IPv6 for a host with a colon, both families for "::" (as a Python socket of family
// AF_INET6 on Linux), IPv4 otherwise.
func networks(host string) (udp, tcp string, v6 bool) {
	switch {
	case host == "::":
		return "udp", "tcp", true
	case strings.Contains(host, ":"):
		return "udp6", "tcp6", true
	}
	return "udp4", "tcp4", false
}

// Start binds UDP and TCP on the same port and starts serving. With port 0 the port is the one the kernel gives UDP, tried again on
// another one if TCP cannot have it.
func (s *Server) Start() error {
	udpNet, tcpNet, v6 := networks(s.host)
	s.v6 = v6
	var udp *net.UDPConn
	var tcp net.Listener
	for attempt := 0; ; attempt++ {
		packet, err := net.ListenPacket(udpNet, net.JoinHostPort(s.host, strconv.Itoa(s.port)))
		if err != nil {
			return err
		}
		udp = packet.(*net.UDPConn)
		port := udp.LocalAddr().(*net.UDPAddr).Port
		tcp, err = net.Listen(tcpNet, net.JoinHostPort(s.host, strconv.Itoa(port)))
		if err == nil {
			break
		}
		udp.Close()
		if s.port != 0 || attempt == 9 {
			return err
		}
	}
	if isWildcard(s.host) {
		s.pktinfo = enablePktinfo(udp, v6)
	}
	s.addr = udp.LocalAddr().(*net.UDPAddr).AddrPort()
	s.udp, s.tcp = udp, tcp
	if s.wrapUDP != nil {
		s.udp = s.wrapUDP(s.udp)
	}
	if s.wrapTCP != nil {
		s.tcp = s.wrapTCP(s.tcp)
	}
	s.spawn(s.udpReader)
	for range s.opts.UDPWorkers {
		s.spawn(s.udpWorker)
	}
	s.spawn(s.tcpAcceptor)
	return nil
}

// Addr is the address and port the server is bound to, once started.
func (s *Server) Addr() netip.AddrPort { return s.addr }

// Pktinfo is true when replies on a wildcard socket carry the queried address as their source.
func (s *Server) Pktinfo() bool { return s.pktinfo }

// Stop closes the sockets and the connections and waits, for a while, for the goroutines to end. A worker held by a view source that
// never returns is left behind after stopWait, as Python leaves a thread its join gave up on.
func (s *Server) Stop() {
	s.stopped.Do(func() {
		close(s.stop)
		if s.udp != nil {
			s.udp.Close()
		}
		if s.tcp != nil {
			s.tcp.Close()
		}
		s.mu.Lock()
		for conn := range s.conns {
			conn.Close()
		}
		s.mu.Unlock()
		done := make(chan struct{})
		go func() {
			s.wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(stopWait):
		}
	})
}

// QueueLength is the datagrams waiting for a worker now (at most Options.QueueSize).
func (s *Server) QueueLength() int { return len(s.queue) }

// Stats are the counters since start, by name, and "rcodes": the answers by the low four bits of RCODE, keyed by the code as text (the
// JSON form of the Python dict). aa_answers counts the answers that had the AA flag.
func (s *Server) Stats() map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[string]any{}
	for key, value := range s.counts {
		out[key] = value
	}
	for i, key := range hotKeys { // only what was counted, as before: a counter that never moved is not shown
		if value := s.hot[i].Load(); value != 0 {
			out[key] = value
		}
	}
	rcodes := map[string]any{}
	for code := range s.byRcode {
		if value := s.byRcode[code].Load(); value != 0 {
			rcodes[strconv.Itoa(code)] = value
		}
	}
	out["rcodes"] = rcodes
	return out
}

// Servfail is a header-only SERVFAIL for a query the node failed to answer: the id of the query, QR set, the opcode and RD of the query
// when it has them, RCODE 2. Nil for a datagram too short to hold an id, and for one that is itself a response (answering those makes
// loops).
func Servfail(query []byte) []byte {
	if len(query) < 2 || len(query) > 2 && query[2]&0x80 != 0 {
		return nil
	}
	var flags uint16
	if len(query) >= 4 {
		flags = binary.BigEndian.Uint16(query[2:4])
	}
	out := make([]byte, 12)
	copy(out, query[:2])
	binary.BigEndian.PutUint16(out[2:], 0x8000|(flags>>11&0xF)<<11|(flags>>8&1)<<8|rcodeServFail)
	return out
}

// --- helpers ----------------------------------------------------------------------------------------------------------------------------

func (s *Server) spawn(run func()) {
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		run()
	}()
}

func (s *Server) stopping() bool {
	select {
	case <-s.stop:
		return true
	default:
		return false
	}
}

// hotKeys are the counters on the path of every query.
var hotKeys = [...]string{"udp_received", "udp_sent", "tcp_queries", "aa_answers"}

const aaAnswers = 3 // the place of "aa_answers" in hotKeys

func hotIndex(key string) int {
	for i, name := range hotKeys {
		if name == key {
			return i
		}
	}
	return -1
}

func (s *Server) count(key string) {
	if i := hotIndex(key); i >= 0 {
		s.hot[i].Add(1)
		return
	}
	s.mu.Lock()
	s.counts[key]++
	s.mu.Unlock()
}

// countReply counts an answer by its RCODE, and as answered with authority when it has AA (R10.1: the share of those over the sum of
// the rcodes).
func (s *Server) countReply(reply []byte) {
	s.byRcode[reply[3]&0xF].Add(1)
	if len(reply) > 2 && reply[2]&0x04 != 0 {
		s.hot[aaAnswers].Add(1)
	}
}

// report tells OnError of a failure. It never panics: the hook is somebody else's code, and this runs inside a handler of a failure.
func (s *Server) report(where string, failure error) {
	if s.opts.OnError == nil {
		return
	}
	defer func() { _ = recover() }()
	s.opts.OnError(where, failure)
}

// closedSocket is true for the errors of a socket that was closed: net.ErrClosed for one this server closed, and the codes the kernel
// gives for a descriptor that is no longer a socket (as _CLOSED in Python). They end the reader and the acceptor; any other error is tried
// again.
func closedSocket(err error) bool {
	return errors.Is(err, net.ErrClosed) || errors.Is(err, syscall.EBADF) || errors.Is(err, syscall.ENOTSOCK) || errors.Is(err, syscall.EINVAL)
}

func panicError(value any) error {
	if err, ok := value.(error); ok {
		return err
	}
	return fmt.Errorf("%v", value)
}

// guarded runs fn and turns a panic into a report, so that one bad datagram or connection never ends the goroutine that serves the
// others.
func (s *Server) guarded(where string, fn func()) {
	defer func() {
		if value := recover(); value != nil {
			s.report(where, panicError(value))
		}
	}()
	fn()
}

// wait is the pause after the failures-th failure in a row: 50 ms, then twice as long each time, up to a second.
func (s *Server) wait(failures int) {
	delay := min(backoffLongest, backoffFirst<<min(failures, 8))
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-s.stop:
	case <-timer.C:
	}
}

// answer resolves one query. A panic of the view source or the resolver is answered with SERVFAIL.
func (s *Server) answer(query []byte, udp bool) (reply []byte) {
	if s.opts.Paused != nil && s.opts.Paused() {
		s.count("paused_drops")
		return nil
	}
	where := "dns.resolve_tcp"
	if udp {
		where = "dns.resolve_udp"
	}
	func() {
		defer func() {
			if value := recover(); value != nil {
				s.count("internal_errors")
				s.report(where, panicError(value))
				reply = Servfail(query) // the client is told, and does not wait for an answer that is not coming
			}
		}()
		reply = resolver.Resolve(s.viewSource(), s.opts.Clock(), query, udp)
	}()
	if reply != nil {
		s.countReply(reply)
	}
	return reply
}

// --- UDP --------------------------------------------------------------------------------------------------------------------------------

func (s *Server) udpReader() {
	buf := make([]byte, UDPBuffer)
	var oob []byte
	if s.pktinfo {
		oob = make([]byte, oobSize)
	}
	failures := 0
	for {
		n, oobn, _, addr, err := s.udp.ReadMsgUDPAddrPort(buf, oob)
		if err != nil {
			if s.stopping() || closedSocket(err) {
				return
			}
			s.count("recv_errors")
			s.report("dns.udp_reader", err)
			s.wait(failures) // a receive that fails at once (no descriptors left) must not spin the goroutine
			failures++
			continue
		}
		failures = 0
		s.guarded("dns.udp_reader", func() {
			s.count("udp_received")
			d := datagram{data: append([]byte(nil), buf[:n]...), addr: addr}
			if s.pktinfo {
				d.source = replySource(oob[:oobn], s.v6)
			}
			select {
			case s.queue <- d:
			default:
				s.count("udp_queue_full")
				if reply := resolver.Refused(d.data); reply != nil {
					s.countReply(reply) // an answer like any other: R10.1 counts the queries by RCODE
					s.send(reply, d.addr, d.source)
				}
			}
		})
	}
}

func (s *Server) udpWorker() {
	for {
		select {
		case <-s.stop:
			return
		case d := <-s.queue:
			s.guarded("dns.udp_worker", func() {
				if reply := s.answer(d.data, true); reply != nil {
					s.send(reply, d.addr, d.source)
				}
			})
		}
	}
}

func (s *Server) send(reply []byte, addr netip.AddrPort, source []byte) {
	if _, _, err := s.udp.WriteMsgUDPAddrPort(reply, source, addr); err != nil {
		s.count("send_errors")
		return
	}
	s.count("udp_sent")
}

// --- TCP --------------------------------------------------------------------------------------------------------------------------------

func (s *Server) tcpAcceptor() {
	failures := 0
	for {
		conn, err := s.tcp.Accept()
		if err != nil {
			if s.stopping() || closedSocket(err) {
				return
			}
			s.count("accept_errors")
			s.report("dns.tcp_acceptor", err)
			s.wait(failures) // an accept that fails at once (no descriptors left) must not spin the goroutine
			failures++
			continue
		}
		failures = 0
		s.guarded("dns.tcp_acceptor", func() { s.admit(conn) })
	}
}

// peerHost is the address of the other end of a connection, the key of its share.
func peerHost(conn net.Conn) string {
	if addr, ok := conn.RemoteAddr().(*net.TCPAddr); ok {
		return addr.AddrPort().Addr().Unmap().String()
	}
	return conn.RemoteAddr().String()
}

// addressKey is what shares a quota of TCP connections: an IPv4 address, or the /64 of an IPv6 address, since one host or one site gets a
// whole /64 and could otherwise open MaxTCPPerAddress connections from each of its addresses.
func addressKey(host string) string {
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return host
	}
	addr = addr.Unmap()
	if addr.Is4() {
		return addr.String()
	}
	prefix, err := addr.WithZone("").Prefix(64)
	if err != nil {
		return host
	}
	return prefix.String()
}

// admit gives the connection a goroutine, or closes it at once if the node has no room for it: too many connections of its address, or
// too many in all.
func (s *Server) admit(conn net.Conn) {
	host := addressKey(peerHost(conn))
	s.mu.Lock()
	switch {
	case s.stopping():
		s.mu.Unlock()
		conn.Close()
		return
	case s.perAddress[host] >= s.opts.MaxTCPPerAddress:
		s.counts["tcp_refused_per_address"]++
		s.mu.Unlock()
		conn.Close()
		return
	case s.open >= s.opts.MaxTCP:
		s.counts["tcp_rejected"]++
		s.mu.Unlock()
		conn.Close()
		return
	}
	s.perAddress[host]++
	s.open++
	s.conns[conn] = struct{}{}
	s.counts["tcp_accepted"]++
	s.mu.Unlock()
	s.spawn(func() { s.tcpConnection(conn, host) })
}

// readExact reads size octets before the deadline, or returns nil: a timeout, an error and a connection the client closed all end it.
func readExact(conn net.Conn, size int, deadline time.Time) []byte {
	if err := conn.SetReadDeadline(deadline); err != nil {
		return nil
	}
	buf := make([]byte, size)
	if _, err := io.ReadFull(conn, buf); err != nil {
		return nil
	}
	return buf
}

func (s *Server) tcpConnection(conn net.Conn, host string) {
	defer func() {
		if value := recover(); value != nil {
			s.count("tcp_errors")
			s.report("dns.tcp_connection", panicError(value))
		}
		s.mu.Lock()
		delete(s.conns, conn)
		s.perAddress[host]--
		if s.perAddress[host] <= 0 {
			delete(s.perAddress, host)
		}
		s.open--
		s.mu.Unlock()
		conn.Close()
	}()
	idle := s.opts.TCPIdle
	for first := true; !s.stopping(); first = false {
		var prefix []byte
		var deadline time.Time
		if first {
			// A resolver sends its query as soon as it has connected: a connection that has sent nothing yet is held for TCPFirstByte and
			// not for the time of an idle one, so that connections that say nothing cannot keep the few places of the node.
			head := readExact(conn, 1, time.Now().Add(min(s.opts.TCPFirstByte, idle)))
			if head == nil {
				return
			}
			deadline = time.Now().Add(idle)
			rest := readExact(conn, 1, deadline)
			if rest == nil {
				return
			}
			prefix = append(head, rest...)
		} else {
			deadline = time.Now().Add(idle)
			if prefix = readExact(conn, 2, deadline); prefix == nil {
				return
			}
		}
		length := int(binary.BigEndian.Uint16(prefix))
		if length == 0 {
			return
		}
		query := readExact(conn, length, deadline)
		if query == nil {
			return
		}
		s.count("tcp_queries")
		reply := s.answer(query, false)
		if reply == nil {
			return
		}
		if len(reply) > 0xFFFF { // the resolver keeps replies under this; one that is not is a defect to count
			s.count("tcp_reply_too_large")
			return
		}
		framed := binary.BigEndian.AppendUint16(make([]byte, 0, 2+len(reply)), uint16(len(reply)))
		if err := conn.SetWriteDeadline(time.Now().Add(idle)); err != nil {
			s.count("tcp_errors")
			return
		}
		if _, err := conn.Write(append(framed, reply...)); err != nil {
			s.count("tcp_errors")
			return
		}
	}
}
