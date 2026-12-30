package dnsserver

// The tests of tests/test_frontend.py, one for one, on real sockets of the loopback interface. The cases of the DNS conformance plan
// that need more than one message (tests/test_conformance.py) are in conformance_test.go.
//
// Python's test_a_thread_that_cannot_be_started_costs_that_connection_and_not_the_acceptor has no counterpart: a goroutine cannot fail
// to start.

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"p18/internal/dns"
	"p18/internal/node"
	"p18/internal/resolver"
	"p18/internal/zone"
)

var exampleZone = func() string {
	var b strings.Builder
	b.WriteString("$ORIGIN example.com.\n$TTL 300\n@ SOA ns1 admin 1 3600 600 86400 120\n@ NS ns1\nns1 A 192.0.2.53\nwww A 192.0.2.1\n")
	for i := range 40 {
		fmt.Fprintf(&b, "many A 10.0.%d.%d\n", i/256, i%256)
	}
	return b.String()
}()

// viewWith is a view of one zone that is fresh for ever.
func viewWith(text string) *node.View {
	z, err := zone.Load(text, "", 0)
	if err != nil {
		panic(err)
	}
	return &node.View{Zones: map[string]*zone.Zone{z.Apex.Key(): z}, FreshUntil: 1 << 62}
}

var exampleView = viewWith(exampleZone) // a view is immutable: built once

func fixedView() *node.View { return exampleView }

// query is a query with RD set. It panics on a bad name, so goroutines of a test can call it.
func query(name string, qtype, id uint16) []byte {
	owner, err := dns.ParseName(name)
	if err != nil {
		panic(err)
	}
	m := &dns.Message{Header: dns.Header{ID: id, RD: true}, Questions: []dns.Question{{Name: owner, Qtype: qtype, Qclass: dns.ClassIN}}}
	wire, err := dns.EncodeMessage(m, true)
	if err != nil {
		panic(err)
	}
	return wire
}

func www(id uint16) []byte { return query("www.example.com.", dns.TypeA, id) }

func decode(t testing.TB, data []byte) *dns.Message {
	t.Helper()
	m, err := dns.DecodeMessage(data)
	if err != nil {
		t.Fatalf("DecodeMessage(%x): %v", data, err)
	}
	return m
}

func rcodeOf(data []byte) int {
	if len(data) < 4 {
		return -1
	}
	return int(data[3] & 0xF)
}

// udpAsk sends one datagram from a new socket and returns the first datagram that comes back and where it came from.
func udpAsk(addr netip.AddrPort, wire []byte, timeout time.Duration) ([]byte, netip.AddrPort, error) {
	network := "udp4"
	if addr.Addr().Is6() && !addr.Addr().Is4In6() {
		network = "udp6"
	}
	conn, err := net.ListenUDP(network, nil)
	if err != nil {
		return nil, netip.AddrPort{}, err
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		return nil, netip.AddrPort{}, err
	}
	if _, err := conn.WriteToUDPAddrPort(wire, addr); err != nil {
		return nil, netip.AddrPort{}, err
	}
	buf := make([]byte, 65535)
	n, from, err := conn.ReadFromUDPAddrPort(buf)
	if err != nil {
		return nil, netip.AddrPort{}, err
	}
	return buf[:n], netip.AddrPortFrom(from.Addr().Unmap(), from.Port()), nil
}

func mustAsk(t testing.TB, addr netip.AddrPort, wire []byte) ([]byte, netip.AddrPort) {
	t.Helper()
	data, from, err := udpAsk(addr, wire, 2*time.Second)
	if err != nil {
		t.Fatalf("no answer over UDP: %v", err)
	}
	return data, from
}

func start(t testing.TB, host string, source func() *node.View, opts Options) *Server {
	t.Helper()
	s := New(host, 0, source, opts)
	if err := s.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(s.Stop)
	return s
}

// connect opens a TCP connection to the server from the address source.
func connect(t testing.TB, s *Server, source string) net.Conn {
	t.Helper()
	dialer := net.Dialer{Timeout: 2 * time.Second, LocalAddr: &net.TCPAddr{IP: net.ParseIP(source)}}
	conn, err := dialer.Dial("tcp", s.Addr().String())
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

func tcpSend(t testing.TB, conn net.Conn, wire []byte) {
	t.Helper()
	framed := binary16(len(wire))
	if _, err := conn.Write(append(framed, wire...)); err != nil {
		t.Fatalf("Write: %v", err)
	}
}

func binary16(n int) []byte { return []byte{byte(n >> 8), byte(n)} }

// tcpRead reads one framed message, or returns nil if the server closed the connection. Two seconds without it fail the test, as the
// timeout of the Python socket does.
func tcpRead(t testing.TB, conn net.Conn) []byte {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	read := func(size int) []byte {
		buf := make([]byte, size)
		if _, err := io.ReadFull(conn, buf); err != nil {
			if errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("no message within 2 s")
			}
			return nil
		}
		return buf
	}
	prefix := read(2)
	if prefix == nil {
		return nil
	}
	return read(int(prefix[0])<<8 | int(prefix[1]))
}

// expectClosed checks that the server closes the connection within the time given: the next read sees the end of the stream.
func expectClosed(t testing.TB, conn net.Conn, within time.Duration) {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	n, err := conn.Read(make([]byte, 1))
	if n != 0 || err != io.EOF {
		t.Fatalf("read %d octets, %v; want the end of the stream", n, err)
	}
	if took := time.Since(started); took >= within {
		t.Fatalf("closed after %v, want under %v", took, within)
	}
}

func stat(s *Server, key string) int64 {
	value, _ := s.Stats()[key].(int64)
	return value
}

func rcodeCount(s *Server, code int) int64 {
	value, _ := s.Stats()["rcodes"].(map[string]any)[strconv.Itoa(code)].(int64)
	return value
}

// eventually waits up to two seconds for cond.
func eventually(t testing.TB, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); !cond(); {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// --- UDP --------------------------------------------------------------------------------------------------------------------------------

func TestUDPAnswerEqualsTheResolverOutputAndComesFromTheQueriedAddress(t *testing.T) {
	s := start(t, "127.0.0.1", fixedView, Options{})
	wire := www(0x4242)
	data, from := mustAsk(t, s.Addr(), wire)
	if want := resolver.Resolve(exampleView, 0, wire, true); !bytes.Equal(data, want) {
		t.Fatalf("answer %x, want %x", data, want)
	}
	if from != s.Addr() {
		t.Fatalf("answer from %v, want %v", from, s.Addr())
	}
	m := decode(t, data)
	if m.Header.Rcode != dns.RcodeNoError || !m.Header.AA || len(m.Answers) == 0 {
		t.Fatalf("header %+v, %d answers", m.Header, len(m.Answers))
	}
	if a, ok := m.Answers[0].Data.(dns.A); !ok || !bytes.Equal(a.Address, []byte{192, 0, 2, 1}) {
		t.Fatalf("answer %+v", m.Answers[0].Data)
	}
}

func TestUDPNegativeAndRefusedAnswers(t *testing.T) {
	s := start(t, "127.0.0.1", fixedView, Options{})
	if data, _ := mustAsk(t, s.Addr(), query("nope.example.com.", dns.TypeA, 1)); rcodeOf(data) != dns.RcodeNXDomain {
		t.Fatalf("rcode %d, want NXDOMAIN", rcodeOf(data))
	}
	if data, _ := mustAsk(t, s.Addr(), query("www.other.org.", dns.TypeA, 1)); rcodeOf(data) != dns.RcodeRefused {
		t.Fatalf("rcode %d, want REFUSED", rcodeOf(data))
	}
}

func TestUDPLargeAnswersAreTruncated(t *testing.T) {
	s := start(t, "127.0.0.1", fixedView, Options{})
	data, _ := mustAsk(t, s.Addr(), query("many.example.com.", dns.TypeA, 1))
	if m := decode(t, data); !m.Header.TC || len(m.Answers) != 0 {
		t.Fatalf("TC %v with %d answers, want TC and none", m.Header.TC, len(m.Answers))
	}
}

func TestUDPMalformedDatagrams(t *testing.T) {
	s := start(t, "127.0.0.1", fixedView, Options{})
	data, _ := mustAsk(t, s.Addr(), []byte("\xab\xcd\x01\x00\x00\x01\x00\x00\x00\x00\x00\x00\xff"))
	if rcodeOf(data) != dns.RcodeFormErr {
		t.Fatalf("rcode %d, want FORMERR", rcodeOf(data))
	}
	if _, _, err := udpAsk(s.Addr(), []byte{0, 1, 2}, 400*time.Millisecond); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("a datagram too short for a header: %v, want no answer", err) // nothing to answer it with
	}
}

// askMany sends count queries from 8 goroutines, each on a socket of its own, and fails the test if one is not answered NOERROR with its
// own id.
func askMany(t *testing.T, s *Server, count int) {
	var wg sync.WaitGroup
	next := atomic.Int64{}
	for range 8 {
		wg.Go(func() {
			for i := next.Add(1) - 1; i < int64(count); i = next.Add(1) - 1 {
				data, _, err := udpAsk(s.Addr(), www(uint16(i)), 2*time.Second)
				if err != nil {
					t.Errorf("query %d: %v", i, err)
					continue
				}
				if m, err := dns.DecodeMessage(data); err != nil || m.Header.ID != uint16(i) || m.Header.Rcode != dns.RcodeNoError {
					t.Errorf("query %d: %+v, %v", i, m, err)
				}
			}
		})
	}
	wg.Wait()
}

func TestUDPManyClientsAtOnce(t *testing.T) {
	s := start(t, "127.0.0.1", fixedView, Options{UDPWorkers: 1})
	askMany(t, s, 400)
	if got := stat(s, "udp_received"); got != 400 {
		t.Fatalf("udp_received %d, want 400", got)
	}
	if got := rcodeCount(s, dns.RcodeNoError); got != 400 {
		t.Fatalf("rcodes[0] %d, want 400", got)
	}
}

func TestUDPAPoolOfWorkersAnswersEveryQueryOnce(t *testing.T) {
	s := start(t, "127.0.0.1", fixedView, Options{UDPWorkers: 4})
	askMany(t, s, 300)
	if got := stat(s, "udp_received"); got != 300 {
		t.Fatalf("udp_received %d, want 300", got)
	}
}

// gate is a view source that blocks every call until the gate is opened (for ten seconds at most), and tells when the first call has
// come.
type gate struct {
	open, entered         chan struct{}
	openOnce, enteredOnce sync.Once
}

func newGate() *gate { return &gate{open: make(chan struct{}), entered: make(chan struct{})} }

func (g *gate) source() *node.View {
	g.enteredOnce.Do(func() { close(g.entered) })
	select {
	case <-g.open:
	case <-time.After(10 * time.Second):
	}
	return exampleView
}

func (g *gate) release() { g.openOnce.Do(func() { close(g.open) }) }

// startGated starts a server whose only worker blocks on the first query it takes, until the test opens the gate.
func startGated(t *testing.T, host string, queue int) (*Server, *gate) {
	g := newGate()
	s := start(t, host, g.source, Options{UDPWorkers: 1, QueueSize: queue})
	t.Cleanup(g.release) // cleanups run last first: the gate opens, then the server stops
	return s, g
}

// The Python test sent the ten queries at once and expected the worker to have taken the first before the queue filled: true most of
// the time, but not always with one or two CPUs. Here the worker holds the first query before the other nine are sent, so the numbers are
// exact: 1 in its hands, 2 in the queue, 7 refused at once.
func TestUDPAFullQueueIsAnsweredWithRefusedAtOnce(t *testing.T) {
	s, g := startGated(t, "127.0.0.1", 2)
	conn, err := net.ListenUDP("udp4", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for i := range 10 {
		if _, err := conn.WriteToUDPAddrPort(www(uint16(i)), s.Addr()); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			select {
			case <-g.entered:
			case <-time.After(2 * time.Second):
				t.Fatal("the worker never took the first query")
			}
		}
	}
	var replies []*dns.Message
	collect := func(until int) {
		buf := make([]byte, 4096)
		for len(replies) < until {
			if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
				t.Fatal(err)
			}
			n, _, err := conn.ReadFromUDPAddrPort(buf)
			if err != nil {
				return
			}
			replies = append(replies, decode(t, buf[:n]))
		}
	}
	collect(7)
	if len(replies) < 7 {
		t.Fatalf("%d immediate answers, want 7", len(replies))
	}
	for _, m := range replies {
		if m.Header.Rcode != dns.RcodeRefused {
			t.Fatalf("an immediate answer has rcode %d, want REFUSED", m.Header.Rcode)
		}
	}
	g.release()
	collect(10)
	if len(replies) != 10 {
		t.Fatalf("%d answers, want 10: every query answered once", len(replies))
	}
	seen := map[uint16]bool{}
	refused, normal := 0, 0
	for _, m := range replies {
		seen[m.Header.ID] = true
		switch m.Header.Rcode {
		case dns.RcodeRefused:
			refused++
		case dns.RcodeNoError:
			normal++
		}
	}
	if len(seen) != 10 || refused != 7 || normal != 3 {
		t.Fatalf("%d ids, %d refused, %d normal", len(seen), refused, normal)
	}
	if got := stat(s, "udp_queue_full"); got != int64(refused) {
		t.Fatalf("udp_queue_full %d, want %d", got, refused)
	}
	if got := rcodeCount(s, dns.RcodeRefused); got != int64(refused) {
		t.Fatalf("rcodes[5] %d, want %d: the answers shed by a full queue are counted by RCODE", got, refused)
	}
	total := int64(0)
	for _, value := range s.Stats()["rcodes"].(map[string]any) {
		total += value.(int64)
	}
	if total != 10 {
		t.Fatalf("the rcodes sum to %d, want 10", total)
	}
}

// --- TCP --------------------------------------------------------------------------------------------------------------------------------

func startTCP(t *testing.T) *Server {
	return start(t, "127.0.0.1", fixedView, Options{MaxTCP: 2, TCPIdle: 600 * time.Millisecond})
}

func TestTCPSeveralQueriesOnOneConnectionAndTheFullAnswer(t *testing.T) {
	s := startTCP(t)
	conn := connect(t, s, "127.0.0.1")
	var m *dns.Message
	for i, name := range []string{"www.example.com.", "nope.example.com.", "many.example.com."} {
		tcpSend(t, conn, query(name, dns.TypeA, uint16(100+i)))
		m = decode(t, tcpRead(t, conn))
		if m.Header.ID != uint16(100+i) || m.Header.TC {
			t.Fatalf("query %d: header %+v", i, m.Header)
		}
	}
	if len(m.Answers) != 40 {
		t.Fatalf("%d answers, want 40: no 512-octet limit over TCP", len(m.Answers))
	}
}

func TestTCPAMessageSentInPieces(t *testing.T) {
	s := startTCP(t)
	conn := connect(t, s, "127.0.0.1")
	wire := www(1)
	framed := append(binary16(len(wire)), wire...)
	for i := 0; i < len(framed); i += 5 {
		if _, err := conn.Write(framed[i:min(i+5, len(framed))]); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := rcodeOf(tcpRead(t, conn)); got != dns.RcodeNoError {
		t.Fatalf("rcode %d", got)
	}
}

func TestTCPAnIdleConnectionIsClosed(t *testing.T) {
	s := startTCP(t)
	conn := connect(t, s, "127.0.0.1")
	tcpSend(t, conn, www(1))
	tcpRead(t, conn)
	started := time.Now()
	if got := tcpRead(t, conn); got != nil { // the server closes after TCPIdle
		t.Fatalf("read %x, want the end of the stream", got)
	}
	if took := time.Since(started); took >= 2*time.Second {
		t.Fatalf("closed after %v", took)
	}
}

func TestTCPASlowMessageIsClosedEvenIfBytesKeepComing(t *testing.T) {
	s := startTCP(t)
	conn := connect(t, s, "127.0.0.1")
	if _, err := conn.Write([]byte{0, 0x40}); err != nil { // announces 64 octets, then only drips
		t.Fatal(err)
	}
	started := time.Now()
	for time.Since(started) < 3*time.Second {
		if _, err := conn.Write([]byte("x")); err != nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if took := time.Since(started); took >= 2*time.Second {
		t.Fatalf("still open after %v", took)
	}
}

func TestTCPConnectionsBeyondTheLimitAreClosedAtOnce(t *testing.T) {
	s := startTCP(t)
	first, second := connect(t, s, "127.0.0.1"), connect(t, s, "127.0.0.1")
	time.Sleep(200 * time.Millisecond) // let the acceptor take both places
	third := connect(t, s, "127.0.0.1")
	expectClosed(t, third, 500*time.Millisecond)
	tcpSend(t, first, www(1))
	if tcpRead(t, first) == nil {
		t.Fatal("the first connection was closed")
	}
	if got := stat(s, "tcp_rejected"); got != 1 {
		t.Fatalf("tcp_rejected %d, want 1", got)
	}
	first.Close()
	second.Close()
	time.Sleep(300 * time.Millisecond)
	fourth := connect(t, s, "127.0.0.1")
	tcpSend(t, fourth, www(1))
	if tcpRead(t, fourth) == nil {
		t.Fatal("no place was given back")
	}
}

func TestTCPAZeroLengthMessageClosesTheConnection(t *testing.T) {
	s := startTCP(t)
	conn := connect(t, s, "127.0.0.1")
	if _, err := conn.Write([]byte{0, 0}); err != nil {
		t.Fatal(err)
	}
	if got := tcpRead(t, conn); got != nil {
		t.Fatalf("read %x, want the end of the stream", got)
	}
}

func TestTCPAStalledClientDoesNotDelayUDP(t *testing.T) {
	s := startTCP(t)
	stalled := connect(t, s, "127.0.0.1")
	if _, err := stalled.Write([]byte("\x00\x30abc")); err != nil { // half a message
		t.Fatal(err)
	}
	started := time.Now()
	data, _ := mustAsk(t, s.Addr(), www(1))
	if took := time.Since(started); took >= 300*time.Millisecond {
		t.Fatalf("UDP answer after %v", took)
	}
	if rcodeOf(data) != dns.RcodeNoError {
		t.Fatalf("rcode %d", rcodeOf(data))
	}
}

// --- life cycle -------------------------------------------------------------------------------------------------------------------------

func TestStopReleasesThePortAndClosesConnections(t *testing.T) {
	s := New("127.0.0.1", 0, fixedView, Options{})
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	conn := connect(t, s, "127.0.0.1")
	eventually(t, "the connection to be accepted", func() bool { return stat(s, "tcp_accepted") == 1 })
	s.Stop()
	expectClosed(t, conn, time.Second)
	if again, err := net.DialTimeout("tcp", s.Addr().String(), 500*time.Millisecond); err == nil {
		again.Close()
		t.Fatal("the port still accepts connections")
	}
	s.Stop() // a second Stop does nothing
}

func TestAFailingViewSourceDoesNotKillTheService(t *testing.T) {
	calls := atomic.Int64{}
	s := start(t, "127.0.0.1", func() *node.View {
		if calls.Add(1) == 1 {
			panic(errors.New("boom"))
		}
		return exampleView
	}, Options{})
	if data, _ := mustAsk(t, s.Addr(), www(1)); rcodeOf(data) != dns.RcodeServFail { // answered, not left without a reply
		t.Fatalf("rcode %d, want SERVFAIL", rcodeOf(data))
	}
	if data, _ := mustAsk(t, s.Addr(), www(2)); rcodeOf(data) != dns.RcodeNoError {
		t.Fatalf("rcode %d, want NOERROR", rcodeOf(data))
	}
	if got := stat(s, "internal_errors"); got != 1 {
		t.Fatalf("internal_errors %d, want 1", got)
	}
}

func TestBindingATakenPortFails(t *testing.T) {
	first := start(t, "127.0.0.1", fixedView, Options{})
	second := New("127.0.0.1", int(first.Addr().Port()), fixedView, Options{})
	if err := second.Start(); err == nil {
		second.Stop()
		t.Fatal("a second server bound the same port")
	}
}

func TestAWildcardOnlyAsksForPacketInformation(t *testing.T) {
	if s := start(t, "127.0.0.1", fixedView, Options{}); s.Pktinfo() {
		t.Fatal("a server bound to one address asked for packet information")
	}
}

func TestDefaults(t *testing.T) {
	s := New("127.0.0.1", 0, fixedView, Options{})
	got := []any{s.opts.QueueSize, s.opts.MaxTCP, s.opts.MaxTCPPerAddress, s.opts.TCPFirstByte, s.opts.TCPIdle, s.opts.UDPWorkers > 0}
	want := []any{1024, 150, 16, 2 * time.Second, 10 * time.Second, true}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("defaults %v, want %v", got, want)
	}
}

// --- SERVFAIL ---------------------------------------------------------------------------------------------------------------------------

func TestServfailIsHeaderOnlyWithTheIDTheOpcodeAndRDOfTheQuery(t *testing.T) {
	reply := Servfail(www(0x1234))
	m := decode(t, reply)
	if len(reply) != 12 || m.Header.ID != 0x1234 || !m.Header.QR || m.Header.Rcode != dns.RcodeServFail || !m.Header.RD || len(m.Questions) != 0 {
		t.Fatalf("%x: %+v", reply, m)
	}
	notify := www(1)
	notify[2] |= 4 << 3 // opcode NOTIFY
	if m := decode(t, Servfail(notify)); m.Header.Opcode != dns.OpcodeNotify {
		t.Fatalf("opcode %d, want NOTIFY", m.Header.Opcode)
	}
}

func TestNoServfailToADatagramWithNoIDOrThatIsItselfAResponse(t *testing.T) {
	for _, data := range [][]byte{nil, {}, {0x12}} {
		if got := Servfail(data); got != nil {
			t.Fatalf("Servfail(%x) = %x, want nil", data, got)
		}
	}
	if got, want := Servfail([]byte{0x12, 0x34}), append([]byte{0x12, 0x34, 0x80, 0x02}, make([]byte, 8)...); !bytes.Equal(got, want) {
		t.Fatalf("an id and nothing more: %x, want %x", got, want) // still answered
	}
	if got := Servfail([]byte{0x12, 0x34, 0x01}); !bytes.Equal(got[:4], []byte{0x12, 0x34, 0x80, 0x02}) {
		t.Fatalf("three octets: %x", got) // no flags to copy: as Python, the flags of a two-octet query are zero
	}
	response := www(1)
	response[2] |= 0x80
	if got := Servfail(response); got != nil {
		t.Fatalf("a response was answered: %x", got)
	}
}

// --- a view source that panics ----------------------------------------------------------------------------------------------------------

type errorLog struct {
	mu     sync.Mutex
	errors []string
}

func (l *errorLog) hook(where string, failure error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.errors = append(l.errors, where+": "+failure.Error())
}

func (l *errorLog) list() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.errors...)
}

func brokenServer(t *testing.T) (*Server, *errorLog, *atomic.Bool) {
	log := &errorLog{}
	broken := &atomic.Bool{}
	broken.Store(true)
	s := start(t, "127.0.0.1", func() *node.View {
		if broken.Load() {
			panic(errors.New("boom"))
		}
		return exampleView
	}, Options{OnError: log.hook})
	return s, log, broken
}

func TestBrokenViewSourceUDPIsAnsweredWithServfailAndTheErrorIsReported(t *testing.T) {
	s, log, _ := brokenServer(t)
	data, _ := mustAsk(t, s.Addr(), www(7))
	if m := decode(t, data); m.Header.ID != 7 || m.Header.Rcode != dns.RcodeServFail {
		t.Fatalf("header %+v", m.Header)
	}
	if got := log.list(); fmt.Sprint(got) != "[dns.resolve_udp: boom]" {
		t.Fatalf("errors %q", got)
	}
	if got := rcodeCount(s, dns.RcodeServFail); got != 1 {
		t.Fatalf("rcodes[2] %d, want 1: an answer like any other", got)
	}
}

func TestBrokenViewSourceTCPIsAnsweredWithServfailAndTheConnectionStaysUsable(t *testing.T) {
	s, log, broken := brokenServer(t)
	conn := connect(t, s, "127.0.0.1")
	tcpSend(t, conn, www(8))
	if got := rcodeOf(tcpRead(t, conn)); got != dns.RcodeServFail {
		t.Fatalf("rcode %d, want SERVFAIL", got)
	}
	broken.Store(false)
	tcpSend(t, conn, www(9))
	if got := rcodeOf(tcpRead(t, conn)); got != dns.RcodeNoError {
		t.Fatalf("rcode %d, want NOERROR", got)
	}
	if got := log.list(); fmt.Sprint(got) != "[dns.resolve_tcp: boom]" {
		t.Fatalf("errors %q", got)
	}
}

func TestAHookThatPanicsChangesNothing(t *testing.T) {
	var none []*node.View
	s := start(t, "127.0.0.1", func() *node.View { return none[0] }, // a runtime error, as 1 / 0 in Python
		Options{OnError: func(string, error) { panic("the hook too") }})
	if data, _ := mustAsk(t, s.Addr(), www(1)); rcodeOf(data) != dns.RcodeServFail {
		t.Fatalf("rcode %d, want SERVFAIL", rcodeOf(data))
	}
	if data, _ := mustAsk(t, s.Addr(), www(2)); rcodeOf(data) != dns.RcodeServFail {
		t.Fatalf("the second query: rcode %d, want SERVFAIL", rcodeOf(data)) // the worker survived both panics
	}
}

// --- a door that fails ------------------------------------------------------------------------------------------------------------------

// door makes one method of a socket fail with code while failing is set, and counts the calls that failed.
type door struct {
	code    syscall.Errno
	failing atomic.Bool
	failed  atomic.Int64
}

func (d *door) fail(op string) error {
	if !d.failing.Load() {
		return nil
	}
	d.failed.Add(1)
	time.Sleep(time.Millisecond) // a failing call that came back at once would be a spin without this: the point is how often it is called
	return &net.OpError{Op: op, Net: "test", Err: os.NewSyscallError(op, d.code)}
}

type doorListener struct {
	net.Listener
	*door
}

func (l doorListener) Accept() (net.Conn, error) {
	if err := l.fail("accept"); err != nil {
		return nil, err
	}
	return l.Listener.Accept()
}

type doorUDP struct {
	udpConn
	*door
}

func (c doorUDP) ReadMsgUDPAddrPort(b, oob []byte) (int, int, int, netip.AddrPort, error) {
	if err := c.fail("recvmsg"); err != nil {
		return 0, 0, 0, netip.AddrPort{}, err
	}
	return c.udpConn.ReadMsgUDPAddrPort(b, oob)
}

func doorServer(t *testing.T, tcp bool, code syscall.Errno) (*Server, *door) {
	d := &door{code: code}
	d.failing.Store(true)
	s := New("127.0.0.1", 0, fixedView, Options{})
	if tcp {
		s.wrapTCP = func(l net.Listener) net.Listener { return doorListener{l, d} }
	} else {
		s.wrapUDP = func(c udpConn) udpConn { return doorUDP{c, d} }
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Stop)
	return s, d
}

func TestAFailingAcceptBacksOffAndTheAcceptorRecovers(t *testing.T) {
	s, d := doorServer(t, true, syscall.EMFILE)
	time.Sleep(800 * time.Millisecond)
	failed := d.failed.Load()
	if failed >= 12 {
		t.Fatalf("%d failures in 0.8 s: the acceptor did not wait between them", failed) // 50, 100, 200, 400 ms...
	}
	if got := stat(s, "accept_errors"); got != failed {
		t.Fatalf("accept_errors %d, want %d", got, failed)
	}
	d.failing.Store(false)
	for deadline := time.Now().Add(4 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		conn, err := net.DialTimeout("tcp", s.Addr().String(), 2*time.Second)
		if err != nil {
			continue
		}
		tcpSend(t, conn, www(1))
		reply := tcpRead(t, conn)
		conn.Close()
		if rcodeOf(reply) == dns.RcodeNoError {
			return
		}
	}
	t.Fatal("the acceptor did not recover")
}

func TestAFailingReceiveBacksOffAndTheReaderRecovers(t *testing.T) {
	s, d := doorServer(t, false, syscall.EMFILE)
	time.Sleep(800 * time.Millisecond)
	failed := d.failed.Load()
	if failed >= 12 {
		t.Fatalf("%d failures in 0.8 s: the reader did not wait between them", failed)
	}
	if got := stat(s, "recv_errors"); got != failed {
		t.Fatalf("recv_errors %d, want %d", got, failed)
	}
	d.failing.Store(false)
	for deadline := time.Now().Add(4 * time.Second); time.Now().Before(deadline); {
		if data, _, err := udpAsk(s.Addr(), www(1), 500*time.Millisecond); err == nil {
			if rcodeOf(data) != dns.RcodeNoError {
				t.Fatalf("rcode %d", rcodeOf(data))
			}
			return
		}
	}
	t.Fatal("the reader did not recover")
}

func TestAListenerThatIsClosedEndsTheAcceptor(t *testing.T) {
	_, d := doorServer(t, true, syscall.EBADF)
	time.Sleep(300 * time.Millisecond)
	if got := d.failed.Load(); got != 1 { // one call, and the acceptor returned instead of trying again
		t.Fatalf("accept was called %d times, want 1", got)
	}
}

// --- TCP limits -------------------------------------------------------------------------------------------------------------------------

func TestAnAddressOverItsShareIsClosedAtOnceAndTheOthersAreNotHurt(t *testing.T) {
	requireLoopbackAlias(t)
	s := start(t, "127.0.0.1", fixedView, Options{MaxTCP: 8, MaxTCPPerAddress: 2})
	mine := []net.Conn{connect(t, s, "127.0.0.1"), connect(t, s, "127.0.0.1")}
	time.Sleep(200 * time.Millisecond) // let the acceptor take both
	expectClosed(t, connect(t, s, "127.0.0.1"), 500*time.Millisecond)
	if got := stat(s, "tcp_refused_per_address"); got != 1 {
		t.Fatalf("tcp_refused_per_address %d, want 1", got)
	}
	if got := stat(s, "tcp_rejected"); got != 0 {
		t.Fatalf("tcp_rejected %d, want 0: the node had room, it was the address", got)
	}
	other := connect(t, s, "127.0.0.2") // another address has its own share
	tcpSend(t, other, www(1))
	if tcpRead(t, other) == nil {
		t.Fatal("another address was refused")
	}
	tcpSend(t, mine[0], www(2))
	if tcpRead(t, mine[0]) == nil {
		t.Fatal("a connection within the share was closed")
	}
	mine[0].Close()
	time.Sleep(300 * time.Millisecond)
	again := connect(t, s, "127.0.0.1") // the place of the address was given back
	tcpSend(t, again, www(3))
	if tcpRead(t, again) == nil {
		t.Fatal("the place of the address was not given back")
	}
}

func TestIdleConnectionsOfOneAddressDoNotCloseTCPForTheOthers(t *testing.T) {
	requireLoopbackAlias(t)
	s := start(t, "127.0.0.1", fixedView, Options{MaxTCP: 4, MaxTCPPerAddress: 2, TCPFirstByte: 5 * time.Second})
	for range 12 {
		connect(t, s, "127.0.0.1") // two that say nothing, and ten over the share
	}
	time.Sleep(200 * time.Millisecond)
	other := connect(t, s, "127.0.0.2")
	tcpSend(t, other, www(1))
	if tcpRead(t, other) == nil {
		t.Fatal("another address was refused")
	}
}

func TestAConnectionThatSendsNothingIsClosedAfterTheFirstByteTimeout(t *testing.T) {
	s := start(t, "127.0.0.1", fixedView, Options{TCPFirstByte: 300 * time.Millisecond, TCPIdle: 5 * time.Second})
	expectClosed(t, connect(t, s, "127.0.0.1"), 1500*time.Millisecond)
	if got := stat(s, "tcp_errors"); got != 0 {
		t.Fatalf("tcp_errors %d, want 0", got)
	}
}

func TestAConnectionThatHasSentIsHeldForTheIdleTimeNotTheFirstByteTime(t *testing.T) {
	s := start(t, "127.0.0.1", fixedView, Options{TCPFirstByte: 300 * time.Millisecond, TCPIdle: 5 * time.Second})
	conn := connect(t, s, "127.0.0.1")
	tcpSend(t, conn, www(1))
	if tcpRead(t, conn) == nil {
		t.Fatal("no answer")
	}
	time.Sleep(800 * time.Millisecond) // well beyond the first byte time
	tcpSend(t, conn, www(2))
	if tcpRead(t, conn) == nil {
		t.Fatal("closed after the first byte time")
	}
}
