package dnsserver

// The cases of the DNS conformance plan that need more than one message (docs/testing/test-plan.md section 4.1), as
// tests/test_conformance.py has them.

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"p18/internal/dns"
	"p18/internal/node"
	"p18/internal/resolver"
)

// DNS-32: two queries on one connection get the answers UDP gives, framed with two octets.
func TestDNS32SameAnswersAsUDPWithTwoOctetFraming(t *testing.T) {
	s := start(t, "127.0.0.1", fixedView, Options{})
	udpReply, _ := mustAsk(t, s.Addr(), www(1))
	conn := connect(t, s, "127.0.0.1")
	for _, id := range []uint16{1, 2} {
		tcpSend(t, conn, www(id))
		reply := tcpRead(t, conn)
		if !bytes.Equal(reply[2:], udpReply[2:]) {
			t.Fatalf("TCP %x, UDP %x: everything but the id must be equal", reply, udpReply)
		}
		if got := uint16(reply[0])<<8 | uint16(reply[1]); got != id {
			t.Fatalf("id %d, want %d", got, id)
		}
	}
}

// DNS-33: UDP keeps its latency while TCP clients stall half way through a message.
func TestDNS33UDPKeepsItsLatencyWhileATCPClientStalls(t *testing.T) {
	s := start(t, "127.0.0.1", fixedView, Options{TCPIdle: 5 * time.Second})
	for range 10 {
		if _, err := connect(t, s, "127.0.0.1").Write([]byte("\x00\x30ab")); err != nil { // a length, a few octets, then silence
			t.Fatal(err)
		}
	}
	slowest := time.Duration(0)
	for i := range 100 {
		started := time.Now()
		data, _ := mustAsk(t, s.Addr(), www(uint16(i)))
		slowest = max(slowest, time.Since(started))
		if rcodeOf(data) != dns.RcodeNoError {
			t.Fatalf("rcode %d", rcodeOf(data))
		}
	}
	if slowest >= 50*time.Millisecond {
		t.Fatalf("the slowest UDP answer took %v", slowest)
	}
}

// --- DNS-34: the reply leaves from the address the query was sent to (R3.11) ------------------------------------------------------------

// askFrom sends queries to destination on the port of the server and returns where the answers came from.
func askFrom(t *testing.T, s *Server, destination string, queries int) []netip.AddrPort {
	t.Helper()
	conn, err := net.ListenUDP("udp4", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	to := netip.AddrPortFrom(netip.MustParseAddr(destination), s.Addr().Port())
	for i := range queries {
		if _, err := conn.WriteToUDPAddrPort(www(uint16(i)), to); err != nil {
			t.Fatal(err)
		}
	}
	var sources []netip.AddrPort
	buf := make([]byte, 4096)
	for range queries {
		if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		_, from, err := conn.ReadFromUDPAddrPort(buf)
		if err != nil {
			t.Fatalf("no answer from %v: %v", to, err)
		}
		sources = append(sources, netip.AddrPortFrom(from.Addr().Unmap(), from.Port()))
	}
	return sources
}

func TestDNS34ANodeBoundToOneAddressRepliesFromIt(t *testing.T) {
	requireLoopbackAlias(t)
	s := start(t, "127.0.0.2", fixedView, Options{})
	if got, want := askFrom(t, s, "127.0.0.2", 1), netip.MustParseAddrPort("127.0.0.2:"+strconv.Itoa(int(s.Addr().Port()))); got[0] != want {
		t.Fatalf("answer from %v, want %v", got[0], want)
	}
}

func TestDNS34ANodeBoundToEveryAddressRepliesFromTheQueriedOne(t *testing.T) {
	requirePktinfo(t)
	for _, destination := range []string{"127.0.0.1", "127.0.0.2", "127.5.5.5"} {
		t.Run(destination, func(t *testing.T) {
			s := start(t, "0.0.0.0", fixedView, Options{})
			if !s.Pktinfo() {
				t.Fatal("no packet information on a wildcard socket")
			}
			if got := askFrom(t, s, destination, 1)[0]; got.Addr().String() != destination || got.Port() != s.Addr().Port() {
				t.Fatalf("answer from %v, want %s", got, destination)
			}
		})
	}
}

func TestDNS34TheRefusedOfAFullQueueAlsoLeavesFromTheQueriedAddress(t *testing.T) {
	requirePktinfo(t)
	s, _ := startGated(t, "0.0.0.0", 1) // 6 queries: at most 2 are taken, so at least 4 are refused at once
	conn, err := net.ListenUDP("udp4", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	to := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.2"), s.Addr().Port())
	for i := range 6 {
		if _, err := conn.WriteToUDPAddrPort(www(uint16(i)), to); err != nil {
			t.Fatal(err)
		}
	}
	buf := make([]byte, 4096)
	for range 3 {
		if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		n, from, err := conn.ReadFromUDPAddrPort(buf)
		if err != nil {
			t.Fatal(err)
		}
		if rcodeOf(buf[:n]) != dns.RcodeRefused || netip.AddrPortFrom(from.Addr().Unmap(), from.Port()) != to {
			t.Fatalf("rcode %d from %v, want REFUSED from %v", rcodeOf(buf[:n]), from, to)
		}
	}
}

// startIPv6 starts a server bound to every IPv6 address, or skips the test where IPv6 is not usable.
func startIPv6(t *testing.T) *Server {
	t.Helper()
	requirePktinfo(t)
	probe, err := net.ListenUDP("udp6", &net.UDPAddr{IP: net.IPv6loopback})
	if err != nil {
		t.Skipf("IPv6 is not usable here: %v", err)
	}
	probe.Close()
	s := New("::", 0, fixedView, Options{})
	if err := s.Start(); err != nil {
		t.Skipf("IPv6 is not usable here: %v", err)
	}
	t.Cleanup(s.Stop)
	if !s.Pktinfo() {
		t.Fatal("no packet information on a wildcard socket")
	}
	return s
}

func TestDNS34AnIPv6NodeBoundToEveryAddressAnswers(t *testing.T) {
	s := startIPv6(t)
	data, from := mustAsk(t, netip.AddrPortFrom(netip.IPv6Loopback(), s.Addr().Port()), www(1))
	if rcodeOf(data) != dns.RcodeNoError {
		t.Fatalf("rcode %d", rcodeOf(data))
	}
	if from.Addr() != netip.IPv6Loopback() || from.Port() != s.Addr().Port() {
		t.Fatalf("answer from %v", from)
	}
}

// An IPv6 socket bound to every address takes IPv4 too (it is not IPV6_V6ONLY). The kernel gives the packet information of an IPv4
// datagram as an IPv4-mapped address in IPV6_PKTINFO, and takes it back as the source of the reply: not in the Python tests.
func TestDNS34AnIPv6NodeBoundToEveryAddressRepliesToIPv4FromTheQueriedAddress(t *testing.T) {
	requireLoopbackAlias(t)
	s := startIPv6(t)
	for _, destination := range []string{"127.0.0.1", "127.0.0.2"} {
		if got := askFrom(t, s, destination, 1)[0]; got.Addr().String() != destination || got.Port() != s.Addr().Port() {
			t.Fatalf("answer from %v, want %s", got, destination)
		}
	}
}

// requirePktinfo skips a test of the reply source where the kernel cannot set it.
func requirePktinfo(t *testing.T) {
	t.Helper()
	if oobSize == 0 {
		t.Skip("no IP_PKTINFO on this system")
	}
}

// --- DNS-35: a flood --------------------------------------------------------------------------------------------------------------------

// The flood of Python, about 15 times what one node can answer, came from another process because a Python thread would have taken the
// interpreter lock from the server. Here it comes from goroutines of the test, with one socket each.
//
// What holds: the reader keeps draining the socket, the full queue sheds the excess with REFUSED at once, most queries of another client
// are still answered, and the node is back to normal as soon as the flood stops. What cannot hold against any flood: the kernel drops
// datagrams when the socket buffer overflows, whoever sent them, so a few queries of the other client are lost too.
func TestDNS35AFloodIsShedAndTheServiceStaysUpForOtherClients(t *testing.T) {
	if testing.Short() {
		t.Skip("a flood of 1.5 s")
	}
	s := start(t, "127.0.0.1", fixedView, Options{UDPWorkers: 1, QueueSize: 64}) // one worker, as the Python default
	sent := atomic.Int64{}
	stop := make(chan struct{})
	var flooders sync.WaitGroup
	for range 4 {
		flooders.Go(func() {
			conn, err := net.ListenUDP("udp4", nil)
			if err != nil {
				t.Error(err)
				return
			}
			defer conn.Close()
			wire := www(0)
			for {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := conn.WriteToUDPAddrPort(wire, s.Addr()); err == nil {
					sent.Add(1)
				}
			}
		})
	}
	floodEnds := time.AfterFunc(1500*time.Millisecond, func() { close(stop) })
	defer floodEnds.Stop()
	time.Sleep(200 * time.Millisecond)
	var outcomes []int
	lost := 0
	for i := range 40 {
		data, _, err := udpAsk(s.Addr(), www(uint16(i)), 300*time.Millisecond)
		switch {
		case errors.Is(err, os.ErrDeadlineExceeded):
			lost++
		case err != nil:
			t.Fatal(err)
		default:
			outcomes = append(outcomes, rcodeOf(data))
		}
		time.Sleep(20 * time.Millisecond)
	}
	flooders.Wait()
	received, shed := stat(s, "udp_received"), stat(s, "udp_queue_full")
	if sent.Load() <= 10000 {
		t.Fatalf("the flood sent only %d datagrams", sent.Load())
	}
	if received <= 3000 {
		t.Fatalf("udp_received %d: the reader did not keep draining the socket", received)
	}
	if shed == 0 {
		t.Fatal("the full queue never shed anything")
	}
	counts := map[int]int{}
	for _, code := range outcomes {
		if code != dns.RcodeNoError && code != dns.RcodeRefused {
			t.Fatalf("rcode %d", code)
		}
		counts[code]++
	}
	if len(outcomes) < 20 {
		t.Fatalf("more than half of the legitimate queries were lost: %d of 40", lost)
	}
	time.Sleep(500 * time.Millisecond)
	if data, _ := mustAsk(t, s.Addr(), www(1)); rcodeOf(data) != dns.RcodeNoError { // back to normal at once
		t.Fatalf("after the flood: rcode %d", rcodeOf(data))
	}
	t.Logf("[DNS-35] flood sent %d datagrams, the server read %d and refused %d at a full queue; another client: %d NOERROR, %d REFUSED, "+
		"%d lost of 40", sent.Load(), received, shed, counts[dns.RcodeNoError], counts[dns.RcodeRefused], lost)
}

// --- DNS-41: an atomic switch of the view -----------------------------------------------------------------------------------------------

// A and TXT of one name carry the same counter. The view is swapped as fast as possible while 8 clients ask ANY: no answer may pair the
// records of two states.
func TestDNS41NoClientSeesAPairOfRecordsFromTwoStates(t *testing.T) {
	var states []*node.View
	for n := 1; n <= 20; n++ {
		states = append(states, viewWith(fmt.Sprintf("$ORIGIN t.test.\n$TTL 60\n@ SOA ns1 admin 1 1 1 1 1\n@ NS ns1\nns1 A 192.0.2.1\n"+
			"pair A 10.0.0.%d\npair TXT \"%d\"\n", n, n)))
	}
	var current atomic.Pointer[node.View]
	current.Store(states[0])
	stop := make(chan struct{})
	var swapper sync.WaitGroup
	swapper.Go(func() {
		for i := 0; ; {
			select {
			case <-stop:
				return
			default:
			}
			i = (i + 1) % len(states)
			current.Store(states[i]) // one pointer replaced: the publication step of the node
			time.Sleep(500 * time.Microsecond)
		}
	})
	s := start(t, "127.0.0.1", current.Load, Options{})
	var mu sync.Mutex
	seen := map[byte]bool{}
	var clients sync.WaitGroup
	for range 8 {
		clients.Go(func() {
			for i := range 200 {
				data, _, err := udpAsk(s.Addr(), query("pair.t.test.", resolver.TypeANY, uint16(i)), 2*time.Second)
				if err != nil {
					t.Error(err)
					return
				}
				m, err := dns.DecodeMessage(data)
				if err != nil {
					t.Error(err)
					return
				}
				var a dns.A
				var txt dns.TXT
				for _, r := range m.Answers {
					switch data := r.Data.(type) {
					case dns.A:
						a = data
					case dns.TXT:
						txt = data
					}
				}
				if len(a.Address) != 4 || len(txt.Strings) != 1 || string(txt.Strings[0]) != strconv.Itoa(int(a.Address[3])) {
					t.Errorf("A %v with TXT %q", a.Address, txt.Strings)
					return
				}
				mu.Lock()
				seen[a.Address[3]] = true
				mu.Unlock()
			}
		})
	}
	clients.Wait()
	close(stop)
	swapper.Wait()
	if len(seen) <= 3 {
		t.Fatalf("only %d states seen: the swap was never observed, so the test proved nothing", len(seen))
	}
}
