package dnsserver

import (
	"net"
	"testing"
)

// One address (a resolver, or many behind one NAT) may hold MaxTCPPerAddress connections at once, each of them answered; the next one is
// closed at once. Before, the limits were 16 in all and 4 per address, so four addresses could take every TCP place of a node.
func TestOneAddressGetsItsShareOfTCPAndEachConnectionIsAnswered(t *testing.T) {
	s := start(t, "127.0.0.1", fixedView, Options{})
	var conns []net.Conn
	for i := 0; i < MaxTCPPerAddress; i++ {
		conn := connect(t, s, "127.0.0.1")
		conns = append(conns, conn)
		tcpSend(t, conn, www(uint16(i)))
		if tcpRead(t, conn) == nil {
			t.Fatalf("connection %d of %d was not answered", i+1, MaxTCPPerAddress)
		}
	}
	extra := connect(t, s, "127.0.0.1")
	expectClosed(t, extra, 500_000_000)
	for _, conn := range conns {
		conn.Close()
	}
}

func TestTheShareOfAnIPv6AddressIsTheShareOfItsSlash64(t *testing.T) {
	cases := map[string]string{
		"192.0.2.7":                  "192.0.2.7",
		"::ffff:192.0.2.7":           "192.0.2.7",
		"2001:db8:1:2:aaaa::1":       "2001:db8:1:2::/64",
		"2001:db8:1:2:ffff:ffff::99": "2001:db8:1:2::/64",
		"2001:db8:1:3::1":            "2001:db8:1:3::/64",
		"fe80::1%en0":                "fe80::/64",
		"not an address":             "not an address",
	}
	for host, want := range cases {
		if got := addressKey(host); got != want {
			t.Errorf("addressKey(%q) = %q, want %q", host, got, want)
		}
	}
}
