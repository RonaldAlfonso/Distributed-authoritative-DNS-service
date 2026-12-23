package main

// The tests of StandaloneTest in tests/test_frontend.py, and one that asks the running command over UDP and TCP.

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"p18/internal/dns"
)

var exampleZone = func() string {
	var b strings.Builder
	b.WriteString("$ORIGIN example.com.\n$TTL 300\n@ SOA ns1 admin 1 3600 600 86400 120\n@ NS ns1\nns1 A 192.0.2.53\nwww A 192.0.2.1\n")
	for i := range 40 {
		fmt.Fprintf(&b, "many A 10.0.%d.%d\n", i/256, i%256)
	}
	return b.String()
}()

func write(t *testing.T, directory, name, text string) string {
	t.Helper()
	path := filepath.Join(directory, name)
	if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func apexes(t *testing.T, specs ...string) []string {
	t.Helper()
	view, err := loadView(specs)
	if err != nil {
		t.Fatalf("loadView: %v", err)
	}
	if view.FreshUntil <= 1e12 {
		t.Fatalf("FreshUntil %v: the view must be fresh for ever", view.FreshUntil)
	}
	var out []string
	for _, z := range view.Zones {
		out = append(out, z.Apex.String())
	}
	slices.Sort(out)
	return out
}

func TestLoadViewReadsFilesAndOrigins(t *testing.T) {
	directory := t.TempDir()
	full := write(t, directory, "a.zone", exampleZone)
	bare := write(t, directory, "b.zone", "$TTL 60\n@ SOA ns1 admin 1 1 1 1 1\n@ NS ns1\nns1 A 192.0.2.1\n")
	if got := apexes(t, full, bare+"=second.org."); !slices.Equal(got, []string{"example.com.", "second.org."}) {
		t.Fatalf("zones %v", got)
	}
}

func TestLoadViewReadsTheNewlinesOfAnySystem(t *testing.T) {
	directory := t.TempDir()
	crlf := write(t, directory, "crlf.zone", strings.ReplaceAll(exampleZone, "\n", "\r\n"))
	cr := write(t, directory, "cr.zone", strings.ReplaceAll("$TTL 60\n@ SOA ns1 admin 1 1 1 1 1\n@ NS ns1\nns1 A 192.0.2.1\n", "\n", "\r"))
	if got := apexes(t, crlf, cr+"=second.org."); !slices.Equal(got, []string{"example.com.", "second.org."}) {
		t.Fatalf("zones %v", got)
	}
}

func TestLoadViewReportsWhatIsWrong(t *testing.T) {
	directory := t.TempDir()
	bad := write(t, directory, "bad.zone", "$ORIGIN x.test.\n$TTL 60\n@ NS ns1\n")
	good := write(t, directory, "good.zone", exampleZone)
	binary := write(t, directory, "binary.zone", "\xff\xfe")
	cases := []struct {
		specs []string
		want  string
	}{
		{[]string{filepath.Join(directory, "missing.zone")}, "missing.zone: no such file or directory"},
		{[]string{bad}, "soa_invalid"},
		{[]string{good, good}, "zone example.com. is already loaded"},
		{[]string{binary}, "not UTF-8"},
	}
	for _, c := range cases {
		if _, err := loadView(c.specs); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("loadView(%v): %v, want an error with %q", c.specs, err, c.want)
		}
	}
}

func TestABarePortIsTheLoopbackAddressAndEveryInterfaceMustBeAskedFor(t *testing.T) {
	cases := map[string]string{
		"5300":           "127.0.0.1 5300",
		"127.0.0.1:5300": "127.0.0.1 5300",
		"0.0.0.0:5300":   "0.0.0.0 5300",
		":5300":          " 5300",
		"[::1]:5300":     "::1 5300",
		"0":              "127.0.0.1 0",
		"[::]:53":        ":: 53",
		"127.0.0.1:0053": "127.0.0.1 53",
	}
	for text, want := range cases {
		host, port, err := parseListen(text)
		if got := fmt.Sprintf("%s %d", host, port); err != nil || got != want {
			t.Errorf("parseListen(%q) = %q, %v; want %q", text, got, err, want)
		}
	}
}

func TestAListenValueThatIsNotAPortIsRefused(t *testing.T) {
	for _, bad := range []string{"", "abc", "127.0.0.1:", "127.0.0.1:99999", "127.0.0.1:\u00b2", "-1", "+53", "127.0.0.1:99999999999999999999"} {
		if host, port, err := parseListen(bad); err == nil {
			t.Errorf("parseListen(%q) = %q, %d; want an error", bad, host, port)
		}
	}
}

func TestTheStartUpLineSaysWhichInterfaceIsUsed(t *testing.T) {
	if got := describeInterface("127.0.0.1"); got != "interface 127.0.0.1" {
		t.Fatalf("describeInterface(127.0.0.1) = %q", got)
	}
	for _, wildcard := range []string{"", "0.0.0.0", "::"} {
		if got := describeInterface(wildcard); got != "all interfaces" {
			t.Fatalf("describeInterface(%q) = %q", wildcard, got)
		}
	}
}

func TestRunWithABarePortListensOnTheLoopbackAddressOnlyAndSaysSo(t *testing.T) {
	zone := write(t, t.TempDir(), "a.zone", exampleZone)
	var out, errs bytes.Buffer
	if status := run([]string{"--listen", "0", "--zone", zone}, &out, &errs, func() {}); status != 0 {
		t.Fatalf("status %d, stderr %q", status, errs.String())
	}
	if text := out.String(); !strings.Contains(text, "127.0.0.1") || !strings.Contains(text, "interface 127.0.0.1") ||
		strings.Contains(text, "all interfaces") {
		t.Fatalf("start-up line %q", text)
	}
}

func TestRunRefusesAListenValueThatIsNotAPort(t *testing.T) {
	zone := write(t, t.TempDir(), "a.zone", exampleZone)
	var out, errs bytes.Buffer
	if status := run([]string{"--listen", "host:abc", "--zone", zone}, &out, &errs, func() {}); status != 1 {
		t.Fatalf("status %d, want 1", status)
	}
	if !strings.Contains(errs.String(), "--listen") {
		t.Fatalf("stderr %q", errs.String())
	}
}

func TestRunRefusesABadZoneWithoutStarting(t *testing.T) {
	bad := write(t, t.TempDir(), "bad.zone", "garbage here\n")
	var out, errs bytes.Buffer
	if status := run([]string{"--listen", "127.0.0.1:0", "--zone", bad}, &out, &errs, func() { t.Error("it started") }); status != 1 {
		t.Fatalf("status %d, want 1", status)
	}
}

func TestRunRefusesACommandLineItCannotRead(t *testing.T) {
	zone := write(t, t.TempDir(), "a.zone", exampleZone)
	for _, args := range [][]string{{}, {"--zone", zone, "extra"}, {"--port", "53", "--zone", zone}} {
		var out, errs bytes.Buffer
		if status := run(args, &out, &errs, func() { t.Error("it started") }); status != 2 {
			t.Errorf("run(%q): status %d, want 2", args, status)
		}
	}
}

// The command serves the golden zone of the conformance tests: an A record over UDP, and over TCP the answer that is too large for
// a datagram.
func TestRunServesTheZoneOverUDPAndTCP(t *testing.T) {
	golden := filepath.Join("..", "..", "..", "tests", "golden", "example.test.zone")
	directory := t.TempDir()
	big := write(t, directory, "a.zone", exampleZone)
	var out, errs bytes.Buffer
	asked := false
	status := run([]string{"--listen", "127.0.0.1:0", "--zone", golden + "=example.test.", "--zone", big}, &out, &errs, func() {
		asked = true
		match := regexp.MustCompile(`serving 2 zone\(s\) on (\S+) \(udp and tcp\), interface 127\.0\.0\.1`).FindStringSubmatch(out.String())
		if match == nil {
			t.Errorf("start-up line %q", out.String())
			return
		}
		address := match[1]
		if m := exchange(t, "udp", address, "example.test.", dns.TypeSOA); m == nil || m.Header.Rcode != dns.RcodeNoError || !m.Header.AA ||
			len(m.Answers) != 1 {
			t.Errorf("SOA over UDP: %+v", m)
		}
		if m := exchange(t, "udp", address, "many.example.com.", dns.TypeA); m == nil || !m.Header.TC {
			t.Errorf("40 records over UDP: %+v, want TC", m)
		}
		if m := exchange(t, "tcp", address, "many.example.com.", dns.TypeA); m == nil || m.Header.TC || len(m.Answers) != 40 {
			t.Errorf("40 records over TCP: %+v", m)
		}
	})
	if status != 0 || !asked {
		t.Fatalf("status %d, stderr %q", status, errs.String())
	}
}

// exchange asks one question over UDP or TCP, as dig does.
func exchange(t *testing.T, network, address, name string, qtype uint16) *dns.Message {
	t.Helper()
	owner, err := dns.ParseName(name)
	if err != nil {
		t.Fatal(err)
	}
	query, err := dns.EncodeMessage(&dns.Message{Header: dns.Header{ID: 0x5353, RD: true},
		Questions: []dns.Question{{Name: owner, Qtype: qtype, Qclass: dns.ClassIN}}}, true)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := net.DialTimeout(network, address, 2*time.Second)
	if err != nil {
		t.Error(err)
		return nil
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	var reply []byte
	if network == "udp" {
		if _, err := conn.Write(query); err != nil {
			t.Error(err)
			return nil
		}
		buf := make([]byte, 65535)
		n, err := conn.Read(buf)
		if err != nil {
			t.Error(err)
			return nil
		}
		reply = buf[:n]
	} else {
		if _, err := conn.Write(append(binary.BigEndian.AppendUint16(nil, uint16(len(query))), query...)); err != nil {
			t.Error(err)
			return nil
		}
		prefix := make([]byte, 2)
		if _, err := io.ReadFull(conn, prefix); err != nil {
			t.Error(err)
			return nil
		}
		reply = make([]byte, binary.BigEndian.Uint16(prefix))
		if _, err := io.ReadFull(conn, reply); err != nil {
			t.Error(err)
			return nil
		}
	}
	m, err := dns.DecodeMessage(reply)
	if err != nil {
		t.Error(err)
		return nil
	}
	return m
}
