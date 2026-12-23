// Command p18-standalone runs one node of layer L1: master files in, DNS on UDP and TCP out. Port of src/p18/adapters/standalone.py.
//
//	go run ./cmd/p18-standalone --listen 127.0.0.1:5300 --zone example.com.zone=example.com.
//	dig @127.0.0.1 -p 5300 www.example.com.
//
// --listen is HOST:PORT, or a bare PORT, which means the loopback address (127.0.0.1): a node that nobody asked to be reachable from the
// network is not. To serve every interface ask for it, with 0.0.0.0:PORT or :PORT. The start-up line says which interface is used.
//
// The node never leaves the Fresh regime, since nothing replicates. It is meant for trying the resolver with dig and for the conformance
// tests. It runs until it is interrupted (SIGINT or SIGTERM).
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"unicode/utf8"

	"p18/internal/dnsserver"
	"p18/internal/node"
	"p18/internal/zone"
)

const (
	loopback = "127.0.0.1"
	forever  = 1 << 62 // the view is fresh until then: no leader to lose
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr, untilInterrupted))
}

func untilInterrupted() {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	<-signals
}

// zoneFlags is the repeated --zone flag.
type zoneFlags []string

func (z *zoneFlags) String() string { return strings.Join(*z, ",") }

func (z *zoneFlags) Set(value string) error {
	*z = append(*z, value)
	return nil
}

// run is the command with its arguments, its output and what it waits for once it serves, so that a test can run it. The exit status is
// 0 when it stopped as asked, 1 for a --listen value, a zone or a port it cannot use, and 2 for a command line it cannot read.
func run(args []string, stdout, stderr io.Writer, wait func()) int {
	flags := flag.NewFlagSet("p18-standalone", flag.ContinueOnError)
	flags.SetOutput(stderr)
	listen := flags.String("listen", loopback+":5300", "HOST:PORT for UDP and TCP, or a bare PORT on "+loopback)
	var zones zoneFlags
	flags.Var(&zones, "zone", "a master file, PATH or PATH=ORIGIN; repeat for more zones")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	switch {
	case flags.NArg() > 0:
		fmt.Fprintf(stderr, "error: unexpected argument %q\n", flags.Arg(0))
		return 2
	case len(zones) == 0:
		fmt.Fprintln(stderr, "error: --zone is required")
		return 2
	}
	host, port, err := parseListen(*listen)
	if err == nil {
		var view *node.View
		if view, err = loadView(zones); err == nil {
			server := dnsserver.New(host, port, func() *node.View { return view }, dnsserver.Options{})
			if err = server.Start(); err == nil {
				fmt.Fprintf(stdout, "serving %d zone(s) on %s (udp and tcp), %s\n", len(view.Zones), server.Addr(), describeInterface(host))
				wait()
				server.Stop()
				return 0
			}
		}
	}
	fmt.Fprintf(stderr, "error: %s\n", err)
	return 1
}

// parseListen is the host and the port of a --listen value. A bare port is the loopback address; an empty host (":5300") is every
// interface, and it is asked for by writing it.
func parseListen(text string) (string, int, error) {
	host, port := loopback, text
	if i := strings.LastIndexByte(text, ':'); i >= 0 {
		host, port = text[:i], text[i+1:]
	}
	number, err := strconv.Atoi(port)
	if port == "" || strings.Trim(port, "0123456789") != "" || err != nil || number > 65535 {
		return "", 0, fmt.Errorf("--listen is HOST:PORT or a port from 0 to 65535, not %q", text)
	}
	return strings.Trim(host, "[]"), number, nil
}

// describeInterface is which interface a node serves on, for the line it prints at start.
func describeInterface(host string) string {
	if host == "" || host == "0.0.0.0" || host == "::" {
		return "all interfaces"
	}
	return "interface " + host
}

// loadView builds a view that is fresh for ever from PATH or PATH=ORIGIN specs.
func loadView(specs []string) (*node.View, error) {
	zones := map[string]*zone.Zone{}
	for _, spec := range specs {
		path, origin, _ := strings.Cut(spec, "=")
		data, err := os.ReadFile(path)
		if err != nil {
			if failure, ok := errors.AsType[*fs.PathError](err); ok {
				err = failure.Err
			}
			return nil, fmt.Errorf("%s: %s", path, err)
		}
		if !utf8.Valid(data) {
			return nil, fmt.Errorf("%s: not UTF-8 text", path) // Python stopped with a traceback here
		}
		// Python reads a master file as text, with its newlines made "\n" whatever they were ("\r\n" or "\r").
		text := strings.ReplaceAll(strings.ReplaceAll(string(data), "\r\n", "\n"), "\r", "\n")
		z, failure := zone.Load(text, origin, 0)
		if failure != nil {
			return nil, fmt.Errorf("%s: %s", path, failure)
		}
		if _, loaded := zones[z.Apex.Key()]; loaded {
			return nil, fmt.Errorf("%s: zone %s is already loaded", path, z.Apex)
		}
		zones[z.Apex.Key()] = z
	}
	return &node.View{Zones: zones, FreshUntil: forever}, nil
}
