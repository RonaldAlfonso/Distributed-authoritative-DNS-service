// Command p18-node is one node of the service as an operating-system process (component A7), with the command line, the ready line and
// the exit statuses of docs/architecture/node-process.md. Port of src/p18/adapters/server.py.
//
// What the process does, in order: read the cluster key (and refuse a file that others can read), recover the node from <data>/store (a
// disk that cannot be trusted stops it: exit status 1, and it never restarts by itself on that), open the listeners (peers, DNS over UDP
// and TCP), write the ready line, and run until SIGTERM or SIGINT (exit 0). If the node stops itself, for instance because a write to its
// disk failed, the process stays up: its status says stopped and why, it answers DNS until its data are no longer current and then
// SERVFAIL, and it exits with status 1 when it is stopped. The events go to <data>/events.jsonl and to standard output.
//
// For failure tests only, --faults, --control and --control-token-file start the node with fault injection and the control channel. A
// node started without them takes no fault and opens no such port. The administrative endpoint (A4, adminhttp) listens on --admin; with
// --admin-keys it takes signed requests only, and without them it must listen on a loopback address. The ready line gives its address.
package main

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"p18/internal/admin"
	"p18/internal/adminhttp"
	"p18/internal/config"
	"p18/internal/control"
	"p18/internal/dns"
	"p18/internal/faults"
	"p18/internal/fsstore"
	"p18/internal/node"
	"p18/internal/obs"
	"p18/internal/ports"
	"p18/internal/raft"
	"p18/internal/runtime"
	"p18/internal/transport"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

// ReadClusterKey reads the cluster key: 64 to 128 hexadecimal digits in a file that others cannot read.
func ReadClusterKey(path string) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("the cluster key file %s cannot be read: %v", path, unwrap(err))
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("the cluster key file %s cannot be read: %v", path, unwrap(err))
	}
	if mode := info.Mode().Perm(); mode&0o077 != 0 {
		return nil, fmt.Errorf("the cluster key file %s can be read by others (mode %o): use 0600", path, mode)
	}
	key, err := hex.DecodeString(strings.TrimSpace(string(data)))
	if err != nil {
		return nil, fmt.Errorf("the cluster key file %s holds something that is not hexadecimal", path)
	}
	if len(key) < 32 || len(key) > 64 {
		return nil, fmt.Errorf("the cluster key must be 32 to 64 bytes (64 to 128 hexadecimal digits), not %d bytes", len(key))
	}
	return key, nil
}

func unwrap(err error) error {
	var pe *os.PathError
	if errors.As(err, &pe) {
		return pe.Err
	}
	return err
}

// raftConfig is the default configuration with the timers the command line gave.
func raftConfig(given map[string]int64) raft.Config {
	c := raft.DefaultConfig()
	fields := map[string]*int64{"heartbeat_ms": &c.HeartbeatMs, "election_min_ms": &c.ElectionMinMs, "election_max_ms": &c.ElectionMaxMs,
		"lease_ms": &c.LeaseMs, "stepdown_ms": &c.StepdownMs, "stale_window_ms": &c.StaleWindowMs, "max_batch": &c.MaxBatch,
		"snapshot_chunk": &c.SnapshotChunk}
	for name, value := range given {
		if name == "quorum_timeout_ms" {
			v := value
			c.QuorumTimeoutMs = &v
		} else {
			*fields[name] = value
		}
	}
	return c
}

func nodeConfig(n config.Node, key []byte) node.Config {
	c := node.DefaultConfig(n.Cluster, n.ID, n.PeerIDs(), uint64(time.Now().UnixMilli()))
	c.Key, c.Raft, c.Bootstrap = key, raftConfig(n.Raft), n.Bootstrap
	for name, v := range n.NodeOptions {
		switch name {
		case "admin_timeout_ms":
			c.AdminTimeoutMs = float64(v)
		case "view_refresh_ms":
			c.ViewRefreshMs = float64(v)
		case "max_entry_bytes":
			c.MaxEntryBytes = int(v)
		case "snapshot_every":
			c.SnapshotEvery = uint64(v)
		case "log_keep":
			c.LogKeep = uint64(v)
		case "hint_every_ms":
			c.HintEveryMs = float64(v)
		case "max_write_rate":
			c.MaxWriteRate = int(v) // 0 is no limit on the rate of writes
		case "write_burst":
			c.WriteBurst = int(v)
		}
	}
	return c
}

// process is what build makes: the runtime and the listeners, nothing started.
type process struct {
	runtime *runtime.Runtime
	server  *transport.PeerServer
	sender  *transport.Sender
	sink    *obs.Sink
	control *control.Server // nil unless the node was started for failure tests
	stop    chan struct{}   // the stop command of the control channel
}

// startError is a failure to build the node, with the exit status it gives.
type startError struct {
	status int
	text   string
}

func (e *startError) Error() string { return e.text }

func build(n config.Node) (*process, error) {
	var token string
	if n.Control != nil {
		var err error
		if token, err = control.ReadToken(n.ControlToken); err != nil {
			return nil, &startError{2, err.Error()}
		}
	}
	var key []byte
	if n.ClusterKeyFile != "" {
		var err error
		if key, err = ReadClusterKey(n.ClusterKeyFile); err != nil {
			return nil, &startError{2, err.Error()}
		}
	}
	var adminKeys *admin.Keys
	if n.AdminKeys != "" {
		var err error
		if adminKeys, err = adminhttp.LoadKeys(n.AdminKeys); err != nil {
			return nil, &startError{2, err.Error()}
		}
	}
	peers := map[string]string{}
	for id, address := range n.Peers {
		peers[id] = net.JoinHostPort(address.Host, strconv.Itoa(address.Port))
	}
	if err := os.MkdirAll(n.Data, 0o755); err != nil {
		return nil, &startError{2, err.Error()}
	}
	disk, err := fsstore.Open(filepath.Join(n.Data, "store"))
	if err != nil {
		return nil, &startError{2, err.Error()}
	}
	var files ports.FileStore = disk
	var injected *faults.Faults
	if n.Faults {
		faulty := faults.NewFiles(disk, func(string) { os.Exit(137) }) // a node that reaches a crash point ends as if killed
		injected = faults.New(runtime.MonotonicMs, n.FaultSeed)
		injected.AttachFiles(faulty)
		files = faulty
	}
	metered := faults.NewMetered(files) // outermost: it times what the node waits for, an injected slow disk included
	events := n.Events
	if events == "" {
		events = filepath.Join(n.Data, "events.jsonl")
	}
	if err := os.MkdirAll(filepath.Dir(events), 0o755); err != nil {
		return nil, &startError{2, err.Error()}
	}
	fileSink, err := obs.NewFile(events)
	if err != nil {
		return nil, &startError{2, err.Error()}
	}
	var sink ports.Sink = fileSink
	if !n.Quiet {
		sink = obs.Tee{fileSink, obs.NewStream(os.Stdout)}
	}
	sender := transport.NewSender(peers)
	cfg := nodeConfig(n, key)
	rt, err := runtime.Recover(cfg, metered, sender, runtime.Options{Sink: sink, DNSHost: n.DNS.Host, DNSPort: n.DNS.Port,
		SegmentSize: n.FileOptions["segment_size"], Faults: injected, AdminHost: n.Admin.Host, AdminPort: n.Admin.Port, AdminKeys: adminKeys})
	if err != nil {
		disk.Close()
		var rerr *runtime.RecoveryError
		if errors.As(err, &rerr) {
			return nil, &startError{1, "this node does not start, its files cannot be trusted: " + rerr.Reason}
		}
		return nil, &startError{2, err.Error()}
	}
	sender.OnError = rt.ReportError // a frame that could not be sent goes to the events of the node
	server, err := transport.Listen(net.JoinHostPort(n.PeerListen.Host, strconv.Itoa(n.PeerListen.Port)), rt.Deliver)
	if err != nil {
		rt.Stop()
		return nil, &startError{2, err.Error()}
	}
	server.OnError = rt.ReportError
	p := &process{runtime: rt, server: server, sender: sender, sink: fileSink, stop: make(chan struct{}, 1)}
	if n.Control != nil {
		channel, err := control.Listen(net.JoinHostPort(n.Control.Host, strconv.Itoa(n.Control.Port)), token, handlers(rt, p.stop))
		if err != nil {
			server.Stop()
			rt.Stop()
			return nil, &startError{2, err.Error()}
		}
		p.control = channel
	}
	return p, nil
}

// handlers is what the control channel can ask of a node.
func handlers(rt *runtime.Runtime, stop chan struct{}) map[string]control.Handler {
	return map[string]control.Handler{
		"status": func(request map[string]any) (any, error) {
			wait := 5.0
			if w, ok := request["wait"].(json.Number); ok {
				if f, err := w.Float64(); err == nil {
					wait = f
				}
			}
			data, err := rt.Read("status", dns.Name{}, "", time.Duration(wait*float64(time.Second)))
			if err != nil {
				return nil, fmt.Errorf("NoAnswer: %s", err)
			}
			return data, nil
		},
		"observe": func(request map[string]any) (any, error) {
			text, _ := request["wire"].(string)
			wire, err := hex.DecodeString(text)
			if err != nil {
				return nil, fmt.Errorf("ValueError: wire is a query in hexadecimal")
			}
			reply, regime, divergent, ok := rt.Observe(wire)
			if !ok {
				return nil, nil
			}
			return map[string]any{"reply": hex.EncodeToString(reply), "regime": regime, "divergent": divergent}, nil
		},
		"fault": func(request map[string]any) (any, error) {
			command, _ := request["command"].(map[string]any)
			return rt.Fault(command, 5*time.Second), nil
		},
		"stats": func(map[string]any) (any, error) { return rt.Stats(), nil },
		"stop": func(map[string]any) (any, error) {
			select {
			case stop <- struct{}{}:
			default:
			}
			return map[string]any{}, nil
		},
	}
}

// readyLine is the line the harness waits for: a JSON object with sorted keys, written as Python's json.dumps writes it, so that the
// text "event": "ready" is found as it is.
func readyLine(id string, peerPort int, dnsAddress, adminAddress string, controlPort int) string {
	idJSON, _ := json.Marshal(id)
	channel := ""
	if controlPort > 0 {
		channel = fmt.Sprintf(`"control": %d, `, controlPort)
	}
	return fmt.Sprintf(`{"admin": %s, %s"dns": %s, "event": "ready", "node": %s, "peers": %d}`, addressJSON(adminAddress), channel,
		addressJSON(dnsAddress), idJSON, peerPort)
}

// addressJSON is an address as Python writes list(address): ["host", port], or null for none.
func addressJSON(address string) string {
	host, port, err := net.SplitHostPort(address)
	if address == "" || err != nil {
		return "null"
	}
	number, _ := strconv.Atoi(port)
	hostJSON, _ := json.Marshal(host)
	return fmt.Sprintf("[%s, %d]", hostJSON, number)
}

func run(args []string) int {
	n, err := config.Parse(args, os.Stderr)
	if err != nil {
		if errors.Is(err, config.ErrHelp) {
			return 0
		}
		fmt.Fprintf(os.Stderr, "error: %s\n", err)
		return 2
	}
	p, err := build(n)
	if err != nil {
		status := 2
		var serr *startError
		if errors.As(err, &serr) {
			status = serr.status
		}
		fmt.Fprintf(os.Stderr, "error: %s\n", err)
		return status
	}
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, syscall.SIGTERM, syscall.SIGINT)
	if err := p.runtime.Start(); err != nil {
		p.server.Stop()
		fmt.Fprintf(os.Stderr, "error: %s\n", err)
		return 2
	}
	p.server.Start()
	controlPort := 0
	if p.control != nil {
		p.control.Start()
		controlPort = p.control.Addr().(*net.TCPAddr).Port
	}
	fmt.Println(readyLine(n.ID, p.server.Addr().(*net.TCPAddr).Port, p.runtime.DNSAddress(), p.runtime.AdminAddress(), controlPort))
	code, said := 0, false
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for running := true; running; {
		select {
		case <-signals:
			running = false
		case <-p.stop:
			running = false
		case <-ticker.C:
			if reason := p.runtime.StoppedReason(); reason != "" && reason != "stopped" && !said {
				// The node stopped itself (a write to its disk failed, DS-03 6.5). The process stays up: its status says why, and it
				// answers DNS from the last data it proved current until the window W ends. It exits with status 1 when it is stopped.
				fmt.Fprintf(os.Stderr, "error: the node stopped: %s\n", reason)
				code, said = 1, true
			}
		}
	}
	if p.control != nil {
		p.control.Stop()
	}
	p.server.Stop()
	p.runtime.Stop()
	p.sender.Stop()
	p.sink.Close()
	return code
}
